import hashlib
import json
import os
import sqlite3
import threading
import time
from pathlib import Path
from nodes.python import protocol_v02 as p

STATES = ('PENDING', 'SENDING', 'ACK_PENDING', 'COMMITTED', 'REJECTED', 'ERROR_RETRYABLE', 'ERROR_TERMINAL')


class Outbox:
    def __init__(self, root, identity, max_rows=10000, max_bytes=64*1024*1024):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.max_rows, self.max_bytes = max_rows, max_bytes
        self.file_lock = open(self.root / 'LOCK', 'a+b')
        self.file_lock.seek(0); self.file_lock.write(b'1'); self.file_lock.flush(); self.file_lock.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(self.file_lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.file_lock.close()
            raise ValueError('outbox ocupado')
        self.db = sqlite3.connect(self.root / 'outbox.sqlite', check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;'
             'CREATE TABLE IF NOT EXISTS identity (value TEXT);'
             'CREATE TABLE IF NOT EXISTS operations (eid TEXT PRIMARY KEY, rid TEXT UNIQUE, canonical TEXT, hash TEXT,'
             'state TEXT, attempts INTEGER, next_try REAL, updated REAL, detail TEXT, receipt TEXT);')
        previous = self.db.execute('SELECT value FROM identity').fetchone()
        if previous and previous[0] != identity:
            self.close()
            raise ValueError('el outbox pertenece a otro clúster o algoritmo')
        with self.db:
            if not previous:
                self.db.execute('INSERT INTO identity VALUES (?)', (identity,))
            self.db.execute("UPDATE operations SET state='ERROR_RETRYABLE',next_try=0 WHERE state='SENDING'")
        if self.db.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
            raise ValueError('outbox corrupto')
        for row in self.db.execute('SELECT canonical,hash FROM operations'):
            if p.decode_event(row[0]).sha256() != row[1]:
                raise ValueError('contenido del outbox corrupto')

    def enqueue(self, event, rid):
        if not p.is_id(rid):
            raise ValueError('rid inválido')
        event = p.decode_event(event.canonical())
        with self.lock:
            previous = self.db.execute('SELECT canonical,rid FROM operations WHERE eid=?', (event.eid,)).fetchone()
            if previous:
                if tuple(previous) != (event.canonical(), rid):
                    raise ValueError('conflicto de identidad de operación')
                return
            if self.db.execute('SELECT count(*) FROM operations').fetchone()[0] >= self.max_rows:
                raise ValueError('capacidad de outbox agotada')
            if sum(f.stat().st_size for f in self.root.glob('*') if f.is_file()) + len(event.canonical().encode()) > self.max_bytes:
                raise ValueError('límite de disco del outbox alcanzado')
            with self.db:
                self.db.execute('INSERT INTO operations VALUES (?,?,?,?,?,0,0,?,?,?)',
                                (event.eid, rid, event.canonical(), event.sha256(), 'PENDING', time.time(), '', '{}'))

    def claim(self):
        with self.lock, self.db:
            row = self.db.execute("SELECT * FROM operations WHERE state IN ('PENDING','ACK_PENDING','ERROR_RETRYABLE') "
                                  'AND next_try<=? ORDER BY updated LIMIT 1', (time.time(),)).fetchone()
            if row:
                self.db.execute("UPDATE operations SET state='SENDING',attempts=attempts+1,updated=? WHERE eid=?",
                                (time.time(), row['eid']))
                return dict(row)

    def finish(self, eid, result, max_attempts=100, base_delay=.25):
        outcome = result['outcome']
        states = dict(committed='COMMITTED', pending='ACK_PENDING', rejected='REJECTED', terminal='ERROR_TERMINAL')
        with self.lock, self.db:
            row = self.db.execute('SELECT attempts FROM operations WHERE eid=?', (eid,)).fetchone()
            if not row:
                raise ValueError('operación no encontrada')
            state = states.get(outcome, 'ERROR_RETRYABLE')
            if row[0] >= max_attempts and state in ('ACK_PENDING', 'ERROR_RETRYABLE'):
                state = 'ERROR_TERMINAL'
                result = dict(result, detail='límite de intentos; operación conservada para revisión')
            delay = min(30., base_delay * 2**min(row[0]-1, 8))
            self.db.execute('UPDATE operations SET state=?,next_try=?,updated=?,detail=?,receipt=? WHERE eid=?',
                            (state, time.time()+delay, time.time(), (result.get('detail') or '')[:300],
                             json.dumps(result, separators=(',', ':')), eid))

    def snapshot(self, limit=100):
        with self.lock:
            counts = {state: 0 for state in STATES}
            for state, count in self.db.execute('SELECT state,count(*) FROM operations GROUP BY state'):
                counts[state] = count
            rows = self.db.execute('SELECT eid,rid,state,attempts,updated,detail FROM operations ORDER BY updated DESC LIMIT ?',
                                   (min(100, max(1, limit)),)).fetchall()
            attempts = self.db.execute('SELECT coalesce(sum(attempts),0),coalesce(sum(max(attempts-1,0)),0) FROM operations').fetchone()
            return dict(counts=counts, total=sum(counts.values()), pending=sum(counts[s] for s in ('PENDING','SENDING','ACK_PENDING','ERROR_RETRYABLE')),
                        attempts_total=attempts[0], retry_attempts=attempts[1], operations=[dict(row) for row in rows])

    def retry(self, eid):
        with self.lock, self.db:
            row=self.db.execute('SELECT state FROM operations WHERE eid=?',(eid,)).fetchone()
            if not row or row[0] not in ('ERROR_TERMINAL','ERROR_RETRYABLE','ACK_PENDING'):
                raise ValueError('operación no habilitada para reintento manual')
            self.db.execute("UPDATE operations SET state='PENDING',attempts=0,next_try=0 WHERE eid=?",(eid,))

    def authorized_evidence(self, sha):
        with self.lock:
            for row in self.db.execute("SELECT canonical FROM operations WHERE state='COMMITTED'"):
                if p.decode_event(row[0]).payload.get('evidence') == sha:
                    return True
        return False

    def close(self):
        self.db.close()
        self.file_lock.close()
