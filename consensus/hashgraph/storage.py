import hashlib
import json
import os
import sqlite3
from pathlib import Path


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)


class Store:
    def __init__(self, folder, identity):
        root = Path(folder)
        root.mkdir(parents=True, exist_ok=True)
        self.lock = open(root / 'LOCK', 'a+b')
        self.lock.seek(0)
        self.lock.write(b'1')
        self.lock.flush()
        self.lock.seek(0)
        try:
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(self.lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.lock.close()
            raise ValueError('directorio Hashgraph ocupado')
        self.db = sqlite3.connect(root / 'hashgraph.sqlite', check_same_thread=False)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('CREATE TABLE IF NOT EXISTS metadata (identity TEXT);'
                             'CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, body TEXT, checksum TEXT);'
                             'CREATE TABLE IF NOT EXISTS decisions (seq INTEGER PRIMARY KEY, id TEXT UNIQUE);'
                             'CREATE TABLE IF NOT EXISTS requests (rid TEXT PRIMARY KEY, body TEXT, checksum TEXT);')
        if self.db.execute('PRAGMA integrity_check').fetchone()[0] != 'ok':
            raise ValueError('almacenamiento corrupto')
        previous = self.db.execute('SELECT identity FROM metadata').fetchone()
        if previous and previous[0] != identity:
            raise ValueError('identidad de almacenamiento incompatible')
        if not previous:
            with self.db:
                self.db.execute('INSERT INTO metadata VALUES (?)', (identity,))

    def _append(self, table, key, value):
        body = canonical(value)
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO ' + table + ' VALUES (?,?,?)',
                            (key, body, hashlib.sha256(body.encode()).hexdigest()))

    def event(self, value):
        self._append('events', value['id'], value)

    def request(self, rid, value):
        self._append('requests', rid, value)

    def values(self, table):
        result = []
        for body, digest in self.db.execute('SELECT body, checksum FROM ' + table + ' ORDER BY rowid'):
            if hashlib.sha256(body.encode()).hexdigest() != digest:
                raise ValueError('registro corrupto: ' + table)
            result.append(json.loads(body))
        return result

    def decisions(self):
        return [row[0] for row in self.db.execute('SELECT id FROM decisions ORDER BY seq')]

    def finalize(self, ordered):
        previous = self.decisions()
        if ordered[:len(previous)] != previous:
            raise ValueError('el consenso intentó cambiar un prefijo durable')
        with self.db:
            self.db.executemany('INSERT INTO decisions VALUES (?,?)',
                                [(i + 1, eid) for i, eid in enumerate(ordered) if i >= len(previous)])

    def close(self):
        self.db.close()
        self.lock.close()
