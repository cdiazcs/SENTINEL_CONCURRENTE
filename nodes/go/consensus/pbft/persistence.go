package pbft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// WALFile es el registro durable de la réplica.
const WALFile = "pbft.wal"

const maxRecord = 4 << 20

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupted indica un registro dañado que no es una cola incompleta.
var ErrCorrupted = errors.New("WAL PBFT dañado")

// WAL guarda registros [largo][~largo][CRC32C][cuerpo] y sincroniza antes de volver.
type WAL struct {
	mu        sync.Mutex
	path      string
	f         *os.File
	syncs     int64
	bytes     int64
	TornTail  bool
	header    string
	appendErr error
}

func frame(body string) []byte {
	b := make([]byte, 12+len(body))
	binary.BigEndian.PutUint32(b[0:], uint32(len(body)))
	binary.BigEndian.PutUint32(b[4:], ^uint32(len(body)))
	binary.BigEndian.PutUint32(b[8:], crc32.Checksum([]byte(body), castagnoli))
	copy(b[12:], body)
	return b
}

// readAll devuelve los registros y el desplazamiento del final válido.
func readAll(data []byte) ([]string, int64, bool, error) {
	var out []string
	off := 0
	for off < len(data) {
		if len(data)-off < 12 {
			// Cabecera incompleta al final: escritura interrumpida.
			return out, int64(off), true, nil
		}
		n := binary.BigEndian.Uint32(data[off:])
		inv := binary.BigEndian.Uint32(data[off+4:])
		if n != ^inv || n > maxRecord {
			return nil, 0, false, fmt.Errorf("%w: largo inválido en el byte %d", ErrCorrupted, off)
		}
		if len(data)-off-12 < int(n) {
			// Cuerpo incompleto en el último registro.
			return out, int64(off), true, nil
		}
		body := data[off+12 : off+12+int(n)]
		if crc32.Checksum(body, castagnoli) != binary.BigEndian.Uint32(data[off+8:]) {
			return nil, 0, false, fmt.Errorf("%w: CRC incorrecto en el byte %d", ErrCorrupted, off)
		}
		out = append(out, string(body))
		off += 12 + int(n)
	}
	return out, int64(off), false, nil
}

// OpenWAL abre o crea el WAL y comprueba que pertenece a este clúster y réplica.
func OpenWAL(dir, cluster, self string) (*WAL, []string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	w := &WAL{path: filepath.Join(dir, WALFile), header: "HDR " + cluster + " " + self}
	data, err := os.ReadFile(w.path)
	if err != nil && !os.IsNotExist(err) {
		return nil, nil, err
	}
	var recs []string
	if len(data) > 0 {
		var end int64
		recs, end, w.TornTail, err = readAll(data)
		if err != nil {
			return nil, nil, err
		}
		if len(recs) == 0 || recs[0] != w.header {
			return nil, nil, fmt.Errorf("%w: el WAL es de otro clúster o réplica", ErrCorrupted)
		}
		if w.TornTail {
			// Cortamos solo la cola incompleta.
			if err := os.Truncate(w.path, end); err != nil {
				return nil, nil, err
			}
		}
		recs = recs[1:]
	} else if entries, _ := os.ReadDir(dir); len(entries) > 0 && !onlyKeys(entries) {
		return nil, nil, fmt.Errorf("%w: el directorio tiene datos pero no %s", ErrCorrupted, WALFile)
	}
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, nil, err
	}
	w.f = f
	if len(data) == 0 {
		if err := w.Append(w.header); err != nil {
			return nil, nil, err
		}
	}
	st, _ := f.Stat()
	if st != nil {
		w.bytes = st.Size()
	}
	return w, recs, nil
}

func onlyKeys(entries []os.DirEntry) bool {
	for _, e := range entries {
		if e.Name() != WALFile+".tmp" {
			return false
		}
	}
	return true
}

// Append escribe los registros y hace un solo fsync.
func (w *WAL) Append(recs ...string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.appendErr != nil {
		return w.appendErr
	}
	var buf []byte
	for _, r := range recs {
		buf = append(buf, frame(r)...)
	}
	if _, err := w.f.Write(buf); err != nil {
		w.appendErr = err
		return err
	}
	if err := w.f.Sync(); err != nil {
		w.appendErr = err
		return err
	}
	w.syncs++
	w.bytes += int64(len(buf))
	return nil
}

// Rewrite compacta: escribe un archivo nuevo completo y lo reemplaza de forma atómica.
func (w *WAL) Rewrite(recs []string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	tmp := w.path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	var size int64
	for _, r := range append([]string{w.header}, recs...) {
		n, err := f.Write(frame(r))
		if err != nil {
			f.Close()
			return err
		}
		size += int64(n)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	w.f.Close()
	if err := os.Rename(tmp, w.path); err != nil {
		return err
	}
	if d, err := os.Open(filepath.Dir(w.path)); err == nil {
		_ = d.Sync()
		d.Close()
	}
	nf, err := os.OpenFile(w.path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		w.appendErr = err
		return err
	}
	w.f, w.bytes = nf, size
	return nil
}

// Stats devuelve fsyncs y tamaño.
func (w *WAL) Stats() (int64, int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syncs, w.bytes
}

// Close cierra el archivo.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	if w.appendErr == nil {
		w.appendErr = io.ErrClosedPipe
	}
	return err
}
