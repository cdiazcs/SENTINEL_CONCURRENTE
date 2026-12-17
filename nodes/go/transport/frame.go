// Package transport implementa la trama común (4 bytes big-endian + cuerpo UTF-8 estricto de 1..65536 bytes),
// un cliente TCP con una petición en curso por conexión y un servidor concurrente acotado por semáforo.
package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

// MaxFrame es el tamaño máximo del cuerpo en bytes.
const MaxFrame = 65536

// FrameError indica una trama inválida o cortada: la conexión debe cerrarse.
type FrameError struct{ Msg string }

func (e *FrameError) Error() string { return "trama inválida: " + e.Msg }

// EncodeFrame devuelve cabecera + cuerpo en un solo búfer (una única escritura).
func EncodeFrame(body string) ([]byte, error) {
	if len(body) < 1 || len(body) > MaxFrame {
		return nil, &FrameError{fmt.Sprintf("cuerpo de %d bytes fuera de 1..%d", len(body), MaxFrame)}
	}
	if !utf8.ValidString(body) {
		return nil, &FrameError{"cuerpo no es UTF-8 válido"}
	}
	buf := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(buf, uint32(len(body)))
	copy(buf[4:], body)
	return buf, nil
}

// WriteFrame escribe la trama completa (net.Conn.Write escribe todo o devuelve error).
func WriteFrame(w io.Writer, body string) error {
	buf, err := EncodeFrame(body)
	if err != nil {
		return err
	}
	n, err := w.Write(buf)
	if err != nil {
		return err
	}
	if n != len(buf) {
		return io.ErrShortWrite
	}
	return nil
}

// ReadFrame lee una trama completa. Devuelve io.EOF solo si el par cerró limpiamente antes de una trama nueva.
func ReadFrame(r io.Reader) (string, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return "", &FrameError{"conexión cerrada a mitad de la cabecera"}
		}
		return "", err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n < 1 || n > MaxFrame {
		return "", &FrameError{fmt.Sprintf("longitud inválida: %d", n)}
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return "", &FrameError{"conexión cerrada antes del cuerpo completo"}
		}
		return "", err
	}
	if !utf8.Valid(body) {
		return "", &FrameError{"cuerpo no es UTF-8 válido"}
	}
	return string(body), nil
}
