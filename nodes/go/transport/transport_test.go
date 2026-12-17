package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func echoHandler(body string) string {
	if body == "PING" {
		return "PONG"
	}
	return body
}

func startServer(t *testing.T, h Handler) *Server {
	t.Helper()
	s := NewServer("127.0.0.1:0", h)
	s.ReadTimeout = 2 * time.Second
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(func() { s.Close() })
	return s
}

func rawFrame(body string) []byte {
	b := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(b, uint32(len(body)))
	copy(b[4:], body)
	return b
}

// closedByPeer exige que el servidor cierre (EOF o reset) sin enviar una trama ni dejar expirar el plazo.
func closedByPeer(t *testing.T, conn net.Conn, what string) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	body, err := ReadFrame(conn)
	var ne net.Error
	switch {
	case err == nil:
		t.Errorf("%s: se recibió la trama %q en vez de un cierre", what, body)
	case errors.As(err, &ne) && ne.Timeout():
		t.Errorf("%s: el servidor no cerró la conexión", what)
	case errors.Is(err, io.EOF):
	default:
		var fe *FrameError
		if errors.As(err, &fe) {
			t.Errorf("%s: trama parcial en vez de cierre: %v", what, err)
		}
	}
}

func TestFragmentedHeaderAndBody(t *testing.T) {
	s := startServer(t, echoHandler)
	conn, err := net.Dial("tcp", s.ListenAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, b := range rawFrame("ECHO fragmentado ñ") {
		if _, err := conn.Write([]byte{b}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	got, err := ReadFrame(conn)
	if err != nil || got != "ECHO fragmentado ñ" {
		t.Fatalf("got %q err %v", got, err)
	}
}

func TestSeveralFramesInOneWrite(t *testing.T) {
	s := startServer(t, echoHandler)
	conn, err := net.Dial("tcp", s.ListenAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var all []byte
	for i := 0; i < 5; i++ {
		all = append(all, rawFrame(fmt.Sprintf("ECHO m%d", i))...)
	}
	if _, err := conn.Write(all); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		got, err := ReadFrame(conn)
		if err != nil || got != fmt.Sprintf("ECHO m%d", i) {
			t.Fatalf("%d: got %q err %v", i, got, err)
		}
	}
}

func TestInvalidFramesCloseTheConnection(t *testing.T) {
	s := startServer(t, echoHandler)
	cases := map[string][]byte{
		"longitud 0":     {0, 0, 0, 0},
		"longitud 65537": {0, 1, 0, 1},
		"utf8 inválido":  append([]byte{0, 0, 0, 2}, 0xC3, 0x28),
	}
	for name, payload := range cases {
		conn, err := net.Dial("tcp", s.ListenAddr().String())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = conn.Write(payload)
		closedByPeer(t, conn, name)
		conn.Close()
	}
}

func TestFrameLimits(t *testing.T) {
	if _, err := EncodeFrame(""); err == nil {
		t.Fatal("cuerpo vacío aceptado")
	}
	if _, err := EncodeFrame(strings.Repeat("x", 65537)); err == nil {
		t.Fatal("cuerpo de 65537 aceptado")
	}
	if b, err := EncodeFrame(strings.Repeat("x", 65536)); err != nil || len(b) != 65540 {
		t.Fatal("cuerpo de 65536 rechazado")
	}
	if _, err := ReadFrame(strings.NewReader("\x00\x00")); err == nil {
		t.Fatal("cabecera cortada aceptada")
	}
	if _, err := ReadFrame(strings.NewReader("\x00\x00\x00\x05abc")); err == nil {
		t.Fatal("cuerpo cortado aceptado")
	}
}

func TestClientConcurrencyAndReuse(t *testing.T) {
	s := startServer(t, echoHandler)
	shared := NewClient(s.ListenAddr().String())
	defer shared.Close()
	var wg sync.WaitGroup
	errs := make(chan error, 200)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if _, err := shared.Echo(fmt.Sprintf("g%d-%d", g, i)); err != nil {
					errs <- err
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if shared.ConnectionsOpened() != 1 {
		t.Fatalf("se esperaba 1 conexión reutilizada, hubo %d", shared.ConnectionsOpened())
	}
}

func TestRejectedReplyDiscardsSocket(t *testing.T) {
	s := startServer(t, func(string) string { return "OTRA COSA" })
	c := NewClient(s.ListenAddr().String())
	defer c.Close()
	_, err := c.Ping()
	var te *TransportError
	if !errors.As(err, &te) || te.Kind != KindUnexpectedResponse {
		t.Fatalf("se esperaba UNEXPECTED_RESPONSE, obtuvo %v", err)
	}
	_, _ = c.Ping()
	if c.ConnectionsOpened() != 2 {
		t.Fatalf("el socket incoherente debía descartarse: %d conexiones", c.ConnectionsOpened())
	}
}

func TestIdempotentRetryAfterDisconnect(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		first, err := ln.Accept()
		if err != nil {
			return
		}
		_, _ = ReadFrame(first)
		first.Close()
		second, err := ln.Accept()
		if err != nil {
			return
		}
		defer second.Close()
		body, _ := ReadFrame(second)
		_ = WriteFrame(second, echoHandler(body))
	}()
	c := NewClient(ln.Addr().String())
	defer c.Close()
	if r, err := c.Ping(); err != nil || r != "PONG" {
		t.Fatalf("reintento idempotente: %q %v", r, err)
	}
	if c.ConnectionsOpened() != 2 {
		t.Fatalf("conexiones %d", c.ConnectionsOpened())
	}
}

func TestWriteIsNotRetried(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var mu sync.Mutex
	received := 0
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			if _, err := ReadFrame(conn); err == nil {
				mu.Lock()
				received++
				mu.Unlock()
			}
			conn.Close()
		}
	}()
	c := NewClient(ln.Addr().String())
	defer c.Close()
	if _, err := c.Exchange("ESCRITURA", nil); err == nil {
		t.Fatal("se esperaba un error")
	}
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if received != 1 {
		t.Fatalf("Exchange envió %d veces; debía ser una", received)
	}
}

func TestConnectionLimitAndOrderlyClose(t *testing.T) {
	s := NewServer("127.0.0.1:0", echoHandler)
	s.MaxConnections = 1
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	a, err := net.Dial("tcp", s.ListenAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := WriteFrame(a, "PING"); err != nil {
		t.Fatal(err)
	}
	if r, err := ReadFrame(a); err != nil || r != "PONG" {
		t.Fatalf("%q %v", r, err)
	}
	b, err := net.Dial("tcp", s.ListenAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	closedByPeer(t, b, "segunda conexión sobre el límite")
	if !s.Close() {
		t.Fatal("cierre incompleto")
	}
	st := s.Stats()
	if st.RejectedLimit != 1 || st.Open != 0 || st.Busy != 0 {
		t.Fatalf("estadísticas tras el cierre: %+v", st)
	}
	if _, err := net.DialTimeout("tcp", s.ListenAddr().String(), time.Second); err == nil {
		t.Fatal("el puerto sigue aceptando tras Close")
	}
}
