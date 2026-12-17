package transport

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

// Tipos de fallo del cliente.
const (
	KindConnect            = "CONNECT"
	KindTimeout            = "TIMEOUT"
	KindClosed             = "CLOSED"
	KindIO                 = "IO"
	KindFrame              = "FRAME"
	KindUnexpectedResponse = "UNEXPECTED_RESPONSE"
	KindClientClosed       = "CLIENT_CLOSED"
)

// TransportError describe un fallo de transporte; Retryable solo se usa en peticiones idempotentes.
type TransportError struct {
	Kind      string
	Msg       string
	Retryable bool
}

func (e *TransportError) Error() string { return e.Kind + ": " + e.Msg }

// RejectedReply lo devuelve un validador para descartar el socket dentro de la sección crítica.
type RejectedReply struct{ Msg string }

func (e *RejectedReply) Error() string { return e.Msg }

// Client mantiene una conexión reutilizable; el mutex garantiza una petición en curso a la vez.
type Client struct {
	Addr           string
	ConnectTimeout time.Duration
	ReadTimeout    time.Duration
	Attempts       int
	Backoff        time.Duration

	mu                sync.Mutex
	conn              net.Conn
	closed            bool
	connectionsOpened int
}

// NewClient crea un cliente con valores por defecto (3 s de conexión, 10 s de lectura, 3 intentos).
func NewClient(addr string) *Client {
	return &Client{Addr: addr, ConnectTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second,
		Attempts: 3, Backoff: 100 * time.Millisecond}
}

// ConnectionsOpened devuelve cuántas conexiones TCP abrió el cliente.
func (c *Client) ConnectionsOpened() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connectionsOpened
}

func (c *Client) connectLocked() (net.Conn, error) {
	if c.closed {
		return nil, &TransportError{KindClientClosed, "cliente cerrado", false}
	}
	if c.conn != nil {
		return c.conn, nil
	}
	conn, err := net.DialTimeout("tcp", c.Addr, c.ConnectTimeout)
	if err != nil {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return nil, &TransportError{KindTimeout, "conexión a " + c.Addr + ": " + err.Error(), true}
		}
		return nil, &TransportError{KindConnect, "conexión a " + c.Addr + ": " + err.Error(), true}
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	c.conn = conn
	c.connectionsOpened++
	return conn, nil
}

func (c *Client) discardLocked() {
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}

func classify(err error) *TransportError {
	var fe *FrameError
	var ne net.Error
	switch {
	case errors.As(err, &fe):
		return &TransportError{KindFrame, fe.Error(), false}
	case errors.Is(err, io.EOF):
		return &TransportError{KindClosed, "el par cerró la conexión sin responder", true}
	case errors.As(err, &ne) && ne.Timeout():
		return &TransportError{KindTimeout, err.Error(), true}
	default:
		return &TransportError{KindIO, err.Error(), true}
	}
}

func (c *Client) once(body string, validate func(string) error) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	conn, err := c.connectLocked()
	if err != nil {
		return "", err
	}
	if err := conn.SetDeadline(time.Now().Add(c.ReadTimeout)); err != nil {
		c.discardLocked()
		return "", classify(err)
	}
	if err := WriteFrame(conn, body); err != nil {
		c.discardLocked()
		return "", classify(err)
	}
	reply, err := ReadFrame(conn)
	if err != nil {
		c.discardLocked()
		return "", classify(err)
	}
	if validate != nil {
		if verr := validate(reply); verr != nil {
			c.discardLocked()
			return "", &TransportError{KindUnexpectedResponse, verr.Error(), false}
		}
	}
	return reply, nil
}

// Exchange hace un único intento (escrituras): tras un fallo, el resultado es desconocido.
func (c *Client) Exchange(body string, validate func(string) error) (string, error) {
	return c.once(body, validate)
}

// ExchangeIdempotent reintenta errores reintentables reenviando exactamente el mismo cuerpo (mismo rid).
func (c *Client) ExchangeIdempotent(body string, validate func(string) error) (string, error) {
	attempts := c.Attempts
	if attempts < 1 {
		attempts = 1
	}
	var last error
	for i := 0; i < attempts; i++ {
		reply, err := c.once(body, validate)
		if err == nil {
			return reply, nil
		}
		last = err
		var te *TransportError
		if !errors.As(err, &te) || !te.Retryable || i == attempts-1 {
			return "", err
		}
		time.Sleep(c.Backoff * time.Duration(i+1))
	}
	return "", last
}

// Ping envía PING (v0.1) y exige PONG.
func (c *Client) Ping() (string, error) {
	return c.ExchangeIdempotent("PING", func(r string) error {
		if r != "PONG" {
			return &RejectedReply{fmt.Sprintf("se esperaba PONG y llegó %q", truncate(r, 60))}
		}
		return nil
	})
}

// Echo envía ECHO <texto> (v0.1) y exige la misma respuesta.
func (c *Client) Echo(text string) (string, error) {
	want := "ECHO " + text
	return c.ExchangeIdempotent(want, func(r string) error {
		if r != want {
			return &RejectedReply{fmt.Sprintf("ECHO no coincide: %q", truncate(r, 60))}
		}
		return nil
	})
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// Close cierra la conexión y rechaza peticiones futuras.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.discardLocked()
	return nil
}
