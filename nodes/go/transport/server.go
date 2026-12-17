package transport

import (
	"errors"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Handler procesa un cuerpo y devuelve la respuesta; debe ser seguro entre goroutines.
type Handler func(body string) string

// Stats son contadores reales del servidor (mismos nombres que METRICS).
type Stats struct {
	Accepted, Busy, Completed, Discarded, Open, Queued, RejectedLimit, RejectedQueue int64
}

// Server atiende cada conexión en una goroutine; un semáforo (canal con capacidad) limita las conexiones.
type Server struct {
	Addr           string
	Handler        Handler
	MaxConnections int
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	ShutdownGrace  time.Duration
	Logger         *log.Logger

	listener net.Listener
	slots    chan struct{}
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closing  atomic.Bool
	closeMu  sync.Mutex
	closed   bool
	done     chan struct{}

	accepted, busy, completed, discarded, open, rejectedLimit atomic.Int64
}

// NewServer crea un servidor con límites por defecto (128 conexiones, 10 s de lectura y escritura).
func NewServer(addr string, h Handler) *Server {
	return &Server{Addr: addr, Handler: h, MaxConnections: 128, ReadTimeout: 10 * time.Second,
		WriteTimeout: 10 * time.Second, ShutdownGrace: 5 * time.Second}
}

func (s *Server) logf(format string, args ...any) {
	if s.Logger != nil {
		s.Logger.Printf(format, args...)
	}
}

// Start abre el puerto; Serve atiende hasta Close.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.Addr)
	if err != nil {
		return err
	}
	if s.MaxConnections < 1 {
		s.MaxConnections = 1
	}
	s.listener = ln
	s.slots = make(chan struct{}, s.MaxConnections)
	s.conns = make(map[net.Conn]struct{})
	s.done = make(chan struct{})
	return nil
}

// ListenAddr devuelve la dirección real (útil con puerto 0).
func (s *Server) ListenAddr() net.Addr { return s.listener.Addr() }

// Serve acepta conexiones; los errores de Accept se registran y se reintenta con espera, sin pánico.
func (s *Server) Serve() {
	defer close(s.done)
	backoff := 5 * time.Millisecond
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if s.closing.Load() || errors.Is(err, net.ErrClosed) {
				return
			}
			s.logf("accept falló: %v (reintento en %v)", err, backoff)
			time.Sleep(backoff)
			if backoff < time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 5 * time.Millisecond
		s.accepted.Add(1)
		select {
		case s.slots <- struct{}{}:
		default:
			s.rejectedLimit.Add(1)
			_ = conn.Close()
			continue
		}
		if !s.track(conn) {
			<-s.slots
			s.discarded.Add(1)
			_ = conn.Close()
			continue
		}
		s.wg.Add(1)
		go s.handle(conn)
	}
}

func (s *Server) track(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing.Load() {
		return false
	}
	s.conns[conn] = struct{}{}
	s.open.Add(1)
	return true
}

func (s *Server) untrack(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	s.open.Add(-1)
}

func (s *Server) handle(conn net.Conn) {
	defer s.wg.Done()
	defer func() { <-s.slots }()
	defer s.untrack(conn)
	defer conn.Close()
	s.busy.Add(1)
	defer s.busy.Add(-1)
	defer s.completed.Add(1)
	for !s.closing.Load() {
		if err := conn.SetReadDeadline(time.Now().Add(s.ReadTimeout)); err != nil {
			return
		}
		body, err := ReadFrame(conn)
		if err != nil {
			return
		}
		reply := s.Handler(body)
		if err := conn.SetWriteDeadline(time.Now().Add(s.WriteTimeout)); err != nil {
			return
		}
		if err := WriteFrame(conn, reply); err != nil {
			return
		}
	}
}

// Stats devuelve una instantánea de los contadores.
func (s *Server) Stats() Stats {
	return Stats{Accepted: s.accepted.Load(), Busy: s.busy.Load(), Completed: s.completed.Load(),
		Discarded: s.discarded.Load(), Open: s.open.Load(), RejectedLimit: s.rejectedLimit.Load()}
}

// Close deja de aceptar, cierra las conexiones activas y espera a las goroutines (hasta ShutdownGrace).
// Devuelve false si quedaron goroutines vivas al vencer el plazo. Es idempotente.
func (s *Server) Close() bool {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return true
	}
	s.closing.Store(true)
	if s.listener != nil {
		_ = s.listener.Close()
	}
	s.mu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	finished := make(chan struct{})
	go func() {
		s.wg.Wait()
		if s.done != nil {
			<-s.done
		}
		close(finished)
	}()
	select {
	case <-finished:
		s.closed = true
		return true
	case <-time.After(s.ShutdownGrace):
		return false
	}
}
