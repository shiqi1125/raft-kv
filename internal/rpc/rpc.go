// Package rpc defines the small RPC surface shared by the simulated network used in
// tests and the gRPC transport used by the binaries.
package rpc

import "sync"

// ClientEnd sends one request to one peer. It returns false if no reply arrived,
// which covers dropped messages, crashed servers and timeouts alike.
type ClientEnd interface {
	Call(method string, args any, reply any) bool
}

// Handler describes one RPC method: how to allocate its argument and reply values
// and the function that serves it.
type Handler struct {
	NewArgs  func() any
	NewReply func() any
	Fn       func(args, reply any)
}

// Typed builds a Handler from a strongly typed method value.
func Typed[A any, R any](fn func(*A, *R)) Handler {
	return Handler{
		NewArgs:  func() any { return new(A) },
		NewReply: func() any { return new(R) },
		Fn:       func(a, r any) { fn(a.(*A), r.(*R)) },
	}
}

// Server is a registry of method name to handler.
type Server struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

func NewServer() *Server {
	return &Server{handlers: make(map[string]Handler)}
}

func (s *Server) Register(method string, h Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[method] = h
}

func (s *Server) Lookup(method string) (Handler, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	h, ok := s.handlers[method]
	return h, ok
}

func (s *Server) Methods() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.handlers))
	for m := range s.handlers {
		out = append(out, m)
	}
	return out
}
