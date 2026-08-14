// Package testutil provides HTTP test doubles shared by the turbobulk tests.
package testutil

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// Recorded is one request captured by a Server.
type Recorded struct {
	Method string
	// Path is the decoded path, from url.URL.Path. Percent-escapes are already
	// resolved in it, so "%2F" appears as "/" — do not assert on Path to check
	// that a value was escaped, because a correctly escaped segment and an
	// unescaped one that changed the request target look identical here. Use
	// EscapedPath for that.
	Path string
	// EscapedPath is the path as it went over the wire, from
	// url.URL.EscapedPath.
	EscapedPath string
	Query       string
	Header      http.Header
	Body        []byte
}

// Server is an httptest.Server that records every request it receives and
// serves responses from a caller-supplied handler.
type Server struct {
	*httptest.Server

	mu       sync.Mutex
	requests []Recorded
}

// NewServer starts a test server whose handler is fn. The server is closed
// when the test finishes.
func NewServer(t *testing.T, fn http.HandlerFunc) *Server {
	t.Helper()
	s := &Server{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := readAll(r)
		s.mu.Lock()
		s.requests = append(s.requests, Recorded{
			Method:      r.Method,
			Path:        r.URL.Path,
			EscapedPath: r.URL.EscapedPath(),
			Query:       r.URL.RawQuery,
			Header:      r.Header.Clone(),
			Body:        body,
		})
		s.mu.Unlock()
		fn(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

// Requests returns a copy of every request recorded so far.
func (s *Server) Requests() []Recorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Recorded, len(s.requests))
	copy(out, s.requests)
	return out
}

// Last returns the most recently recorded request, failing the test if none
// were received.
func (s *Server) Last(t *testing.T) Recorded {
	t.Helper()
	reqs := s.Requests()
	if len(reqs) == 0 {
		t.Fatal("no requests recorded")
	}
	return reqs[len(reqs)-1]
}

func readAll(r *http.Request) []byte {
	if r.Body == nil {
		return nil
	}
	buf := make([]byte, 0, 4096)
	tmp := make([]byte, 4096)
	for {
		n, err := r.Body.Read(tmp)
		buf = append(buf, tmp[:n]...)
		if err != nil {
			break
		}
	}
	// Restore the body so the handler can read it too.
	r.Body = newReplayBody(buf)
	return buf
}

func newReplayBody(b []byte) io.ReadCloser {
	return io.NopCloser(bytes.NewReader(b))
}
