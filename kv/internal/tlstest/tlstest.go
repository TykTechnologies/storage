// Package tlstest records the cipher suites TLS clients offer, for the tests of
// the KV providers.
package tlstest

import (
	"crypto/tls"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
)

// MarkerSuite is a cipher suite Go never offers by default, so a ClientHello
// that contains it offers the configured list.
const MarkerSuite = tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256

// Server is an HTTPS test server that records the cipher suites of every
// ClientHello it receives. Its certificate is not trusted by the clients under
// test, so the handshakes fail after the ClientHello; only the hello matters.
type Server struct {
	URL string

	mu     sync.Mutex
	hellos [][]uint16
}

// NewServer starts a Server that is closed when the test ends.
func NewServer(t *testing.T) *Server {
	t.Helper()

	s := &Server{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.TLS = &tls.Config{
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			s.mu.Lock()
			s.hellos = append(s.hellos, slices.Clone(hello.CipherSuites))
			s.mu.Unlock()

			return nil, nil
		},
	}
	// The handshakes fail on purpose; keep their errors out of the test log.
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)

	s.URL = srv.URL

	return s
}

// Hellos returns the cipher suites of each ClientHello received so far.
func (s *Server) Hellos() [][]uint16 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.hellos)
}

// RequireMarker fails the test unless at least one ClientHello was received and
// every one of them offers MarkerSuite when want is true, or none does when want
// is false.
func (s *Server) RequireMarker(t *testing.T, want bool) {
	t.Helper()

	hellos := s.Hellos()
	if len(hellos) == 0 {
		t.Fatal("the server received no ClientHello")
	}

	for _, suites := range hellos {
		if got := slices.Contains(suites, MarkerSuite); got != want {
			t.Fatalf("ClientHello offers %#04x: %v, want %v (suites %#04x)", MarkerSuite, got, want, suites)
		}
	}
}
