// Package tlstest records the cipher suites TLS clients offer, for the tests of
// the storage clients.
package tlstest

import (
	"context"
	"crypto/tls"
	"io"
	"log"
	"net"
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
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		// Never called: the handshakes fail after the ClientHello.
	}))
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

// Listener is a TCP listener that runs a protocol's plain-text preamble and then
// a TLS handshake on every connection, recording the cipher suites of each
// ClientHello. Its certificate is not trusted by the clients under test, so the
// handshakes fail after the ClientHello.
type Listener struct {
	// Addr is the host:port the listener accepts connections on.
	Addr string

	mu     sync.Mutex
	hellos [][]uint16
}

// NewListener starts a Listener that is closed when the test ends. preamble, when
// not nil, runs on each connection before the TLS handshake: for example the
// PostgreSQL SSLRequest exchange. A connection whose preamble fails is closed.
func NewListener(t *testing.T, preamble func(net.Conn) error) *Listener {
	t.Helper()

	certSrv := httptest.NewTLSServer(nil)
	t.Cleanup(certSrv.Close)

	l := &Listener{}
	tlsConfig := &tls.Config{
		Certificates: certSrv.TLS.Certificates,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			l.mu.Lock()
			l.hellos = append(l.hellos, slices.Clone(hello.CipherSuites))
			l.mu.Unlock()

			return nil, nil
		},
	}

	var lc net.ListenConfig

	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Logf("close listener: %v", err)
		}
	})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}

			go serve(conn, preamble, tlsConfig)
		}
	}()

	l.Addr = ln.Addr().String()

	return l
}

func serve(conn net.Conn, preamble func(net.Conn) error, tlsConfig *tls.Config) {
	defer func() {
		if err := conn.Close(); err != nil {
			return
		}
	}()

	if preamble != nil {
		if err := preamble(conn); err != nil {
			return
		}
	}

	// The handshake fails on purpose, so its error is not used.
	if err := tls.Server(conn, tlsConfig).HandshakeContext(context.Background()); err != nil {
		return
	}
}

// RequireMarker fails the test unless at least one ClientHello was received and
// every one of them offers MarkerSuite when want is true, or none does when want
// is false.
func (l *Listener) RequireMarker(t *testing.T, want bool) {
	t.Helper()

	l.mu.Lock()
	hellos := slices.Clone(l.hellos)
	l.mu.Unlock()

	if len(hellos) == 0 {
		t.Fatal("the listener received no ClientHello")
	}

	for _, suites := range hellos {
		if got := slices.Contains(suites, MarkerSuite); got != want {
			t.Fatalf("ClientHello offers %#04x: %v, want %v (suites %#04x)", MarkerSuite, got, want, suites)
		}
	}
}

// PostgresSSLRequest is the preamble of a PostgreSQL server that accepts TLS: it
// reads the client's SSLRequest and answers 'S'.
func PostgresSSLRequest(conn net.Conn) error {
	req := make([]byte, 8)
	if _, err := io.ReadFull(conn, req); err != nil {
		return err
	}

	_, err := conn.Write([]byte{'S'})

	return err
}
