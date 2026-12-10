package connector_test

import (
	"context"
	"crypto/tls"
	"net"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/TykTechnologies/storage/temporal/connector"
	"github.com/TykTechnologies/storage/temporal/model"
)

// markerSuite is a cipher suite Go never offers by default.
const markerSuite = tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256

// helloRecorder is a TLS listener that records the cipher suites of every
// ClientHello. Its certificate is not trusted by the client, so the handshakes
// fail after the ClientHello.
func helloRecorder(t *testing.T) (addr string, hellos func() [][]uint16) {
	t.Helper()

	var (
		mu  sync.Mutex
		got [][]uint16
	)

	cert := httptest.NewTLSServer(nil)
	t.Cleanup(cert.Close)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: cert.TLS.Certificates,
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			mu.Lock()
			got = append(got, slices.Clone(hello.CipherSuites))
			mu.Unlock()

			return nil, nil
		},
	})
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

			go func(c net.Conn) {
				defer c.Close()

				tlsConn, ok := c.(*tls.Conn)
				if !ok {
					t.Errorf("accepted %T, want *tls.Conn", c)

					return
				}

				// The handshake fails on purpose; only the ClientHello matters.
				if err := tlsConn.HandshakeContext(context.Background()); err == nil {
					t.Error("handshake succeeded, want it to fail on the untrusted certificate")
				}
			}(conn)
		}
	}()

	return ln.Addr().String(), func() [][]uint16 {
		mu.Lock()
		defer mu.Unlock()

		return slices.Clone(got)
	}
}

func TestRedisTLSCipherSuites(t *testing.T) {
	tests := []struct {
		name       string
		suites     []uint16
		wantMarker bool
	}{
		{name: "unset keeps Go's default list", wantMarker: false},
		{name: "set is offered", suites: []uint16{markerSuite}, wantMarker: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, hellos := helloRecorder(t)
			conn := newTLSConnector(t, addr, tt.suites)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			if err := conn.Ping(ctx); err == nil {
				t.Fatal("Ping() error = nil, want a TLS error: the certificate is not trusted")
			}

			assertMarkerOffered(t, hellos(), tt.wantMarker)
		})
	}
}

// newTLSConnector connects to addr over TLS with the given cipher suites and
// disconnects when the test ends.
func newTLSConnector(t *testing.T, addr string, suites []uint16) model.Connector {
	t.Helper()

	conn, err := connector.NewConnector(model.RedisV9Type,
		model.WithRedisConfig(&model.RedisOptions{Addrs: []string{addr}, Timeout: 2}),
		model.WithTLS(&model.TLS{Enable: true, CipherSuites: suites}),
		model.WithRetries(&model.RetryOptions{MaxRetries: -1}),
	)
	if err != nil {
		t.Fatalf("NewConnector() error = %v", err)
	}

	t.Cleanup(func() {
		if err := conn.Disconnect(context.Background()); err != nil {
			t.Logf("Disconnect() error = %v", err)
		}
	})

	return conn
}

// assertMarkerOffered checks that every ClientHello offers markerSuite, or
// that none does.
func assertMarkerOffered(t *testing.T, hellos [][]uint16, want bool) {
	t.Helper()

	if len(hellos) == 0 {
		t.Fatal("the server received no ClientHello")
	}

	for _, suites := range hellos {
		if slices.Contains(suites, markerSuite) != want {
			t.Fatalf("ClientHello offers %#04x: %v, want %v", markerSuite, !want, want)
		}
	}
}
