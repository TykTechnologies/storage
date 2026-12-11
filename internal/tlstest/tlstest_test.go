package tlstest

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/url"
	"slices"
	"strconv"
	"testing"
	"time"
)

// dialTLS starts a TLS handshake with addr, offering suites when set. The
// handshake fails because the test certificate is not trusted.
func dialTLS(t *testing.T, addr string, suites []uint16, preamble func(net.Conn) error) {
	t.Helper()

	d := net.Dialer{Timeout: 2 * time.Second}

	conn, err := d.DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	t.Cleanup(func() { _ = conn.Close() })

	if preamble != nil {
		if err := preamble(conn); err != nil {
			t.Fatalf("preamble: %v", err)
		}
	}

	client := tls.Client(conn, &tls.Config{ServerName: "example.com", CipherSuites: suites, MaxVersion: tls.VersionTLS12})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.HandshakeContext(ctx); err == nil {
		t.Fatal("handshake succeeded, want it to fail on the untrusted certificate")
	}
}

// postgresClientPreamble sends a PostgreSQL SSLRequest and expects 'S'.
func postgresClientPreamble(conn net.Conn) error {
	// Length 8, then the SSLRequest code 80877103.
	if _, err := conn.Write([]byte{0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f}); err != nil {
		return err
	}

	resp := make([]byte, 1)
	if _, err := io.ReadFull(conn, resp); err != nil {
		return err
	}

	if resp[0] != 'S' {
		return io.ErrUnexpectedEOF
	}

	return nil
}

func TestServerRecordsClientHello(t *testing.T) {
	for _, set := range []bool{false, true} {
		t.Run("set="+strconv.FormatBool(set), func(t *testing.T) {
			s := NewServer(t)

			u, err := url.Parse(s.URL)
			if err != nil {
				t.Fatalf("parse URL: %v", err)
			}

			var suites []uint16
			if set {
				suites = []uint16{MarkerSuite}
			}

			dialTLS(t, u.Host, suites, nil)

			hellos := s.Hellos()
			if len(hellos) != 1 {
				t.Fatalf("got %d ClientHellos, want 1", len(hellos))
			}

			if set && !slices.Equal(hellos[0], suites) {
				t.Errorf("ClientHello suites = %#04x, want %#04x", hellos[0], suites)
			}

			s.RequireMarker(t, set)
		})
	}
}

func TestListenerRecordsClientHello(t *testing.T) {
	tests := []struct {
		name     string
		server   func(net.Conn) error
		client   func(net.Conn) error
		withMark bool
	}{
		{name: "no preamble"},
		{name: "no preamble, marker offered", withMark: true},
		{name: "PostgreSQL SSLRequest", server: PostgresSSLRequest, client: postgresClientPreamble, withMark: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := NewListener(t, tt.server)

			var suites []uint16
			if tt.withMark {
				suites = []uint16{MarkerSuite}
			}

			dialTLS(t, l.Addr, suites, tt.client)

			waitForHello(l)
			l.RequireMarker(t, tt.withMark)
		})
	}
}

// waitForHello waits up to 2 seconds for the listener to record a ClientHello:
// the handshake runs in the listener's goroutine.
func waitForHello(l *Listener) {
	deadline := time.Now().Add(2 * time.Second)

	for time.Now().Before(deadline) {
		l.mu.Lock()
		n := len(l.hellos)
		l.mu.Unlock()

		if n > 0 {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}
}

// A connection whose preamble fails is closed without a TLS handshake.
func TestListenerClosesOnPreambleError(t *testing.T) {
	l := NewListener(t, PostgresSSLRequest)

	d := net.Dialer{Timeout: 2 * time.Second}

	conn, err := d.DialContext(context.Background(), "tcp", l.Addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	// Close the write side before the 8-byte SSLRequest is complete.
	if _, err := conn.Write([]byte{0, 0, 0, 8}); err != nil {
		t.Fatalf("write: %v", err)
	}

	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		t.Fatalf("dialed %T, want *net.TCPConn", conn)
	}

	if err := tcp.CloseWrite(); err != nil {
		t.Fatalf("close write: %v", err)
	}

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}

	if n, err := conn.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
		t.Errorf("Read() = %d, %v, want 0, EOF: the listener must close the connection", n, err)
	}

	_ = conn.Close()

	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.hellos) != 0 {
		t.Errorf("got %d ClientHellos, want none", len(l.hellos))
	}
}
