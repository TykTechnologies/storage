package persistent

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/TykTechnologies/storage/internal/tlstest"
)

// TestNewPersistentStorageTLSCipherSuites connects each driver to a listener that
// records the ClientHello, and checks that TLSCipherSuites reaches the handshake.
func TestNewPersistentStorageTLSCipherSuites(t *testing.T) {
	drivers := []struct {
		name     string
		preamble func(net.Conn) error
		opts     func(addr string) *ClientOpts
	}{
		{
			name: OfficialMongo,
			opts: func(addr string) *ClientOpts {
				return &ClientOpts{
					Type: OfficialMongo, UseSSL: true, ConnectionTimeout: 2,
					ConnectionString: "mongodb://" + addr + "/tyk?serverSelectionTimeoutMS=1000",
				}
			},
		},
		{
			name: OfficialMongo + " tls from the connection string",
			opts: func(addr string) *ClientOpts {
				return &ClientOpts{
					Type: OfficialMongo, ConnectionTimeout: 2,
					ConnectionString: "mongodb://" + addr + "/tyk?tls=true&serverSelectionTimeoutMS=1000",
				}
			},
		},
		{
			name: Mgo,
			opts: func(addr string) *ClientOpts {
				return &ClientOpts{
					Type: Mgo, UseSSL: true, ConnectionTimeout: 1,
					ConnectionString: "mongodb://" + addr + "/tyk",
				}
			},
		},
		{
			name:     Postgres + " sslmode=require",
			preamble: tlstest.PostgresSSLRequest,
			opts: func(addr string) *ClientOpts {
				return &ClientOpts{Type: Postgres, ConnectionTimeout: 2, ConnectionString: postgresDSN(addr, "require")}
			},
		},
		{
			name:     Postgres + " sslmode=allow",
			preamble: tlstest.PostgresSSLRequest,
			opts: func(addr string) *ClientOpts {
				return &ClientOpts{Type: Postgres, ConnectionTimeout: 2, ConnectionString: postgresDSN(addr, "allow")}
			},
		},
	}

	for _, d := range drivers {
		for _, set := range []bool{false, true} {
			t.Run(d.name+"/set="+strconv.FormatBool(set), func(t *testing.T) {
				l := tlstest.NewListener(t, d.preamble)

				opts := d.opts(l.Addr)
				if set {
					opts.TLSCipherSuites = []uint16{tlstest.MarkerSuite}
				}

				connectAndFail(t, opts)
				l.RequireMarker(t, set)
			})
		}
	}
}

// connectAndFail connects with opts and checks that the connection fails: the
// listener's certificate is not trusted. Some drivers fail in the constructor,
// others only on the first Ping.
func connectAndFail(t *testing.T, opts *ClientOpts) {
	t.Helper()

	store, err := NewPersistentStorage(opts)
	if err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if store.Ping(ctx) == nil {
		t.Fatal("Ping() succeeded, want it to fail on the untrusted certificate")
	}
}

// postgresDSN is a connection string for the server at addr with the given sslmode.
func postgresDSN(addr, sslmode string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		panic(err)
	}

	return fmt.Sprintf("host=%s port=%s user=u dbname=d sslmode=%s connect_timeout=2", host, port, sslmode)
}
