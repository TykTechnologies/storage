package postgres

import (
	"crypto/tls"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"gorm.io/driver/postgres"

	"github.com/TykTechnologies/storage/persistent/internal/types"
)

// checkTLSConfigs checks the cipher suites of the main and fallback configs that
// use TLS, and returns how many there are.
func checkTLSConfigs(t *testing.T, config *pgx.ConnConfig, suites []uint16) int {
	t.Helper()

	tlsConfigs := []*tls.Config{config.TLSConfig}
	for _, fallback := range config.Fallbacks {
		tlsConfigs = append(tlsConfigs, fallback.TLSConfig)
	}

	n := 0

	for _, c := range tlsConfigs {
		if c == nil {
			continue
		}

		n++

		if !slices.Equal(c.CipherSuites, suites) {
			t.Errorf("CipherSuites = %v, want %v", c.CipherSuites, suites)
		}
	}

	return n
}

func TestConnConfigCipherSuites(t *testing.T) {
	suites := []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}

	tests := []struct {
		name string
		dsn  string
		// tlsConfigs is how many of the main and fallback configs use TLS.
		tlsConfigs int
	}{
		{name: "sslmode=require", dsn: "host=db user=u dbname=d sslmode=require", tlsConfigs: 1},
		{name: "sslmode=verify-full", dsn: "host=db user=u dbname=d sslmode=verify-full", tlsConfigs: 1},
		{
			name:       "sslmode=prefer has a TLS and a plain fallback",
			dsn:        "host=db user=u dbname=d sslmode=prefer",
			tlsConfigs: 1,
		},
		{
			name:       "sslmode=allow has TLS only in the fallback",
			dsn:        "host=db user=u dbname=d sslmode=allow",
			tlsConfigs: 1,
		},
		{name: "sslmode=disable has no TLS", dsn: "host=db user=u dbname=d sslmode=disable", tlsConfigs: 0},
		{name: "URL form", dsn: "postgres://u@db/d?sslmode=require", tlsConfigs: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, err := connConfig(tt.dsn, &types.ClientOpts{TLSCipherSuites: suites})
			if err != nil {
				t.Fatalf("connConfig() error = %v", err)
			}

			if n := checkTLSConfigs(t, config, suites); n != tt.tlsConfigs {
				t.Errorf("got %d TLS configs, want %d", n, tt.tlsConfigs)
			}
		})
	}
}

func TestConnConfigTimeZone(t *testing.T) {
	config, err := connConfig("host=db user=u dbname=d sslmode=require TimeZone=Europe/Warsaw",
		&types.ClientOpts{TLSCipherSuites: []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}})
	if err != nil {
		t.Fatalf("connConfig() error = %v", err)
	}

	if got := config.RuntimeParams["timezone"]; got != "Europe/Warsaw" {
		t.Errorf("timezone = %q, want %q", got, "Europe/Warsaw")
	}
}

func TestConnConfigInvalid(t *testing.T) {
	_, err := connConfig("host=db port=notaport", &types.ClientOpts{TLSCipherSuites: []uint16{1}})
	if err == nil {
		t.Fatal("connConfig() error = nil, want an error")
	}
}

func TestNewDialector(t *testing.T) {
	const dsn = "host=db user=u dbname=d sslmode=require"

	t.Run("without cipher suites gorm opens the connection string itself", func(t *testing.T) {
		d, err := newDialector(dsn, &types.ClientOpts{})
		if err != nil {
			t.Fatalf("newDialector() error = %v", err)
		}

		pd, ok := d.(*postgres.Dialector)
		if !ok {
			t.Fatalf("dialector is %T, want *postgres.Dialector", d)
		}

		if pd.Conn != nil || pd.DSN != dsn {
			t.Errorf("Conn = %v, DSN = %q; want no Conn and DSN %q", pd.Conn, pd.DSN, dsn)
		}
	})

	t.Run("with cipher suites the connection is opened from the parsed config", func(t *testing.T) {
		d, err := newDialector(dsn, &types.ClientOpts{TLSCipherSuites: []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}})
		if err != nil {
			t.Fatalf("newDialector() error = %v", err)
		}

		pd, ok := d.(*postgres.Dialector)
		if !ok {
			t.Fatalf("dialector is %T, want *postgres.Dialector", d)
		}

		if pd.Conn == nil {
			t.Error("Conn is nil, want the connection opened from the parsed config")
		}
	})
}
