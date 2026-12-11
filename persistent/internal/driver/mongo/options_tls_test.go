package mongo

import (
	"crypto/tls"
	"slices"
	"testing"

	"github.com/TykTechnologies/storage/persistent/internal/types"
)

func TestMongoOptsBuilderTLSCipherSuites(t *testing.T) {
	suites := []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}

	tests := []struct {
		name    string
		opts    *types.ClientOpts
		wantTLS bool
		want    []uint16
	}{
		{
			name:    "TLS from use_ssl",
			opts:    &types.ClientOpts{ConnectionString: "mongodb://localhost:27017", UseSSL: true, TLSCipherSuites: suites},
			wantTLS: true,
			want:    suites,
		},
		{
			name:    "TLS from the connection string",
			opts:    &types.ClientOpts{ConnectionString: "mongodb://localhost:27017/?tls=true", TLSCipherSuites: suites},
			wantTLS: true,
			want:    suites,
		},
		{
			name: "TLS from use_ssl and the connection string",
			opts: &types.ClientOpts{
				ConnectionString: "mongodb://localhost:27017/?tls=true", UseSSL: true, TLSCipherSuites: suites,
			},
			wantTLS: true,
			want:    suites,
		},
		{
			name:    "no TLS",
			opts:    &types.ClientOpts{ConnectionString: "mongodb://localhost:27017", TLSCipherSuites: suites},
			wantTLS: false,
		},
		{
			name:    "TLS without cipher suites keeps the Go defaults",
			opts:    &types.ClientOpts{ConnectionString: "mongodb://localhost:27017/?tls=true"},
			wantTLS: true,
			want:    nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := mongoOptsBuilder(tt.opts)
			if err != nil {
				t.Fatalf("mongoOptsBuilder() error = %v", err)
			}

			if (got.TLSConfig != nil) != tt.wantTLS {
				t.Fatalf("TLSConfig = %v, want TLS %v", got.TLSConfig, tt.wantTLS)
			}

			if !tt.wantTLS {
				return
			}

			if !slices.Equal(got.TLSConfig.CipherSuites, tt.want) || (tt.want == nil) != (got.TLSConfig.CipherSuites == nil) {
				t.Fatalf("CipherSuites = %v, want %v", got.TLSConfig.CipherSuites, tt.want)
			}
		})
	}
}
