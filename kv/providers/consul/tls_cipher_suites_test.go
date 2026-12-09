package consul_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/TykTechnologies/storage/kv"
	"github.com/TykTechnologies/storage/kv/internal/tlstest"
	"github.com/TykTechnologies/storage/kv/providers/consul"
)

func TestFactoryTLSCipherSuites(t *testing.T) {
	tests := []struct {
		name       string
		opts       []kv.FactoryOption
		tlsConfig  map[string]any
		wantMarker bool
	}{
		{name: "no option keeps the client's default list", wantMarker: false},
		{
			name:       "WithTLSCipherSuites is offered",
			opts:       []kv.FactoryOption{kv.WithTLSCipherSuites([]uint16{tlstest.MarkerSuite})},
			wantMarker: true,
		},
		{
			name:       "WithTLSCipherSuites is offered with tls_config set",
			opts:       []kv.FactoryOption{kv.WithTLSCipherSuites([]uint16{tlstest.MarkerSuite})},
			tlsConfig:  map[string]any{"address": "consul.example"},
			wantMarker: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := tlstest.NewServer(t)

			conf := map[string]any{"address": strings.TrimPrefix(srv.URL, "https://"), "scheme": "https"}
			if tt.tlsConfig != nil {
				conf["tls_config"] = tt.tlsConfig
			}

			raw, err := json.Marshal(conf)
			require.NoError(t, err)

			p, err := consul.NewFactory(tt.opts...)(raw)
			require.NoError(t, err)

			_, err = p.Get(context.Background(), "app/key")
			require.Error(t, err, "the test server's certificate is not trusted")

			srv.RequireMarker(t, tt.wantMarker)
		})
	}
}

func TestFactoryTLSCipherSuitesInvalidTLSConfig(t *testing.T) {
	raw, err := json.Marshal(map[string]any{
		"address": "consul.example:8501", "scheme": "https",
		"tls_config": map[string]any{"ca_file": "/does/not/exist.pem"},
	})
	require.NoError(t, err)

	_, err = consul.NewFactory(kv.WithTLSCipherSuites([]uint16{tlstest.MarkerSuite}))(raw)
	require.ErrorContains(t, err, "consul: create client")
}
