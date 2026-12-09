package vault_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/TykTechnologies/storage/kv"
	"github.com/TykTechnologies/storage/kv/internal/tlstest"
	"github.com/TykTechnologies/storage/kv/providers/vault"
)

func TestFactoryTLSCipherSuites(t *testing.T) {
	tests := []struct {
		name       string
		opts       []kv.FactoryOption
		wantMarker bool
	}{
		{name: "no option keeps the client's default list", wantMarker: false},
		{
			name:       "WithTLSCipherSuites is offered",
			opts:       []kv.FactoryOption{kv.WithTLSCipherSuites([]uint16{tlstest.MarkerSuite})},
			wantMarker: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := tlstest.NewServer(t)

			raw, err := json.Marshal(map[string]any{"address": srv.URL, "token": "test-token", "max_retries": 0})
			require.NoError(t, err)

			p, err := vault.NewFactory(tt.opts...)(raw)
			require.NoError(t, err)

			_, err = p.Get(context.Background(), "secret/app")
			require.Error(t, err, "the test server's certificate is not trusted")

			srv.RequireMarker(t, tt.wantMarker)
		})
	}
}
