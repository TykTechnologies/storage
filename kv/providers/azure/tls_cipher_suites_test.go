package azure_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/TykTechnologies/storage/kv"
	"github.com/TykTechnologies/storage/kv/internal/tlstest"
	"github.com/TykTechnologies/storage/kv/providers/azure"
)

func TestFactoryTLSCipherSuites(t *testing.T) {
	tests := []struct {
		name       string
		opts       []kv.FactoryOption
		wantMarker bool
	}{
		{
			name:       "WithTLSCipherSuites is offered",
			opts:       []kv.FactoryOption{kv.WithTLSCipherSuites([]uint16{tlstest.MarkerSuite})},
			wantMarker: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := tlstest.NewServer(t)

			raw, err := json.Marshal(map[string]any{
				"vault_url":       srv.URL,
				"credential_type": "client_secret",
				"tenant_id":       "00000000-0000-0000-0000-000000000001",
				"client_id":       "00000000-0000-0000-0000-000000000002",
				"client_secret":   "test-secret",
				"timeout":         "5s",
			})
			require.NoError(t, err)

			p, err := azure.NewFactory(tt.opts...)(raw)
			require.NoError(t, err)

			// The Key Vault client sends its first request without a token, to get
			// the authentication challenge, so it reaches the test server first.
			_, err = p.Get(context.Background(), "app-secret")
			require.Error(t, err, "the test server's certificate is not trusted")

			srv.RequireMarker(t, tt.wantMarker)
		})
	}
}
