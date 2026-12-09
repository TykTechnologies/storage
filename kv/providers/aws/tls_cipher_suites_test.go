package aws_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/TykTechnologies/storage/kv"
	"github.com/TykTechnologies/storage/kv/internal/tlstest"
	"github.com/TykTechnologies/storage/kv/providers/aws"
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
			// Keep shared config files and environment credentials out of the test.
			t.Setenv("AWS_CONFIG_FILE", "/dev/null")
			t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
			t.Setenv("AWS_CA_BUNDLE", "")

			srv := tlstest.NewServer(t)

			raw, err := json.Marshal(map[string]any{
				"region":            "eu-west-1",
				"endpoint":          srv.URL,
				"access_key_id":     "test-access-key",
				"secret_access_key": "test-secret-key",
				"timeout":           "5s",
			})
			require.NoError(t, err)

			p, err := aws.NewFactory(tt.opts...)(raw)
			require.NoError(t, err)

			init, ok := kv.AsInitializer(p)
			require.True(t, ok)
			require.NoError(t, init.Init(context.Background()))

			_, err = p.Get(context.Background(), "app/secret")
			require.Error(t, err, "the test server's certificate is not trusted")

			srv.RequireMarker(t, tt.wantMarker)
		})
	}
}
