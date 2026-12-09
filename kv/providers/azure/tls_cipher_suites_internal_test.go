package azure

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/stretchr/testify/require"

	"github.com/TykTechnologies/storage/kv"
	"github.com/TykTechnologies/storage/kv/internal/tlstest"
)

// recordingTransport is a policy.Transporter that records the hosts it is asked
// to reach and fails every request, so no request leaves the process.
type recordingTransport struct {
	mu    sync.Mutex
	hosts []string
}

func (rt *recordingTransport) Do(req *http.Request) (*http.Response, error) {
	rt.mu.Lock()
	rt.hosts = append(rt.hosts, req.URL.Host)
	rt.mu.Unlock()

	return nil, errors.New("recordingTransport: no network in tests")
}

func (rt *recordingTransport) requests() int {
	rt.mu.Lock()
	defer rt.mu.Unlock()

	return len(rt.hosts)
}

// TestCredentialsUseClientOptions checks that every credential type the store
// supports sends its requests through the client options set by NewFactory.
func TestCredentialsUseClientOptions(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("test-token"), 0o600))

	certFile := writeTestCertificate(t)

	credentialTypes := []string{"client_secret", "client_certificate", "workload_identity", "managed_identity"}

	for _, credentialType := range credentialTypes {
		t.Run(credentialType, func(t *testing.T) {
			rt := &recordingTransport{}

			cfg := Config{
				CredentialType:        credentialType,
				TenantID:              "00000000-0000-0000-0000-000000000001",
				ClientID:              "00000000-0000-0000-0000-000000000002",
				ClientSecret:          "test-secret",
				ClientCertificateFile: certFile,
				FederatedTokenFile:    tokenFile,
			}
			cfg.clientOptions.Transport = rt
			cfg.clientOptions.Retry.MaxRetries = -1

			cred, err := cfg.credential()
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(context.Background(), contextTimeout)
			defer cancel()

			_, err = cred.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{"https://vault.azure.net/.default"}})
			require.Error(t, err)

			require.Positive(t, rt.requests(), "the credential did not use the client options' transport")
		})
	}
}

func TestNewClientTLSCipherSuites(t *testing.T) {
	for _, withOption := range []bool{false, true} {
		name := "no option keeps the SDK's default client"
		if withOption {
			name = "WithTLSCipherSuites is offered"
		}

		t.Run(name, func(t *testing.T) {
			srv := tlstest.NewServer(t)

			var opts []kv.FactoryOption
			if withOption {
				opts = append(opts, kv.WithTLSCipherSuites([]uint16{tlstest.MarkerSuite}))
			}

			cfg := Config{VaultURL: srv.URL}
			if client := newHTTPClient(kv.NewFactoryOptions(opts...)); client != nil {
				cfg.clientOptions.Transport = client
			}

			cfg.clientOptions.Retry.MaxRetries = -1

			client, err := cfg.newClient(staticCredential{})
			require.NoError(t, err)

			_, err = client.GetSecret(context.Background(), "app-secret", "", nil)
			require.Error(t, err, "the test server's certificate is not trusted")

			srv.RequireMarker(t, withOption)
		})
	}
}

func TestNewHTTPClient(t *testing.T) {
	require.Nil(t, newHTTPClient(kv.NewFactoryOptions()), "no cipher suites keep the SDK's default client")
	require.NotNil(t, newHTTPClient(kv.NewFactoryOptions(kv.WithTLSCipherSuites([]uint16{tlstest.MarkerSuite}))))
}

// contextTimeout bounds a credential's token request in the tests.
const contextTimeout = 10 * time.Second

// staticCredential is an azcore.TokenCredential that returns a fixed token.
type staticCredential struct{}

func (staticCredential) GetToken(context.Context, policy.TokenRequestOptions) (azcore.AccessToken, error) {
	return azcore.AccessToken{Token: "test-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

// writeTestCertificate writes a self-signed certificate and its key, in PEM, to
// a file and returns its path.
func writeTestCertificate(t *testing.T) string {
	t.Helper()

	// Azure client certificate credentials need an RSA key.
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	data = append(data, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})...)

	path := filepath.Join(t.TempDir(), "cert.pem")
	require.NoError(t, os.WriteFile(path, data, 0o600))

	return path
}
