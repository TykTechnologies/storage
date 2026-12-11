package azure

import (
	"crypto/tls"
	"net"
	"net/http"
	"time"

	"golang.org/x/net/http2"

	"github.com/TykTechnologies/storage/kv"
)

// newHTTPClient returns nil when factoryOpts set no TLS cipher suites, which
// keeps the Azure SDK's default HTTP client. Otherwise it returns a client built
// like that default client (azcore/runtime/transport_default_http_client.go)
// that offers the cipher suites. The SDK has no way to change the TLS config of
// its default client.
func newHTTPClient(factoryOpts kv.FactoryOptions) *http.Client {
	if len(factoryOpts.TLSCipherSuites) == 0 {
		return nil
	}

	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion:    tls.VersionTLS12,
			Renegotiation: tls.RenegotiateFreelyAsClient,
		},
	}

	factoryOpts.ApplyTLSCipherSuites(transport.TLSClientConfig)

	if http2Transport, err := http2.ConfigureTransports(transport); err == nil {
		http2Transport.ReadIdleTimeout = 10 * time.Second
		http2Transport.PingTimeout = 5 * time.Second
	}

	return &http.Client{Transport: transport}
}
