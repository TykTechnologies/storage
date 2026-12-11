package types

import (
	"crypto/tls"
	"slices"
	"testing"
)

func TestVerifyPeerCertificate(t *testing.T) {
	tlsConfig := &tls.Config{}
	opts := &ClientOpts{}

	opts.verifyPeerCertificate(tlsConfig)

	if tlsConfig.VerifyPeerCertificate == nil {
		t.Error("Expected VerifyPeerCertificate to be set, but it is nil")
	}
}

func TestGetTLSConfigCipherSuites(t *testing.T) {
	suites := []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}

	tests := []struct {
		name   string
		suites []uint16
		want   []uint16
	}{
		{name: "unset keeps the Go defaults", suites: nil, want: nil},
		{name: "set is used", suites: suites, want: suites},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := &ClientOpts{UseSSL: true, TLSCipherSuites: tt.suites}

			got, err := opts.GetTLSConfig()
			if err != nil {
				t.Fatalf("GetTLSConfig() error = %v", err)
			}

			if !slices.Equal(got.CipherSuites, tt.want) || (tt.want == nil) != (got.CipherSuites == nil) {
				t.Fatalf("CipherSuites = %v, want %v", got.CipherSuites, tt.want)
			}
		})
	}
}

func TestApplyTLSCipherSuites(t *testing.T) {
	suites := []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}

	t.Run("nil config is left alone", func(t *testing.T) {
		opts := &ClientOpts{TLSCipherSuites: suites}
		opts.ApplyTLSCipherSuites(nil)
	})

	t.Run("unset does not change the config", func(t *testing.T) {
		existing := []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256}
		cfg := &tls.Config{CipherSuites: existing}

		(&ClientOpts{}).ApplyTLSCipherSuites(cfg)

		if !slices.Equal(cfg.CipherSuites, existing) {
			t.Fatalf("CipherSuites = %v, want %v", cfg.CipherSuites, existing)
		}
	})

	t.Run("set is a copy", func(t *testing.T) {
		own := slices.Clone(suites)
		cfg := &tls.Config{}

		(&ClientOpts{TLSCipherSuites: own}).ApplyTLSCipherSuites(cfg)
		own[0] = tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384

		if !slices.Equal(cfg.CipherSuites, suites) {
			t.Fatalf("CipherSuites = %v, want %v", cfg.CipherSuites, suites)
		}
	})
}
