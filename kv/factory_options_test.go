package kv_test

import (
	"crypto/tls"
	"slices"
	"testing"

	"github.com/TykTechnologies/storage/kv"
)

func TestFactoryOptions(t *testing.T) {
	suites := []uint16{tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256}

	t.Run("no options keep the defaults", func(t *testing.T) {
		cfg := &tls.Config{}
		kv.NewFactoryOptions().ApplyTLSCipherSuites(cfg)

		if cfg.CipherSuites != nil {
			t.Fatalf("CipherSuites = %v, want nil", cfg.CipherSuites)
		}
	})

	t.Run("nil options are skipped", func(t *testing.T) {
		o := kv.NewFactoryOptions(nil, kv.WithTLSCipherSuites(suites), nil)
		if !slices.Equal(o.TLSCipherSuites, suites) {
			t.Fatalf("TLSCipherSuites = %v, want %v", o.TLSCipherSuites, suites)
		}
	})

	t.Run("cipher suites are applied", func(t *testing.T) {
		cfg := &tls.Config{}
		kv.NewFactoryOptions(kv.WithTLSCipherSuites(suites)).ApplyTLSCipherSuites(cfg)

		if !slices.Equal(cfg.CipherSuites, suites) {
			t.Fatalf("CipherSuites = %v, want %v", cfg.CipherSuites, suites)
		}
	})

	t.Run("the caller's slice is copied", func(t *testing.T) {
		own := slices.Clone(suites)
		o := kv.NewFactoryOptions(kv.WithTLSCipherSuites(own))
		own[0] = tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384

		cfg := &tls.Config{}
		o.ApplyTLSCipherSuites(cfg)
		cfg.CipherSuites[0] = tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256

		if !slices.Equal(o.TLSCipherSuites, suites) {
			t.Fatalf("TLSCipherSuites = %v, want %v", o.TLSCipherSuites, suites)
		}
	})

	t.Run("nil config is left alone", func(t *testing.T) {
		kv.NewFactoryOptions(kv.WithTLSCipherSuites(suites)).ApplyTLSCipherSuites(nil)
	})
}
