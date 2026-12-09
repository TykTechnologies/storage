package kv

import (
	"crypto/tls"
	"slices"
)

// FactoryOption configures a provider factory. The providers that connect to a
// remote service over TLS accept them in their NewFactory.
type FactoryOption func(*FactoryOptions)

// FactoryOptions holds what the FactoryOption values passed to a NewFactory set.
// Providers build it with NewFactoryOptions; callers use the With functions.
type FactoryOptions struct {
	// TLSCipherSuites lists the TLS 1.0-1.2 cipher suites the provider's client
	// offers, as crypto/tls IDs. Empty keeps the client's default list. TLS 1.3
	// suites are not configurable in Go.
	TLSCipherSuites []uint16
}

// WithTLSCipherSuites sets the TLS 1.0-1.2 cipher suites the provider's client
// offers. An empty list keeps the client's default list.
func WithTLSCipherSuites(suites []uint16) FactoryOption {
	return func(o *FactoryOptions) {
		o.TLSCipherSuites = slices.Clone(suites)
	}
}

// NewFactoryOptions applies opts in order. Nil options are skipped.
func NewFactoryOptions(opts ...FactoryOption) FactoryOptions {
	var o FactoryOptions

	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}

	return o
}

// ApplyTLSCipherSuites sets TLSCipherSuites on cfg when they are set and cfg is
// not nil. Otherwise it leaves cfg alone.
func (o FactoryOptions) ApplyTLSCipherSuites(cfg *tls.Config) {
	if cfg == nil || len(o.TLSCipherSuites) == 0 {
		return
	}

	cfg.CipherSuites = slices.Clone(o.TLSCipherSuites)
}
