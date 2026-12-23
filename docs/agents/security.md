---
description: Secrets, TLS and cloud credentials in the storage library. Read before touching kv providers, references, TLS options, IAM credentials, or errors and logs near them.
paths: ["kv/**", "iamauth/**", "persistent/internal/types/client_options.go", "persistent/internal/helper/certificates.go", "temporal/internal/tlsconfig/**"]
---

# Security

## Secret stores

- **Errors and logs name the store and the key, never the value.** The same goes for tokens and passwords in a provider's configuration, and for database connection strings, which hold a password.
- **References can be written by people trusted less than the operator**, for example in API definitions. A provider must not let a reference reach beyond what its store allows.
- **The file store is confined to `base_path`.** It refuses a relative `base_path`, absolute keys, `..`, and links that lead outside, and it checks again after following links. An empty `base_path` refuses every read. Keep all of these.
- **A factory fails for configuration that is present but invalid, and not for configuration that is absent** (`ProviderFactory` in `kv/provider.go`).
- **A store's configuration may refer to local stores only** (env, inline, file), and values inside an inline store are never resolved (`NewFromConfig` in `kv/registry/from_config.go`).
- The strict resolver turns a reference it cannot resolve into an error. Never fall back to the reference text or an empty value.

## TLS

- Verification is on unless the caller's configuration turns it off. Do not add a new way to turn it off.
- `SSLAllowInvalidHostnames` skips only the host name: the certificate chain is still checked in `VerifyPeerCertificate`. Keep that check.
- `TLSCipherSuites` and the Redis `CipherSuites` apply to every TLS connection a driver opens, including TLS turned on by a connection string. Each driver has a test for it; a new driver or provider needs one.
- Redis defaults to TLS 1.2 as the minimum.

## IAM credentials

- The Redis driver asks the credentials provider for a user and token on each new connection. Do not cache a token outside the provider.
- The first token is requested at start, so a wrong setup fails there and not on the first Redis call.

## Test files

`bin/redis_TLS/` holds a certificate and key for the Redis TLS tests only. Never reuse them.
