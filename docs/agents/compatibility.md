---
description: What other repositories rely on in the storage library, and how a release reaches them. Read before changing an exported name, an interface, a driver's behaviour, go.mod or the Go version.
paths: ["persistent/**", "temporal/**", "kv/**", "iamauth/**", "poolstats/**", "go.mod", "go.sum"]
---

# Compatibility

## Public API

- **`persistent/internal/types` is public in practice.** `NewPersistentStorage` returns `types.PersistentStorage` and takes `ClientOpts`, so a change there reaches every caller.
- **A new method on an exported interface breaks whoever implements it**, including test fakes in other repositories. Add an optional interface instead, as `poolstats` does. When the method has to go on the interface, ask first and check the consumers' fakes.
- **New options must keep today's behaviour when unset.** `TLSCipherSuites` is the pattern: empty means Go's default list.
- **Error values are API.** Callers match `temporal/temperr`, `kv.ErrStoreNotFound`, `*kv.KeyNotFoundError` and `poolstats.ErrClosed`. `persistent` returns errors with fixed texts from `persistent/internal/types/errors.go`; keep the texts.
- **JSON names in `kv` configs, provider type names such as `hashicorp_vault`, and the `kv://` and `$kv{...}` syntax are in users' configuration.** They cannot change.
- **`temporal/tempmocks` is imported by other repositories' tests.** Regenerate it with the interfaces.

## Drivers

- The same call gives the same result on `mongo`, `mgo` and `postgres`. Where a backend cannot, say so in the interface's comment.
- `model.ObjectID` is stored by the consumers. Its JSON, BSON and SQL forms cannot change.
- `mgo` still has users: the Dashboard, MDCB, Pump and Tyk Identity Broker let the configuration choose it.

## go.mod

- **The `go` line is the minimum for every importer.** It is lower than the version the consumers use. Do not raise it, or use newer standard library functions, without asking.
- **`replace gorm.io/gorm` stays here.** Go ignores a dependency's `replace`, so a consumer that uses `persistent` needs the same line. When the fork version changes, name the consumers that must follow.
- A dependency bump raises that dependency in every consumer. For a security bump, say which released versions of the consumers need it.

## Releases

- Consumers pin a tag. A merge to `main` reaches nobody until a version is tagged and each consumer's `go.mod` is updated.
- Fixes and dependency bumps are a patch, new features a minor version.
- Merge here, tag, then update the consumers. A consumer that merges with a pseudo-version still works, but its release then depends on a commit with no version.
