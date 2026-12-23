# Tyk storage library

## What this repo is

The Go library Tyk components use to reach databases, Redis and secret stores. It is imported as a module and has no program of its own.

This repository is public, and so are its pull requests. Never put customer names, support tickets, internal URLs, credentials or undisclosed vulnerability details in code, tests, commits or these files.

| Folder | What it holds |
|---|---|
| `persistent/` | Databases: `NewPersistentStorage` and its options. Drivers in `persistent/internal/driver/`: `mongo` (official driver), `mgo` (legacy driver), `postgres` (GORM) |
| `persistent/internal/types/` | The `PersistentStorage` interface and `ClientOpts`. Callers receive these types, so they are public API although the folder is internal |
| `persistent/model/`, `persistent/utils/` | Object ids, `DBM` filters, indexes and database information used by callers |
| `temporal/` | Redis: one package per kind of data (`keyvalue`, `list`, `set`, `sortedset`, `queue`, `flusher`), opened through `temporal/connector`. The driver is `temporal/internal/driver/redisv9/` |
| `temporal/model/`, `temporal/temperr/` | Redis interfaces, options and errors |
| `temporal/tempmocks/` | Generated mocks of `temporal/model`, also used by other repositories |
| `kv/` | Secret stores: `kv/providers/` (env, inline, file, Vault, Consul, AWS, GCP, Azure), `kv/registry/` (named stores) and `kv/resolver/` (`kv://` and `$kv{...}` references) |
| `iamauth/` | Cloud IAM credentials for Redis |
| `poolstats/` | Connection-pool statistics, an optional interface the drivers implement |
| `internal/tlstest/` | TLS helpers shared by tests |

## Build

- `go build ./...`. CI builds and tests with the Go version in `.github/workflows/ci-tests.yml`, which is older than the one the consumers use.
- `golangci-lint run ./...`: the config needs golangci-lint v2, and reports only what is new since `origin/main`. Do not use `make lint` ([docs/agents/pitfalls.md](docs/agents/pitfalls.md)).

## Tests

- `go test -race ./kv/... ./iamauth/... ./internal/... ./poolstats/...`: needs no services.
- `go test ./kv/resolver/ -run '^TestName$'`: one test.
- `persistent` and `temporal` need MongoDB, PostgreSQL or Redis. Most database driver tests are behind a build tag, so a plain `go test ./persistent/...` passes without running them.
- Tags, services and how to test through a consumer: [docs/agents/testing.md](docs/agents/testing.md).

## Branches

Fixes land on `main` first. `release-1.5` holds fixes for users of that minor version. Larger work uses a `feat/` branch that merges into `main` when complete. Releases are tags (`vX.Y.Z`).

Tyk engineers: put the Jira key in both the branch name and the pull request title, for example `TT-1234-short-name` and `TT-1234: Short title`; CI checks them.

## Conventions

- Every exported name is used by other repositories. Do not rename or remove one, change what it returns, or add a method to an exported interface without asking ([docs/agents/compatibility.md](docs/agents/compatibility.md)).
- A change to `PersistentStorage` behaviour is made in all three drivers, with a test in each.
- Offer something only some backends can do as a small optional interface found by type assertion, as `poolstats.PoolStatsProvider` and the ones in `kv/provider.go` do.
- Return errors callers can match with `errors.Is` or `errors.As`; wrap with `%w`.
- Never put a secret, token or connection string in an error or a log line ([docs/agents/security.md](docs/agents/security.md)).
- Doc comments on `kv` configuration structs are written for the people who configure Tyk. Keep them complete.
- `temporal/tempmocks/` is generated: run `task temporal:generate-mocks` after changing `temporal/model`.

## Changing this repo with a consumer

A change here has an effect only when a component takes the new version, so it usually travels with a pull request in the Gateway, Dashboard, MDCB, Pump or Tyk Identity Broker.

1. Use the same ticket, and the same branch name, in each repository, so reviewers and tools can find the other half.
2. While in review, pin the consumer to the pushed commit: `go get github.com/TykTechnologies/storage@<commit>`, then `go mod tidy`. That writes a pseudo-version such as `v1.7.1-0.<date>-<commit>`. Pin again after each push here.
3. Merge here first and have the release tagged. Then change the consumer from the pseudo-version to the tag before it merges.
4. Never commit a `replace` to a local path.

List in the pull request which consumers need the change. Consumers on release branches may need it as well, from `release-1.5` or a newer tag.

## Outside this repo

- `TykTechnologies/tyk`, `TykTechnologies/tyk-analytics`, `TykTechnologies/tyk-sink`, `TykTechnologies/tyk-pump`, `TykTechnologies/tyk-identity-broker`, `TykTechnologies/portal` and `TykTechnologies/tyk-sync-internal` import this module.
- `TykTechnologies/gorm` is the GORM fork that `go.mod` replaces `gorm.io/gorm` with. The replace does not reach the consumers; each needs its own.

## Profile

`.agents/profile.yaml` holds the facts Tyk's engineering tooling reads: Jira project and component, branches, linked and paired repositories, where the guides live, review lenses and how to read CI checks. It follows the schema copy in `.agents/`. Rules stay in Markdown: this file and `docs/agents/`.

## Limits

- Commit, push or open a pull request only when the user asks or the task grants write access.
- Do not create a tag or a release.
- Never point the tests at a database or Redis whose data you need: they delete it.

## Read when

| File | Read when |
|---|---|
| [docs/agents/testing.md](docs/agents/testing.md) | Adding or changing a test, starting a test database, or checking a change through the Gateway, Dashboard, MDCB, Pump or another consumer |
| [docs/agents/compatibility.md](docs/agents/compatibility.md) | Changing an exported name, an interface, a driver's behaviour, `go.mod` or the Go version, or preparing a release |
| [docs/agents/security.md](docs/agents/security.md) | Touching secret stores, references, TLS settings, IAM credentials, or errors and logs near them |
| [docs/agents/pitfalls.md](docs/agents/pitfalls.md) | A CI check fails for no clear reason, tests pass suspiciously fast, or changing the CI matrix |
