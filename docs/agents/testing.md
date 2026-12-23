---
description: How to run and write tests in the storage library, and how to check a change through a Tyk component. Read before adding a test, starting a test database, or deciding whether a change is tested.
paths: ["**/*_test.go", "Taskfile.yml", "temporal/Taskfile.yml", "bin/Taskfile-db.yml", "internal/tlstest/**", "temporal/internal/testutil/**"]
---

# Testing

## Without services

`go test -race ./kv/... ./iamauth/... ./internal/... ./poolstats/...`. The providers are tested against fakes. Two tests skip unless told otherwise: the AWS emulator test (`TEST_AWS_ENDPOINT`) and the live GCP token test (`RUN_GCP_ADC_TEST`).

## Databases

The tasks in `bin/Taskfile-db.yml` start one container each on the default port. They first delete any container with the same name (`mongo`, `postgres`, `redis-single` and the other Redis ones), so check that you do not need one.

| What | Start | Run |
|---|---|---|
| MongoDB, both drivers | `task -t bin/Taskfile-db.yml start-mongo MONGO_VERSION=4.4` | `DB=mongo DB_VERSION=4.4 task test-persistent` |
| MongoDB 6 or 7, official driver only | `task -t bin/Taskfile-db.yml start-mongo MONGO_VERSION=7` | `DB=mongo DB_VERSION=7 task test-persistent` |
| PostgreSQL | `task -t bin/Taskfile-db.yml start-postgres POSTGRES_VERSION=15` | `DB=postgres DB_VERSION=15 task test-persistent` |
| Redis | `task -t bin/Taskfile-db.yml start-redis-single REDIS_VERSION=7.0.0` | `DB_SETUP=single task test-temporal` |
| Redis cluster, or TLS | `start-redis-cluster` or `start-redis-TLS` from the same file | `DB_SETUP=cluster task test-temporal`, or `DB_SETUP=TLS` |

- **Build tags choose the driver tests.** The task builds the tag from `DB` and `DB_VERSION`, such as `mongo4.4`. A version that no `//go:build` line names runs no driver tests and still passes.
- **Compile the tagged tests without a database:** `go vet -tags 'mongo4.4 postgres15' ./persistent/...`. A plain `go vet` or `go test` does not see them.
- `mgo` tests exist only for MongoDB 4.4 and older.
- Redis tests share one server, so run them one package at a time (`-p 1`), as the task does.

## Writing a test

- A change to `PersistentStorage` needs the same case in `mongo`, `mgo` and `postgres`.
- A new package outside `persistent`, `temporal`, `kv`, `iamauth` and `internal` runs in no CI job until `.github/workflows/ci-tests.yml` gets a row for it.

## Test through a consumer

This library's tests do not show that a component works with the change. kyt, Tyk's local environment tool, does not clone this repository: the consumer's build downloads it. Pin the consumer to your pushed commit ([AGENTS.md](../../AGENTS.md#changing-this-repo-with-a-consumer)), then start the environment with `./kyt.sh run-env <environment> --build`.

| Changed | Consumer to pin | kyt environment |
|---|---|---|
| `temporal/`, `iamauth/` | Gateway: every kind of Redis data except IAM, which needs a cloud Redis | `oss` |
| `temporal/` in the Dashboard | Dashboard | `dashboard` |
| `persistent/`, MongoDB drivers | Dashboard and Pump | `api-integration --name <name> --backend mongo --components dashboard,gateway,analytics-pump` |
| `persistent/` in MDCB | MDCB; it opens this library's MongoDB drivers only | none: `data-plane` runs on PostgreSQL. Use MDCB's Go tests on MongoDB |
| `kv/` | Gateway, Dashboard, MDCB and Pump each resolve references with their own stores | `data-plane` runs all of them |
| `kv/` in Portal | Portal | `./kyt.sh run-app portal --build` |

- The `postgres` driver is covered by this repository's tests only: the consumers' PostgreSQL code uses GORM directly. Search the consumers for `NewPersistentStorage` before relying on that.
- Pin only the components the change reaches, and report the others as not tested.
- Each consumer's own Go tests are the cheaper first check: they compile against the pinned commit, which is how a broken interface shows.
