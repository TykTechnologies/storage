---
description: CI and local setup traps in the storage library. Read when a check fails for no clear reason, when tests pass without running, or before changing the CI matrix.
paths: [".github/workflows/**", ".golangci.yml", "Makefile", "Taskfile.yml", "bin/**"]
---

# Pitfalls

## CI

- **Database versions in the matrix lose trailing zeros.** YAML reads `16.10` as the number 16.1 and `7.0` as 7. The PostgreSQL 16 job therefore runs version 16.1 with the tag `postgres16.1`. Quote a new version, and add its tag to the `//go:build` lines, or its driver tests will not run.
- **Lint never fails the build.** golangci-lint runs with exit code 0 and its findings go to SonarCloud. Read them there or run it locally.
- **`SonarCloud Code Analysis` is red on merge commits on `main`** because it counts the branch's whole new-code period. On a pull request it judges only the change.
- **`sonar-cloud-analysis` is skipped when any test job fails.** Fix the test job first.
- **No check is required to merge.** GitHub allows a merge with red tests, so read the list yourself.
- **`validate` does not run on a draft.** Expect it when the pull request is marked ready.
- **Visor's lenses fail when they post findings.** A red lens is review feedback, not a broken build.

## Local setup

- **`make lint` does not work.** It reads a `.faillint` file that is not in the repository, and installs golangci-lint v1 while the config is for v2. It also rewrites files and `go.mod` first.
- **A green `go test ./persistent/...` proves little:** without a build tag the driver tests are left out ([testing.md](testing.md)).
- **`TestNewPersistentStorage` skips unless `DB` is set**, so pass `DB` and `DB_VERSION` as environment variables, not as task arguments.
