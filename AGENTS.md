# Backing Image Manager: guide for contributors and coding agents

This file is the single source of truth for humans and coding agents (GitHub
Copilot, Claude, Cursor, etc.) working on `backing-image-manager`. When it
disagrees with a tool-specific file, this file wins.
`.github/copilot-instructions.md` only points here.

Read [Rules for changes](#rules-for-changes), [Build, test and validate](#build-test-and-validate)
and [Commits and pull requests](#commits-and-pull-requests) before changing
anything, and [Code review](#code-review) before reviewing a pull request. The
rest is a map of the codebase.

## Project overview

Backing Image Manager (BIM) is the per-disk data plane for Longhorn
[backing images](https://longhorn.io/docs/latest/advanced-resources/backing-image/backing-image/).
[longhorn-manager](https://github.com/longhorn/longhorn-manager) starts one BIM
pod per Longhorn disk. The pod stores, verifies, syncs, sends, receives, backs up
and deletes the backing image files of that single disk. A backing image is a
`raw` or `qcow2` file, optionally LUKS-encrypted.

The same binary plays two roles, selected by subcommand:

- `daemon`: the long-lived manager pod of a disk. It serves gRPC on port 8000 and
  runs the file sync HTTP server (port 8001) in the same process.
- `data-source`: a short-lived pod that creates the first copy of a new backing
  image (download, upload, export from a volume, restore from a backup, or clone
  from another backing image). When the file is ready, ownership is transferred to
  the `daemon` of the disk and the data source pod exits.

The CLI also has `backing-image <subcommand>` (`list`, `get`, `file-sync`, `send`,
`delete`, `sync`, `prepare-download`) and `version`. These are gRPC clients of the
`daemon` and are used for debugging, so keep their JSON output stable.

The main issue tracker is `longhorn/longhorn`, not this repository. Design
context for a change usually lives in the linked issue. The original design is the
[Backing Image LEP](https://github.com/longhorn/longhorn/blob/master/enhancements/20210701-backing-image.md).

On disk, files are laid out under the disk path (`/data/` in the container):

- `backing-images/<name>-<uuid>/backing`: the ready backing image file.
- `backing-images/<name>-<uuid>/backing.cfg`: its config (checksum, size,
  modification time).
- `tmp/<name>-<uuid>`: the data source file while it is being created.

Path helpers live in `pkg/types/types.go`. Always use them instead of building
paths by hand.

## Repository structure

| Directory | Purpose |
| --- | --- |
| `main.go`, `version.go`, `app/cmd/` | CLI entrypoint and subcommands: `daemon` (`start.go`), `data-source` (`data_source.go`), `backing-image ...` (`backing_image.go`), `version` |
| `pkg/manager/` | `daemon` role: the gRPC `BackingImageManagerService` (`service.go`), server wiring and signal handling (`server.go`), backup list (`backup_list.go`). Keeps an in-memory map of file info, a TCP port allocator and the watch broadcaster |
| `pkg/sync/` | File sync HTTP server: router, handlers (`service.go`) and the per-file state machine `SyncingFile` (`sync_file.go`). Does the real work: fetch, download, upload, restore, clone, send/receive to a peer, checksum, qcow2/raw conversion, encryption. `handler.go` is the pluggable URL downloader |
| `pkg/datasource/` | `data-source` role: HTTP server, router and the service that prepares the first copy and hands it over |
| `pkg/client/` | Clients: gRPC `ManagerClient`, HTTP `SyncClient` and `DataSourceClient` |
| `pkg/backingimage/`, `pkg/backup/` | Open a backing image as a readable disk and create, restore and inspect backing image backups through `backupstore` |
| `pkg/crypto/` | LUKS helpers (format, open, close, status), executed in the host namespaces |
| `pkg/types/` | Constants, ports, timeouts, `State`, data source types and parameter keys, path helpers |
| `pkg/meta/` | Version output and the API version numbers |
| `pkg/util/` | Checksum, file copy, config file I/O, qemu-img conversion, gunzip, gRPC and HTTP helpers, `broadcaster/` |
| `api/` | Plain Go models (`BackingImage`, `FileInfo`, `DataSourceInfo`, ...) and conversion from gRPC responses |
| `scripts/` | `build`, `validate`, `test`, `ci`, `package`, `version`, used by the Dockerfile and the Makefile |
| `Dockerfile` | Build/validate/test image with pinned toolchain and golangci-lint |
| `package/Dockerfile` | Release image |
| `.github/` | CI workflows, PR template, Mergify config |
| `vendor/` | Vendored dependencies (checked in) |

The gRPC definitions (`bimrpc`) are **not** in this repository. They come from
`github.com/longhorn/types` and are vendored. A protocol change is made in
`longhorn/types` first, then the dependency is bumped here.

## Architecture notes

### Process model

- `pkg/manager.NewServer` starts the sync HTTP server in a goroutine, waits until
  it answers, then serves gRPC. `Manager` does not move data itself. It asks the
  sync server (through `client.SyncClient`) to do it and mirrors the result.
- `Manager.monitoring` polls the sync server every `types.MonitorInterval` and
  refreshes `biFileInfoMap`. `Watch` streams change notifications to
  longhorn-manager through `util/broadcaster`.
- Shutdown is driven by `context` cancellation and SIGINT/SIGTERM. Every goroutine
  you add must exit when the context is cancelled.
- External dependencies are injectable so tests can replace them: the URL
  downloader (`sync.Handler`) and the pod IP lookup (`util.PodIPResolver`).
  Keep it that way instead of reaching for globals.

### File state machine

Each file is a `SyncingFile` (`pkg/sync/sync_file.go`). Its states are `types.State`
values: `pending`, `starting`, `in-progress`, `ready`, `ready-for-transfer`,
`failed`, `failed-and-cleanup`, `unknown`. The ASCII diagram at the top of
`sync_file.go` is the reference for allowed transitions. Update it together with
any change to transitions.

- All fields of `SyncingFile` are guarded by `sf.lock`. Methods ending in `NoLock`
  require the caller to already hold it. Keep that naming convention.
- `Manager.lock` guards `biFileInfoMap` and `broadcastRequired`.
- `finishProcessing` and `handleFailureNoLock` are the single exits for a
  finished or failed operation. They compute the checksum, validate the result,
  write `backing.cfg` and clean up temporary files. Do not add a second path that
  sets a final state.
- Operations must be idempotent. A repeated `Sync`/`Fetch` of an existing file
  reuses it when the checksum matches (`checkAndReuseFile`) instead of failing or
  re-downloading.

### Data transport

- Download, upload, restore, clone and receive write to `<file>.tmp`, and
  `finishProcessing` renames it to the final file after validation. Failure paths
  must remove the temporary file.
- Peer-to-peer sync: the receiver opens a temporary sparse file server on a port
  taken from the `--port-range` bitmap (`allocatePorts`/`releasePorts`). The sender
  streams to it. Ports must be released on every path, including errors.
- Files are accessed with direct I/O, so file sizes must be a multiple of 512
  bytes (see `types.DefaultSectorSize`).
- qcow2/raw conversion and virtual size detection go through `qemu-img`
  (`pkg/util`, `go-common-libs/backingimage`).

### Encryption and clone

Encrypted backing images use LUKS. `pkg/crypto` and `SyncingFile.setupCryptoDevice`
run `cryptsetup` and `losetup` in the host mount/IPC/net namespaces through the
`go-common-libs/ns` executor. The loop device and the `/dev/mapper/backing-<uuid>`
mapping must be closed on every exit path, otherwise the disk cannot be cleaned up.
Passphrases and key parameters arrive in the `credential` map. See
[Security](#security).

### Compatibility surface

These are consumed by longhorn-manager or by other BIM pods, possibly of a
different version during an upgrade. Treat them as public API:

- gRPC messages from `longhorn/types` and `meta.BackingImageManagerAPIVersion` /
  `BackingImageManagerAPIMinVersion`. Bump them only for a real protocol change.
- The JSON tags in `api/types.go` and the `types.State` string values.
- Data source type names and parameter keys in `pkg/types/types.go`
  (`DataSourceType*`, `DataSourceTypeParameter*`).
- The sync server routes and their `action=` query parameters in
  `pkg/sync/router.go`, and the data source routes in `pkg/datasource/router.go`.
- The on-disk layout and the `backing.cfg` format.

## Rules for changes

- Keep changes small and focused on the linked issue. Do not mix unrelated
  refactors with a fix.
- **Do not change behavior unintentionally.** For refactors and fixes, preserve
  existing logic, return values, error semantics, state transitions, JSON output
  and on-disk format unless the issue says otherwise. When in doubt, add a test that
  pins the old behavior.
- Errors must not be dropped. Wrap them with actionable context using
  `github.com/pkg/errors` (`errors.Wrap`, `errors.Wrapf`), which is what the
  existing code uses. Plain `fmt.Errorf` is used for new leaf errors without a cause.
- Logging uses `logrus`. Prefer the component logger with fields (`m.log`,
  `sf.log`, `WithError`, `WithField`). Do not log in tight loops, and never log
  credentials.
- Be careful with concurrency: avoid goroutine leaks, propagate `context`, respect
  the `NoLock` convention, and do not call a gRPC or HTTP client while holding
  `sf.lock` or `Manager.lock` unless the existing code already does so.
- Be careful with long-lived processes. The `daemon` runs for the life of the disk
  pod, so avoid anything that grows with uptime (unbounded maps, un-stopped tickers
  or goroutines, leaked file descriptors, leaked loop devices).
- Always clean up on failure: temporary files, partially written files, loop
  devices, LUKS mappings, allocated ports and open readers.
- Distinguish errors that should fail the operation and move the file to `failed`
  from transient ones that should be retried.
- Do not edit files under `vendor/` by hand. Change `go.mod`, then run
  `go mod tidy && go mod vendor`. Dependency bumps are normally made by Renovate or
  the `Update Go Module` workflow and are not part of feature/fix PRs.
- Do not add new dependencies without a clear need.
- Use `any` instead of `interface{}` in new code.

## Code style

- Format with `gofmt`/`go fmt`; `go vet` and `golangci-lint` must pass.
  `golangci-lint` runs with its default configuration (there is no
  `.golangci.yml`) at the version pinned in the `Dockerfile`.
- Import groups, separated by a blank line, in this order. This is the existing
  convention. It is not enforced by a script, so follow the surrounding files:
  1. standard library
  2. third-party (`github.com/pkg/errors`, `github.com/sirupsen/logrus`,
     `google.golang.org/...`, ...)
  3. other Longhorn modules (`github.com/longhorn/...` except this repo), aliased
     when conventional (`rpc`, `lhns`, `lhtypes`, `butil`, ...)
  4. this repo (`github.com/longhorn/backing-image-manager/...`)

  Imports of a package that clashes with a stdlib name are aliased after the group
  (for example `filesync "github.com/longhorn/backing-image-manager/pkg/sync"`).
  Test files with `check.v1` put `. "gopkg.in/check.v1"` last.
- Comment only what needs clarification: non-obvious reasons, invariants, and
  workarounds. Do not narrate the code.
- Spell-check is enforced on pull requests by `codespell` (it skips `vendor/`,
  `scripts/`, YAML files, `go.mod` and `go.sum`).

## Build, test and validate

Official builds run in Docker (the Go toolchain and golangci-lint are pinned in the
`Dockerfile`):

```bash
make            # default target (ci): build + validate + test, as in GitHub Actions
make build      # build static binaries into ./bin/backing-image-manager-<arch>
make validate   # go vet, golangci-lint, go fmt
make test       # run all unit tests in the build container, writes coverage.out
make package    # build the release image from package/Dockerfile
```

The Makefile fetches the source branch from `longhorn/dep-versions` while it is
parsed, so `make` needs network access. Without it, run the commands below
directly, or the scripts in `scripts/` inside the build image.

For quick iteration on a developer machine with the Go version from `go.mod`
installed (vendoring is used automatically because `vendor/` exists):

```bash
go build ./...
go vet ./app/... ./pkg/util/...
go test ./app/cmd -run 'TestParseSliceToMapKeepsValueVerbatim' -count=1
go test ./pkg/util/... -count=1
```

Always run the smallest relevant test selection first, then the whole package.
`scripts/test` runs every package with a 30 minute timeout and adds `-race` on
amd64.

Many tests in `pkg/sync`, `pkg/manager` and `pkg/datasource` start real local HTTP
and gRPC servers, create files under `$HOME/test-dir/`, and call `qemu-img` and
`dd`. They need those tools and a writable home directory. The build image has
them, so use `make test` when a local run fails for those reasons.

Before sending a PR run at least: `go build ./...`, `go vet` on touched packages,
`gofmt -l` on touched files, and the tests of touched packages. CI runs
`make ci`.

## Testing

- Unit tests live next to the code (`*_test.go`). Two styles are in use: the standard
  `testing` package with table-driven tests (`app/cmd`, `pkg/util`) and
  `gopkg.in/check.v1` suites (`pkg/sync`, `pkg/manager`, `pkg/datasource`). Follow
  the style of the surrounding test file.
- Do not reach the real network or real Kubernetes. Replace the URL downloader with
  a fake `sync.Handler` and the pod IP lookup with a stub `util.PodIPResolver`.
- Use temporary directories, clean them up, and do not depend on the order of tests.
  Use free local ports and do not hard-code the production ports.
- Prefer table-driven tests. Cover the success path, error paths and the edge case
  that motivated the change.
- A bug fix should come with a test that fails without the fix. If the fix is not
  unit-testable (for example it needs LUKS or a real disk), state how it was
  verified in the PR.
- End-to-end behavior is tested in `longhorn/longhorn-tests`, not in this repo.

## Commits and pull requests

- Base branch is `master`. Release branches are `v*`. Do not open backport PRs
  unless asked. The `Link-Backport-PR-Issue` workflow links a PR to its backport
  issues, and the maintainers drive the backport.
- Commit messages and PR titles follow Conventional Commits and are checked by CI.
  Allowed types: `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`,
  `chore`, `vendor`, `build`, `ci`, `revert`, `BREAKING`. Scopes seen in the
  history include `cmd`, `deps`, `dockerfile`, `build` and `vendor`. Example:
  `fix(cmd): keep commas in slice flag values`
- Reference the issue in the commit body as `longhorn/longhorn-1234`. Do not
  write `longhorn/longhorn#1234`, `#1234`, or an issue or PR URL in a commit
  message: GitHub adds an entry to the timeline of the issue or PR for each
  push or rebase of the commit. The PR description keeps the `#` form.
- Sign off commits (`git commit -s`), following the existing history.
- Commits generated by a coding agent must end with a `Co-authored-by:` trailer
  naming the agent and model, with the vendor's noreply email. Example:

  ```text
  Co-authored-by: Claude Opus 5.5 <noreply@anthropic.com>
  ```

  Keep the human author's `Signed-off-by:` line.
- Use the PR template. In "Which issue(s) this PR fixes", write
  `Issue #<number>` or `Issue longhorn/longhorn#<number>`. **Do not** use
  `Fixes`/`Closes` keywords, because they would auto-close the issue before QA.
- A PR is merged by Mergify after the `Build binaries` check passes and the required
  maintainer approvals (see `.github/mergify.yml`).
- Keep the PR description honest about scope, risk and how it was tested.

## Code review

Act as an expert reviewer for distributed systems, storage, and cloud-native Go
data-plane services.

### Workflow

Follow this order strictly. Do not start line-by-line diff review before steps 1-4
are done.

1. Read the PR title and description.
2. Extract linked issue references (`Issue #1234`, `Issue longhorn/longhorn#1234`,
   an issue URL, `fixes/closes/resolves/refs`).
3. Read the linked issue(s) and confirm the problem statement, expected behavior
   and constraints.
4. Read the files modified in the diff and their direct callers/callees to learn
   the existing patterns.
5. Validate the implementation against the issue intent.
6. Perform the detailed code review and testing assessment.

### Source of truth and missing context

- The linked issue is the source of truth for intent.
- No issue linked: report `Missing issue reference`.
- Issue unavailable: report `Issue context unavailable`, perform a partial review
  limited to code correctness, and do not assess issue alignment.
- When context is missing, do not invent assumptions. Ask for it and limit the
  findings accordingly.

### What to check

Prioritize correctness, safety, stability and maintainability over style. Check
consistency with the existing `Manager` / `SyncingFile` patterns and flag scope
expansion or refactors unrelated to the issue. Most important first:

- **Correctness and safety:** data loss or corruption, a ready file that fails its
  checksum, races, deadlocks, goroutine leaks, missing context propagation, invalid
  state transitions.
- **Unintended behavior change:** compare old and new code for return values,
  error semantics, state values, JSON/gRPC/HTTP output and on-disk format,
  especially in refactors. Say explicitly whether behavior is preserved and whether
  anything in [Compatibility surface](#compatibility-surface) changes.
- **Retry and idempotency:** repeated `Sync`, `Fetch` or `Send` of the same file
  must be safe, and a crash or restart in the middle must leave a recoverable state.
- **Error handling:** no dropped errors, actionable context, cleanup on failure
  paths.
- **Resource use:** leaked temporary files, ports, loop devices, LUKS mappings,
  file descriptors, readers, tickers or goroutines; anything that grows with
  uptime; reading a whole large image into memory.
- **Scope:** flag refactors unrelated to the issue.
- **Tests:** the fix has a test that would fail without it; edge cases and error
  paths are covered.

Domain details to watch for:

- Concurrency and lifecycle: lock ordering between `Manager.lock` and `sf.lock`,
  `NoLock` methods called without the lock, channel misuse (blocking, closing), a
  context that outlives the request.
- Data consistency: rename of `*.tmp` only after the checksum and size are
  verified, `backing.cfg` kept in sync with the file, 512-byte alignment for direct
  I/O, sparse files and qcow2 virtual size handled correctly.
- Transport: port allocation released on every path, timeouts on every network
  call, receiver and sender failures reported to both sides.
- Security: credentials and passphrases are not logged and not put on command
  lines or in error messages, and request-supplied names are validated before they
  become paths.

### Output format

Return the review in this order:

1. **Context Check**
2. **Issue Alignment**, one of:
   - `Fully aligned`: the implementation matches the linked issue intent and constraints.
   - `Partially aligned`: it addresses part of the intent but leaves meaningful gaps.
   - `Not aligned`: it does not solve the issue or conflicts with its intent.
   - `Unable to verify`: issue context is missing or unavailable.
3. **Key Findings**, ordered by severity:
   - Critical: correctness bugs, data loss risk, deadlock or race conditions.
   - Major: regression risk, missing error handling, unsafe state transitions,
     leaked resources, compatibility breaks.
   - Minor: maintainability issues, inconsistent patterns, suboptimal logic.
   - Informational: style and naming, reported last and briefly.
4. **Architectural and Logic Assessment**
5. **Testing Status**

Example (illustrative, not a real PR):

```text
1. Context Check
The PR description references Issue longhorn/longhorn#4567 (backing image sync
fails and leaves a stale temporary file). The PR changes pkg/sync/sync_file.go
and pkg/sync/server_test.go.

2. Issue Alignment
Partially aligned: the failure path now removes the temporary file, but the
receiver-side port is still not released when the sender never connects.

3. Key Findings
- Critical: sync_file.go Receive - the port taken by allocatePorts is not released
  when the receive times out, so repeated failures exhaust --port-range.
- Major: sync_file.go handleFailureNoLock - the new cleanup runs the file removal
  while holding sf.lock and calls the sync client, which can block other requests.
- Minor: server_test.go - the new test uses a fixed port.

4. Architectural and Logic Assessment
- Follows the existing finishProcessing / handleFailureNoLock exit pattern.
- State transitions in the diagram at the top of sync_file.go are unchanged.

5. Testing Status
- A unit test covers the temporary file cleanup.
- Missing: a test for the receive timeout, as described in the issue.
```

### Behavioral constraints

- Begin findings with the most severe issue found, not with style or lint feedback.
- Justify each correctness or safety assessment with a specific reason tied to the
  code or the linked issue.
- Claim issue resolution only after citing the issue requirement and the code that
  satisfies it.
- Do not report issues that `gofmt`, `go vet` or `golangci-lint` already catch.

## Security

- Never commit secrets, tokens, kubeconfigs, or backup target credentials.
- Do not log secret values: backup target credentials (the `credential` map and
  `--credential` flag), encryption passphrases and key parameters, and download
  URLs that carry tokens. Log names, not contents.
- Run host commands (`cryptsetup`, `losetup`, `qemu-img`) with an argument list,
  never through a shell string. Validate request-supplied backing image names and
  UUIDs before using them in paths or commands (see `util.ValidBackingImageName`),
  and keep all file operations inside the disk path.
- Report vulnerabilities through the Longhorn security policy
  (<https://github.com/longhorn/longhorn/security>), not in public issues or PRs.
