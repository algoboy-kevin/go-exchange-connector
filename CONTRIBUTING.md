# Contributing to go-exchange-connector

The venue-adapter library shared by the trading stack: `go-collector` (L2 recording), `go-mm-driver`
(perp market making) and `go-market-signal` all pin a tag of this module and code against its
exported surface. Read `README.md` for the package layout, `AGENTS.md` if you are an agent.

**Product truth lives in this repository's `david` workspace** (`.david/`, items under `docs/`).
There is no external product charter: this module is shared infrastructure, so its requirements,
features and acceptance living here are the whole record. Delivery coordination lives on the kanban
board `gec` (`hermes kanban --board gec list`).

## Branches

| Branch | Holds | Who changes it |
|---|---|---|
| `main` | released state; every commit is a tagged release or a patch on one | only by a release merge from `development` |
| `development` | the next release | docs-only changes directly; code only by pull request |
| `wave/<N>-<slug>` | one delivery wave, cut from `development` | merged into `development` once the whole wave is green |
| `gec/<CARD>-<slug>` | one task (one card on the `gec` board) | that task's branch, deleted after merge |
| `gec/pm-<slug>` | PM work the owner instructed directly and no card owns (repo bootstrap, documents) | that PR only |

There is no long-lived feature branch and no direct push to `main`. The older `feat/*` branches
predate this model; do not extend them.

## What counts as docs-only

A change is **docs-only** when every changed path matches this allowlist:

- `docs/**` (markdown; a `david` item file is product data, and a change to it is docs-only)
- `README.md`, `CONTRIBUTING.md`, `CHANGELOG.md` in the repository root
- `LICENSE`

`AGENTS.md` is deliberately **not** on this list: it is owner-frozen (recorded as `REV1`), read-only
for agents, and never a write root. A change to it needs an explicit owner instruction, and the
`david:begin`/`david:end` block inside it is never hand-edited.

Everything else is **code**, even when it is text: `.github/**`, `Makefile`, `go.mod`/`go.sum`,
`.env.sample`, `cmd/**`, `internal/**`, `pkg/**`, and the loose `.go` files in the root. When in
doubt it is code.

## The rule

- **Docs-only changes** are committed directly to `development`.
- **Code changes** need a pull request into `development`: one PR per task, from a branch
  `gec/<CARD>-<slug>`, where `CARD` is the card key on the `gec` board.
- A card PR opens against its **wave branch** (`wave/<N>-<slug>`), not `development`; the wave lands
  as one PR whose body is the release-level gate output. `development` only ever receives a wave that
  is already green.
- Nobody pushes code directly to `development` or `main`, and nobody uses `--no-verify` to get past a
  hook or a gate.
- A task is small enough to review in one sitting. Starting point, not a law: keep a PR near 400
  changed lines excluding tests and golden files, and split the card when it grows past that.

## A task, start to finish

1. The card names the goal, the files the task may change (its write roots), the gates to run and the
   acceptance conditions. Read it with `hermes kanban --board gec show <id>`; the card body is the
   brief and wins over your instinct about what else needs fixing.
2. Work on the task branch, from the wave branch. Record the baseline output of each gate before
   editing.
3. Run the gates below and keep their real output — quote it, do not summarise it.
4. Open the pull request. Title `type(scope): summary (CARD)`. Body: the card key, the gates run with
   their results, and what the change does **not** prove.
5. After review and a green run the PR is **squash-merged into the wave branch**, so the wave carries
   one commit per task and `development` receives one merge commit per wave.
6. The card closes with the merge commit and its `STATE` comment.

Types: `feat`, `fix`, `refactor`, `test`, `docs`, `chore`, `build`, `ci`.

## Gates

Run from the repository root; all must pass before a PR.

```
make check        # fmt-check -> vet -> default test lane -> build into a scratch dir
david validate    # 0 problems
david check       # 0 errors
```

Individually: `make fmt-check`, `make vet`, `make test`, `make lane-report`, `make test-race`,
`make acceptance`, `make soak`, `make build`. The build writes to `$HOME/.hermes/cache/scratch/go-exchange-connector-build`, never into the
repository.

Measured 2026-12-04 on `development` at `475630b` (GEC-SOAK1) on this 8-core host with
`GOMAXPROCS=2`, `-p 2`, warm build cache. The host was carrying other work during the three
default-lane runs (load average 8–12), so those are upper bounds, not a quiet-machine number:

| lane | wall | note |
|---|---|---|
| `make test` (default) — three consecutive runs | 18.59 s, 15.98 s, 17.55 s | exit 0 each; 41 packages, 18 carry tests; slowest `pkg/binance` 5.22–5.41 s |
| `make check` (fmt-check, vet, test, build) | 16–18 s | exit 0; warm non-race build cache |
| `make test-race` | 43.9 s | 18 packages `ok`, 0 failures, no `DATA RACE` report |
| `make acceptance` | 16.4 s | 2 packages, `-p 1`: `pkg/websocket` 6.1 s, `pkg/hyperliquid` 5.7 s |

One earlier run, the first after the worktree was created, measured 35.3 s and is not part of the
three. One other run, under load, went red in `pkg/binance` on a test-side 5 s deadline (package
10.8 s) and one in `pkg/polymarket`; both passed on re-run, and neither is covered by the 30 s cap,
which is per binary.

The 30 s cap is per test binary, not per lane. The slowest package is `pkg/binance` at 5.41 s, 5.5×
under the cap; a package that cannot finish in 30 s is not a unit test — shrink it or move it to the
soak/acceptance lane, never raise this. `make lane-report` runs the same lane with `-json`, prints
every package's elapsed slowest first with a PASS/OVER marker, and exits non-zero if any package
exceeds the cap, so a rising package is visible instead of inferred.

The audit behind those numbers: 0 subprocess uses in the test files (no test compiles or runs a Go
binary), and the wall-clock proofs live in the **acceptance lane** now —
`pkg/websocket/reconnect_latency_acceptance_test.go` and `pkg/hyperliquid/subscribe_pacing_acceptance_test.go`,
both `//go:build acceptance`. A change to them moves the measurement, never replaces it with a fake
clock that measures nothing.

**The default lane tests logic only.** No `go build`/`go run` inside a test, no sleep-based ordering,
no wall-clock assertion, no real venue hostname. Loopback fakes (`httptest.NewServer`, `net.Listen`
on `127.0.0.1`) are fine and are how the WebSocket, Hyperliquid, Binance and Polymarket suites drive
their reconnect paths. `make test-race` is the slow lane: run it before a release or when the change
touches concurrency in `pkg/websocket`, `internal/framestat` or a stream manager.

**The acceptance lane is the wall-clock lane, and it is local.** `make acceptance` runs the
`//go:build acceptance` tests in `pkg/websocket` and `pkg/hyperliquid` one package at a time
(`-p 1`, 300 s per binary): the reconnect latency after a stable drop and the subscription pacing.
They are not in `make check` and not a CI gate — they measure the scheduler of the host that runs
them, and a runner is the noisiest host there is. Run `make acceptance` on the laptop when a change
touches the reconnect loop, `MinStableConnectionMs`, `SubscribePaceMs` or the replay path, and quote
its measured line in the PR. **A measurement is moved, never replaced:** if one of these proofs has
to leave the default lane it moves intact, and it is never swapped for a fake clock that measures
nothing.

**Live checks are their own lane.** The `cmd/test_*` programs talk to real venues; each sends nothing
unless `-live` is given, and mainnet also requires `-confirm-mainnet`. They are never part of `make
check` and never run in CI. The chaos soaks (`pkg/websocket|hyperliquid|binance|polymarket/soak_test.go`)
are gated by `CONNECTOR_SOAK=1` and skip themselves otherwise; `make soak` runs them for a bounded
`SOAK_SECONDS` (60 s by default), one package at a time.

CI (`.github/workflows/gates.yml`) runs on every pull request into `development`, `main` or
`wave/**`: `gofmt, vet, build`, then `full test suite (linux)` (`make test`), then `race suite
(linux)` (`make test-race`), and on a PR into `development` the `david acceptance gate` job. The
first two job names are the branch-protection contexts. **`race suite (linux)` is back in CI but is
not a required context**: it went away on 2026-12-04 because two files asserted wall-clock latencies
that the detector made flaky, and it returns because those two measurements now live in the
acceptance lane, tagged `acceptance` and not compiled by the race job. A race report is a finding a
human must read, so the job is informational: the merge does not wait on it, and a red one is
investigated, never silenced. `make acceptance` stays local; it is not a CI job at all. Never loosen
an assertion, skip a test or edit a gate to make it pass: a failing gate is a finding, and the report
quotes the real output.

## Live checks and secrets

- `.env` is never committed. `.env.sample` carries the key **names** and nothing else.
- Keys are read by name; no program in this repository prints a value. A test or probe that would
  print one is a defect.
- Mainnet submission costs real money and moves a real position. Say which network and which
  verification level you actually reached, and record it in `docs/supporting/DOC2-exchange-audit.md`
  and `DOC3-feature-matrix.md`; an offline fake-server run proves the code path, not the venue.
- A remapped credential or a substituted host is named in the report as a substitution, and the
  claim is scoped to what it proved.

## Product model (`david`)

`david init` ran on 2026-12-04 (`david` v1.2.0). The workspace is `.david/`; items are under `docs/`:

| kind | directory | one file per |
|---|---|---|
| requirement `R#` | `docs/requirements/` | testable statement plus its criteria `R#.1 …` |
| feature `F#` | `docs/features/` | deliverable unit and boundary |
| spec `S#` | `docs/specs/` | the contract something is built against |
| review `REV#` | `docs/reviews/` | question, ruling, conflict, risk |
| document `DOC#` | `docs/supporting/` | context, design, runbook, report |

The five legacy documents were migrated into `docs/supporting/` unchanged (front matter and one
provenance line added): `DOC1` the go-collector change request, `DOC2` the per-exchange audit,
`DOC3` the feature matrix, `DOC4` the perp collector spec, `DOC5` the OBS3 decode-hook report.

- A requirement's acceptance criteria live inside its own file, never one file each. A `passed`
  criterion carries evidence in the form `"<quoted line>" -- <path>:<line>`; `david check` resolves
  it. The word `passed` alone is never evidence.
- Add items with `david new R "<title>"`, `david new F …`, `david new S …`, `david new DOC …`; an ID
  is never reused or renumbered.
- Never write a loose `.md` under `docs/`: `david doctor` lists it as unmanaged and `david validate`
  can fail on it.
- **There is no `R#` corpus yet.** The connector was built before the product model existed; the
  requirements for what it ships are the next slice of product work and are carded, not invented to
  fill the model. Until that lands, do not write product truth anywhere else — extend the `DOC#`
  items or the `README` instead.
- A card that edits an item file runs `david validate <file>` before it closes.

`AGENTS.md` is frozen by owner instruction (2026-12-04, recorded as `REV1`): it carries rules that hold
across versions and features, it is not a status page, and only the owner changes it. Status, plans and
the record of a work block live on the `gec` board as card `STATE` comments, plus `CHANGELOG.md` and
`git log`. Do not create a status, progress or plan file under `docs/` — `david doctor` lists a loose
markdown file there as unmanaged. **Never re-run `david init` in this repository:** it rewrites the
managed block inside the frozen file.

## Go conventions

- Go 1.25.3 (`go.mod`). Module pins are deliberate: `go-common` v0.2.0, `coder/websocket` v1.8.12,
  `gorilla/websocket` v1.5.3, `ethereum/go-ethereum` v1.17.5. Prefer a library already in `go.mod`
  over a new one, and prefer `go-common` over a new local helper.
- Every new dependency is justified in the PR: what it does, its licence, when it was last released,
  and why the standard library or an existing dependency is not enough.
- **No network at rest.** Only the venue packages, `internal/hlnet`, `internal/bnnet` and the `cmd/`
  probes may dial out; nothing connects just because it was imported. Tests use loopback fakes.
- `encoding/json` matches keys case-insensitively: tag every venue field exactly. `E`/`e` and `T`/`t`
  collisions have already produced wrong data in this repository.
- Tests are table-driven. Prove a new test is discriminating: break the code under test and watch it
  fail.
- The exported surface is a versioned contract for three consumers. Additive changes bump the minor;
  a signature change is called out in the `CHANGELOG` with the migration line for the consumer.
- Frame accounting is part of that contract: `FrameID`/`ConnID` are stamped before the queue, and an
  account channel overflows by failing the connection rather than dropping a frame silently. Do not
  weaken either invariant.

## Release

1. `make check`, `make test-race`, `make acceptance`, `david validate`, `david check` all clean on
   `development` (the acceptance run is the wall-clock evidence for the release notes).
2. Bump `Version` in `version.go` to the tag, and write the `CHANGELOG` section: what changed, the
   measured numbers, an **In scope not yet landed** block and a **Known limits at cut** block.
3. `git tag vX.Y.Z`, merge `development` into `main`.
4. Push the tag only when the owner asks. Until then consumers use a TEMP `replace` to
   `../go-exchange-connector`.
