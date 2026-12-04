# AGENTS.md — go-exchange-connector

**FROZEN 2026-12-04. Read-only for agents.**

This file carries the rules that hold for every task, every release and every feature. It must not
name a version, a branch that happens to exist, a "current state" or a feature under construction:
those belong to git, `CHANGELOG.md` and the kanban card. Only the owner changes this file, and only
by explicit instruction. Never re-run `david init` here — it rewrites the managed block at the end of
this file.

`github.com/algoboy-kevin/go-exchange-connector` is the venue-adapter library behind the trading
stack: market-data and user-data streams, order execution and account reads for Hyperliquid, Binance
(spot and USD-M futures), Polymarket and Aster, on top of a shared WebSocket base. Consumers pin a tag
and code against the exported surface. A consumer's TEMP `replace` can point at this working copy, so
an uncommitted local change can change what a consumer builds.

## Where the truth lives

| Question | Answer |
|---|---|
| what must the code do, and what proves it | this repository's `david` workspace: `.david/` plus the items under `docs/` |
| how to branch, gate, review and release; Go conventions | `CONTRIBUTING.md` |
| package layout, exported API, usage examples | `README.md` |
| what changed, and when | `CHANGELOG.md` and `git log` |
| who is doing what, and where a work block stopped | the `gec` kanban board (`hermes kanban --board gec list`) |

Never restate any of that here, and never create a second record of it: no status file, no progress
file, no plan file, and no `.md` under `docs/` outside the david kind directories.

## Commands — durable

```
make check        # fmt-check -> vet -> default test lane -> build into a scratch dir
make test-race    # the race lane: before a release or a concurrency change
david validate    # 0 problems
david check       # 0 errors
david doctor      # no unmanaged line, agents_block ok
```

Release = `version.go` `Version` bump, `CHANGELOG.md` section, tag `vX.Y.Z`, merge `development` into
`main`. Push, tag and merge to `main` only when the owner asks.

## Rules for agents

- **The card is the brief.** It names the goal, the write roots, the gates and the acceptance. A path
  it does not name is not yours to edit.
- **This file is never a write root**, and neither is `.env`. `.env.sample` carries key names only; no
  program in this repository prints a value.
- **Product documents are `david` items.** Create one with `david new R|F|S|DOC "<title>"`; never write
  a loose markdown file under `docs/`.
- **Never weaken a gate** — no skipped test, no loosened assertion, no raised timeout, no edited
  workflow — to get green. A red gate is a finding: quote the real output.
- **Report instead of improvising.** An ambiguous card, an irreversible choice, a choice outside your
  write roots, or code and docs that disagree: stop and say so.
- **Live venue actions only when asked.** `cmd/test_*` probes send nothing without `-live`; mainnet
  also needs `-confirm-mainnet`. Never place, cancel or move funds on a venue on your own initiative.
- **Commit with explicit pathspecs**, and end a work block with one `STATE` comment on the card plus
  the real gate output.

## Known traps — version-independent

- `encoding/json` matches object keys case-insensitively: tag every venue field exactly. `E`/`e` and
  `T`/`t` collisions have already produced wrong data here.
- A WebSocket read limit smaller than what a venue sends breaks reconnects silently (the
  `coder/websocket` 32 KiB default did). Every connector sets its own; a new one must too.
- `sonirico/go-hyperliquid` hazards: `NewInfo` panics on a nil meta (pass meta and an empty SpotMeta),
  `hl.Meta` cannot decode real `marginTables` (decode through a shadow struct), and `UpdateLeverage`
  hides venue rejections (read the response).
- Frame accounting is a consumer contract: `FrameID`/`ConnID` are stamped before the queue, and an
  account-channel overflow fails the connection rather than dropping a frame. Do not weaken either.
- A venue's "testnet" is a project alias with its own host mapping, not one uniform environment, and
  an offline fake-server run proves the code path, never the venue.

<!-- david:begin template=1 sha256=b3ff0dd027ae0dde -->
# Working in this repository with david

This text is managed by `david`: `init` refreshes everything between its
markers. Your task card is the authority for which files you may change.

## What is where

Product files live under the docs root named in `.david/config.yaml` — read
that file first (`docs_root` defaults to `docs`). One item is one file whose
name starts with its ID: `R` requirements, `F` features, `S` specs, `REV`
reviews, `DOC` supporting documents. IDs are a kind letter and a number, such
as `R12`; a child is `R12.1`. The config also names active card statuses,
approval gates and phases. Schemas are in `.david/schema/`.

## Read the files, not your memory

`ls`, `grep` and `cat` are enough: `grep -R '^id: R12' docs`, then `cat` the
file. Read the requirement's statements and criteria; read a feature's needs
and criteria. Evidence is quoted text plus `file:line` at a named revision —
the word `passed` alone is never evidence. Shortcuts such as `david show R12`,
`list`, `graph`, `trace` and `check` are optional; the files are the truth.

## The loop: validate, check, decide

1. `david validate` — fix the field and fix named in each error, then re-run.
2. `david check` — resolve broken references, duplicate IDs, cycles and
   state gates. A pending high-severity review blocks the items it names.
3. Decide what is unblocked from `david next` and the rules in the docs.
   Work one card. By default edit no product file unless the card names it.
4. Re-run `validate` and `check`. Never write a state such as `verified`
   without its evidence, and never rewrite a state silently.

## When to stop

If docs and code disagree, a card is ambiguous, a choice is irreversible or
outside your write roots, or a review item is pending: stop and raise a
review item instead of choosing. Do not invent evidence, loosen an assertion
or skip a gate to get green. Do not create plan, progress or report files;
report in the card or your final message.

For depth, read `.david/guides/items.md`, `reviews.md` and `workflow.md`.
<!-- david:end -->
