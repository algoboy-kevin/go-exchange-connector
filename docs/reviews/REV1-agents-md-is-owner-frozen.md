---
id: REV1
title: "AGENTS.md is owner-frozen"
type: decision
severity: low
state: approved
requires_user_approval: false
options:
  - label: "freeze it"
    summary: "Keep AGENTS.md to rules that hold across versions and features; record status, plans and per-session notes elsewhere."
  - label: "keep it live"
    summary: "Let each session append current state and version notes to it."
recommendation: "Freeze it. A file that mixes rules with status goes stale silently, and a stale rule is worse than no rule: the old text here still described v0.8.1 while the released code was v0.11.0."
blocks: []
related: []
summary: "AGENTS.md carries only durable rules; status and per-session notes live on the gec board and in CHANGELOG.md. Only the owner changes the file."
decision: "Owner instruction 2026-12-04: AGENTS.md is fixed and frozen; it must guide an agent regardless of versioning or feature changes."
body: |
  ## Decision

  `AGENTS.md` carries the rules that hold for every task, every release and every feature: what the
  module is, where each kind of truth lives, the gates, the write-root and evidence rules, and the
  version-independent traps. It names no version, no branch that happens to exist, no current state
  and no feature under construction.

  ## What was wrong before

  The file ended with a "Current state (update every session)" section. Its newest entry described
  v0.8.1 while `main` was at v0.11.0, and two entries described local branches that no longer carry
  work. The instruction to update it every session is what produced that: a status section in a rules
  file has no owner and decays.

  ## Consequences

  - Status, open work and the record of a session live on the `gec` kanban board as card `STATE`
    comments, and in `CHANGELOG.md` / `git log`.
  - No status, progress or plan file is created under `docs/` either: `david doctor` lists a loose
    markdown file there as unmanaged.
  - The file is read-only for agents and is never a write root. A change requires an explicit owner
    instruction.
  - `david init` is never re-run in this repository: it refreshes the managed block at the end of the
    file, which is the one part an agent must not hand-edit.
  - The portable lessons from the removed section were kept: they are in "Known traps —
    version-independent".
---
