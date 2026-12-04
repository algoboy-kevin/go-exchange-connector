<!-- david:begin template=1 sha256=2857cf2ac920101a -->
# Items

This guide is written by `david init` only when the file is absent. The files
under the docs root are the truth; read `.david/config.yaml` first.

## What each kind is for

- **Requirement (`R14`, `requirements/R14-*.yaml`)** — one testable statement:
  priority, phase, state, links and acceptance criteria. It says *what* the
  system must do, not how it is built.
- **Feature (`F8`, `features/F8-*.md`)** — the deliverable unit and its
  boundary: dependencies and code paths. It links at least one requirement.
- **Spec (`S4`, `specs/S4-*.md`)** — the contract something is built against.
  It links at least one approved requirement; a spec cannot add scope on its
  own.
- **Review item (`REV14`, `reviews/REV14-*.md`)** — a question, assumption,
  decision, scope change, conflict or risk that may need a person (see
  `reviews.md`).
- **Document (`DOC5`, `supporting/DOC5-*.md`)** — context, design, runbook,
  report or release notes; it never holds status of other items.

Acceptance criteria live inside their requirement's file as `R14.1`, `R14.2`:
never one file per criterion. A `passed` criterion needs evidence in the form
`"<quoted line>" -- <path>:<line>`. The value is a YAML scalar that contains
those double quotes, so single-quote the scalar:

```yaml
criteria:
  - id: R14.1
    text: reconnects within 5 s of a drop
    state: passed
    evidence_level: unit
    evidence: '"if r.attempts < 3 {" -- internal/feed/reconnect_test.go:48'
```

`david check` resolves the quoted text at that line, trimmed and case-sensitive.

## Templates

`david new <kind> "<title>"` writes the next free ID from the template compiled
into the binary. Requirements are YAML; features, specs, review items and
documents are Markdown with YAML front matter. The slug in the filename is
cosmetic, but the `id:` field and the filename must agree. IDs are never reused
or renumbered; a retired item stays, with a retired state.
<!-- david:end -->
