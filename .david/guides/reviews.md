<!-- david:begin template=1 sha256=fdb5440b9544bea9 -->
# Reviews

This guide is written by `david init` only when the file is absent.

## Raise a review item when

- a change alters scope, or an ambiguous or conflicting requirement needs a
  choice;
- there is security or financial risk, a breaking change, or a decision that
  cannot easily be reversed;
- an approval gate in `.david/config.yaml` names the transition you need.

State the question or assumption, the recommendation and what it blocks. Set
`requires_user_approval: true` only when a person must decide, and name the
items in `blocks`. A pending high-severity review holds those items: `next` will
not offer them and `check` reports an error for any that are `in_progress` or
beyond.

## Decide and record when

the choice is routine, reversible and local. Make the call, write it in the
body of the item you are editing, and keep working. Do not open a review item
to ask permission for a cosmetic detail.

States are strict: `pending` to `approved` needs a `decision`, to `rejected`
needs a `reason`, to `deferred` needs a `revisit` trigger. A later change is a
new item that names the old one in `superseded_by`. `david review` lists pending
items by severity with their recommendation and what each blocks.
<!-- david:end -->
