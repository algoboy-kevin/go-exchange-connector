<!-- david:begin template=1 sha256=f435dd9bd521d543 -->
# Workflow

This guide is written by `david init` only when the file is absent. The loop is
from the PRD (section 9); every step is optional but cheap.

```
david doctor     # is the workspace healthy; what does an existing repo lack
david status     # counts, progress, pending reviews, problem counts
david review     # what needs a person; present it, do not decide it
david next       # what to do now, why, and which files to read
  ... do the work, edit the files your card names ...
david validate   # each file you touched
david check      # the workspace: links, states, evidence
```

`david next` is advice, not a lock: it gives one action with reasons, files to
read and fixed steps. Work one card. By default edit no product file unless the
card names it.

Read the files, not your memory: `grep`, `cat` and `ls` are enough. Evidence is
a quoted line plus `file:line`, never the word `passed` alone. Never write a
state such as `verified` without its evidence, and never rewrite a state
silently. Do not create plan, progress or report files; report in the card or
your final message.

Stop and raise a review item when docs and code disagree, a card is ambiguous
or outside your write roots, or a choice is irreversible. Never loosen an
assertion or skip a gate to get green: a failing gate is a finding to report.
<!-- david:end -->
