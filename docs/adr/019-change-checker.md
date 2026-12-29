# ADR 019: A before-and-after check for changes the tests cannot see

**Status:** Accepted
**Date:** 2026-12-28
**Relates to:** [ADR 011](011-parallel-ci-tiers.md) (CI tiers),
[ADR 018](018-write-audit-publish-on-duckdb.md) (publish only what passed the tests)

## Context

Tests check that a number is allowed. They cannot check that it still means the same thing.

Measured on 2026-12-28: `resolution_days` was changed to count hours, in both dbt projects. Every
pytest test and every dbt test gave the same result as before. On 38 days of real data, requests
marked overdue went from 235 to 103,275, and the share closed within 30 days fell from 88.9% to
58.5%. The average "days" to close went from 2.42 to 4.94, which looks believable. Only
`local/reconcile.py` noticed, and it is run by hand.

## Decision

Build the models before and after a change from the same frozen data, compare every table, and block
any difference the author did not list in advance.

| Choice | Why | Instead of |
|---|---|---|
| Compare two builds | It needs no one to have guessed the mistake beforehand | Writing a test per mistake |
| A small frozen sample in the repo | Same input both times, so any difference comes from the code. Runs in seconds, offline | Live data, which changes between builds |
| 35 complete days | Daily rates stay blank until 30 complete days follow, and a blank column hides damage | A smaller, recent sample |
| The plan names each column, a reason, and a direction or range | "I expected it to change" is not enough; it must change by about as much as expected | A list of table names, or a single "approve" switch |
| A direction applies to every row, a range to the average | Errors in opposite directions can leave an average untouched | Averages only |
| A listed change that did not happen also blocks | The edit did not do what its author thinks | Ignoring it |
| The agency history is loaded, not rebuilt | A rebuild stamps it with the current time and changes every `agency_key`. Freezing it keeps those columns compared | Ignoring those columns, which would hide real errors in them |
| CI runs the checker and sample from `main` | A pull request cannot loosen the check it must pass | The branch's own copy |
| Plan edits after a check are flagged, not blocked | Correcting a plan can be honest. A reviewer should decide | Blocking, which invites workarounds |

**The first pull request.** `main` has no checker until this one merges, so the job uses the branch's
copy and says so at the top of its report. Once `main` has the checker, that path cannot run.

**Finding a plan edited after a check.** Git history can be rewritten by a force-push, so the job asks
GitHub which commits it has already checked and compares the plan in each.

**The Stop hook** runs the same comparison before a coding assistant may finish. It blocks once, then
steps aside, because a hook that never lets go can loop forever. CI is the check that cannot be
waited out.

## What it does not cover

- **Whether a listed change is right.** It confirms the change matches the plan. A person still has to
  judge the plan.
- **The Python cleaning step.** The sample starts after it. The unit tests cover it.
- **Snowflake SQL.** Only the DuckDB project is built. `check_model_drift.py` keeps the two in step.
- **Incremental runs.** Both builds start empty, so a mistake that only shows on the second run is
  missed. `tests/local/test_local_gold.py` covers those paths.
- **Partly published days.** The sample has none. The completeness tests in the same file do.
- **Package upgrades.** Both builds use the same installed versions.
- **Its own workflow file.** GitHub runs the pull request's copy. The report flags any change to it.
- **Values the sample does not contain.** Rare ones can be added in `change_checker/make_sample.py`.

`change-check` is not yet a required check. Making it one is a line in `terraform/github/main.tf`.
