---
name: plan-change
description: Use after a model change is understood and before editing any model, to write down which numbers should move and by how much.
---

# Plan the change

1. In `change_checker/expected_changes.yml`, replace the list with one entry per column you expect to
   move, including downstream ones: the column, the reason, and a direction or a range. Work the range
   out by querying the raw files in `change_checker/sample/`, not by running the changed models and
   copying the answer. If nothing should move, use `changes: []`.
2. Commit that file on its own, before touching a model.
3. Make the change in both `local/` and `dbt/`.
4. Run `python change_checker/check.py compare`.
5. If it blocks, assume the code is wrong first. Edit the plan only if your expectation was wrong, and
   say why in the reason. An edit after a check has run is flagged to the reviewer.

Never widen a range just to pass, and never weaken a test.
