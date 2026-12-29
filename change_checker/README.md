# Change checker

Catches a dbt change that passes every test but makes downstream numbers wrong. It builds the models
before and after a change from the same frozen data, compares every table, and blocks any difference
you did not say to expect. Why it works this way: [ADR 019](../docs/adr/019-change-checker.md).

## Use it

```bash
python change_checker/setup.py                       # once: turn on the Stop hook and skills locally
python change_checker/check.py impact fct_service_requests.is_overdue   # what is downstream, and whose
python change_checker/check.py compare               # before and after, against main
```

To make a change that should move numbers:

1. List each column you expect to move in [`expected_changes.yml`](expected_changes.yml), with a reason
   and a direction or a range. Commit that first.
2. Make the change in both `local/` and `dbt/`, then run `compare`.

The `change-check` job runs the same comparison on every pull request, using the checker from `main`.
Its report, with before and after numbers, is on the job's summary page.

## What is here

| File | What it does |
|---|---|
| `check.py` | The `impact` and `compare` commands |
| `expected_changes.yml` | The plan for the current change |
| `sample/` | The frozen data: about 6,500 requests over 35 complete days |
| `make_sample.py` | Rebuilds the sample from a daily run's database |
| `stop_hook.py`, `setup.py` | The local Stop hook, and the command that installs it |
| `skills/` | Three short checklists: understand the request, plan the change, learn from a miss |

## What is masked in the sample

The city publishes this data, but a repo copy need not point at anyone's home. Request keys and
addresses are fake (the same real address always gets the same fake one), coordinates are rounded to
about 1 km, and cross streets, tax lots and other location fields are dropped. ZIP codes and exact
times are real, so someone determined could still match a row to the public data. This is a courtesy,
not anonymity.
