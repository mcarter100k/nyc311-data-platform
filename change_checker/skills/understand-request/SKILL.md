---
name: understand-request
description: Use before changing a dbt model, seed or snapshot in this repo, to pin down what is being asked and who it affects.
---

# Understand the request

1. Say in one sentence what number should change, and what should stay the same.
2. Find the column's definition in the model's `.yml` file. If the request changes what the column
   *means* (its unit, its limit, what it counts), say so: every reader of it is affected, even though
   no test will fail.
3. Run `python change_checker/check.py impact MODEL.COLUMN`. List what is downstream and who owns it.
   Where it says NO OWNER, say that nobody can be asked.
4. If the request can be read two ways that give different numbers, ask. Do not pick one quietly.

Stop here until the meaning is settled. Then use `plan-change`.
