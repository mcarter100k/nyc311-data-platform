---
name: learn-from-miss
description: Use when a wrong number got past the tests or the change checker, or when the checker blocked something harmless.
---

# Learn from a miss

1. Reproduce it: put the bad change back on a scratch branch and show the checks passing.
2. Find the reason. Usually one of:
   - the sample has no row that shows it: add one in `change_checker/make_sample.py`;
   - the plan allowed it: the range was too wide, or the reason was wrong;
   - the checker does not look there (Python cleaning, Snowflake SQL, incremental runs): use a test.
3. Add the smallest test that fails on the bad change. Show it failing, then passing on the fix.
4. Write down what is still not covered in `docs/adr/019-change-checker.md`.

Report the failing and passing output. Without both, it is not fixed.
