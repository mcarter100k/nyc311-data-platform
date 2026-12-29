"""Stop hook: a coding assistant may not finish while a model change is unchecked.

Exit 0 lets it stop. Exit 2 blocks, and stderr tells it why. setup.py installs
this. It blocks once per attempt to finish: when stop_hook_active says the
assistant is already continuing because of this hook, it steps aside, so a
problem it cannot fix does not trap it in a loop. CI is the check that cannot
be waited out.
"""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WATCHED = ["local", "dbt", "config", "change_checker/expected_changes.yml"]


def main() -> int:
    if json.load(sys.stdin).get("stop_hook_active"):
        return 0
    base = subprocess.run(["git", "-C", str(ROOT), "merge-base", "origin/main", "HEAD"],
                          capture_output=True, text=True, check=False).stdout.strip()
    status = [subprocess.run(["git", "-C", str(ROOT), *cmd, "--", *WATCHED],
                             capture_output=True, text=True, check=False)
              for cmd in (["diff", "--name-only", base or "origin/main"],
                          ["ls-files", "--others", "--exclude-standard"])]
    if all(r.returncode == 0 and not r.stdout.strip() for r in status):
        return 0      # nothing the checks look at has changed
    for script in (["scripts/check_model_drift.py"], ["change_checker/check.py", "compare"]):
        r = subprocess.run([sys.executable, *script], cwd=ROOT, capture_output=True, text=True, check=False)
        if r.returncode:
            print(f"{script[0]} did not pass. Fix the change, or if the difference is intended, "
                  f"say so in change_checker/expected_changes.yml.\n\n{r.stdout[-6000:]}{r.stderr[-2000:]}",
                  file=sys.stderr)
            return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
