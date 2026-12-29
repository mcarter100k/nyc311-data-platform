"""Turn on the Stop hook and the three skills on this machine.

    python change_checker/setup.py

Run it with the Python that has the project installed. It writes to .claude/,
which stays out of git, and can be run again safely.
"""

import json
import shlex
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def install(root: Path) -> None:
    folder = root / ".claude"
    (folder / "skills").mkdir(parents=True, exist_ok=True)

    # This clone's private ignore list, so the public .gitignore need not name it.
    exclude = Path(subprocess.run(["git", "rev-parse", "--path-format=absolute", "--git-path", "info/exclude"],
                                  cwd=root, capture_output=True, text=True, check=True).stdout.strip())
    exclude.parent.mkdir(parents=True, exist_ok=True)
    lines = exclude.read_text().splitlines() if exclude.exists() else []
    if ".claude/" not in lines:
        exclude.write_text("\n".join([*lines, ".claude/"]) + "\n")

    for skill in sorted((HERE / "skills").iterdir()):
        link = folder / "skills" / skill.name
        if link.is_symlink():
            link.unlink()
        if link.exists():
            sys.exit(f"{link} already exists and is not ours; move it and run this again")
        link.symlink_to(skill)

    # Keep any settings already there; replace only our own hook.
    path = folder / "settings.json"
    settings = json.loads(path.read_text()) if path.exists() else {}
    stop = settings.setdefault("hooks", {}).setdefault("Stop", [])
    stop[:] = [g for g in stop if "change_checker/stop_hook.py" not in json.dumps(g)]
    command = f"{shlex.quote(sys.executable)} {shlex.quote(str(HERE / 'stop_hook.py'))}"
    stop.append({"hooks": [{"type": "command", "command": command, "timeout": 180}]})
    path.write_text(json.dumps(settings, indent=2) + "\n")
    print(f"Installed the Stop hook and {len(list((HERE / 'skills').iterdir()))} skills in {folder}")


if __name__ == "__main__":
    install(HERE.parent)
