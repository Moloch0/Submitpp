"""Print the next Submit++ release version using China Standard Time and local tags."""

import re
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path


def next_version() -> str:
    today = datetime.now(timezone(timedelta(hours=8))).date()
    base = f"{today.year}.{today.month}.{today.day}"
    tags = subprocess.check_output(
        ["git", "tag", "--list", f"v{base}*"],
        cwd=Path(__file__).resolve().parents[1], text=True,
    )
    pattern = re.compile(rf"v{re.escape(base)}(?:\.([1-9][0-9]*))?")
    revisions = [int(match[1] or 0) for tag in tags.splitlines()
                 if (match := pattern.fullmatch(tag))]
    return f"{base}.{max(revisions) + 1}" if revisions else base


if __name__ == "__main__":
    print(next_version())
