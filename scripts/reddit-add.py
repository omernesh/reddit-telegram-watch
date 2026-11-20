#!/usr/bin/env python3
"""Add a subreddit to the reddit-watch list.
Usage: python3 reddit-add.py <subreddit name or https://www.reddit.com/r/<name>/>

Rules:
  - name must match ^[A-Za-z0-9_]{3,21}$
  - dedup is casefold (lowercase) — NagiHikaru and nagihikaru are the same
  - hyphens/spaces rejected (use Agam__tamam style underscores)
  - atomic write (temp file + os.replace)
"""
import json, os, re, sys, tempfile

WATCH_FILE = os.path.expanduser("~/.hermes/data/reddit-watch-list.json")
NAME_RE = re.compile(r"^[A-Za-z0-9_]{3,21}$")


def extract_name(arg):
    arg = arg.strip()
    m = re.search(r"/r/([A-Za-z0-9_]{3,21})/?$", arg, re.I)
    if m:
        return m.group(1)
    m = re.search(r"/user/([A-Za-z0-9_]{3,21})/?$", arg, re.I)
    if m:
        return "u_" + m.group(1)
    if NAME_RE.match(arg):
        return arg
    return None


def main():
    if len(sys.argv) < 2:
        print("Usage: reddit-add.py <subreddit>")
        return 1
    name = extract_name(sys.argv[1])
    if not name:
        print(f"INVALID: '{sys.argv[1]}' — name must be ^[A-Za-z0-9_]{{3,21}}$ (no hyphens/spaces)")
        return 1
    if not Path(WATCH_FILE).parent.exists():
        Path(WATCH_FILE).parent.mkdir(parents=True, exist_ok=True)
    try:
        watch = json.loads(Path(WATCH_FILE).read_text())
        if not isinstance(watch, list):
            watch = []
    except Exception:
        watch = []
    folded = name.lower()
    for existing in watch:
        if existing.lower() == folded:
            print(f"EXISTS: r/{name} already in watch list ({len(watch)} total)")
            return 0
    watch.append(name)
    watch.sort(key=str.lower)
    # atomic write
    fd, tmp = tempfile.mkstemp(dir=Path(WATCH_FILE).parent, prefix=".reddit-watch-list-")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(watch, f, indent=2)
        os.replace(tmp, WATCH_FILE)
    except Exception:
        try:
            os.unlink(tmp)
        except Exception:
            pass
        raise
    print(f"ADDED: r/{name} — {len(watch)} total")
    return 0


from pathlib import Path

if __name__ == "__main__":
    sys.exit(main())
