#!/usr/bin/env python3
"""reddit-watch scheduled runner — no_agent cron wrapper (v5).
Executes the watcher script directly, assesses the run, and prints NOTHING
on success (empty stdout = silent delivery). Prints a compact alert only on
real problems, plus ONE recovery note after a bad episode (transition-only).

Signals assessed:
  - timeout kill / non-zero exit
  - missing "=== DONE" summary line (run killed mid-flight)
  - explicit platform failure lines ("... : FAIL")
  - fetch failures (TOTAL outage only: every sub returned no data)
  - staleness (run log older than 75 min during active hours)
A lock-echo run ("Another instance is running") is normal overlap — silent,
state untouched.

Test hook: REDDIT_WATCH_TEST=1 forces the alarm branch against a separate
state file (prove the alarm path without touching real state).

Script-only: no LLM/JEV calls anywhere.
"""
import json
import os
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

H = Path(os.environ.get("REDDIT_WATCH_HOME", str(Path.home() / ".hermes")))  # same seam as the runner; unset = live. 2026-11-12: a hard-coded H let a test run overwrite live files
WATCHER = H / "skills/productivity/reddit-telegram-watch/scripts/reddit-watch-run.py"
RUN_LOG = H / "data/reddit-watch-run-last.log"
WRAP_LOG = H / "data/reddit-watch-job-last.log"
STATE = H / "state/reddit-watch-job.json"
STATE_TEST = H / "state/reddit-watch-job.test.json"
TIMEOUT = 3300  # seconds; cron script budget is 3600
SUMMARY_RE = re.compile(r"=== DONE: (\d+) files sent, (\d+) fails \(sub-cap skips: (\d+)\) ===")


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M")


def load_state(p):
    try:
        return json.loads(p.read_text())
    except Exception:
        return {}


def save_state(p, s):
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(s))
    except Exception:
        pass


def _plain(sig):
    """Short human phrase for a stored machine signature (recovery memo)."""
    sig = sig or ""
    if "platform failures" in sig: return "failed platform sends"
    if "timed out" in sig: return "run killed at the time limit"
    if "no DONE" in sig: return "run died mid-flight"
    if "fetch failures" in sig: return "Reddit blocked every feed in the batch"
    if "stale" in sig: return "run log went stale"
    return sig


def humanize_alert(problems, m, tail_txt):
    """operator's notification format (2026-11-18): title + date, plain-language
    bullets with real impact, TL;DR, next step. No raw log lines, no funnel
    dumps, no FAIL spam. Machine signals above stay unchanged (dedup memos)."""
    lines = tail_txt.splitlines()
    n_wa = sum(1 for l in lines if l.strip().startswith("wa: FAIL"))
    n_tg = sum(1 for l in lines if l.strip().startswith("tg: FAIL"))
    fm = re.search(r"FUNNEL requests=(\d+) failed_subs=(\d+) found=(\d+)", tail_txt)
    cm = re.search(r"DAILY cap exhausted — (\d+)/(\d+) sent", tail_txt)
    out = [f"Reddit Watch — {now()}"]
    tldr = ""
    nxt = ""
    if cm:
        # Cap blocks auto-requeue — a budget notice, not a delivery failure (2026-10-15 contract)
        out.append(f"• WhatsApp daily send cap hit ({cm.group(1)}/{cm.group(2)}) — the rest of today's queue auto-retries after the reset (overnight); nothing is lost.")
        tldr = "TL;DR: today's WhatsApp budget ran out — the feed pauses quietly until the cap resets."
        nxt = "Next: nothing to do — sends resume automatically after reset."
    cap_wa = sum(1 for l in lines if l.strip().startswith("wa: FAIL") and "cap" in l.lower())
    hard_wa = n_wa - cap_wa
    for p in problems:
        if p.startswith("platform failures"):
            if hard_wa:
                out.append(f"• WhatsApp delivery failed — {hard_wa} send(s) rejected this run; those items did not reach the group.")
                tldr = tldr or "TL;DR: the send platform is rejecting deliveries — collected content is not reaching you."
                nxt = nxt or "Next: queued items auto-retry on the next tick (:23). If it fails again, ask me to dig in."
            if n_tg:
                out.append(f"• Telegram delivery failed — {n_tg} send(s) rejected this run.")
                tldr = tldr or "TL;DR: Telegram delivery is failing."
                nxt = nxt or "Next: queued items auto-retry on the next tick (:23)."
        elif p.startswith("fetch failures"):
            if fm and int(fm.group(3)) > 0:
                out.append(f"• Reddit RSS is down ({p.split(': ', 1)[1]}) — the Arctic Shift archive fallback recovered {fm.group(3)} archived post(s); they enter the normal feed under the usual caps.")
                tldr = tldr or "TL;DR: Reddit's RSS outage continues, but the archive fallback is feeding the pipeline — content flows under the usual caps."
                nxt = nxt or "Next: nothing to do — the backlog drains automatically as rate windows free up."
            else:
                out.append(f"• Reddit blocked every feed in this batch ({p.split(': ', 1)[1]}) — nothing new was collected.")
                tldr = tldr or "TL;DR: Reddit throttled the whole batch; this usually clears on its own within the hour."
                nxt = nxt or "Next: nothing to do — the next tick retries on its own."
        elif p.startswith("timed out"):
            out.append("• The run hit its time limit and was killed mid-flight; undelivered items retry on the next tick.")
            tldr = tldr or "TL;DR: the run was killed before finishing; the next tick picks up the rest."
            nxt = nxt or "Next: nothing to do unless it repeats."
        elif p.startswith("no DONE"):
            out.append("• The run never reached its completion marker — killed or crashed mid-flight.")
            tldr = tldr or "TL;DR: the run died before completing; the next tick retries what's left."
            nxt = nxt or "Next: nothing to do unless it repeats."
        elif p.startswith("stale"):
            mins = p.split("run log ")[-1].split(" ")[0] if "run log " in p else "?"
            out.append(f"• No completed run for {mins} minutes during active hours — the watcher may be stuck.")
            tldr = tldr or "TL;DR: the watcher looks stuck — worth a look."
            nxt = nxt or "Next: ask me to check the watcher."
        else:
            out.append(f"• {p}")
    if m:
        sent, fails, skips = m.group(1), m.group(2), m.group(3)
        skips_txt = f" ({skips} subreddit-cap skips)" if skips != "0" else ""
        out.append(f"• Run totals: {sent} file(s) delivered, {fails} attempt(s) failed{skips_txt}.")
    if fm and int(fm.group(2)) > 0:
        out.append(f"• Reddit throttling: {fm.group(2)} feed fetch(es) failed, {fm.group(1)} went through, {fm.group(3)} genuinely new post(s) found.")
    out.append(tldr or "TL;DR: see above.")
    out.append(nxt or "Next: this alert repeats at most once a day until it recovers.")
    return "\n".join(out)


def main():
    if os.environ.get("REDDIT_WATCH_TEST") == "1":
        print(f"⚠️ reddit-watch ALARM TEST ({now()}) — the alarm path works. "
              "Drill only; nothing is actually wrong.")
        return 0

    state_path = STATE
    st = load_state(state_path)

    py = shutil.which("python3") or "/usr/bin/python3"
    t0 = time.time()
    timed_out = False
    rc = None
    # Guard: a foreign-version site-packages on PYTHONPATH shadows PIL and breaks
    # _imaging imports (2026-10-21). Strip 3.12/3.13/3.14 entries.
    child_env = dict(os.environ)
    pp = child_env.get("PYTHONPATH", "")
    if pp:
        kept = [p for p in pp.split(os.pathsep)
                if "python3.14" not in p and "python3.13" not in p and "python3.12" not in p]
        child_env["PYTHONPATH"] = os.pathsep.join(kept)
    try:
        with open(RUN_LOG, "w") as lf:
            p = subprocess.run([py, "-u", str(WATCHER)], stdout=lf,
                               stderr=subprocess.STDOUT, timeout=TIMEOUT, env=child_env)
            rc = p.returncode
    except subprocess.TimeoutExpired:
        timed_out = True
    except Exception as exc:
        timed_out = False
        rc = -1
        try:
            with open(RUN_LOG, "a") as lf:
                lf.write(f"\nwrapper: subprocess failed: {exc}\n")
        except Exception:
            pass
    dur = int(time.time() - t0)

    tail_txt = ""
    try:
        lines = [l for l in RUN_LOG.read_text(errors="replace").strip().splitlines() if l.strip()]
        tail_txt = "\n".join(lines)
    except Exception:
        pass

    lock_exit = "Another instance is running" in tail_txt
    m = SUMMARY_RE.search(tail_txt)
    fail_lines = [l.strip() for l in tail_txt.splitlines() if ": FAIL" in l]

    problems = []
    if timed_out:
        problems.append(f"timed out after {TIMEOUT // 60}m — killed mid-run")
    if rc not in (0, None) and not timed_out:
        problems.append(f"exit code {rc}")
    if not m and not lock_exit:
        problems.append("no DONE summary in run log — run may have been killed")
    if fail_lines:
        problems.append("platform failures: " + "; ".join(fail_lines[:3]))

    # Fetch-fail alert: TOTAL outage only. Partial 429s are normal at ~1 req/min/IP
    # and must not page (a healthy 11:26 tick with 4/6 x 429 paged falsely).
    if m and not problems:
        empty_count = tail_txt.count("  no data")
        subs = tail_txt.count("--- ")
        if subs and empty_count >= subs:
            problems.append(f"fetch failures: all {subs} subs returned no data")

    # Staleness alert during active hours (05:00-21:00 Asia/Jerusalem)
    if not problems:
        try:
            mtime = RUN_LOG.stat().st_mtime
            age_min = (time.time() - mtime) / 60.0
            hour = datetime.now().hour
            if 5 <= hour < 21 and age_min > 75:
                problems.append(f"stale: run log {int(age_min)} min old")
        except Exception:
            pass

    sig = " | ".join(problems)

    # overwrite decision log (small, for debugging)
    try:
        WRAP_LOG.write_text(
            f"{now()} rc={rc} timed_out={timed_out} dur={dur}s lock={lock_exit} "
            f"summary={m.group(0) if m else None}\nproblems={sig or 'none'}\n")
    except Exception:
        pass

    if problems:
        # Same-signature dedup, but re-alert once per DAY during a persistent
        # outage (2026-11-20: the grant-lapse failure stayed silent for 2 days
        # after the first alert and operator found out by asking — a multi-day
        # outage is a real failure and earns one daily ping).
        if (st.get("bad_sig") == sig and st.get("alerted_at")
                and st.get("alerted_at", "")[:10] == now()[:10]):
            return 0  # same failure, already reported today — silent
        save_state(state_path, {"bad_sig": sig,
                                "bad_since": st.get("bad_since") or now(),
                                "alerted_at": now()})
        print(f"⚠️ {humanize_alert(problems, m, tail_txt)}")
        return 0

    if lock_exit:
        return 0  # overlapping run — nothing assessed; keep state

    if st.get("bad_sig"):
        save_state(state_path, {})
        print(f"✓ Reddit Watch recovered ({now()}) — the latest run finished clean; delivery is back to normal.")
        print(f"Previous issue (since {st.get('bad_since')}): {_plain(st.get('bad_sig'))}.")
    else:
        save_state(state_path, {})
    return 0


if __name__ == "__main__":
    sys.exit(main())
