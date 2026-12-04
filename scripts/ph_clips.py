#!/usr/bin/env python3
"""Pornhub -> WhatsApp clip leg (third source alongside Reddit and Telegram).

Public listing (no key, no login) -> direct mp4 -> cut a <=N minute segment ->
send through the gateway with the serve-copy pattern -> delete the local file
once the send is acknowledged.

Usage:
  ph_clips.py discover [--category N] [--min-duration 10] [--pages 2]
  ph_clips.py grab     [--max-minutes 5] [--quality 720] [--out-dir DIR]
  ph_clips.py run      [--count 1] [--send]
  ph_clips.py state

Config (env or ~/.hermes/data/reddit-watch.env):
  CHATLYTICS_API_BASE   gateway base url
  CHATLYTICS_BOT_TOKEN  bot token (env file, never argv)
  PH_TARGET_CHAT        target group JID
  PH_SERVE_BASE         public base for the serve directory
  PH_APPROVED_FILE      json list of approved category ids (default under ~/.hermes/data)

Notes:
- min_duration is in MINUTES and 10 is the site's own floor for that filter, so
  a <=5 min clip always means trimming.
- The mp4 host answers 404 without `Referer: https://www.pornhub.com/`.
- ffmpeg seeks over HTTP byte ranges, so only the cut is pulled.
- Category rotation is random over the approved id list; a category with no
  fresh rows is skipped and the next draw is tried.
"""
import argparse
import json
import os
import random
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path

import requests
import urllib.request
import http.cookiejar

BASE = "https://www.pornhub.com"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
DATA = Path.home() / ".hermes" / "data"
STATE = DATA / "ph_clips_state.jsonl"
CACHE = Path.home() / ".hermes" / "cache" / "ph-clips"
PENDING = CACHE / "pending.json"
APPROVED = Path(os.environ.get("PH_APPROVED_FILE", DATA / "ph_categories_approved.json"))
SERVE_DIR = Path(os.environ.get("PH_SERVE_DIR", "/tmp/reddit-watch-serve"))
ENV_FILE = Path(os.path.expanduser("~/.hermes/data/reddit-watch.env"))

_cj = http.cookiejar.CookieJar()
_opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(_cj))


def env():
    out = {}
    try:
        for line in ENV_FILE.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                out[k.strip()] = v.strip().strip('"').strip("'")
    except Exception:
        pass
    out.update({k: v for k, v in os.environ.items() if k.startswith(("CHATLYTICS_", "PH_"))})
    return out


def get(url, referer=None, timeout=40):
    req = urllib.request.Request(url, headers={
        "User-Agent": UA,
        "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        **({"Referer": referer} if referer else {}),
    })
    with _opener.open(req, timeout=timeout) as r:
        return r.read()


def log_event(**kw):
    DATA.mkdir(parents=True, exist_ok=True)
    kw["ts"] = int(time.time())
    with STATE.open("a") as f:
        f.write(json.dumps(kw) + "\n")


def seen_vkeys():
    done = set()
    if STATE.exists():
        for ln in STATE.read_text().splitlines():
            try:
                o = json.loads(ln)
            except Exception:
                continue
            if o.get("event") in ("sent", "attempted"):
                done.add(o.get("vkey"))
    return done


def load_approved():
    try:
        return [int(r["id"]) for r in json.loads(APPROVED.read_text())]
    except Exception:
        return [9]


def dur_secs(s):
    parts = [int(x) for x in s.strip().split(":")]
    while len(parts) < 3:
        parts.insert(0, 0)
    return parts[0] * 3600 + parts[1] * 60 + parts[2]


def discover(category=9, min_duration=10, pages=1):
    out, seen = [], set()
    for page in range(1, pages + 1):
        url = f"{BASE}/video?c={category}&o=mr&min_duration={min_duration}"
        if page > 1:
            url += f"&page={page}"
        html = get(url).decode("utf-8", "ignore")
        for b in re.split(r'<li class="pcVideoListItem', html)[1:]:
            vk = re.search(r'data-video-vkey="([a-z0-9]+)"', b)
            vid = re.search(r'data-video-id="(\d+)"', b)
            dur = re.search(r'<var class="duration">\s*([\d:]+)\s*</var>', b)
            ttl = re.search(r'href="/view_video\.php\?viewkey=[a-z0-9]+"\s+title="([^"]+)"', b)
            if not (vk and dur) or vk.group(1) in seen:
                continue
            seen.add(vk.group(1))
            out.append({"id": vid.group(1) if vid else None, "vkey": vk.group(1),
                        "dur": dur.group(1), "secs": dur_secs(dur.group(1)),
                        "title": (ttl.group(1).replace("&#039;", "'").replace("&amp;", "&")
                                  if ttl else "")})
        time.sleep(1.5)
    return out


def media_urls(vkey):
    html = get(f"{BASE}/view_video.php?viewkey={vkey}").decode("utf-8", "ignore")
    i = html.find('"mediaDefinitions"')
    if i < 0:
        raise RuntimeError("no mediaDefinitions on page")
    j = html.find("[", i)
    depth, end = 0, None
    for k in range(j, len(html)):
        if html[k] == "[":
            depth += 1
        elif html[k] == "]":
            depth -= 1
            if depth == 0:
                end = k + 1
                break
    defs = json.loads(html[j:end].replace("\\/", "/"))
    mp4 = [d for d in defs if d.get("format") == "mp4"]
    if not mp4:
        raise RuntimeError("no mp4 definitions")
    signer = mp4[0]["videoUrl"]
    if "get_media" in signer:
        raw = get(signer, referer=f"{BASE}/view_video.php?viewkey={vkey}")
        mp4 = json.loads(raw.decode("utf-8", "ignore"))
        if isinstance(mp4, dict):
            mp4 = mp4.get("mediaDefinitions") or []
    urls = {}
    for d in mp4:
        q = int(d.get("quality") or d.get("height") or 0)
        if d.get("format") == "mp4" and q:
            urls[q] = d["videoUrl"]
    if not urls:
        raise RuntimeError("no playable mp4 url")
    return urls


def cut(url, out_path, start, seconds, quality=720):
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
           "-user_agent", UA, "-referer", "https://www.pornhub.com/",
           "-ss", str(int(start)), "-t", str(int(seconds)), "-i", url,
           "-vf", f"scale='if(gt(ih,{quality}),-2,iw)':'if(gt(ih,{quality}),{quality},ih)'",
           "-c:v", "libx264", "-preset", "veryfast", "-crf", "28",
           "-maxrate", "900k", "-bufsize", "1800k", "-pix_fmt", "yuv420p",
           "-c:a", "aac", "-b:a", "96k", "-ac", "2",
           "-movflags", "+faststart", str(out_path)]
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"ffmpeg failed: {p.stderr.strip()[:400]}")


def probe(path):
    p = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration,size",
                        "-of", "json", str(path)], capture_output=True, text=True)
    d = json.loads(p.stdout or "{}").get("format", {})
    return float(d.get("duration") or 0), int(d.get("size") or 0)


def grab_one(category=None, min_duration=10, max_minutes=5, quality=720,
             pages=2, out_dir=None, max_source_min=60, seed=None):
    rnd = random.Random(seed)
    cats = [int(category)] if category else load_approved()
    if not category:
        rnd.shuffle(cats)
    done = seen_vkeys()
    pool, cands, cat_id = [], [], None
    for cid in cats[:10]:
        try:
            cands = discover(cid, min_duration, pages)
        except Exception:
            cands = []
        pool = [c for c in cands if c["vkey"] not in done
                and max_minutes * 60 + 20 <= c["secs"] <= max_source_min * 60]
        if pool:
            cat_id = cid
            break
    if not pool:
        raise RuntimeError("no fresh candidates in the first 10 categories drawn")
    rnd.shuffle(pool)
    errs = []
    for c in pool[:6]:
        try:
            urls = media_urls(c["vkey"])
            q = quality if quality in urls else max(urls)
            url = urls[q]
            target = max_minutes * 60
            span = c["secs"] - target
            start = rnd.randint(25, max(26, int(span - 15))) if span > 40 else 0
            out = Path(out_dir) if out_dir else CACHE
            out.mkdir(parents=True, exist_ok=True)
            f = out / f"ph_{int(time.time())}_{c['vkey'][:8]}.mp4"
            log_event(event="attempted", vkey=c["vkey"], category=cat_id,
                      start=start, target=target, title=c["title"])
            cut(url, f, start, target, quality)
            dur, size = probe(f)
            if size < 200_000 or dur < 30:
                raise RuntimeError(f"bad output dur={dur} size={size}")
            log_event(event="grabbed", vkey=c["vkey"], path=str(f), bytes=size)
            return {"vkey": c["vkey"], "category": cat_id, "title": c["title"],
                    "path": str(f), "dur": round(dur, 1), "bytes": size,
                    "source": c["dur"], "start": start}
        except Exception as e:
            errs.append(f"{c['vkey']}: {e}")
            log_event(event="grab_fail", vkey=c["vkey"], error=str(e)[:300])
    raise RuntimeError("all candidates failed:\n  " + "\n  ".join(errs))


def send(path, vkey):
    """Serve-copy send; returns (status, info). Deletes the serve copy on OK."""
    e = env()
    api = e.get("CHATLYTICS_API_BASE", "").rstrip("/") + "/api/v1/send"
    chat = e.get("PH_TARGET_CHAT", "")
    token = e.get("CHATLYTICS_BOT_TOKEN", "")
    serve_base = e.get("PH_SERVE_BASE", "").rstrip("/")
    if not (chat and token and serve_base):
        return "FAIL", "missing PH_TARGET_CHAT / CHATLYTICS_BOT_TOKEN / PH_SERVE_BASE"
    SERVE_DIR.mkdir(parents=True, exist_ok=True)
    dest = SERVE_DIR / (uuid.uuid4().hex + ".mp4")
    dest.write_bytes(Path(path).read_bytes())
    try:
        r = requests.post(api, json={"chatId": chat, "type": "video",
                                     "file": {"url": f"{serve_base}/{dest.name}"}},
                          headers={"Content-Type": "application/json",
                                   "Authorization": "Bearer " + token}, timeout=300)
        body = r.text or ""
        try:
            ok = bool(r.json().get("ok"))
        except Exception:
            ok = False
        if ok:
            dest.unlink(missing_ok=True)
            return "OK", body[:200]
        if "quiet hours" in body:
            return "QUIET", body[:200]
        return "FAIL", f"http={r.status_code} {body[:200]}"
    except Exception as ex:
        return "FAIL", f"{type(ex).__name__}: {ex}"


def flush(keep=False):
    if not PENDING.exists():
        print("PENDING empty")
        return 0
    items = json.loads(PENDING.read_text())
    left, ok = [], 0
    for n, g in enumerate(items):
        if not Path(g["path"]).is_file():
            continue
        status, info = send(g["path"], g["vkey"])
        print(f"FLUSH {g['vkey']} {status}")
        if status == "OK":
            ok += 1
            if not keep:
                Path(g["path"]).unlink(missing_ok=True)
        else:
            left.append(g)
            if status == "QUIET":
                left.extend(items[n + 1:])
                break
    PENDING.write_text(json.dumps(left, indent=1, ensure_ascii=False))
    print(f"FLUSH-DONE ok={ok} left={len(left)}")
    return 0 if not left else 1


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("discover", "grab", "run", "flush", "state"):
        s = sub.add_parser(name)
        s.add_argument("--category", type=int, default=0)
        s.add_argument("--min-duration", type=int, default=10)
        s.add_argument("--max-minutes", type=int, default=5)
        s.add_argument("--quality", type=int, default=720)
        s.add_argument("--pages", type=int, default=2)
        s.add_argument("--count", type=int, default=1)
        s.add_argument("--out-dir", default=None)
        s.add_argument("--json", action="store_true")
        s.add_argument("--send", action="store_true")
        s.add_argument("--keep", action="store_true")
        s.add_argument("--seed", type=int, default=None)
    a = ap.parse_args()

    if a.cmd == "discover":
        for r in discover(a.category or 9, a.min_duration, a.pages):
            print(f"{r['dur']:>6}  {r['vkey']}  {r['title'][:70]}")
        return
    if a.cmd == "flush":
        sys.exit(flush(a.keep))
    if a.cmd == "state":
        n = sum(1 for _ in STATE.read_text().splitlines()) if STATE.exists() else 0
        print(f"{STATE} rows={n} seen={len(seen_vkeys())}")
        return

    for i in range(a.count):
        g = grab_one(a.category, a.min_duration, a.max_minutes, a.quality,
                     a.pages, a.out_dir, seed=a.seed)
        print(f"GRABBED cat={g['category']} {g['dur']}s {g['bytes']/1e6:.1f}MB {g['title'][:60]}")
        if not a.send:
            print(json.dumps(g, indent=1))
            continue
        status, info = send(g["path"], g["vkey"])
        print(f"SEND {status} {info}")
        log_event(event=("sent" if status == "OK" else "send_" + status.lower()),
                  vkey=g["vkey"], status=status, bytes=g["bytes"])
        if status == "OK" and not a.keep:
            Path(g["path"]).unlink(missing_ok=True)
        elif status == "QUIET":
            CACHE.mkdir(parents=True, exist_ok=True)
            items = json.loads(PENDING.read_text()) if PENDING.exists() else []
            items.append({k: g.get(k) for k in ("vkey", "path", "title", "dur", "bytes")})
            PENDING.write_text(json.dumps(items, indent=1, ensure_ascii=False))
        if status == "FAIL":
            break
        if i < a.count - 1:
            time.sleep(15)


if __name__ == "__main__":
    main()
