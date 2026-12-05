#!/usr/bin/env python3
"""Reddit watcher v4 - fetches RSS, downloads media, sends to configured platforms.
Supports Telegram (via Bot API) and WhatsApp (via Chatlytics API).
Reads delivery config from reddit-watch-config.json."""
import json, os, re, subprocess, hashlib, sqlite3, time, html, random, sys, fcntl, shutil
from pathlib import Path
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit, quote  # v4.1 #0/#7

# v4.1 #0: every data/state/backup path hangs off REDDIT_WATCH_HOME (default = today's home)
HOME = Path(os.environ.get("REDDIT_WATCH_HOME", str(Path.home() / ".hermes")))
DRY = os.environ.get("REDDIT_WATCH_DRY") == "1"   # v4.1 #0: fetch+classify+select only, no sends
REDDIT_BASE = os.environ.get("REDDIT_BASE", "https://www.reddit.com")  # v4.1 #0
TG_API_BASE = os.environ.get("TG_API_BASE", "https://api.telegram.org")  # v4.1 #0
WATCH_FILE = str(HOME / "data/reddit-watch-list.json")  # v4.1 #0
SENT_FILE = str(HOME / "data/reddit-sent-posts.json")  # v4.1 #0
SENT_URLS_FILE = str(HOME / "data/reddit-sent-urls.json")  # v4.1 #0
LOCK_FILE = str(HOME / "data/reddit-watch.lock")  # v4.1 #0
CONFIG_FILE = str(HOME / "data/reddit-watch-config.json")  # v4.1 #0
DB_PATH = str(HOME / "data/reddit-media-hashes.db")  # v4.1 #0
RETRY_QUEUE_FILE = str(HOME / "data/reddit-watch-retry-queue.json")  # v4.1 #0
SUBCOUNT_FILE = str(HOME / "data/reddit-watch-subcounts.json")  # v4.1 #0
BACKLOG_FILE = str(HOME / "data/reddit-watch-backlog.json")          # v4.1 #3
FETCH_STATE_FILE = str(HOME / "data/reddit-watch-fetch-state.json")  # v4.1 #2
CHROME_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36"
# Rotating User-Agents — cycle through to avoid Reddit rate limiting
USER_AGENTS = [
    CHROME_UA,
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:135.0) Gecko/20100101 Firefox/135.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/150.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Safari/605.1.15",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:136.0) Gecko/20100101 Firefox/136.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:136.0) Gecko/20100101 Firefox/136.0",
]
_ua_index = 0
RSS_DELAY_MIN = 3.0  # minimum seconds between RSS fetches (with jitter up to RSS_DELAY_MAX)
RSS_DELAY_MAX = 7.0  # maximum seconds — simulates human browsing pace
TEMP_DIR = Path(os.environ.get("REDDIT_WATCH_TEMP", "/tmp/reddit_watch"))  # v4.1 #0
MAX_POSTS = 40               # per-tick attempt ceiling (dup rejects burn attempts); operator directive: more sent items per batch, was 25
SENT_CAP = 20000
HOURLY_LIMIT = 15
DAILY_LIMIT = 120            # rolling-24h media cap; operator directive, was 100. WA line cap is 207/day shared with sports/itinerary: keep >= 25 headroom
FALLBACK_HOURLY_LIMIT = 6    # failover-line failover caps (2026-11-20); keep the failover share small
FALLBACK_DAILY_LIMIT = 30
FALLBACK_ENV_FILE = HOME / "data/eyecandies-bot.env"  # OPTIONAL manual override token for the WA failover line; empty/absent = the primary bot token read live from ~/.hermes/config.yaml (operator directive)
FALLBACK_COUNTS_FILE = str(HOME / "data/reddit-watch-fallback-counts.json")  # fallback line has its OWN caps, tracked here (not rate_tracker)
SUB_DAILY_CAP = 5            # max posts per subreddit per day — diversity cap (operator, 2026-09-16)
SERVE_DIR = Path(os.environ.get("REDDIT_WATCH_SERVE_DIR", "/tmp/reddit-watch-serve"))  # v4.1 #0
SERVE_BASE_URL = os.environ.get("REDDIT_WATCH_SERVE_BASE", "http://localhost:8080")  # v4.1 #0
# v4.1 #2: fetch pacing / budget
FETCH_MIN_GAP = 65.0     # seconds between Reddit requests (v4.1 #2)
FETCH_BATCH = 18         # plain subs per multireddit request
FETCH_USER_MAX = 6       # u_ feeds per tick
FETCH_BUDGET_S = 25 * 60  # wall-clock budget for the whole fetch phase
# v4.1 #3: seen/charge ordering
# v4.1 #17: stale cutoff and send order are policy knobs (defaults, not decisions — operator has not answered)
def _env_float(name, default):
    try:
        return float(os.environ.get(name, "") or default)
    except ValueError:
        print(f"WARN: {name}={os.environ.get(name)!r} is not a number — using {default}")
        return default
STALE_HOURS = _env_float("REDDIT_WATCH_STALE_HOURS", 24)   # v4.1 #17 (Card A hard-coded 48)
BACKLOG_TTL_HOURS = 48
BACKLOG_MAX_ATTEMPTS = 5
ORDER = str(os.environ.get("REDDIT_WATCH_ORDER", "fair") or "fair").strip().lower()  # v4.1 #17; v4.2: default fair
if ORDER not in ("fair", "newest", "fifo"):
    print(f"WARN: REDDIT_WATCH_ORDER={ORDER!r} invalid — using 'fair'")
    ORDER = "fair"
VIDEO_FIRST = os.environ.get("REDDIT_WATCH_VIDEO_FIRST", "1") != "0"  # operator directive: clips before pictures in the send order
# Truly random pick: newest-first rewarded the same subs every tick. With RANDOM_PICK the
# order is: shuffle inside each subreddit, then one random post per sub per pass.
# REDDIT_WATCH_RANDOM=0 restores the newest-first / fair order.
RANDOM_PICK = os.environ.get("REDDIT_WATCH_RANDOM", "1") != "0"
VIDEO_TYPES = ("video", "redgifs", "vreddit", "gif")  # playable-clip media types (gif -> mp4 at WA send time)
# v4.1 #15: a u_ feed answering 403/404 is dead for this many hours (skipped, not a request)
DEAD_FEED_HOURS = 24.0
# v4.1 #16: window metric — warn when a full feed window (100 entries) is younger than this
WINDOW_WARN_ENTRIES = 100
WINDOW_WARN_MIN_AGE = 90   # minutes

# ─── fastdup near-dup detection (2026-08-13) ───────────────────────────
FASTDUP_PY = os.environ.get("REDDIT_WATCH_FASTDUP_PY", os.path.expanduser("~/.venvs/fastdup/bin/python"))  # v4.1 #0
FASTDUP_CHECK = str(Path(__file__).resolve().parent / "reddit-fastdup-check.py")
FASTDUP_GALLERY_DIR = str(HOME / "data/reddit-fastdup-gallery")  # v4.1 #0
FASTDUP_THRESHOLD = 0.92   # similarity (1.0 = identical); pairs >= this are dups
FASTDUP_MAX_GALLERY = 800  # keep newest N gallery thumbs
FASTDUP_TIMEOUT = 600
PENDING_IMAGES = []        # static images deferred for end-of-run fastdup batch check

if not DRY:  # v4.1 #0: a dry run creates nothing outside the scratch home
    TEMP_DIR.mkdir(parents=True, exist_ok=True)
    SERVE_DIR.mkdir(parents=True, exist_ok=True)

# ─── Load Config ────────────────────────────────────────────────────────
def load_config():
    default = {
        "delivery": [{"platform": "telegram", "enabled": True, "chat_id": "-1003730075054", "topic_id": "11292"}],
        "chatlytics": {"base_url": "http://127.0.0.1:8050", "api_key": ""}
    }
    if not Path(CONFIG_FILE).exists():
        return default
    try:
        cfg = json.loads(Path(CONFIG_FILE).read_text())
        return cfg
    except: return default

CFG = load_config()

# ─── Skip Users ─────────────────────────────────────────────────────────
SKIP_USERS_FILE = str(HOME / "data/reddit-skip-users.json")  # v4.1 #0
SKIP_USERS = set()
if Path(SKIP_USERS_FILE).exists():
    try:
        SKIP_USERS = set(u.lower() for u in json.loads(Path(SKIP_USERS_FILE).read_text()))
    except: pass
print(f"Skipping users: {sorted(SKIP_USERS)}")

# ─── Platform Initialization ────────────────────────────────────────────
# Telegram
TG_CHAT_ID = None
TG_TOPIC_ID = None
TG_API = None
for d in CFG.get("delivery", []):
    if d.get("platform") == "telegram" and d.get("enabled"):
        TG_CHAT_ID = d.get("chat_id")
        TG_TOPIC_ID = d.get("topic_id")
        break
if TG_CHAT_ID:
    _ENV_PATH = HOME / ".env"  # v4.1 #0
    _BOT_TOKEN = None
    if _ENV_PATH.exists():
        for _line in _ENV_PATH.read_text("utf-8").splitlines():
            _s = _line.strip()
            if _s.startswith("TELEGRAM_BOT_TOKEN=") and not _s.startswith("#"):
                _BOT_TOKEN = _s.split("=", 1)[1].strip().strip("\"'")
                break
    BOT_TOKEN = _BOT_TOKEN
    if BOT_TOKEN:
        TG_API = f"{TG_API_BASE}/bot{BOT_TOKEN}"  # v4.1 #0
    else:
        print("WARN: Telegram delivery enabled but no TELEGRAM_BOT_TOKEN in .env")

# WhatsApp
WA_CHAT_ID = None
WA_API = None
WA_BOT_TOKEN = None
for d in CFG.get("delivery", []):
    if d.get("platform") == "whatsapp" and d.get("enabled"):
        WA_CHAT_ID = d.get("chat_id")
        break
# Read bot token from .env file
WA_ENV_PATH = HOME / "data/reddit-watch.env"  # v4.1 #0
if WA_ENV_PATH.exists():
    for _line in WA_ENV_PATH.read_text().splitlines():
        _s = _line.strip()
        if _s.startswith("CHATLYTICS_BOT_TOKEN=") and not _s.startswith("#"):
            WA_BOT_TOKEN = _s.split("=", 1)[1].strip().strip("\"'")
            break
if WA_CHAT_ID:
    cl = CFG.get("chatlytics", {})
    if cl.get("base_url") and WA_BOT_TOKEN:
        WA_API = {"base_url": cl["base_url"], "bot_token": WA_BOT_TOKEN}

print(f"Delivery: TG={'ON' if TG_API else 'OFF'} WA={'ON' if WA_API else 'OFF'}")

# ─── WA failover line (operator directive: the failover line) ──────────────────
# Two lines serve <target group>: the eye-candies bot (primary) and the failover line
# (MAIN token, logan session). Cap overflow AND hard pairing refusals
# (bot_unpaired) fail over to the failover line, bounded by its own small caps
# (FALLBACK_*_LIMIT) because that line has the 2026-11-15 offence record.
WA_FB_TOKEN = None   # lazy-loaded failover line token; "" = lookup found nothing
WA_OVERFLOW = False  # True while primary WA caps are exhausted and WA sends route via the failover line

# ─── Helper Functions ───────────────────────────────────────────────────

def jload(p):
    with open(p) as f: return json.load(f)

def jsave(p, d):
    with open(p, 'w') as f: json.dump(d, f, indent=2)

def norm_id(raw):
    s = raw.strip()
    while s.startswith("t3_t3_"): s = s[6:]
    while s.startswith("t3_"): s = s[3:]
    while s.startswith("t1_"): s = s[3:]
    return s

def curl_get(url, t=30):
    """HTTP GET via python-requests (2026-08-14 swap, operator-approved).
    Experiment proved requests gets 200 on Reddit RSS where curl gets 429
    (same UA, same minute) — TLS fingerprint difference. Keep jittered pacing."""
    global _ua_index
    url = map_url(url)  # v4.1 #0
    _ua_index = (_ua_index + 1) % len(USER_AGENTS)
    ua = USER_AGENTS[_ua_index]
    try:
        import requests
        resp = requests.get(url, headers={"User-Agent": ua}, timeout=t)
        code = resp.status_code
        if code >= 400 or not resp.content:
            print(f"  curl_get {code}: {url[:80]}")
            return ""
        return resp.content.decode("utf-8", "replace")
    except Exception as e:
        print(f"  curl_get EXC {type(e).__name__}: {url[:80]}")
        return ""

# v4.1 #0: ONE helper redirects media / redgifs / v.redd.it requests to a localhost mock
# (REDDIT_WATCH_HOST_MAP = JSON {"i.redd.it": "http://127.0.0.1:8081"}); unset = no-op.
def map_url(url):
    raw = os.environ.get("REDDIT_WATCH_HOST_MAP")
    if not raw:
        return url
    try:
        hm = {str(k).lower(): v for k, v in json.loads(raw).items()}
        sp = urlsplit(url)
        base = hm.get((sp.hostname or "").lower())
        if not base:
            return url
        bp = urlsplit(base)
        return urlunsplit((bp.scheme, bp.netloc, bp.path.rstrip("/") + sp.path, sp.query, sp.fragment))
    except Exception:
        return url

# v4.1 #1/#2: RSS via requests only (dead fallback tiers and .json endpoints removed),
# stable browser UA, >= FETCH_MIN_GAP seconds between Reddit requests.
_FETCH = {"next_ok": 0.0, "last_code": 0}   # monotonic time gate + last HTTP status (v4.1 #15 reads it)

def reddit_get(url, timeout=30):
    """One paced Reddit GET. Returns (status_code, text, ratelimit_reset_seconds_or_None).
    status_code 0 = transport error."""
    wait = _FETCH["next_ok"] - time.monotonic()
    if wait > 0:
        time.sleep(wait)
    code, text, reset = 0, "", None
    try:
        import requests  # v4.1 #1
        resp = requests.get(url, headers={"User-Agent": CHROME_UA,
                                          "Accept": "application/atom+xml,application/xml;q=0.9,*/*;q=0.8"},
                            timeout=timeout)
        code = resp.status_code
        text = resp.content.decode("utf-8", "replace") if resp.content else ""
        try: reset = float(resp.headers.get("x-ratelimit-reset"))
        except (TypeError, ValueError): reset = None
    except Exception as e:
        print(f"  reddit_get EXC {type(e).__name__}: {url[:80]}")  # v4.1 #2
    _FETCH["last_code"] = code   # v4.1 #15: fetch_all marks 403/404 u_ feeds dead
    gap = FETCH_MIN_GAP
    if reset is not None and reset + 2 > gap:
        gap = reset + 2
    _FETCH["next_ok"] = time.monotonic() + gap
    if code != 200:
        print(f"  reddit_get {code}: {url[:80]}")
    return code, text, reset

def fetch_feed(url, deadline):
    """One feed fetch: paced, with exactly one retry after HTTP 429.
    Returns (text_or_None, requests_made)."""
    n = 0
    for attempt in (0, 1):
        if time.monotonic() >= deadline:
            print("  fetch budget exhausted")
            return None, n
        code, text, reset = reddit_get(url)
        n += 1
        if code == 200 and text.strip():
            return text, n
        if code == 429 and attempt == 0:
            slp = (reset + 2) if reset is not None else 65
            if time.monotonic() + slp > deadline:
                print("  429 and no budget left to wait")
                return None, n
            print(f"  429: sleeping {slp:.0f}s, one retry")
            time.sleep(slp)
            _FETCH["next_ok"] = time.monotonic()   # the sleep already served the wait
            continue
        break
    return None, n

def curl_dl(url, out, t=60):
    global _ua_index
    url = map_url(url)  # v4.1 #0
    _ua_index = (_ua_index + 1) % len(USER_AGENTS)
    ua = USER_AGENTS[_ua_index]
    r = subprocess.run(["curl","-sSL","--fail","--max-time",str(t),
                        "-H",f"User-Agent: {ua}",
                        "-w","%{http_code}",
                        "-o",str(out),url],
                       capture_output=True, text=True, timeout=t+5)
    if r.returncode != 0:
        http_code = r.stdout.strip()
        print(f"  curl_dl {http_code}: {url[:80]}" + (f" ({r.stderr[:100]})" if r.stderr else ""))
        return False
    return True

def sha256f(p):
    h = hashlib.sha256()
    with open(p,'rb') as f:
        for chunk in iter(lambda: f.read(65536), b''): h.update(chunk)
    return h.hexdigest()

def is_placeholder(p):
    s = os.path.getsize(p)
    if s > 1200 or s == 0: return False
    with open(p,'rb') as f: head = f.read(20)
    return head.startswith(b'\x89PNG') or head.startswith((b'<?xml', b'<html', b'<!DOC', b'<Error'))

def valid_media(p):
    """True if p is a playable media file (ffprobe reads a duration). Guards against
    truncated re-encodes that make the platform 502 on send (2026-10-21)."""
    try:
        if not p or not os.path.exists(str(p)) or os.path.getsize(str(p)) == 0:
            return False
        r = subprocess.run(["ffprobe","-v","error","-show_entries","format=duration",
                            "-of","default=noprint_wrappers=1:nokey=1",str(p)],
                           capture_output=True, text=True, timeout=20)
        if r.returncode != 0:
            return False
        try:
            return float((r.stdout or "").strip()) > 0
        except ValueError:
            return False
    except Exception:
        return False

def bin_decode(title):
    if not title or len(title) < 5: return title
    bits = sum(1 for c in title if c in '01 ')
    if bits / len(title) < 0.8: return title
    parts = title.strip().split()
    chars = []
    for p in parts:
        if len(p) >= 8 and all(c in '01' for c in p):
            n = int(p[:8], 2)
            chars.append(chr(n) if 32 <= n < 127 else '?')
        else:
            chars.append(' ')
    return ''.join(chars).strip() or title

# ─── Telegram Delivery ──────────────────────────────────────────────────

def tg_send(fp, caption):
    if not TG_API: return False
    ext = os.path.splitext(fp)[1].lower()
    # Send ALL video-like files as animations (autoplay, loop — GIF-like behavior).
    # Telegram accepts MP4/WebM for sendAnimation just fine.
    endpoint = "sendAnimation" if ext in ('.gif','.mp4','.webm') else "sendPhoto"
    media_field = "animation" if endpoint=="sendAnimation" else "photo"
    # v4.1 #12: requests multipart instead of curl argv — a caption starting with
    # '@' or '<' is pure form data and can never be read as a local file.
    import requests
    data = {"chat_id": str(TG_CHAT_ID), "caption": caption}
    if TG_TOPIC_ID is not None:
        data["message_thread_id"] = str(TG_TOPIC_ID)
    for attempt in range(3):
        r = None
        try:
            with open(fp, "rb") as fh:
                r = requests.post(f"{TG_API}/{endpoint}", data=data,
                                  files={media_field: (os.path.basename(fp), fh)}, timeout=60)
            resp = json.loads(r.text)
            if resp.get("ok"): return True
            if resp.get("error_code")==429:
                rt = resp.get("parameters",{}).get("retry_after",5)
                print(f"  429: wait {rt}s"); time.sleep(rt); continue
            print(f"  TG err: {resp.get('description','?')}")
            return False
        except: print(f"  TG parse: {(r.text if r is not None else '')[:150]}"); return False
    return False

# ─── WhatsApp Delivery (via Chatlytics API) ─────────────────────────────

def gif_to_mp4(gif_path):
    """Convert an animated GIF to mp4 (h264 / yuv420p / even dims / faststart).
    WhatsApp renders GIFs sent as type:"image" as a static first frame, so
    clips must go out as type:"video" mp4s (fix 2026-09-13, serials #336257)."""
    import uuid
    for vf in ("scale='min(2000,iw)':'min(2000,ih)':force_original_aspect_ratio=decrease,pad=ceil(iw/2)*2:ceil(ih/2)*2",
               "scale=trunc(iw/2)*2:trunc(ih/2)*2"):
        out = TEMP_DIR / f"wagif_{uuid.uuid4().hex}.mp4"
        try:
            r = subprocess.run(["ffmpeg","-y","-i",str(gif_path),"-c:v","libx264","-crf","28",
                "-pix_fmt","yuv420p","-movflags","+faststart","-vf",vf,"-threads","2",str(out)],
                capture_output=True, timeout=120)
        except Exception as e:
            print(f"  gif->mp4 exc: {e}"); continue
        if out.exists() and os.path.getsize(out) > 0:
            return out
        print(f"  gif->mp4 err: {r.stderr[-160:] if r.stderr else '(none)'}")
    return None


def wa_fallback_token():
    """WA failover line token (lazy; "" once a lookup found nothing).
    operator directive: two lines serve <target group> — the eye-candies bot (primary)
    and the primary token. Resolution: optional manual override in
    FALLBACK_ENV_FILE, else the primary bot token read live from
    ~/.hermes/config.yaml (same parse as chatlytics_send_main.py — single
    source of truth, no second copy of the secret on disk)."""
    global WA_FB_TOKEN
    if WA_FB_TOKEN is None:
        tok = ""
        try:
            for line in FALLBACK_ENV_FILE.read_text().splitlines():
                s = line.strip()
                if s.startswith("CHATLYTICS_EYECANDIES_BOT_TOKEN=") and not s.startswith("#"):
                    tok = s.split("=", 1)[1].strip().strip("\"'")
                    break
        except Exception:
            tok = ""
        if not tok:
            try:
                import yaml
                cfg = yaml.safe_load(open(Path.home() / ".hermes" / "config.yaml"))
                tok = (cfg.get("platforms", {}).get("chatlytics", {})
                         .get("extra", {}).get("bot_token")) or ""
            except Exception:
                tok = ""
        if tok and WA_API and tok == WA_API["bot_token"]:
            tok = ""  # degenerate: override duplicates the primary — no second line
        WA_FB_TOKEN = tok
    return WA_FB_TOKEN

def wa_current_token():
    """Bearer token for the next WA send: the fallback bot while in overflow mode."""
    tok = wa_fallback_token()
    if WA_OVERFLOW and tok:
        return tok
    return WA_API["bot_token"]

def wa_fallback_room():
    """Remaining failover-line budget as a status string, or None if unavailable/exhausted.
    The failover line has its OWN small caps (FALLBACK_*_LIMIT) — it is the
    restricted line (offence record), so its reddit share stays deliberately tiny."""
    tok = wa_fallback_token()
    if not tok or not WA_API or tok == WA_API["bot_token"]:
        return None
    now = datetime.now()
    hkey, dkey = now.strftime("%Y-%m-%dT%H"), now.strftime("%Y-%m-%d")
    try:
        data = jload(FALLBACK_COUNTS_FILE)
    except Exception:
        data = {}
    if not isinstance(data, dict):
        data = {}
    hourly = int(data.get("hourly", 0)) if data.get("hour") == hkey else 0
    daily = int(data.get("daily", 0)) if data.get("day") == dkey else 0
    if hourly >= FALLBACK_HOURLY_LIMIT or daily >= FALLBACK_DAILY_LIMIT:
        return None
    return f"{hourly}/{FALLBACK_HOURLY_LIMIT} hourly, {daily}/{FALLBACK_DAILY_LIMIT} daily"

def wa_fallback_count():
    """Record one fallback-line send in its own counter file (NOT rate_tracker — independent lines)."""
    now = datetime.now()
    hkey, dkey = now.strftime("%Y-%m-%dT%H"), now.strftime("%Y-%m-%d")
    try:
        data = jload(FALLBACK_COUNTS_FILE)
    except Exception:
        data = {}
    if not isinstance(data, dict):
        data = {}
    if data.get("hour") != hkey:
        data["hour"], data["hourly"] = hkey, 0
    if data.get("day") != dkey:
        data["day"], data["daily"] = dkey, 0
    data["hourly"] = int(data.get("hourly", 0)) + 1
    data["daily"] = int(data.get("daily", 0)) + 1
    try:
        tmp = FALLBACK_COUNTS_FILE + ".tmp"
        with open(tmp, "w") as fh:
            fh.write(json.dumps(data))
        os.replace(tmp, FALLBACK_COUNTS_FILE)
    except Exception as e:
        print(f"  fallback count err: {e}")

def wa_try_fallback(payload):
    """One-shot failover of the same payload to the failover line (MAIN token).
    True only on an explicit ok ack; one attempt, no retries — a refused failover
    leaves the caller's normal cap_reached/requeue path intact."""
    tok = wa_fallback_token()
    if not tok or not WA_API or tok == wa_current_token():
        return False
    try:
        import requests
        r = requests.post(f"{WA_API['base_url']}/api/v1/send", json=payload,
                          headers={"Content-Type": "application/json",
                                   "Authorization": "Bearer " + tok},
                          timeout=90)
        body = r.text or ""
        if body.lstrip().startswith("{"):
            resp = json.loads(body)
            if resp.get("ok"):
                print("  WA failover: primary line refused — sent via the failover line")
                return True
            print(f"  WA failover refused: {str(resp.get('error', resp.get('message', body[:80])))[:80]}")
    except Exception as e:
        print(f"  WA failover exc: {e}")
    return False

def wa_send(url, caption, is_video=False, local_file=None):
    """Send media to WhatsApp via Chatlytics cloud API.
    When local_file is provided, copy to local serve dir and send the
    self-hosted public URL instead of the original Reddit URL."""
    if not WA_API: return False
    media_type = "video" if is_video else "image"

    # GIFs sent as type:"image" arrive as a static first frame on WhatsApp.
    # Convert to mp4 so they go out as playable clips (fix 2026-09-13).
    conv_path = None
    if local_file and os.path.exists(str(local_file)) and str(local_file).lower().endswith('.gif'):
        conv_path = gif_to_mp4(local_file)
        if conv_path:
            print(f"  gif->mp4 for WhatsApp ({os.path.getsize(conv_path)}b)")
            local_file = str(conv_path)
        else:
            print(f"  gif->mp4 failed - sending as image (static)")

    # Override media_type based on actual file when available
    # RSS-extracted type can be wrong (e.g. GIF/Image that's actually video)
    if local_file and os.path.exists(local_file):
        actual_ext = os.path.splitext(local_file)[1].lower()
        if actual_ext in ('.mp4', '.webm', '.mov'):
            media_type = "video"
        elif actual_ext in ('.jpg', '.jpeg', '.png', '.gif'):
            media_type = "image"

    # For files with a local copy: serve locally, use self-hosted URL
    send_url = url
    if local_file and os.path.exists(local_file):
        fsize = os.path.getsize(local_file)
        ext = os.path.splitext(local_file)[1].lower() or '.mp4'
        import uuid
        token_name = f"{uuid.uuid4().hex}{ext}"
        dest = SERVE_DIR / token_name
        try:
            import shutil
            shutil.copy2(local_file, dest)
            send_url = f"{SERVE_BASE_URL}/{token_name}"
            print(f"  Served {fsize}b at {send_url}")
        except Exception as e:
            print(f"  Serve copy err: {e}")
    if conv_path:
        try: conv_path.unlink()
        except: pass

    # Send via Chatlytics API
    # v4.1 #12: requests.post(json=..., headers=...) instead of curl argv —
    # the Bearer token and the caption never appear in any process argument list.
    payload = {"chatId": WA_CHAT_ID, "type": media_type,
               "file": {"url": send_url},
               "caption": caption[:1024]}
    import requests
    saw_burst_cap = False
    saw_garbage = False  # non-JSON/empty response = gateway/API outage, not a real rejection
    for attempt in range(3):
        try:
            r = requests.post(f"{WA_API['base_url']}/api/v1/send", json=payload,
                              headers={"Content-Type": "application/json",
                                       "Authorization": "Bearer " + wa_current_token()},
                              timeout=90)
            body = r.text or ""
            if not body or not body.lstrip().startswith("{"):
                # Empty/non-JSON body = gateway error page (502/504) — treat as transient outage, not rejection
                saw_garbage = True
                print(f"  WA non-JSON response (len={len(body)}) — API outage, retrying")
                time.sleep(5)
                continue
            resp = json.loads(body)
            if resp.get("ok"): return True   # v4.1 #12: requests raise on transport errors; no exit code to check
            err_msg = resp.get("error", resp.get("message", body[:100]))   # v4.1 #12: r.text, not r.stdout
            print(f"  WA err: {err_msg[:80]}")
            # Detect mimicry blocks — signal caller to enqueue for retry
            err_str = str(err_msg)
            if "quiet hours" in err_str.lower() or "Inside quiet hours" in err_str:
                print(f"  WA quiet hours — will retry later")
                return "quiet_hours"
            if "unpaired" in err_str.lower() or "listener" in err_str.lower():
                # Hard authority refusal (grant lapse -> bot_unpaired, listener mode) —
                # retrying THIS line cannot help. One failover attempt on the failover line
                # (operator directive: two lines serve <target group>; the 2026-11-20 grant
                # lapse sat unhandled for days because failover only covered caps).
                print(f"  WA hard refusal ({err_str[:40]}) — failing over to the failover line")
                if wa_try_fallback(payload):
                    return True
                return False
            if "hourly cap" in err_str.lower():
                # Mimicry media hourly cap — retrying won't help on THIS bot (cap window ~1h);
                # operator directive: one failover attempt on the eye-candies fallback bot first.
                print(f"  WA mimicry hourly cap — trying eye-candies fallback, else requeue")
                if wa_try_fallback(payload):
                    return True
                return "cap_reached"
            if "daily cap" in err_str.lower():
                # Platform DAILY cap exhausted (e.g. 207/207) — blocks until reset.
                # Requeue like the hourly cap, but surface it once via the wrapper
                # (fail-style line so the cron alert tells operator the quota is gone).
                print(f"  wa: FAIL (platform DAILY cap exhausted — {err_str.split('(',1)[-1].rstrip(')')}; posts auto-requeue till reset)")
                print(f"  WA mimicry daily cap — trying eye-candies fallback, else requeueing until reset")
                if wa_try_fallback(payload):
                    return True
                return "cap_reached"
            if "burst cap" in err_str.lower():
                saw_burst_cap = True
        except Exception as e: print(f"  WA exc: {e}")
        time.sleep(2)
    if saw_burst_cap:
        print(f"  WA burst cap persisted after retries — will requeue")
        return "cap_reached"
    if saw_garbage:
        print(f"  WA API outage persisted through retries — will requeue")
        return "api_outage"
    return False

# ─── Omnichannel Delivery ───────────────────────────────────────────────

def deliver(media_url, local_file=None, caption="", is_video=False):
    """Deliver media to all enabled platforms."""
    results = []
    # Telegram: must use local file
    if TG_API and local_file and os.path.exists(local_file):
        r = tg_send(local_file, caption)
        results.append(("tg", r))
    # WhatsApp: prefer local file (base64) when available — Reddit DASH URLs don't work
    if WA_API and (media_url or local_file):
        r = wa_send(media_url, caption, is_video=is_video, local_file=local_file)
        results.append(("wa", r))
    return results

# ─── Media Resolution ───────────────────────────────────────────────────

# v4.1 #10: best CMAF variant at or under this many bytes (platform caps at 50 MiB)
CMAF_MAX_BYTES = 45 * 1024 * 1024

def http_head_len(url, t=15):
    """v4.1 #10: Content-Length of a media URL via HEAD (None = unknown/absent).
    Goes through map_url() like every outbound media request."""
    try:
        import requests
        r = requests.head(map_url(url), headers={"User-Agent": CHROME_UA},
                          timeout=t, allow_redirects=True)
        if r.status_code == 200:
            cl = r.headers.get("Content-Length")
            if cl and str(cl).isdigit(): return int(cl)
    except Exception:
        pass
    return None

def parse_dash_mpd(mpd_text):
    """v4.1 #10: parse a v.redd.it DASHPlaylist.mpd. Returns (video_variants, audio_name):
    video_variants = [(height, filename), ...] best-first; audio_name = BaseURL entry or None."""
    vids, audio = [], None
    for b in re.findall(r'<BaseURL>([^<]+)</BaseURL>', mpd_text or ""):
        b = html.unescape(b.strip())
        m = re.match(r'(?:CMAF|DASH)_(\d+)\.mp4$', b, re.I)
        if m:
            vids.append((int(m.group(1)), b)); continue
        if "AUDIO" in b.upper():
            audio = b
    vids.sort(key=lambda t: -t[0])
    return vids, audio

def resolve_vreddit(url, subreddit_hint=None):
    """v4.1 #10c: v.redd.it without the .json API — DASHPlaylist.mpd lists the CMAF
    variants; pick the best one at or under CMAF_MAX_BYTES (HEAD Content-Length),
    and hand back the listed audio for the caller to mux. The old DASH_<n> /
    DASH_AUDIO_128 naming stays as a fallback. None = backlog, never a crash."""
    try:
        vid = url.rstrip('/').split('/')[-1].split('?')[0]
        base = f"https://v.redd.it/{vid}/"
        d = curl_get(base + "DASHPlaylist.mpd", 15)
        if d:
            vids, audio = parse_dash_mpd(d)
            fallback = None
            for _height, name in vids:
                u = base + name
                size = http_head_len(u)
                if size is None:
                    if fallback is None: fallback = u   # unverifiable: keep as last resort
                    continue
                if size <= CMAF_MAX_BYTES:
                    print(f"  DASH: {name} ({size}b) chosen")
                    return (u, (base + audio) if audio else None)
            if fallback:
                print(f"  DASH: no sized variant at/below {CMAF_MAX_BYTES}b — falling back to {fallback.rsplit('/',1)[-1]}")
                return (fallback, (base + audio) if audio else None)
            return None
        # old DASH_<n> naming as fallback (HEAD-probe a few, best first)
        for n in (1080, 720, 480, 360):
            u = f"{base}DASH_{n}.mp4"
            if http_head_len(u) is not None:
                return (u, f"{base}DASH_AUDIO_128.mp4")
    except Exception as e:
        print(f"  resolve_vreddit err: {e}")
    return None

def resolve_gallery(url, subreddit_hint=None, thumb=None, post_id=None):
    """v4.1 #10b: deliver ALL gallery media items.
    RSS <media:thumbnail> gives only the cover. .json endpoints are dead (403).
    Arctic Shift archive is the fallback source for full gallery_data + media_metadata.
    Returns list of i.redd.it URLs (cover first, then any additional gallery items)."""
    imgs = []
    try:
        m = re.match(r'https?://preview\.redd\.it/([^?/&]+)', (thumb or "").strip(), re.I)
        if m:
            imgs.append(f"https://i.redd.it/{m.group(1)}")
    except Exception as e:
        print(f"  resolve_gallery cover err: {e}")
    # v4.1 #XX: try Arctic Shift for remaining gallery items (.json is dead)
    if post_id and subreddit_hint:
        extra = arctic_shift_gallery_urls(subreddit_hint, post_id)
        for u in extra:
            if u not in imgs:
                imgs.append(u)
    if not imgs:
        return []
    return imgs


def arctic_shift_gallery_urls(subreddit, post_id):
    """Fetch all gallery media URLs for a post from Arctic Shift archive.
    .json endpoints are dead (403); Arctic Shift is the fallback source
    for gallery_data + media_metadata when RSS only gives the cover.
    Returns list of i.redd.it URLs, or [] on failure."""
    try:
        after = int(time.time()) - 7 * 86400  # 7 days ago
        url = f"https://arctic-shift.photon-reddit.com/api/posts/search?subreddit={subreddit}&sort=asc&after={after}&limit=100"
        txt = curl_get(url, 20)
        if not txt:
            return []
        data = json.loads(txt)
        posts = data.get("data", [])
        for p in posts:
            if p.get("id") == post_id:
                gallery_data = p.get("gallery_data", {})
                media_metadata = p.get("media_metadata", {})
                urls = []
                for item in gallery_data.get("items", []):
                    media_id = item.get("media_id")
                    md = media_metadata.get(media_id, {})
                    s = md.get("s", {})
                    u = s.get("u", "")
                    if u:
                        u = u.replace("preview.redd.it", "i.redd.it")
                        urls.append(u)
                return urls
    except Exception as e:
        print(f"  arctic_shift_gallery err: {e}")
    return []

# ─── Arctic Shift feed fallback (2026-11-18, operator-approved) ─────────────
# Reddit's RSS serving 404s platform-wide (combos AND single subs; body is an
# Atom "Not Found" stub pointing at rss.reddit.com). The Arctic Shift archive
# re-serves the same posts, independent of Reddit's rate limits. Best-effort:
# a miss never blocks the batch, and the sub stays in stats["failed"] so the
# failed-first retry keeps trying RSS first on later ticks.
ARCTIC_FEED_MAX = int(os.environ.get("ARCTIC_FEED_MAX", "150"))   # subs per tick
# Reddit RSS answers 404/429 from many hosts; keep this above the watch-list size
# so every RSS-failed sub is covered by the archive each tick.
ARCTIC_FEED_FALLBACK = os.environ.get("ARCTIC_FEED_FALLBACK", "1") != "0"

def _arctic_html(p):
    """Synthetic RSS-content HTML that hits extract_media_from_html patterns.
    Empty string for text/self/stickied posts (downstream settles them nomedia,
    same as the RSS path)."""
    link = "https://www.reddit.com" + (p.get("permalink") or "")
    anchors = [f'<a href="{html.escape(link, quote=True)}">[link]</a>']
    if str(p.get("stickied", "")).lower() == "true":
        return ""
    dest = (p.get("url_overridden_by_dest") or p.get("url") or "").strip()
    pid = html.escape(str(p.get("id") or ""), quote=True)
    if dest.startswith("https://i.redd.it/"):
        anchors.append(f'<a href="{html.escape(dest.split("?")[0], quote=True)}">[link]</a>')
    elif re.match(r"https?://[a-z0-9]+\.l3n\.co/", dest, re.I):
        anchors.append(f'<a href="{html.escape(dest.split("?")[0], quote=True)}">[link]</a>')
    elif re.match(r"https?://(?:[a-z0-9]+\.)?redgifs\.com/(?:watch|ifr)/", dest, re.I) or \
            dest.startswith("https://i.redgifs.com/"):
        anchors.append(f'<a href="{html.escape(norm_redgifs(dest), quote=True)}">[link]</a>')
    elif "v.redd.it" in dest:
        anchors.append(f'<a href="https://v.redd.it/{pid}">[link]</a>')
    elif p.get("is_gallery") or p.get("gallery_data"):
        anchors.append(f'<a href="https://www.reddit.com/gallery/{pid}">[link]</a>')
    else:
        try:
            rv = ((p.get("secure_media") or {}).get("reddit_video") or {})
            if rv.get("fallback_url") and "v.redd.it" in rv["fallback_url"]:
                anchors.append(f'<a href="https://v.redd.it/{pid}">[link]</a>')
        except Exception:
            pass
        for md in ((p.get("media_metadata") or {}).values()):
            u = ((md.get("s") or {}).get("u") or "")
            if u.startswith("https://preview.redd.it/"):
                anchors.append(f'<a href="{html.escape(u.replace("preview.redd.it", "i.redd.it").split("?")[0], quote=True)}">[link]</a>')
    return " ".join(dict.fromkeys(anchors))

def arctic_feed_entries(names, deadline):
    """Recent posts per sub from the Arctic Shift archive, shaped exactly like
    parse_feed entries. Returns (entries, fetched_names). Never raises."""
    got, done = [], []
    low = {n.lower(): n for n in names}
    after = int(time.time()) - int(STALE_HOURS * 3600)
    for sub in names:
        if time.monotonic() >= deadline:
            break
        try:
            url = (f"https://arctic-shift.photon-reddit.com/api/posts/search"
                   f"?subreddit={sub}&sort=asc&after={after}&limit=100")
            txt = curl_get(url, 20)
            posts = json.loads(txt).get("data", []) if txt else []
            fresh = 0
            for p in posts:
                pid = norm_id(str(p.get("id") or ""))
                if not pid:
                    continue
                if str(p.get("stickied", "")).lower() == "true":
                    continue
                try:
                    c_utc = float(p.get("created_utc") or 0)
                except (TypeError, ValueError):
                    c_utc = 0.0
                if c_utc and (time.time() - c_utc) > STALE_HOURS * 3600:
                    continue
                body = _arctic_html(p)
                if not body:
                    continue
                fresh += 1
                got.append({
                    "id": pid,
                    "title": html.unescape(str(p.get("title") or "")).strip() or "Untitled",
                    "author": html.unescape(str(p.get("author") or "unknown")) or "unknown",
                    "link": "https://www.reddit.com" + (p.get("permalink") or ""),
                    "html": body,
                    "updated": datetime.fromtimestamp(c_utc or time.time(), timezone.utc).isoformat(),
                    "subreddit": low.get(str(p.get("subreddit") or "").lower(), str(p.get("subreddit") or sub)),
                    "thumb": (p.get("thumbnail") or "") if str(p.get("thumbnail") or "").startswith("https://preview.redd.it/") else "",
                })
            done.append(sub)
            print(f"  arctic: {sub} -> {fresh} candidate(s) of {len(posts)} archived")
            time.sleep(1.0)   # community archive — stay polite
        except Exception as e:
            print(f"  arctic: {sub} miss ({e})")
    return got, done

def resolve_redgifs(url):
    d = curl_get(url,20)
    if not d: print(f"  resolve_redgifs fail (empty): {url[:80]}"); return None
    for pat in [r'<meta\s+property="og:video"[^>]+content="([^"]+)"', r'"contentUrl"\s*:\s*"([^"]+)"', r'<meta\s+property="og:image"[^>]+content="([^"]+)"']:
        m = re.search(pat, d, re.I)
        if m: return m.group(1)
    print(f"  resolve_redgifs fail (no og:video): {url[:80]}")
    return None

# ─── Media Extraction ───────────────────────────────────────────────────

# v4.1 #10a: redgifs.com/watch/<id> with or without www (also v3.), i.redgifs.com/<id>.(jpg|mp4)
# (optionally under /i/) and redgifs.com/ifr/<id> — all normalise to www.redgifs.com/watch/<id>.
def norm_redgifs(url):
    m = re.match(r'https?://(?:[a-z0-9]+\.)?redgifs\.com/(?:watch|ifr)/([a-z0-9]+)', url, re.I)
    if m: return f"https://www.redgifs.com/watch/{m.group(1)}"
    m = re.match(r'https?://i\.redgifs\.com/(?:i/)?([a-z0-9]+)\.[a-z0-9]+', url, re.I)
    if m: return f"https://www.redgifs.com/watch/{m.group(1)}"
    return url

def extract_media_from_html(h):
    found = []
    seen = set()
    for m in re.finditer(r'<a\s+href="(https?://i\.redd\.it/([^"<>?]+))"(?:\s+[^>]*)?>\s*\[link\]', h, re.I):
        url = m.group(1).split('?')[0].split('&')[0]
        fname = m.group(2)
        ext = os.path.splitext(fname)[1].lower()
        if ext in ('.jpg','.jpeg','.png'): found.append((url,'image'))
        elif ext=='.gif': found.append((url,'gif'))
        elif ext in ('.mp4','.webm'): found.append((url,'video'))
    for m in re.finditer(r'<a\s+href="(https?://[a-z0-9]+\.l3n\.co/[^"<>]+)"', h, re.I):
        url = m.group(1).split('?')[0]
        if url not in seen: seen.add(url); found.append((url,'image'))
    # v4.1 #10a: every redgifs link shape, normalised before resolve_redgifs
    for m in re.finditer(r'<a\s+href="(https?://(?:[a-z0-9]+\.)?redgifs\.com/(?:watch|ifr)/[^"<>]+|https?://i\.redgifs\.com/[^"<>]+)"', h, re.I):
        url = norm_redgifs(m.group(1))
        if url not in seen: seen.add(url); found.append((url,'redgifs'))
    for m in re.finditer(r'<a\s+href="(https?://www\.reddit\.com/gallery/[^"<>]+)"', h, re.I):
        url = m.group(1)
        if url not in seen: seen.add(url); found.append((url,'gallery'))
    for m in re.finditer(r'<a\s+href="(https?://v\.redd\.it/[^"<>]+)"', h, re.I):
        url = m.group(1)
        if url not in seen: seen.add(url); found.append((url,'vreddit'))
    for m in re.finditer(r'(https?://i\.redd\.it/([^"<>\s?]+))', h):
        url = m.group(1).split('?')[0]
        fname = m.group(2)
        ext = os.path.splitext(fname)[1].lower()
        if ext in ('.jpg','.jpeg','.png') and url not in seen:
            seen.add(url); found.append((url,'image'))
        elif ext=='.gif' and url not in seen:
            seen.add(url); found.append((url,'gif'))
    for m in re.finditer(r'<img[^>]+src="(https?://[^"]+)"', h, re.I):
        tag = m.group(0); src = m.group(1)
        if 'width=140' in tag or 'width="140"' in tag: continue
        if any(x in src for x in ['external-preview','external-i.','styles.redditmedia','b.thumbs.redditmedia']): continue
        src = src.split('?')[0]
        src = src.replace('preview.redd.it','i.redd.it')
        if src not in seen: seen.add(src); found.append((src,'image'))
    seen2 = set()
    final = []
    for url, typ in found:
        if url not in seen2: seen2.add(url); final.append((url, typ))
    return final

# ─── Process a Single Media Item ────────────────────────────────────────

# v4.1 #3: why the last process_media call did not deliver ('dup' = judged duplicate, '' = failure/other)
_MEDIA_WHY = {"v": ""}

def _temp_cleanup(fn):
    """v4.1 #6: remove every temp/frame file this media item created, in finally.
    Deferred images (PENDING_IMAGES) are kept: the fastdup flush consumes and unlinks them."""
    import functools, glob
    @functools.wraps(fn)
    def wrapper(url, typ, pid, idx, *a, **kw):
        _MEDIA_WHY["v"] = ""
        try:
            return fn(url, typ, pid, idx, *a, **kw)
        finally:
            try:
                keep = {str(it["tmp"]) for it in PENDING_IMAGES}
                pats = [f"*_{glob.escape(str(pid))}_{idx}.*", f"gal_{glob.escape(str(pid))}_*"]
                for pat in pats:
                    for f in glob.glob(str(TEMP_DIR / pat)):
                        if f in keep: continue
                        try: os.unlink(f)
                        except OSError: pass
            except Exception as e:
                print(f"  temp cleanup err: {e}")
    return wrapper

@_temp_cleanup
def process_media(url, typ, pid, idx, caption, con, subreddit_hint=None, post_meta=None):
    actual_url, actual_type, is_video = url, typ, False
    audio_url = None   # v4.1 #10c: set by resolve_vreddit when the MPD lists audio
    if typ == 'vreddit':
        r = resolve_vreddit(url, subreddit_hint=subreddit_hint)
        if not r: return (False, None, None)
        actual_url, audio_url = r   # v4.1 #10c: (video_url, audio_url_or_None)
        actual_type, is_video = 'video', True
    elif typ == 'redgifs':
        r = resolve_redgifs(url)
        if not r: return (False, None, None)
        ext = os.path.splitext(r.split('?')[0])[1].lower()
        actual_url, actual_type = r, 'video' if ext in ('.mp4','.webm') else 'image'
        is_video = actual_type == 'video'
    elif typ == 'gallery':
        # v4.1 #10b: the RSS <media:thumbnail> carries the gallery cover
        imgs = resolve_gallery(url, subreddit_hint=subreddit_hint, thumb=(post_meta or {}).get("thumb"), post_id=pid)
        if not imgs: return (False, None, None)
        ok = True
        for gi, gu in enumerate(imgs):
            ext = os.path.splitext(gu.split('?')[0])[1].lower() or '.jpg'
            # URL dedup check for each gallery image
            if con and check_url(con, gu): print(f"  URL dup gallery {gu[:60]}"); continue
            tmp = TEMP_DIR / f"gal_{pid}_{gi}_{hash(gu)&0xffff}{ext}"
            if not curl_dl(gu, tmp) or not tmp.exists() or os.path.getsize(tmp)==0: continue
            if is_placeholder(tmp): tmp.unlink(); continue
            h = sha256f(tmp)
            if con and check_hash(con, h): tmp.unlink(); print(f"  hash dup gallery {h[:12]}"); continue
            cap = caption or f"Gallery {gi+1}/{len(imgs)}"
            if con:
                can_send, reason = check_rate_limits(con)
                if not can_send:
                    print(f"  Rate limit: {reason}")
                    tmp.unlink()
                    ok = False
                    break
            results = deliver(gu, tmp, cap)
            any_ok = any(r is True for _, r in results)
            if any_ok and con: insert_hash(con, h, str(tmp), os.path.getsize(tmp), pid); insert_url(con, gu, pid); track_send(con)
            else: ok = False
            tmp.unlink()
            time.sleep(0.5)
        return (ok, None, None)

    # Download single media
    ext = os.path.splitext(actual_url.split('?')[0])[1].lower()
    if not ext: ext = '.mp4' if actual_type=='video' else '.gif' if actual_type=='gif' else '.jpg'
    tmp = TEMP_DIR / f"dl_{pid}_{idx}{ext}"
    if not curl_dl(actual_url, tmp) or not tmp.exists() or os.path.getsize(tmp)==0:
        print(f"  dl fail: {actual_url[:60]}"); return (False, None, None)
    fsize = os.path.getsize(tmp)
    print(f"  dl {fsize}b: {actual_url[:60]}")
    if is_placeholder(tmp): tmp.unlink(); return (False, None, None)

    # GIF >10MB → MP4 compression (for Telegram; WhatsApp uses original URL)
    orig_ext = ext
    if ext=='.gif' and fsize > 10*1024*1024:
        mp4 = TEMP_DIR / f"conv_{pid}_{idx}.mp4"
        r = subprocess.run(["ffmpeg","-y","-i",str(tmp),"-c:v","libx264","-crf","28",
            "-pix_fmt","yuv420p","-movflags","+faststart",
            "-vf",f"scale='min(2000,iw)':'min(2000,ih)':force_original_aspect_ratio=decrease,pad=ceil(iw/2)*2:ceil(ih/2)*2","-threads","2",str(mp4)],
            capture_output=True, timeout=120)
        if r.returncode != 0:
            print(f"  ffmpeg err: {r.stderr[-200:] if r.stderr else '(no stderr)'}")
        if mp4.exists() and os.path.getsize(mp4)>0: tmp.unlink(); tmp=mp4; fsize=os.path.getsize(tmp); ext='.mp4'
        # Fallback: if conversion failed, try simpler approach with different filter
        if not (mp4.exists() and os.path.getsize(mp4) > 0):
            mp4 = TEMP_DIR / f"conv2_{pid}_{idx}.mp4"
            r = subprocess.run(["ffmpeg", "-y", "-i", str(tmp), "-c:v", "libx264", "-crf", "28",
                "-pix_fmt", "yuv420p", "-movflags", "+faststart",
                "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2", "-threads", "2", str(mp4)],
                capture_output=True, timeout=120)
            if mp4.exists() and os.path.getsize(mp4) > 0:
                tmp.unlink(); tmp = mp4; fsize = os.path.getsize(tmp); ext = '.mp4'
            else:
                print(f"  GIF->MP4 fallback also failed")

    # DASH audio mux: try to fetch & merge audio for v.redd.it videos
    # Reddit DASH splits video + audio into separate streams
    if typ == 'vreddit' and actual_type == 'video':
        # v4.1 #10c: resolve_vreddit already knows the audio variant when the MPD listed it
        if not audio_url:
            audio_url = re.sub(r'/DASH_\d+\.mp4', '/DASH_AUDIO_128.mp4', actual_url.split('?')[0])
        audio_tmp = TEMP_DIR / f"audio_{pid}_{idx}.mp4"
        print(f"  DASH audio: fetching...")
        try:   # v4.1 #10c: any failure goes to the backlog, never a crash
            if curl_dl(audio_url, audio_tmp) and audio_tmp.exists() and os.path.getsize(audio_tmp) > 0:
                print(f"  DASH audio: merging ({os.path.getsize(audio_tmp)}b)...")
                merged = TEMP_DIR / f"merged_{pid}_{idx}.mp4"
                r = subprocess.run(
                    ["ffmpeg", "-y", "-i", str(tmp), "-i", str(audio_tmp),
                     "-c:v", "copy", "-c:a", "aac", "-shortest", str(merged)],
                    capture_output=True, timeout=120)
                if r.returncode == 0 and merged.exists() and os.path.getsize(merged) > 0:
                    tmp.unlink()
                    tmp = merged
                    fsize = os.path.getsize(tmp)
                    print(f"  DASH audio: merged OK ({fsize}b)")
                else:
                    err = r.stderr[:100] if r.stderr else '?'
                    print(f"  DASH audio: merge failed ({err})")
                try: audio_tmp.unlink()
                except: pass
            else:
                print(f"  DASH audio: not available (common for Reddit)")
        except Exception as e:
            print(f"  DASH audio: fetch/merge failed ({e}) — continuing without audio")
            try: audio_tmp.unlink()
            except: pass

    # >48MiB video: re-encode down (platform cap is 50 MiB; only encode when actually needed —
    # the old >20MB threshold caused needless memory-heavy re-encodes that earlyoom killed,
    # leaving truncated mp4s that made sends 502; 2026-10-21)
    if (actual_type == 'video' or ext == '.mp4') and fsize > 48 * 1024 * 1024:
        reenc = TEMP_DIR / f"reenc_{pid}_{idx}.mp4"
        try:
            r = subprocess.run(["ffmpeg","-y","-i",str(tmp),
                "-vf","scale='min(1920,iw)':'min(1080,ih)':force_original_aspect_ratio=decrease,pad=ceil(iw/2)*2:ceil(ih/2)*2",
                "-c:v","libx264","-preset","veryfast","-crf","30",
                "-pix_fmt","yuv420p","-movflags","+faststart","-threads","2",str(reenc)],
                capture_output=True, timeout=300)
            if r.returncode != 0:
                print(f"  ffmpeg err: {r.stderr[-200:] if r.stderr else '(no stderr)'}")
            if reenc.exists() and os.path.getsize(reenc)>0:
                if valid_media(reenc):
                    tmp.unlink(); tmp=reenc; fsize=os.path.getsize(tmp)
                else:
                    # Truncated/partial encode — never serve it (platform 502s on corrupt mp4)
                    print(f"  re-enc produced invalid mp4 ({os.path.getsize(reenc)}b) — keeping original")
                    try: reenc.unlink()
                    except: pass
        except Exception as e:
            print(f"  re-enc timeout/fail ({e}), sending original")

    if actual_type == 'video' and ext == '.mp4':
        probe = subprocess.run(["ffprobe","-v","error","-select_streams","v:0",
            "-show_entries","stream=pix_fmt","-of","default=noprint_wrappers=1:nokey=1",str(tmp)],
            capture_output=True, text=True, timeout=15)
        pix_fmt = probe.stdout.strip()
        if pix_fmt and pix_fmt != 'yuv420p':
            fixed = TEMP_DIR / f"fixed_{pid}_{idx}.mp4"
            r = subprocess.run(["ffmpeg","-y","-i",str(tmp),"-c:v","libx264","-crf","23",
                "-pix_fmt","yuv420p","-movflags","+faststart","-c:a","copy","-threads","2",str(fixed)],
                capture_output=True, timeout=120)
            if r.returncode != 0:
                print(f"  ffmpeg err: {r.stderr[-200:] if r.stderr else '(no stderr)'}")
            if fixed.exists() and os.path.getsize(fixed)>0:
                if valid_media(fixed):
                    tmp.unlink(); tmp=fixed; fsize=os.path.getsize(tmp)
                    print(f"  fixed pix_fmt: {pix_fmt} -> yuv420p")
                else:
                    print(f"  pix_fmt fix produced invalid mp4 — keeping original")
                    try: fixed.unlink()
                    except: pass
        else:
            fixed = TEMP_DIR / f"fast_{pid}_{idx}.mp4"
            r = subprocess.run(["ffmpeg","-y","-i",str(tmp),"-c","copy","-movflags","+faststart",str(fixed)],
                capture_output=True, timeout=60)
            if r.returncode != 0:
                print(f"  ffmpeg err: {r.stderr[-200:] if r.stderr else '(no stderr)'}")
            if fixed.exists() and os.path.getsize(fixed)>0:
                if valid_media(fixed):
                    tmp.unlink(); tmp=fixed; fsize=os.path.getsize(tmp)
                else:
                    print(f"  faststart remux produced invalid mp4 — keeping original")
                    try: fixed.unlink()
                    except: pass

    # Final integrity gate — a corrupt container would make the platform 502 on send
    if ext in ('.mp4', '.webm', '.mov') or actual_type == 'video':
        if not valid_media(tmp):
            print(f"  CORRUPT media ({fsize}b) — dropping instead of sending")
            try: tmp.unlink()
            except: pass
            return (False, None, None)

    h = sha256f(tmp)
    if con and check_hash(con, h): print(f"  SHA256 dup: {h[:12]}"); tmp.unlink(); _MEDIA_WHY["v"] = "dup"; return (False, None, None)  # v4.1 #3

    # URL dedup — same CDN URL catches pure reposts before download even needed
    if con and check_url(con, actual_url): print(f"  URL dup: {actual_url[:60]}"); tmp.unlink(); _MEDIA_WHY["v"] = "dup"; return (False, None, None)  # v4.1 #3

    # Perceptual hash check — catches visual duplicates even with different files
    # For videos, extract multiple frames at different positions (covers cross-posts)
    ph_match = None
    ph_values = []  # Store all phashes for insert later
    if con:
        if actual_type == 'video' or ext in ('.mp4', '.webm'):
            frames = video_phash_frames(tmp)
            for ph, fpath in frames:
                if fpath and fpath.exists():
                    try: fpath.unlink()
                    except: pass
                if ph:
                    ph_values.append(ph)
                    matched = check_phash(con, ph, threshold=PHASH_THRESHOLD_VIDEO)
                    if matched:
                        ph_match = matched
                        print(f"  VISUAL dup: matches post {matched} (dist <= {PHASH_THRESHOLD_VIDEO})")
                        break
            if ph_match:
                tmp.unlink()
                _MEDIA_WHY["v"] = "dup"  # v4.1 #3
                return (False, None, None)
        else:
            # For images, single phash is enough
            frame_path = TEMP_DIR / f"frame_{pid}_{idx}.jpg"
            frame = extract_frame(tmp, frame_path)
            ph = phash(frame)
            if frame != tmp and frame_path.exists():
                try: frame_path.unlink()
                except: pass
            if ph:
                ph_values.append(ph)
                matched = check_phash(con, ph)
                if matched:
                    ph_match = matched
                    print(f"  VISUAL dup: matches post {matched} (dist <= {PHASH_THRESHOLD})")
                    tmp.unlink()
                    _MEDIA_WHY["v"] = "dup"  # v4.1 #3
                    return (False, None, None)

    # fastdup deferral: static images are batch-checked at end of run
    # (videos/gifs/galleries keep the inline path)
    if not is_video and ext in ('.jpg', '.jpeg', '.png'):
        PENDING_IMAGES.append({
            "tmp": tmp, "url": actual_url, "caption": caption, "pid": pid,
            "idx": idx, "h": h, "ph_values": ph_values,
            "subreddit": subreddit_hint, "post": post_meta,
        })
        return ('deferred', None, None)

    # Deliver to ALL configured platforms
    results = deliver(actual_url, tmp, caption, is_video=is_video)
    any_ok = any(r is True for _, r in results)
    for platform, ok in results:
        print(f"  {platform}: {'OK' if ok is True else ('QUIET' if ok == 'quiet_hours' else ('CAP' if ok == 'cap_reached' else ('OUTAGE' if ok == 'api_outage' else 'FAIL')))}")

    tg_ok = None
    wa_ok = None
    for platform, ok in results:
        if platform == "tg":
            tg_ok = ok
        elif platform == "wa":
            wa_ok = ok

    # If WA was blocked (quiet hours / mimicry cap / API outage), skip persistence — the retry queue re-processes
    if wa_ok in ("quiet_hours", "cap_reached", "api_outage"):
        try: tmp.unlink()
        except: pass
        return (False, tg_ok, wa_ok)

    if any_ok and con:
        insert_hash(con, h, str(tmp), fsize, pid)
        insert_url(con, actual_url, pid)
        # Store all phashes we computed during the check phase
        for ph in ph_values:
            if ph:
                insert_phash(con, ph, 16, pid)
        if not ph_values:
            # Fallback: compute phash for still images if we didn't in check phase
            frame_path = TEMP_DIR / f"frame_{pid}_{idx}.jpg"
            frame = extract_frame(tmp, frame_path)
            ph = phash(frame)
            if frame != tmp and frame_path.exists():
                try: frame_path.unlink()
                except: pass
            if ph: insert_phash(con, ph, 16, pid)
        print(f"  hash + url saved!")
    tmp.unlink()
    return (any_ok, tg_ok, wa_ok)

# ─── Perceptual Hashing ────────────────────────────────────────────────

from PIL import Image

def phash(path, hash_size=16):
    """Compute difference hash (dHash) of an image/video frame."""
    try:
        with Image.open(path) as img:
            img = img.convert('L')
            img = img.resize((hash_size + 1, hash_size))
            pixels = list(img.getdata())
            diff = []
            for row in range(hash_size):
                for col in range(hash_size):
                    left = pixels[row * (hash_size + 1) + col]
                    right = pixels[row * (hash_size + 1) + col + 1]
                    diff.append('1' if left > right else '0')
            return hex(int(''.join(diff), 2))[2:]
    except:
        return None

def extract_frame(path, output_path):
    """Extract a single frame from a video for phash comparison."""
    if os.path.splitext(path)[1].lower() in ('.mp4', '.webm', '.avi', '.mov', '.mkv'):
        r = subprocess.run(["ffmpeg","-y","-i",str(path),"-vframes","1","-q:v","2",
            str(output_path)], capture_output=True, timeout=30)
        if r.returncode != 0:
            print(f"  ffmpeg err: {r.stderr[-200:] if r.stderr else '(no stderr)'}")
        return output_path if output_path.exists() else path
    return path

def phash_distance(h1, h2):
    """Hamming distance between two hex phash strings."""
    if not h1 or not h2: return 999
    # Pad to same length
    max_len = max(len(h1), len(h2))
    h1 = h1.zfill(max_len)
    h2 = h2.zfill(max_len)
    # Count differing bits
    dist = 0
    for c1, c2 in zip(h1, h2):
        x = int(c1, 16) ^ int(c2, 16)
        dist += bin(x).count('1')
    return dist

PHASH_THRESHOLD = 80  # Max Hamming distance — bumped from 30 (May 29) after analysis showed redgifs cross-posts have dist 80-101, while min between different images is 64
PHASH_THRESHOLD_VIDEO = 90  # Video frames are noisier — use looser threshold
PHASH_FRAMES = 3   # Extract and check N frames per video for visual dedup

def video_phash_frames(video_path, num_frames=PHASH_FRAMES):
    """v4.1 #6: wrapper - if extraction raises, every frame already written is removed."""
    results = []
    try:
        return _video_phash_frames(video_path, num_frames, results)
    except BaseException:
        for _ph, _fp in results:
            try:
                if _fp: os.unlink(_fp)
            except OSError: pass
        raise

def _video_phash_frames(video_path, num_frames, results):
    """Extract N frames from a video at different positions and compute phashes.
    Returns list of (phash, frame_path) tuples. Cleans up frame files.
    Frames are extracted at evenly spaced positions through the video duration."""
    import math
    # Get video duration
    probe = subprocess.run(
        ["ffprobe", "-v", "error", "-show_entries", "format=duration",
         "-of", "default=noprint_wrappers=1:nokey=1", str(video_path)],
        capture_output=True, text=True, timeout=15)
    try:
        duration = float(probe.stdout.strip())
    except (ValueError, TypeError):
        duration = 0

    pid_tag = f"vf_{os.path.basename(video_path)}_{math.floor(time.time())}"

    for i in range(num_frames):
        if duration > 0:
            # Position at 10%, 50%, 90% through the video
            pct = [0.10, 0.50, 0.90][i] if i < 3 else (i + 1) / (num_frames + 1)
            seek_pos = max(0.5, duration * pct)  # Skip first 0.5s to avoid intros/logos
        else:
            seek_pos = 1.0 + i * 2.0

        frame_path = TEMP_DIR / f"vframe_{pid_tag}_{i}.jpg"
        subprocess.run(
            ["ffmpeg", "-y", "-ss", str(seek_pos), "-i", str(video_path),
             "-vframes", "1", "-q:v", "2", str(frame_path)],
            capture_output=True, timeout=30)

        if frame_path.exists():
            ph = phash(frame_path)
            results.append((ph, frame_path))
        else:
            results.append((None, None))

    return results

# ─── DB ─────────────────────────────────────────────────────────────────

def init_db():
    con = sqlite3.connect(DB_PATH)
    con.execute("CREATE TABLE IF NOT EXISTS media_hashes (hash TEXT PRIMARY KEY, filename TEXT NOT NULL, file_size INTEGER NOT NULL, first_post_id TEXT NOT NULL, first_seen TEXT NOT NULL, send_count INTEGER DEFAULT 1)")
    con.execute("CREATE TABLE IF NOT EXISTS perceptual_hashes (phash TEXT NOT NULL, hash_size INTEGER NOT NULL, first_post_id TEXT NOT NULL, first_seen TEXT NOT NULL)")
    con.execute("CREATE TABLE IF NOT EXISTS sent_urls (url_hash TEXT PRIMARY KEY, url TEXT NOT NULL, first_post_id TEXT NOT NULL, first_seen TEXT NOT NULL)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_phash ON perceptual_hashes(phash)")
    con.execute("CREATE TABLE IF NOT EXISTS rate_tracker (sent_at TEXT NOT NULL)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_rate_tracker ON rate_tracker(sent_at)")
    con.execute("CREATE TABLE IF NOT EXISTS content_fingerprints (fingerprint TEXT PRIMARY KEY, first_post_id TEXT NOT NULL, first_seen TEXT NOT NULL, send_count INTEGER DEFAULT 1)")
    con.execute("CREATE TABLE IF NOT EXISTS sent_posts (post_id TEXT PRIMARY KEY, first_seen TEXT NOT NULL)")
    con.execute("CREATE INDEX IF NOT EXISTS idx_sent_posts_time ON sent_posts(first_seen)")
    con.commit()
    return con

def check_hash(con, h):
    return con.execute("SELECT 1 FROM media_hashes WHERE hash=?",(h,)).fetchone() is not None

def insert_hash(con, h, fn, fs, pid):
    con.execute("INSERT OR IGNORE INTO media_hashes (hash,filename,file_size,first_post_id,first_seen) VALUES(?,?,?,?,datetime('now'))",(h,fn,fs,pid))
    con.commit()

def check_url(con, url):
    """Check if a media URL was already sent (catches exact URL reposts)."""
    h = hashlib.sha256(url.encode()).hexdigest()
    return con.execute("SELECT 1 FROM sent_urls WHERE url_hash=?",(h,)).fetchone() is not None

def insert_url(con, url, pid):
    """Record a sent media URL so future reposts are caught."""
    h = hashlib.sha256(url.encode()).hexdigest()
    con.execute("INSERT OR IGNORE INTO sent_urls (url_hash,url,first_post_id,first_seen) VALUES(?,?,?,datetime('now'))",(h,url,pid))
    con.commit()

# v4.1 #14: stored phashes cached as ints; hex-string -> int is a pure mapping, so a
# module-level memo can never go stale. Comparison is popcount(xor), identical
# results to phash_distance's per-nibble sum.
_PHASH_INT_MEMO = {}

def check_phash(con, ph, hash_size=16, threshold=None):
    """Check if a similar perceptual hash exists within threshold."""
    if not ph: return None
    if threshold is None: threshold = PHASH_THRESHOLD
    try:
        phi = _PHASH_INT_MEMO[ph]
    except KeyError:
        try: phi = _PHASH_INT_MEMO[ph] = int(ph, 16)
        except ValueError: return None
    for row in con.execute("SELECT phash, first_post_id FROM perceptual_hashes WHERE hash_size=?", (hash_size,)).fetchall():
        stored_ph = row[0]
        try:
            si = _PHASH_INT_MEMO[stored_ph]
        except KeyError:
            try: si = _PHASH_INT_MEMO[stored_ph] = int(stored_ph, 16)
            except ValueError: continue
        if bin(phi ^ si).count("1") <= threshold:
            return row[1]  # Return matched post_id
    return None

def insert_phash(con, ph, hash_size, pid):
    if ph:
        con.execute("INSERT OR IGNORE INTO perceptual_hashes (phash,hash_size,first_post_id,first_seen) VALUES(?,?,?,datetime('now'))", (ph, hash_size, pid))
        con.commit()

def compute_fingerprint(title, author, media_urls):
    """Content fingerprint = sha1(normalized_title:::normalized_author:::first_media_domain)."""
    norm_title = (title or "").lower().strip()
    norm_title = re.sub(r'\[(?:nsfw|nsfl|f\d*|m\d*|mf|oc|album)\]', '', norm_title, flags=re.I)
    norm_title = re.sub(r'\b(?:nsfw|nsfl|oc)\b', '', norm_title, flags=re.I)
    norm_title = re.sub(r'\s+', ' ', norm_title).strip()
    norm_author = (author or "").lower().strip()
    first_domain = ""
    if media_urls:
        m = re.match(r'https?://([^/]+)/', media_urls[0])
        if m: first_domain = m.group(1).lower()
    return hashlib.sha1(f"{norm_title}:::{norm_author}:::{first_domain}".encode()).hexdigest()

def check_fingerprint(con, fp):
    row = con.execute("SELECT first_post_id FROM content_fingerprints WHERE fingerprint=?", (fp,)).fetchone()
    return row[0] if row else None

def insert_fingerprint(con, fp, pid):
    con.execute("INSERT OR IGNORE INTO content_fingerprints (fingerprint, first_post_id, first_seen) VALUES (?,?,datetime('now'))", (fp, pid))
    con.commit()

def load_sent_posts(con):
    return set(row[0] for row in con.execute("SELECT post_id FROM sent_posts").fetchall())

def insert_sent_post(con, pid):
    con.execute("INSERT OR IGNORE INTO sent_posts (post_id, first_seen) VALUES (?, datetime('now'))", (pid,))

def trim_sent_posts(con, cap):
    con.execute("DELETE FROM sent_posts WHERE post_id NOT IN (SELECT post_id FROM sent_posts ORDER BY first_seen DESC LIMIT ?)", (cap,))
    con.commit()

# ─── Delivery Log DB (3-day rotating) ──────────────────────────────────

LOG_DIR = HOME / "data"  # v4.1 #0

def get_log_db_path():
    """Return DB path for the current 3-day period. Periods start from 2026-05-24."""
    today = datetime.now()
    epoch = datetime(2026, 5, 24)
    days_since = (today - epoch).days
    period = days_since // 3
    period_start = epoch + timedelta(days=period * 3)
    return LOG_DIR / f"reddit-watch-log-{period_start.strftime('%Y-%m-%d')}.db"

def _ro_ok(path):
    """v4.1 #7: verify a SQLite file by opening it read-only via a file: URI (never a plain connect)."""
    try:
        c = sqlite3.connect(f"file:{quote(str(path))}?mode=ro", uri=True)
        try:
            return c.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        finally:
            c.close()
    except Exception:
        return False

def archive_old_log_dbs(log_dir, current, backup_dir):
    """v4.1 #7: archive only a source with size > 0; copy to a temp name, verify, os.replace;
    never replace an existing non-empty archive with a smaller one; unlink the source only
    after a verified replace."""
    for old in Path(log_dir).glob("reddit-watch-log-*.db"):
        if old == current: continue
        try:
            size = old.stat().st_size
            if size <= 0:
                print(f"  skip empty log db: {old.name}")
                continue
            dest = Path(backup_dir) / old.name
            if dest.exists() and dest.stat().st_size > size:
                print(f"  archive {dest.name} is larger than source - not replacing, source kept")
                continue
            tmpd = Path(backup_dir) / (old.name + ".tmp")
            shutil.copy2(old, tmpd)
            if tmpd.stat().st_size != size or not _ro_ok(tmpd):
                print(f"  archive copy of {old.name} failed verification - source kept")
                try: tmpd.unlink()
                except OSError: pass
                continue
            os.replace(tmpd, dest)
            if dest.stat().st_size == size:
                print(f"  backed up: {dest}")
                old.unlink()
                print(f"  cleaned: {old.name}")
        except Exception as e:
            print(f"  backup fail: {e}")

def log_delivery_once(log_con, serial, post_id, post_url, subreddit, title, author, tg_ok, wa_ok, media_count, media_types):
    """v4.1 #9: one deliveries row per (serial, post_id); a retry success never adds a second row."""
    if not log_con: return
    try:
        if log_con.execute("SELECT 1 FROM deliveries WHERE serial=? AND post_id=?", (serial, post_id)).fetchone():
            return
    except Exception as e:
        print(f"  log check err: {e}")
    log_delivery(log_con, serial, post_id, post_url, subreddit, title, author, tg_ok, wa_ok, media_count, media_types)

def init_log_db():
    db_path = get_log_db_path()
    # Backup + delete any old log DBs from previous periods
    backup_dir = HOME / "backups/reddit"  # v4.1 #0
    backup_dir.mkdir(parents=True, exist_ok=True)
    archive_old_log_dbs(LOG_DIR, db_path, backup_dir)  # v4.1 #7
    con = sqlite3.connect(str(db_path))
    con.execute("""
        CREATE TABLE IF NOT EXISTS deliveries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sent_at TEXT NOT NULL,
            serial TEXT NOT NULL,
            post_id TEXT NOT NULL,
            post_url TEXT,
            subreddit TEXT NOT NULL,
            title TEXT,
            author TEXT,
            tg_status TEXT,
            wa_status TEXT,
            media_count INTEGER DEFAULT 0,
            media_types TEXT
        )
    """)
    con.commit()
    print(f"Log DB: {db_path.name}")
    return con

def log_delivery(log_con, serial, post_id, post_url, subreddit, title, author, tg_ok, wa_ok, media_count, media_types):
    if not log_con: return
    try:
        log_con.execute(
            "INSERT INTO deliveries (sent_at, serial, post_id, post_url, subreddit, title, author, tg_status, wa_status, media_count, media_types) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (datetime.now().isoformat(), serial, post_id, post_url, subreddit, title[:200] if title else title, author, 
             "sent" if tg_ok else ("failed" if tg_ok is False else None),
             "sent" if wa_ok else ("failed" if wa_ok is False else None),
             media_count, media_types)
        )
        log_con.commit()
    except Exception as e:
        print(f"  log err: {e}")

# ─── Rate Limiting ──────────────────────────────────────────────────────

def check_rate_limits(con):
    """Check if hourly or daily limits would be exceeded. Returns (can_send: bool, reason: str).
    operator directive: when the primary bot's caps are exhausted and the eye-candies fallback bot
    has room, sends continue in overflow mode via the fallback token (same local caps, own counter file)."""
    global WA_OVERFLOW
    now = datetime.now()
    hour_ago = (now - timedelta(hours=1)).isoformat()
    day_ago = (now - timedelta(days=1)).isoformat()

    hourly = con.execute("SELECT COUNT(*) FROM rate_tracker WHERE sent_at >= ?", (hour_ago,)).fetchone()[0]
    daily = con.execute("SELECT COUNT(*) FROM rate_tracker WHERE sent_at >= ?", (day_ago,)).fetchone()[0]

    if hourly >= HOURLY_LIMIT or daily >= DAILY_LIMIT:
        room = wa_fallback_room()
        if room:
            if not WA_OVERFLOW:
                print(f"  WA overflow: primary at {hourly}/{HOURLY_LIMIT} hourly, {daily}/{DAILY_LIMIT} daily "
                      f"— routing sends via the failover line, failover budget {room}")
            WA_OVERFLOW = True
            return True, f"FALLBACK room ({room})"
        WA_OVERFLOW = False
        if hourly >= HOURLY_LIMIT:
            return False, f"Hourly limit reached ({hourly}/{HOURLY_LIMIT})"
        return False, f"Daily limit reached ({daily}/{DAILY_LIMIT})"
    WA_OVERFLOW = False
    return True, f"OK ({hourly}/{HOURLY_LIMIT} hourly, {daily}/{DAILY_LIMIT} daily)"

def track_send(con):
    """Record a media item send timestamp (fallback-line sends go to their own counter file)."""
    if WA_OVERFLOW and wa_fallback_token():
        wa_fallback_count()
        return
    con.execute("INSERT INTO rate_tracker (sent_at) VALUES (?)", (datetime.now().isoformat(),))
    con.commit()

# ─── Subreddit Diversity Cap (2026-09-16, operator) ─────────────────────────
# Cap how many posts any single subreddit can push per day so a few
# high-volume subs don't crowd out the rest of the watch list. Charged once
# per post at selection time; state resets when the date rolls over.

def load_subcounts():
    """Return {"date": today, "counts": {sub: n}}; resets on date change."""
    today = datetime.now().strftime("%Y-%m-%d")
    try:
        data = jload(SUBCOUNT_FILE)
    except Exception:
        data = {}
    if not isinstance(data, dict) or data.get("date") != today:
        data = {"date": today, "counts": {}}
    if not isinstance(data.get("counts"), dict):
        data["counts"] = {}
    # v4.1 #5: bucket key is the lowercase sub name; merge any mixed-case keys from an older file
    merged = {}
    for k, v in data["counts"].items():
        try: merged[str(k).lower()] = merged.get(str(k).lower(), 0) + int(v)
        except (TypeError, ValueError): pass
    data["counts"] = merged
    return data

# ─── Quiet-Hours Retry Queue ────────────────────────────────────────────

def load_retry_queue():
    if not Path(RETRY_QUEUE_FILE).exists(): return []
    try: return jload(RETRY_QUEUE_FILE)
    except: return []

def save_retry_queue(q):
    try: jsave(RETRY_QUEUE_FILE, q)
    except Exception as e: print(f"  retry-queue save err: {e}")

def next_morning_7am():
    now = datetime.now()
    target = now.replace(hour=7, minute=0, second=0, microsecond=0)
    if now >= target:
        target = target + timedelta(days=1)
    return target.isoformat()

def next_cap_retry():
    """Mimicry media-cap requeue time: a cap slot frees ~60min after the last counted send."""
    return (datetime.now() + timedelta(minutes=50)).isoformat()

def enqueue_retry(queue, post, serial, retry_at=None):
    queue.append({
        "pid": post["id"],
        "subreddit": post["subreddit"],
        "title": post["title"],
        "author": post["author"],
        "link": post["link"],
        "html": post["html"],
        "thumb": post.get("thumb", ""),   # v4.1 #10b: gallery cover survives requeues
        "serial": serial,
        "retry_at": retry_at or next_morning_7am(),
        "attempts": 0,
    })
    print(f"  ENQUEUED retry: {post['id']} at {queue[-1]['retry_at']}")

# ─── fastdup end-of-run batch check (2026-08-13) ────────────────────────

def save_gallery_thumb(src, pid, idx):
    """Save a 256px thumbnail of a successfully sent image for future fastdup checks."""
    try:
        gdir = Path(FASTDUP_GALLERY_DIR)
        gdir.mkdir(parents=True, exist_ok=True)
        out = gdir / f"{pid}_{idx}_{Path(src).name}"
        from PIL import Image
        with Image.open(src) as im:
            im = im.convert('RGB')
            im.thumbnail((256, 256))
            im.save(out, 'JPEG', quality=82)
        trim_gallery()
        return True
    except Exception as e:
        print(f"  gallery thumb err: {e}")
        return False

def trim_gallery():
    """Enforce FASTDUP_MAX_GALLERY cap every run (not just on new saves)."""
    try:
        gdir = Path(FASTDUP_GALLERY_DIR)
        if not gdir.exists():
            return
        files = sorted((p for p in gdir.glob('*') if p.suffix.lower() in ('.jpg', '.jpeg', '.png')), key=lambda p: p.stat().st_mtime, reverse=True)
        for old in files[FASTDUP_MAX_GALLERY:]:
            try: old.unlink()
            except: pass
    except Exception as e:
        print(f"  gallery trim err: {e}")

def flush_fastdup_pending(con, log_con, retry_queue, hooks=None):  # v4.1 #3
    """Batch-check deferred static images against the sent-gallery with fastdup,
    then deliver the non-dups. Fail-open: any fastdup error sends everything."""
    if not PENDING_IMAGES:
        return (0, 0)
    sent_n, fail_n = 0, 0
    flush_sends_attempted = 0
    trim_gallery()
    gdir = Path(FASTDUP_GALLERY_DIR)
    gdir.mkdir(parents=True, exist_ok=True)
    gallery = sorted((p for p in gdir.glob('*') if p.suffix.lower() in ('.jpg', '.jpeg', '.png')), key=lambda p: p.stat().st_mtime, reverse=True)[:FASTDUP_MAX_GALLERY]
    print(f"=== fastdup: {len(PENDING_IMAGES)} deferred images vs {len(gallery)} gallery ===")
    dup_names = set()
    if os.path.exists(FASTDUP_PY):
        fdin = TEMP_DIR / f"fdin_{os.getpid()}"
        fdin.mkdir(parents=True, exist_ok=True)
        cand_map = {}
        try:
            for i, item in enumerate(PENDING_IMAGES):
                src = item["tmp"]
                if not src.exists(): continue
                nm = f"cand_{i:03d}_{src.name}"
                try: os.symlink(src, fdin / nm)
                except OSError: shutil.copy2(src, fdin / nm)
                cand_map[nm] = i
            for g in gallery:
                try: os.symlink(g, fdin / f"gal_{g.name}")
                except OSError: pass
            r = subprocess.run([FASTDUP_PY, FASTDUP_CHECK, "--input", str(fdin), "--threshold", str(FASTDUP_THRESHOLD)],
                               capture_output=True, text=True, timeout=FASTDUP_TIMEOUT)
            out = r.stdout.strip().splitlines()
            try:
                payload = json.loads(out[-1]) if out else {}
                if not isinstance(payload, dict):
                    raise ValueError("not a JSON object")
            except ValueError:
                print(f"FASTDUP_ERROR: unreadable checker output (exit {r.returncode}) — fail-open")  # v4.1 #13
                payload = {}
            if r.returncode != 0:
                print(f"FASTDUP_ERROR: checker exited {r.returncode} — fail-open")                     # v4.1 #13
            dup_names = set(payload.get("dups", []))
            if payload.get("error"):
                print(f"FASTDUP_ERROR: {payload['error']} (fail-open)")  # v4.1 #13
            print(f"  fastdup: {len(dup_names)} dups of {len(cand_map)} candidates ({payload.get('pairs', '?')} pairs)")
        except Exception as e:
            print(f"FASTDUP_ERROR: fastdup check failed — {e} (fail-open)")  # v4.1 #13
        finally:
            shutil.rmtree(fdin, ignore_errors=True)
    else:
        print("FASTDUP_ERROR: fastdup venv missing — sending without fastdup check")  # v4.1 #13 (fail-open)
    for i, item in enumerate(PENDING_IMAGES):
        nm = f"cand_{i:03d}_{item['tmp'].name}"
        tmp = item["tmp"]
        if not tmp.exists():
            fail_n += 1
            if hooks: hooks["fail"](item)  # v4.1 #3
            continue
        if nm in dup_names:
            print(f"  FASTDUP dup: {item['pid']} matches sent gallery")
            try: tmp.unlink()
            except: pass
            fail_n += 1
            if hooks: hooks["dup"](item)  # v4.1 #3
            continue
        can_send, reason = check_rate_limits(con)  # v4.1 #4: gate before every flush send
        if not can_send:
            print(f"  Rate limit at flush: {reason}")
            try: tmp.unlink()
            except: pass
            fail_n += 1
            if hooks: hooks["defer"](item)  # v4.1 #3: rate deferral burns no attempt
            continue
        # Mimicry burst cap (5 sends/60s): space out back-to-back flush sends (fix 2026-09-11)
        if flush_sends_attempted > 0:
            time.sleep(13)
        flush_sends_attempted += 1
        results = deliver(item["url"], tmp, item["caption"], is_video=False)
        any_ok = any(r is True for _, r in results)
        tg_ok = wa_ok = None
        for platform, ok in results:
            if platform == "tg": tg_ok = ok
            elif platform == "wa": wa_ok = ok
            print(f"  {platform}: {'OK' if ok is True else ('QUIET' if ok == 'quiet_hours' else ('CAP' if ok == 'cap_reached' else ('OUTAGE' if ok == 'api_outage' else 'FAIL')))}")
        m = re.search(r'#\[?(\d{6})\]?', item["caption"] or "")
        serial = m.group(1) if m else None
        if wa_ok in ("quiet_hours", "cap_reached", "api_outage") and item.get("post"):
            rp = item["post"]
            if "id" not in rp and "pid" in rp:
                rp = dict(rp)
                rp["id"] = rp["pid"]
            enqueue_retry(retry_queue, rp, serial,
                          retry_at=next_cap_retry() if wa_ok in ("cap_reached", "api_outage") else None)
            save_retry_queue(retry_queue)
            try: tmp.unlink()
            except: pass
            if hooks: hooks["queued"](item)  # v4.1 #3
            continue
        if any_ok and con:
            insert_hash(con, item["h"], str(tmp), os.path.getsize(tmp), item["pid"])
            insert_url(con, item["url"], item["pid"])
            for ph in item.get("ph_values") or []:
                if ph: insert_phash(con, ph, 16, item["pid"])
            # content fingerprint (title/author/domain) — keeps image-only posts covered
            try:
                post = item.get("post") or {}
                fp = compute_fingerprint(
                    post.get("title", "") or item["caption"].split("\n\n")[0],
                    post.get("author", "unknown"),
                    [item["url"]])
                if fp and not check_fingerprint(con, fp):
                    insert_fingerprint(con, fp, item["pid"])
            except Exception as e:
                print(f"  fp insert err: {e}")
            track_send(con)
            save_gallery_thumb(tmp, item["pid"], item["idx"])
            post = item.get("post") or {}
            if log_con:
                # v4.1 #9: one deliveries row per (serial, post_id)
                log_delivery_once(log_con, serial, item["pid"], post.get("link",""), item.get("subreddit",""),
                                  (post.get("title") or item["caption"])[:200], post.get("author","unknown"),
                                  tg_ok, wa_ok, 1, "image")
            sent_n += 1
            if hooks: hooks["delivered"](item)  # v4.1 #3
            print(f"  deferred send OK: {item['pid']} #{serial}")
        else:
            fail_n += 1
            if hooks: hooks["fail"](item)  # v4.1 #3
            if wa_ok is False and item.get("post"):
                # Flush-path hard failure — same silent-loss risk, same bounded retry (2026-10-15)
                rp = item["post"]
                if "id" not in rp and "pid" in rp:
                    rp = dict(rp)
                    rp["id"] = rp["pid"]
                enqueue_retry(retry_queue, rp, serial, retry_at=next_cap_retry())
                save_retry_queue(retry_queue)
        try: tmp.unlink()
        except: pass
    return (sent_n, fail_n)

# ─── Main ───────────────────────────────────────────────────────────────

# v4.1 #5: case-insensitive watch-list dedupe (first spelling wins, order kept)
def dedupe_watch(watch):
    seen, out = set(), []
    for n in watch:
        k = str(n).strip().lower()
        if not k or k in seen: continue
        seen.add(k); out.append(str(n).strip())
    return out

# v4.1 #2: multireddit batching. At most FETCH_BATCH plain subs per request, never u_ feeds.
def build_batches(plain, size=None):
    size = size or FETCH_BATCH
    plain = [n for n in plain if not n.startswith("u_")]
    return [plain[i:i + size] for i in range(0, len(plain), size)]

def batch_url(names):
    return f"{REDDIT_BASE}/r/{'+'.join(names)}/.rss?limit=100"

def user_url(name):
    return f"{REDDIT_BASE}/user/{name[2:]}/.rss"

def pick_users(users, cursor, failed_prev=()):
    """v4.1 #2: at most FETCH_USER_MAX u_ feeds per tick, rotating cursor; previously failed first."""
    if not users: return [], 0
    n = len(users)
    cursor %= n
    rot = [users[(cursor + i) % n] for i in range(n)]
    first = [u for u in rot if u.lower() in failed_prev]
    chosen = (first + [u for u in rot if u not in first])[:FETCH_USER_MAX]
    return chosen, (cursor + FETCH_USER_MAX) % n

def _jsave_atomic(p, d):
    tmp = str(p) + ".tmp"
    with open(tmp, "w") as f: json.dump(d, f, indent=2)
    os.replace(tmp, p)

def load_fetch_state():
    try:
        d = jload(FETCH_STATE_FILE)  # v4.1 #2
        if isinstance(d, dict): return d
    except Exception: pass
    return {}

def save_fetch_state(st):
    try: _jsave_atomic(FETCH_STATE_FILE, st)
    except Exception as e: print(f"  fetch-state save err: {e}")

def parse_ts(s):
    """ISO timestamp -> aware datetime (naive = UTC); None if unparsable."""
    try:
        d = datetime.fromisoformat(str(s).strip().replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except Exception:
        return None

def is_stale(updated, now=None, hours=None):
    """v4.1 #3: older than STALE_HOURS by <updated>."""
    d = parse_ts(updated) if updated else None
    if d is None: return False
    now = now or datetime.now(timezone.utc)
    return (now - d) > timedelta(hours=hours or STALE_HOURS)

def parse_feed(raw, assign):
    """v4.1 #2: parse one Atom feed into entry dicts. `assign(term, link)` returns the subreddit name
    for an entry (term = <category term=...>, link = entry permalink)."""
    clean = re.sub(r'xmlns[^=]*="[^"]*"', '', raw)
    out = []
    for exml in re.findall(r'<entry>(.*?)</entry>', clean, re.DOTALL):
        pid = None
        for pat in [r'<id>\s*t3_([a-z0-9]+)\s*</id>', r'<id>\s*(?:tag:reddit\.com,\d{4}:)[^:]*:t3_([a-z0-9]+)', r'<id>\s*(?:https?://[^/]+/[^/]+/[^/]+/comments/)([a-z0-9]+)', r'<id>\s*([a-z0-9]+)']:
            m = re.search(pat, exml, re.I)
            if m: pid = m.group(1); break
        if not pid: continue
        if pid.startswith('t1_'): continue
        tm = re.search(r'<title[^>]*>(.*?)</title>', exml, re.DOTALL)
        title = html.unescape(tm.group(1).strip()) if tm else "Untitled"
        am = re.search(r'<name>(.*?)</name>', exml, re.DOTALL)
        # v4.1 #11: prefix removal, not lstrip — '/u/uwu_girl' must give 'uwu_girl',
        # but lstrip('/u/') also eats leading u's ('wu_girl')
        author = html.unescape(am.group(1).strip()) if am else "unknown"
        if author.startswith('/u/'): author = author[3:]
        elif author.startswith('u/'): author = author[2:]
        lm = re.search(r'<link[^>]+href="([^"]+)"', exml)
        link = lm.group(1) if lm else ""
        cm = re.search(r'<content[^>]*>(.*?)</content>', exml, re.DOTALL)
        content_html = html.unescape(cm.group(1).strip()) if cm else ""
        um = re.search(r'<updated>\s*([^<]+?)\s*</updated>', exml)
        tmm = re.search(r'<category[^>]*\bterm="([^"]+)"', exml)
        # v4.1 #10b: the entry thumbnail carries the gallery cover (preview.redd.it -> i.redd.it)
        thm = re.search(r'<media:thumbnail[^>]+url="([^"]+)"', exml)
        out.append({'id': norm_id(pid), 'title': title, 'author': author, 'link': link,
                    'html': content_html, 'updated': um.group(1) if um else "",
                    'subreddit': assign(tmm.group(1) if tmm else "", link),
                    'thumb': thm.group(1) if thm else ""})
    return out

def make_assign(names):
    """Entry -> sub name: <category term> (case-insensitive), fallback the permalink /r/<sub>/."""
    low = {n.lower(): n for n in names}
    def assign(term, link):
        if term and term.lower() in low: return low[term.lower()]
        m = re.search(r'/r/([^/]+)/', link or "")
        if m and m.group(1).lower() in low: return low[m.group(1).lower()]
        return term or (m.group(1) if m else "unknown")
    return assign

def _dead_feeds(state, now=None):
    """v4.1 #15: live view of the dead-feed map {name_lower: {"until": iso, "code": n}}, expired entries pruned."""
    now = now or datetime.now(timezone.utc)
    out = {}
    for k, v in (state.get("dead") or {}).items():
        if isinstance(v, dict):
            until, code = v.get("until"), v.get("code", 0)
        else:
            until, code = str(v), 0
        ts = parse_ts(until)
        if ts is not None and ts > now:
            out[str(k).lower()] = {"until": until, "code": code}
    return out

def fetch_all(plain, users, state, deadline):
    """v4.1 #2: batched plain subs, then up to FETCH_USER_MAX u_ feeds singly. Returns (entries, stats).
    stats: requests, failed (list of sub names), user_cursor, dead, min_window_min.
    v4.1 #15: a u_ feed that answered 403/404 is skipped for DEAD_FEED_HOURS (no request,
    not in failed); transient failures (429/5xx/timeout) keep the failed-first retry."""
    now_utc = datetime.now(timezone.utc)
    failed_prev = {str(x).lower() for x in state.get("failed", [])}
    dead = _dead_feeds(state, now_utc)                                          # v4.1 #15
    plain = sorted(plain, key=lambda n: n.lower() not in failed_prev)   # failed subs first (stable)
    stats = {"requests": 0, "failed": [], "dead": dead, "min_window_min": -1}   # v4.1 #15/#16
    entries = []
    jobs = [(names, batch_url(names), make_assign(names)) for names in build_batches(plain)]
    live_users = [u for u in users if u.lower() not in dead]                    # v4.1 #15
    for u in users:
        if u.lower() in dead:
            d = dead[u.lower()]
            print(f"DEAD {u} ({d['code']}) skipped until {d['until']}")         # not a request, not failed
    chosen, cursor = pick_users(live_users, state.get("user_cursor", 0), failed_prev)
    stats["user_cursor"] = cursor
    for u in chosen:
        jobs.append(([u], user_url(u), (lambda term, link, _u=u: _u)))
    for i, (names, url, assign) in enumerate(jobs, 1):
        print(f"--- {'+'.join(names)} ---")
        text, n = fetch_feed(url, deadline)
        stats["requests"] += n
        if not text:
            if len(names) == 1 and names[0].startswith("u_") and _FETCH.get("last_code") in (403, 404):
                # v4.1 #15: dead user feed — skip for DEAD_FEED_HOURS instead of failing every tick
                dl = dead[names[0].lower()] = {
                    "until": (datetime.now(timezone.utc) + timedelta(hours=DEAD_FEED_HOURS)).isoformat(timespec="seconds"),
                    "code": _FETCH["last_code"]}
                print(f"DEAD {names[0]} ({dl['code']}) until {dl['until']} — skipping next ticks")
                continue
            print("  no data")
            stats["failed"].extend(names)
            continue
        got = parse_feed(text, assign)
        print(f"  {len(got)} entries")
        entries.extend(got)
        # v4.1 #16: window metric — age of the oldest entry by <updated>
        ages = [(now_utc - t).total_seconds() / 60.0 for t in (parse_ts(e.get("updated")) for e in got)
                if t is not None and (now_utc - t).total_seconds() >= 0]
        oldest = int(max(ages)) if ages else -1
        print(f"WINDOW batch={i} subs={len(names)} entries={len(got)} oldest_age_min={oldest}")
        stats["min_window_min"] = oldest if stats["min_window_min"] < 0 else min(stats["min_window_min"], oldest)
        if len(got) == WINDOW_WARN_ENTRIES and 0 <= oldest < WINDOW_WARN_MIN_AGE:
            print(f"WINDOW_WARN batch={i}")   # v4.1 #16: a full window this young can hide posts
    # v5.1 arctic feed fallback (2026-11-18, operator go): Reddit RSS outage —
    # cover failed plain subs from the Arctic Shift archive, ARCTIC_FEED_MAX
    # per tick, rotating cursor in the fetch state so coverage rotates across
    # ticks. RSS-failed subs stay in stats["failed"] either way.
    if ARCTIC_FEED_FALLBACK and stats["failed"]:
        arctic_subs = [n for n in stats["failed"] if not n.startswith("u_")]
        if arctic_subs:
            n_all = max(len(plain), 1)
            cursor = int(state.get("arctic_cursor") or 0) % n_all
            rot = plain[cursor:] + plain[:cursor]
            fail_low = {s.lower() for s in arctic_subs}
            picked = [n for n in rot if n.lower() in fail_low][:ARCTIC_FEED_MAX]
            if picked and time.monotonic() < deadline:
                state["arctic_cursor"] = (cursor + ARCTIC_FEED_MAX) % n_all
                got, done = arctic_feed_entries(picked, deadline)
                if got:
                    entries.extend(got)
                    stats["requests"] += len(done)
    return entries, stats

# v4.1 #3: backlog (failed / no-media / deferred posts retried each tick, expires 48 h after first_seen)
def load_backlog():
    try: d = jload(BACKLOG_FILE)
    except Exception: return {}
    out = {}
    for it in (d if isinstance(d, list) else []):
        if isinstance(it, dict) and it.get("pid"): out[it["pid"]] = it
    return out

def save_backlog(b):
    try: _jsave_atomic(BACKLOG_FILE, list(b.values()))
    except Exception as e: print(f"  backlog save err: {e}")

def new_serial(log_con):
    serial = f"{random.randint(100000, 999999)}"
    for _ in range(10):
        candidate = f"{random.randint(100000, 999999)}"
        if log_con:
            existing = log_con.execute("SELECT 1 FROM deliveries WHERE serial=? AND sent_at >= date('now','-3 days')", (candidate,)).fetchone()
            if not existing:
                serial = candidate
                break
        else:
            serial = candidate
            break
    return serial

# v4.1 #6: startup sweep of the temp dir (files only, that dir only)
def sweep_temp(max_age_h=6, now=None):
    now = now if now is not None else time.time()
    n = 0
    try:
        for p in TEMP_DIR.iterdir():
            try:
                if p.is_file() and not p.is_symlink() and now - p.stat().st_mtime > max_age_h * 3600:
                    p.unlink(); n += 1
            except OSError: pass
    except OSError: pass
    if n: print(f"  temp sweep: removed {n} old files")
    return n

class RunCtx:
    """v4.1 #3: per-tick bookkeeping. Every candidate is settled exactly once as
    delivered / seen / stale / backlog / queued; the sub cap is charged once per delivered post."""
    def __init__(self, con, log_con, sc, sent_ids, sent_urls, backlog, retry_queue):
        self.con, self.log_con, self.sc = con, log_con, sc
        self.sent_ids, self.sent_urls = sent_ids, sent_urls
        self.backlog, self.retry_queue = backlog, retry_queue
        self.charged, self.used = set(), set()
        self.final, self.settle_log = {}, []
        self.rate_blocked = False
        self.success = self.fail = self.subcap_skips = 0
        self.n = dict(found=0, stale=0, seen_dup=0, dup=0, nomedia=0, capped=0, queued=0)

    def settle(self, pid, cat):
        self.settle_log.append((pid, cat))
        self.final.setdefault(pid, cat)

    def mark_seen(self, pid, link=None, cat="seen"):
        """seen = delivered, judged duplicate, skip-user, expired, stale, or dropped after max attempts."""
        self.sent_ids.add(pid)
        if link: self.sent_urls.add(link)
        self.backlog.pop(pid, None)
        if not DRY:
            insert_sent_post(self.con, pid)
            self.con.commit()
        self.settle(pid, cat)

    def capped(self, post):
        return self.sc['counts'].get(str(post.get('subreddit', '')).lower(), 0) >= SUB_DAILY_CAP

    def charge_once(self, post):
        pid = post.get('id') or post.get('pid')
        if pid in self.charged or post.get('charged'): return
        self.charged.add(pid)
        k = str(post.get('subreddit', '')).lower()
        self.sc['counts'][k] = self.sc['counts'].get(k, 0) + 1
        if not DRY:
            try: jsave(SUBCOUNT_FILE, self.sc)
            except Exception as e: print(f"  sub-cap save error (ignored): {e}")

    def delivered(self, post, serial=None):
        self.charge_once(post)
        pid = post.get('id') or post.get('pid')
        self.mark_seen(pid, post.get('link'), "delivered")

    def to_backlog(self, post, serial, attempt):
        """Park a post for the next tick. attempt=True only for a real extraction/download/send failure."""
        pid = post.get('id') or post.get('pid')
        it = self.backlog.get(pid) or {"first_seen": datetime.now(timezone.utc).isoformat(), "attempts": 0}
        it.update({"pid": pid, "subreddit": post.get("subreddit", ""), "title": post.get("title", ""),
                   "author": post.get("author", "unknown"), "link": post.get("link", ""),
                   "html": post.get("html", ""), "serial": serial or post.get("serial") or it.get("serial"),
                   "updated": post.get("updated", it.get("updated", "")),
                   "thumb": post.get("thumb", it.get("thumb", ""))})   # v4.1 #10b: cover survives the retry
        if attempt: it["attempts"] = it.get("attempts", 0) + 1
        if it["attempts"] >= BACKLOG_MAX_ATTEMPTS:
            print(f"  BACKLOG DROP {pid} after {it['attempts']} attempts")
            self.mark_seen(pid, post.get("link"), "seen")
            return "dropped"
        self.backlog[pid] = it
        self.settle(pid, "backlog")
        return "backlog"

    def queued(self, post, serial, retry_at=None):
        enqueue_retry(self.retry_queue, post, serial, retry_at=retry_at)
        if post.get('id') in self.charged or post.get('charged'):
            self.retry_queue[-1]["charged"] = True
        if not DRY: save_retry_queue(self.retry_queue)  # v4.1 #3: persist at once, as v4 did
        self.backlog.pop(post.get('id'), None)
        self.n['queued'] += 1
        self.settle(post.get('id'), "queued")

    def expire_backlog(self, now=None):
        now = now or datetime.now(timezone.utc)
        for pid, it in list(self.backlog.items()):
            if pid in self.sent_ids:
                self.backlog.pop(pid, None); continue
            fs = parse_ts(it.get("first_seen"))
            if fs is not None and now - fs > timedelta(hours=BACKLOG_TTL_HOURS):
                print(f"  BACKLOG EXPIRE {pid} (first seen {it.get('first_seen')})")
                self.mark_seen(pid, it.get("link"), "seen")
            elif it.get("attempts", 0) >= BACKLOG_MAX_ATTEMPTS:
                print(f"  BACKLOG DROP {pid} after {it.get('attempts')} attempts")
                self.mark_seen(pid, it.get("link"), "seen")

def backlog_post(it):
    return {'id': it['pid'], 'title': it.get('title', ''), 'author': it.get('author', 'unknown'),
            'link': it.get('link', ''), 'subreddit': it.get('subreddit', ''), 'html': it.get('html', ''),
            'updated': it.get('updated', ''), 'serial': it.get('serial'), 'thumb': it.get('thumb', '')}  # v4.1 #10b

# v4.2: fair send order. `posts` arrive newest first, so each sub's own queue is newest first.
# Round k deals the k-th post of every sub that still has one; inside a round the subs with the
# fewest sends today go first (random tiebreak). One busy sub can therefore take at most one slot
# per round of the MAX_POSTS attempt budget. A sub already at SUB_DAILY_CAP goes last: its posts
# are deferred anyway and must not sit in front of a post that can be delivered.
def fair_interleave(posts, counts):
    queues = {}
    for p in posts:
        queues.setdefault(str(p.get("subreddit", "")).lower(), []).append(p)
    capped = [s for s in queues if counts.get(s, 0) >= SUB_DAILY_CAP]
    live = [s for s in queues if s not in capped]
    out, k = [], 0
    while live:
        random.shuffle(live)                                   # random tiebreak ...
        live.sort(key=lambda s: counts.get(s, 0))              # ... under a stable sort on sends today
        out.extend(queues[s][k] for s in live)
        k += 1
        live = [s for s in live if len(queues[s]) > k]
    for s in capped:
        out.extend(queues[s])
    return out

# v4.1 #17: send order. fifo = Card A behaviour (backlog oldest first, then fresh).
# newest = merge backlog + fresh, sort by <updated> descending, ties random.
# fair (default, v4.2) = the newest order dealt out round-robin by subreddit (fair_interleave).
def order_send_list(backlog_posts, cands, counts=None):
    if ORDER == "fifo":
        ordered = list(backlog_posts) + list(cands)
    else:
        merged = list(backlog_posts) + list(cands)
        if RANDOM_PICK:
            # group by subreddit → random inside the group → fair random interleave
            random.shuffle(merged)
            groups = {}
            for p in merged:
                groups.setdefault(str(p.get("subreddit") or "").lower(), []).append(p)
            keys = list(groups)
            random.shuffle(keys)
            ordered = []
            while any(groups[k] for k in keys):
                for k in keys:
                    if groups[k]:
                        ordered.append(groups[k].pop())
        else:
            random.shuffle(merged)   # ties land random (the sort below is stable)
            _epoch0 = datetime.min.replace(tzinfo=timezone.utc).timestamp()   # missing/unparsable <updated> sorts oldest
            def _when(p):
                ts = parse_ts(p.get("updated"))
                return ts.timestamp() if ts else _epoch0
            merged.sort(key=_when, reverse=True)
            ordered = fair_interleave(merged, counts or {}) if ORDER == "fair" else merged
    # operator directive: ALWAYS prefer video clips over pictures for the group.
    # Clip posts (video/redgifs/vreddit + gif — gifs convert to mp4 on send) are
    # attempted before image-only posts; each tier keeps its internal order, so
    # the fair subreddit round-robin survives inside both tiers. Disable with
    # REDDIT_WATCH_VIDEO_FIRST=0.
    if VIDEO_FIRST:
        vids = [p for p in ordered if post_is_video(p)]
        imgs = [p for p in ordered if not post_is_video(p)]
        if vids and imgs:
            print(f"ORDER: video-first — {len(vids)} clip post(s) ahead of {len(imgs)} picture post(s)")
        return vids + imgs
    return ordered

def post_is_video(p):
    """True when the post's extraction yields any playable clip (operator directive video-first preference)."""
    try:
        return any(t in VIDEO_TYPES for _, t in extract_media_from_html(p.get("html") or ""))
    except Exception:
        return False

def retry_post(item):
    return {'id': item.get('pid', ''), 'title': item.get('title', ''), 'author': item.get('author', 'unknown'),
            'link': item.get('link', ''), 'subreddit': item.get('subreddit', ''), 'html': item.get('html', ''),
            'charged': item.get('charged', False), 'serial': item.get('serial'), 'thumb': item.get('thumb', '')}  # v4.1 #10b

def build_candidates(ctx, entries):
    """v4.1 #3: filter fetched entries. Stale posts are marked seen as stale; posts already seen or
    already in the backlog / retry queue are skipped; nothing else is marked seen at fetch time."""
    in_flight = set(ctx.backlog) | {i.get("pid") for i in ctx.retry_queue}
    out, got = [], set()
    now = datetime.now(timezone.utc)
    for e in entries:
        pid = e['id']
        if pid in got: continue
        got.add(pid)
        ctx.n['found'] += 1
        if pid in ctx.sent_ids or pid in in_flight:
            ctx.n['seen_dup'] += 1; continue
        if is_stale(e.get('updated'), now):
            ctx.n['stale'] += 1; ctx.mark_seen(pid, None, "stale"); continue
        if e['author'].lower() in SKIP_USERS:
            print(f"  SKIP user: {e['author']}"); ctx.mark_seen(pid, None, "seen"); continue
        link = e['link'] or f"https://reddit.com/r/{e['subreddit']}/comments/{pid}"
        e['link'] = link
        if link in ctx.sent_urls:
            print(f"  PERMALINK dup: {link[:80]}")
            ctx.n['seen_dup'] += 1; ctx.mark_seen(pid, link, "seen"); continue
        e['title'] = bin_decode(e['title'])
        out.append(e)
        print(f"  NEW: {pid} - {e['title'][:60]}")
    return out

def handle_post(ctx, post, serial):
    """v4.1 #3/#4: deliver one post. Outcome precedence: queued > delivered > pending(fastdup) > rate > dup > fail."""
    pid, sub = post['id'], post['subreddit']
    media = extract_media_from_html(post['html'])
    # Prioritize videos & animations over static images
    vid_order = {'vreddit': 0, 'redgifs': 0, 'video': 0, 'gif': 1, 'gallery': 2, 'image': 3}
    media.sort(key=lambda x: vid_order.get(x[1], 99))
    if not media:
        print(f"  no media found")
        ctx.n['nomedia'] += 1
        ctx.to_backlog(post, serial, attempt=True)
        return 'nomedia'
    print(f"  {len(media)} media items")
    # Content-fingerprint dedup: skip if same title/author/first-media-domain seen
    fp = compute_fingerprint(post['title'], post['author'], [u for u, _ in media])
    matched_pid = check_fingerprint(ctx.con, fp)
    if matched_pid and matched_pid != pid:
        print(f"  CONTENT DUP: fingerprint matches post {matched_pid}")
        ctx.n['dup'] += 1
        ctx.mark_seen(pid, post['link'], "seen")
        return 'dup'
    caption = f"{post['title']}\n\n#[{serial}]"
    if len(caption) > 1024: caption = caption[:1020]+" [...]"
    rate_limited = post_delivered = pending = queued = False
    any_fail = any_nondup = False
    for idx, (url, typ) in enumerate(media):
        can_send, reason = check_rate_limits(ctx.con)   # v4.1 #4: gate before every send
        if not can_send:
            print(f"  Rate limit: {reason}")
            rate_limited = True
            break
        sent, tg_ok, wa_ok = process_media(url, typ, pid, idx, caption, ctx.con, subreddit_hint=sub, post_meta=post)
        if sent == 'deferred':
            pending = True; any_nondup = True
            continue
        if wa_ok in ("quiet_hours", "cap_reached", "api_outage"):
            queued = True
            break
        if sent:
            ctx.success += 1
            post_delivered = any_nondup = True
            if typ != 'gallery':
                track_send(ctx.con)
            log_delivery_once(ctx.log_con, serial, pid, post['link'], sub, post['title'], post['author'], tg_ok, wa_ok, 1, typ)  # v4.1 #9
        else:
            if _MEDIA_WHY["v"] != "dup": any_fail = any_nondup = True
            if wa_ok is False or tg_ok is False:
                ctx.fail += 1
    if post_delivered:
        insert_fingerprint(ctx.con, fp, pid)
        ctx.charge_once(post)
    if queued:
        # quiet hours retry at 07:00, cap/outage in ~50 min (same as v4)
        ctx.queued(post, serial, retry_at=None if wa_ok == "quiet_hours" else next_cap_retry())
        return 'queued'
    if post_delivered:
        ctx.delivered(post, serial)
        return 'delivered'
    if pending:
        return 'pending'   # settled by the fastdup flush hooks
    if rate_limited:
        ctx.rate_blocked = True
        ctx.to_backlog(post, serial, attempt=False)
        return 'rate'
    if not any_fail:
        ctx.n['dup'] += 1
        ctx.mark_seen(pid, post['link'], "seen")
        return 'dup'
    ctx.to_backlog(post, serial, attempt=True)
    return 'fail'

def select_and_send(ctx, cands):
    """v4.1 #3: send loop over backlog + fresh candidates. MAX_POSTS is the per-tick send ceiling and
    excess goes to the backlog; a sub at its daily cap is skipped without consuming MAX_POSTS."""
    processed = 0
    for post in cands:
        pid = post['id']
        if pid in ctx.used: continue
        ctx.used.add(pid)
        serial = post.get('serial') or new_serial(ctx.log_con)
        if ctx.capped(post):
            ctx.n['capped'] += 1; ctx.subcap_skips += 1
            print(f"  SUB-CAP: r/{post.get('subreddit')} at {SUB_DAILY_CAP}/{SUB_DAILY_CAP} today — deferring {pid}")
            if not DRY: ctx.to_backlog(post, serial, attempt=False)
            else: ctx.settle(pid, "backlog")
            continue
        if processed >= MAX_POSTS or ctx.rate_blocked:
            if not DRY: ctx.to_backlog(post, serial, attempt=False)
            else: ctx.settle(pid, "backlog")
            continue
        processed += 1
        print(f"  [{processed}/{MAX_POSTS}] {pid} r/{post['subreddit']}: {post['title'][:50]} → #{serial}")
        if DRY:
            media = extract_media_from_html(post['html'])
            if not media:
                ctx.n['nomedia'] += 1; print("  DRY: no media")
            else:
                print(f"  DRY: would send {len(media)} media")
            ctx.settle(pid, "backlog")
            continue
        handle_post(ctx, post, serial)

def process_retry_queue(ctx):
    """v4.1 #3/#4: quiet-hours / cap retry queue. Rate limits are checked before every send;
    a rate-limit deferral burns no attempt."""
    queue = load_retry_queue()
    now_iso = datetime.now().isoformat()
    still_queued = []
    if queue:  # v4.1 #3/#4
        print(f"=== Retry queue: {len(queue)} items ===")
    for item in queue:
        if item.get("retry_at", "") > now_iso or ctx.rate_blocked:
            still_queued.append(item)
            continue
        pid_r = item.get("pid", "")
        sub_r = item.get("subreddit", "")
        serial_r = item.get("serial", "")
        attempts_r = item.get("attempts", 0)
        title_r = item.get("title", "")
        print(f"  RETRY {pid_r} attempt {attempts_r+1}: {title_r[:50]}")
        media_r = extract_media_from_html(item.get("html", ""))
        vid_order_r = {'vreddit': 0, 'redgifs': 0, 'video': 0, 'gif': 1, 'gallery': 2, 'image': 3}
        media_r.sort(key=lambda x: vid_order_r.get(x[1], 99))
        if not media_r:
            print(f"    no media in retry item — dropping")
            ctx.mark_seen(pid_r, item.get("link"), "seen")  # v4.1 #3
            continue
        caption_r = f"{title_r}\n\n#[{serial_r}]"
        if len(caption_r) > 1024: caption_r = caption_r[:1020]+" [...]"
        quiet_again = cap_again = delivered_any = pending_any = rate_hit = False  # v4.1 #3
        for idx_r, (url_r, typ_r) in enumerate(media_r):
            can_send, reason = check_rate_limits(ctx.con)   # v4.1 #4
            if not can_send:
                print(f"  Rate limit: {reason}")
                rate_hit = True
                ctx.rate_blocked = True
                break
            sent_r, tg_ok_r, wa_ok_r = process_media(url_r, typ_r, pid_r, idx_r, caption_r, ctx.con, subreddit_hint=sub_r, post_meta=item)
            if sent_r == 'deferred':
                # handled by fastdup flush at end of run
                pending_any = True  # v4.1 #3
                continue
            if wa_ok_r == "quiet_hours":
                quiet_again = True
                break
            if wa_ok_r in ("cap_reached", "api_outage"):
                cap_again = True
                break
            if sent_r:
                delivered_any = True
                ctx.success += 1  # v4.1 #3
                if typ_r != 'gallery':
                    track_send(ctx.con)  # v4.1 #3
        if rate_hit and not delivered_any:
            still_queued.append(item)   # v4.1 #4: no attempt burned
            continue
        if quiet_again:
            attempts_r += 1
            if attempts_r > 3:
                print(f"    GIVING UP on {pid_r} after {attempts_r} attempts")
                ctx.mark_seen(pid_r, item.get("link"), "seen")  # v4.1 #3
                continue
            item["attempts"] = attempts_r
            item["retry_at"] = next_morning_7am()
            still_queued.append(item)
            print(f"    still in quiet hours — rescheduled to {item['retry_at']}")
        elif cap_again:
            # Mimicry cap requeue — do NOT burn attempts (cap hits can chain across hours);
            # give up only after a pathological streak (48 cap-blocks = cap dead 2+ days)
            item["cap_requeues"] = item.get("cap_requeues", 0) + 1
            if item["cap_requeues"] > 48:
                print(f"    GIVING UP on {pid_r}: mimicry cap blocked {item['cap_requeues']} consecutive retries")
                ctx.mark_seen(pid_r, item.get("link"), "seen")  # v4.1 #3
                continue
            item["retry_at"] = next_cap_retry()
            still_queued.append(item)
            print(f"    mimicry cap still hot — rescheduled to {item['retry_at']}")
        else:
            if delivered_any:
                print(f"    RETRY OK: {pid_r}")
                # v4.1 #9: one deliveries row per (serial, post_id)
                log_delivery_once(ctx.log_con, serial_r, pid_r, item.get("link", ""), sub_r, title_r,
                                  item.get("author", "unknown"), None, True, 1, "retry")
                ctx.delivered(retry_post(item), serial_r)
            elif pending_any:
                pass   # settled by the fastdup flush hooks
            else:
                print(f"    retry failed (non-quiet) — to backlog {pid_r}")  # v4.1 #3
                ctx.to_backlog(retry_post(item), serial_r, attempt=True)  # v4.1 #3
    save_retry_queue(still_queued)
    ctx.retry_queue = still_queued
    return still_queued

def make_flush_hooks(ctx):
    """v4.1 #3: let the fastdup flush settle deferred images through the same bookkeeping."""
    def pp(item):
        p = dict(item.get("post") or {})
        if "id" not in p: p["id"] = p.get("pid") or item.get("pid")
        p.setdefault("subreddit", item.get("subreddit", ""))
        p.setdefault("title", item.get("caption", "").split("\n\n")[0])
        return p
    def serial_of(item):
        m = re.search(r'#\[?(\d{6})\]?', item.get("caption") or "")
        return m.group(1) if m else None
    return {
        "delivered": lambda item: (ctx.delivered(pp(item), serial_of(item)), setattr(ctx, "success", ctx.success + 1)),
        "dup": lambda item: (ctx.n.__setitem__('dup', ctx.n['dup'] + 1), ctx.mark_seen(pp(item)["id"], pp(item).get("link"), "seen")),
        "fail": lambda item: ctx.to_backlog(pp(item), serial_of(item), attempt=True),
        "defer": lambda item: ctx.to_backlog(pp(item), serial_of(item), attempt=False),
        "queued": lambda item: (ctx.n.__setitem__('queued', ctx.n['queued'] + 1), ctx.settle(pp(item)["id"], "queued")),
    }

def main():
    # Cron mutex — prevent overlapping runs
    lock_fd = open(LOCK_FILE, 'w')
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except IOError:
        print("Another instance is running — exiting.")
        sys.exit(0)

    if not DRY: sweep_temp()   # v4.1 #6
    watch = dedupe_watch(jload(WATCH_FILE))   # v4.1 #5
    plain = [n for n in watch if not n.startswith("u_")]
    users = [n for n in watch if n.startswith("u_")]
    print(f"=== Watch list: {len(plain)} subs + {len(users)} user feeds ===")
    con = init_db()
    log_con = init_log_db()

    # Load sent IDs from DB; migrate from JSON on first run
    sent_ids = load_sent_posts(con)
    if not sent_ids and Path(SENT_FILE).exists():
        try:
            sent_raw = jload(SENT_FILE)
            migrated = set(norm_id(s) for s in sent_raw)
            for sid in migrated: insert_sent_post(con, sid)
            con.commit()
            sent_ids = migrated
            print(f"Migrated {len(sent_ids)} sent IDs from JSON to DB")
        except: pass
    # Load sent URLs (permalinks) — catches same URL from different RSS paths
    sent_urls = set()
    if Path(SENT_URLS_FILE).exists():
        try: sent_urls = set(jload(SENT_URLS_FILE))
        except: pass

    ctx = RunCtx(con, log_con, load_subcounts(), sent_ids, sent_urls, load_backlog(), [])
    # Process quiet-hours retry queue first
    if not DRY: process_retry_queue(ctx)
    else: ctx.retry_queue = load_retry_queue()
    ctx.expire_backlog()

    # v4.1 #2: multireddit fetch
    state = load_fetch_state()
    deadline = time.monotonic() + FETCH_BUDGET_S
    entries, fstats = fetch_all(plain, users, state, deadline)
    if not DRY:
        save_fetch_state({"failed": [n.lower() for n in fstats["failed"]],
                          "user_cursor": fstats["user_cursor"], "last_fetch": datetime.now().isoformat(),
                          "dead": fstats["dead"],                           # v4.1 #15: 403/404 u_ feeds stay skipped for 24 h
                          "arctic_cursor": state.get("arctic_cursor", 0)})  # v5.1: arctic fallback rotation
    cands = build_candidates(ctx, entries)
    print(f"\n=== {len(cands)} new ===")
    random.shuffle(cands)   # the real order is applied by order_send_list (v4.2: a sort follows, so this shuffle only feeds its tie-break)
    backlog_posts = [backlog_post(it) for it in sorted(ctx.backlog.values(), key=lambda i: i.get("first_seen", ""))]
    select_and_send(ctx, order_send_list(backlog_posts, cands, ctx.sc["counts"]))   # v4.1 #17; v4.2: sends-today feed the fair order
    # fastdup end-of-run batch check + delivery for deferred images
    fd_sent, fd_fail = flush_fastdup_pending(con, log_con, ctx.retry_queue, hooks=make_flush_hooks(ctx))
    ctx.fail += fd_fail  # v4.1 #3
    if not DRY: save_retry_queue(ctx.retry_queue)  # v4.1 #0
    log_con.close()
    if not DRY:
        save_backlog(ctx.backlog)
        # Trim & persist sent posts DB
        trim_sent_posts(con, SENT_CAP)
        # Save sent URLs (permalinks) — keep last N
        sent_urls_list = list(sent_urls)
        if len(sent_urls_list) > SENT_CAP: sent_urls_list = sent_urls_list[-SENT_CAP:]
        jsave(SENT_URLS_FILE, sent_urls_list)
        # JSON backup of sent IDs (DB is authoritative)
        final_ids = [f"t3_{sid}" for sid in sent_ids]
        if len(final_ids) > SENT_CAP: final_ids = final_ids[-SENT_CAP:]
        jsave(SENT_FILE, final_ids)
    n = ctx.n
    # v4.1 #8: funnel line, printed before DONE (v4.1 #16: + min_window_min)
    print(f"FUNNEL requests={fstats['requests']} failed_subs={len(fstats['failed'])} found={n['found']} stale={n['stale']} "
          f"seen_dup={n['seen_dup']} dup={n['dup']} nomedia={n['nomedia']} capped={n['capped']} sent={ctx.success} "
          f"queued={n['queued']} backlog={len(ctx.backlog)} min_window_min={fstats['min_window_min']}")
    print(f"\n=== DONE: {ctx.success} files sent, {ctx.fail} fails (sub-cap skips: {ctx.subcap_skips}) ===")
    hour_ago = (datetime.now() - timedelta(hours=1)).isoformat()
    day_ago = (datetime.now() - timedelta(days=1)).isoformat()
    hourly_count = con.execute("SELECT COUNT(*) FROM rate_tracker WHERE sent_at >= ?", (hour_ago,)).fetchone()[0]
    daily_count = con.execute("SELECT COUNT(*) FROM rate_tracker WHERE sent_at >= ?", (day_ago,)).fetchone()[0]
    print(f"Rate limit status: {hourly_count}/{HOURLY_LIMIT} hourly, {daily_count}/{DAILY_LIMIT} daily")
    con.close()

if __name__ == "__main__":
    main()
