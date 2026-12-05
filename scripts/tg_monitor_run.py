#!/usr/bin/env python3
"""TG->WA monitor loop: poll watched Telegram channels, forward new posts to WhatsApp.

Reads   ~/.hermes/data/tg-mirror/watchlist.json  (channels + watermarks + target chat)
Writes  ~/.hermes/data/tg-mirror/state.json      (per-msg failure counters)
        ~/.hermes/data/tg-mirror/run-log.jsonl   (tick log)
Env     TG_MIRROR_DRY=1        -> report what WOULD be sent, send nothing
        TG_MIRROR_MAX=10       -> max messages per tick (default 10)

Rules: serve-copy + file.url send (1MB inline cap), storage rule = delete media
after send, batch pause between album items, watermark advances only past msgs
that succeeded or hard-failed 3x (poison skip).
"""
import os, sys, json, time, shutil, subprocess, uuid, asyncio, re, random
from pathlib import Path

sys.path = [p for p in sys.path if '.hermes/installs/' not in p]
import requests
from telethon import TelegramClient
from telethon.sessions import StringSession

DATA = Path(os.path.expanduser('~/.hermes/data/tg-mirror'))
WATCHLIST = DATA / 'watchlist.json'
STATE = DATA / 'state.json'
RUNLOG = DATA / 'run-log.jsonl'
SERVE_DIR = Path('/tmp/reddit-watch-serve')
SERVE_BASE = 'http://localhost:8080'
API = 'https://your-chatlytics-host.example/api/v1/send'
DRY = os.environ.get('TG_MIRROR_DRY') == '1'
MAX_PER_TICK = int(os.environ.get('TG_MIRROR_MAX', '10'))
# Truly random source pick: shuffle the channel order every tick and give each
# channel a random budget, so one busy channel can't drain the whole tick.
RANDOM_PICK = os.environ.get('TG_MIRROR_RANDOM', '1') == '1'
PER_CHANNEL_MAX = int(os.environ.get('TG_MIRROR_PER_CHANNEL_MAX', '3'))
POISON_LIMIT = 3
BATCH_PAUSE = 4  # seconds between messages of one album

def load_token():
    env = {}
    with open(os.path.expanduser('~/.hermes/data/reddit-watch.env')) as f:
        for line in f:
            if '=' in line and not line.strip().startswith('#'):
                k, v = line.strip().split('=', 1)
                env[k] = v
    return env['CHATLYTICS_BOT_TOKEN']

BUILTIN_FILTERS = {
    'suffix_separator_promo': r'\n+_{8,}[^\n]*(?:\n[^\n]*)*$',
    'suffix_subscribe_line':  r'\n+[^\n]*(?:[Ss]ubscribe|t\.me/\w+)[^\n]*$',
    'prefix_promo_sep':       r'^\s*[^\n]*(?:[Ss]ubscribe|t\.me/\w+)[^\n]*\n+_{8,}\n?',
    'prefix_subscribe_line':  r'^[^\n]*(?:[Ss]ubscribe|t\.me/\w+)[^\n]*\n+',
}

def build_filters(wl):
    names = wl.get('text_filters', {}).get('builtin', list(BUILTIN_FILTERS.keys()))
    rxs = [re.compile(BUILTIN_FILTERS[n]) for n in names if n in BUILTIN_FILTERS]
    for pat in wl.get('text_filters', {}).get('custom', []):
        rxs.append(re.compile(pat))
    return rxs

def clean_caption(text, rxs):
    if not text:
        return text
    prev = None
    while prev != text:
        prev = text
        for rx in rxs:
            text = rx.sub('', text)
    return text.strip()

def log(entry):
    with open(RUNLOG, 'a') as f:
        f.write(json.dumps(entry, ensure_ascii=False) + '\n')

def load_state():
    if STATE.exists():
        return json.load(open(STATE))
    return {}

def save_state(st):
    json.dump(st, open(STATE, 'w'), indent=2)
    os.chmod(STATE, 0o600)

def send_media(token, chat, fpath, mtype, caption):
    SERVE_DIR.mkdir(parents=True, exist_ok=True)
    token_name = uuid.uuid4().hex + os.path.splitext(fpath)[1].lower()
    dest = SERVE_DIR / token_name
    shutil.copy2(fpath, dest)
    payload = {'chatId': chat, 'type': mtype, 'file': {'url': f'{SERVE_BASE}/{token_name}'},
               'caption': (caption or '')[:1024]}
    r = requests.post(API, json=payload,
                      headers={'Content-Type': 'application/json', 'Authorization': 'Bearer ' + token},
                      timeout=300)
    ok = False
    why = ''
    try:
        body = r.json()
        ok = bool(body.get('ok'))
        if not ok:
            why = str(body.get('error') or body)[:160]
    except Exception:
        why = f'http={r.status_code} {(r.text or "")[:120]}'
    # storage rule: serve copy always deleted; source deleted by caller on success
    try:
        dest.unlink()
    except Exception:
        pass
    return ok, why


SHRINK_MB = int(os.environ.get('TG_MIRROR_SHRINK_MB', '45'))
QUIET_RE = re.compile(r'until (\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?Z?')


def quiet_until_from(why):
    """Epoch of the end of a gateway 'Inside quiet hours' window, or None."""
    m = QUIET_RE.search(why or '')
    if not m:
        return None
    try:
        from datetime import datetime, timezone
        return datetime.fromisoformat(m.group(1)).replace(tzinfo=timezone.utc).timestamp()
    except Exception:
        return None


def shrink_video(path):
    """Re-encode an oversized clip to ~720p/2.5Mbps (gateway upload limits are
    often well below the source size). Returns (path, shrunk); original on error."""
    try:
        if os.path.getsize(path) <= SHRINK_MB * 1024 * 1024:
            return path, False
    except OSError:
        return path, False
    out = path + '.small.mp4'
    cmd = ['ffmpeg', '-hide_banner', '-loglevel', 'error', '-y', '-i', path,
           '-vf', "scale='if(gt(ih,720),-2,iw)':'if(gt(ih,720),720,ih)'",
           '-c:v', 'libx264', '-preset', 'veryfast', '-crf', '27',
           '-maxrate', '2500k', '-bufsize', '5000k', '-pix_fmt', 'yuv420p',
           '-c:a', 'aac', '-b:a', '96k', '-movflags', '+faststart', out]
    try:
        r = subprocess.run(cmd, capture_output=True, timeout=600)
        if r.returncode == 0 and os.path.getsize(out) > 100_000:
            return out, True
    except Exception:
        pass
    try:
        os.unlink(out)
    except Exception:
        pass
    return path, False

def cleanup(fpath):
    try:
        os.remove(fpath)
    except Exception:
        pass

async def main():
    wl = json.load(open(WATCHLIST))
    st = load_state()
    token = load_token()
    env_creds = {}
    with open(os.path.expanduser('~/.hermes/data/telegram-userbot.env')) as f:
        for line in f:
            if '=' in line and not line.strip().startswith('#'):
                k, v = line.strip().split('=', 1)
                env_creds[k] = v
    sd = json.load(open(os.path.expanduser('~/.hermes/data/telegram-userbot.session.json')))
    client = TelegramClient(StringSession(sd['session']), int(env_creds['TG_API_ID']), env_creds['TG_API_HASH'])
    await client.connect()
    if not await client.is_user_authorized():
        log({'tick': time.time(), 'error': 'session dead'})
        print(json.dumps({'error': 'session dead'}))
        return

    quiet_until = float(st.get('quiet_until') or 0)
    if quiet_until > time.time():
        print(json.dumps({'quiet': True, 'resume_in_s': int(quiet_until - time.time()),
                          'summary': []}, ensure_ascii=False))
        await client.disconnect()
        return

    tick_summary = []
    tick_sent = 0
    channels = [c for c in wl.get('channels', []) if c.get('enabled')]
    if RANDOM_PICK:
        random.shuffle(channels)
    for ch_entry in channels:
        if not ch_entry.get('enabled'):
            continue
        ent, wm = ch_entry['entity'], ch_entry.get('watermark', 0)
        rxs = build_filters(ch_entry)
        chat_title = ch_entry.get('title', str(ent))
        sent = 0
        failed = 0
        attempts = 0
        skipped = 0
        quiet_hit = False
        last_err = ''
        new_wm = wm
        budget = max(0, MAX_PER_TICK - tick_sent)
        if RANDOM_PICK and budget > 0 and not DRY:
            budget = min(budget, random.randint(1, max(1, PER_CHANNEL_MAX)))
        try:
            msgs = await client.get_messages(ent, min_id=wm, reverse=True, limit=50)
        except Exception as e:
            log({'tick': time.time(), 'chat': chat_title, 'error': f'fetch: {type(e).__name__}'})
            continue
        # group albums: collect by grouped_id
        batches, order = {}, []
        for m in msgs:
            key = ('a', m.grouped_id) if m.grouped_id else ('s', m.id)
            if key not in batches:
                batches[key] = []
                order.append(key)
            batches[key].append(m)
        if RANDOM_PICK:
            random.shuffle(order)   # random post inside the channel too
        for key in order:
            if quiet_hit and not DRY:
                break   # gateway is closed for the night
            group = batches[key]
            first = group[0]
            if first.id <= wm:
                continue
            fails = st.get('fails', {}).get(str(first.id), 0)
            if fails >= POISON_LIMIT:
                new_wm = max(new_wm, first.id)
                continue
            if budget <= 0 and not DRY:
                break  # tick budget spent — leave this channel for the next tick
            if attempts + len(group) > budget and not DRY:
                if RANDOM_PICK:
                    # random pick semantics: this post loses the draw for good.
                    # Advancing the watermark past it is the whole record — it
                    # will not be fetched again (min_id=wm).
                    new_wm = max(new_wm, max(m.id for m in group))
                    skipped += 1
                    continue
                break  # leave the rest for next tick (watermark stays behind)
            caption = clean_caption((first.message or ''), rxs)
            try:
                if DRY:
                    tick_summary.append({'chat': chat_title, 'msg': first.id, 'would_send': len(group),
                                         'caption': caption[:120]})
                    continue  # dry advances nothing — preview only
                ok_all = True
                for i, m in enumerate(group):
                    if not m.media:
                        continue
                    path = await client.download_media(m, file=str(DATA / 'tmp_'))
                    ext = os.path.splitext(path)[1].lower()
                    mtype = 'video' if ext in ('.mp4', '.m4v', '.webm', '.mov') else 'image'
                    if path.endswith('.m4v'):
                        os.rename(path, path[:-4] + '.mp4')
                        path = path[:-4] + '.mp4'
                    cap = caption if i == 0 else ''
                    spath, shrunk = shrink_video(path) if mtype == 'video' else (path, False)
                    attempts += 1
                    ok, why = send_media(token, wl['target_chat'], spath, mtype, cap)
                    if shrunk:
                        cleanup(spath)
                    if why and not last_err:
                        last_err = why
                        log({'tick': time.time(), 'chat': chat_title, 'msg': m.id,
                             'send_error': why[:160]})
                    if why and 'quiet hours' in why:
                        qu = quiet_until_from(why)
                        if qu:
                            st['quiet_until'] = qu
                        quiet_hit = True
                        ok_all = False
                        cleanup(path)
                        break
                    if ok:
                        cleanup(path)  # storage rule
                        sent += 1
                    else:
                        ok_all = False
                        failed += 1
                        cleanup(path)
                    if len(group) > 1 and i < len(group) - 1:
                        time.sleep(BATCH_PAUSE)
                # text-only post
                if all(not m.media for m in group) and caption:
                    r = requests.post(API, json={'chatId': wl['target_chat'], 'type': 'text', 'message': caption},
                                      headers={'Content-Type': 'application/json', 'Authorization': 'Bearer ' + token},
                                      timeout=60)
                    try:
                        ok_all = bool(r.json().get('ok'))
                    except Exception:
                        ok_all = False
                    sent += 1 if ok_all else 0
                    failed += 0 if ok_all else 1
                if ok_all:
                    new_wm = max(new_wm, max(m.id for m in group))
                    st.setdefault('fails', {}).pop(str(first.id), None)
                elif not quiet_hit:
                    st.setdefault('fails', {})[str(first.id)] = fails + 1
                if len(group) > 0:
                    time.sleep(3)  # pace between posts
            except Exception as e:
                failed += 1
                st.setdefault('fails', {})[str(first.id)] = fails + 1
                log({'tick': time.time(), 'chat': chat_title, 'msg': first.id,
                     'error': type(e).__name__ + ': ' + str(e)[:100]})
        if new_wm != wm:
            ch_entry['watermark'] = new_wm
        tick_sent += sent
        tick_summary.append({'chat': chat_title, 'scanned': len(msgs), 'sent': sent,
                             'skipped': skipped, 'attempts': attempts,
                             'last_err': last_err[:100],
                             'failed': failed, 'watermark': wm, 'new_watermark': new_wm})

    save_state(st)
    json.dump(wl, open(WATCHLIST, 'w'), ensure_ascii=False, indent=2)
    os.chmod(WATCHLIST, 0o600)
    log({'tick': time.time(), 'dry': DRY, 'summary': tick_summary})
    print(json.dumps({'dry': DRY, 'summary': tick_summary}, ensure_ascii=False))
    await client.disconnect()

if __name__ == '__main__':
    asyncio.run(main())
