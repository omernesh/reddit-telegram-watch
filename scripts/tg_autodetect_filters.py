#!/usr/bin/env python3
"""Auto-detect boilerplate prefix/suffix lines in a Telegram chat.

Usage: tg_autodetect_filters.py <t.me-url-of-sample-message> [N]
Resolves the chat, reads the last N message texts, and flags edge lines that
repeat across messages (exact, or URL-generalized for lines containing links).
Outputs JSON: {entity, title, watermark, samples, suffix_regexes, prefix_regexes, detected}
"""
import os, sys, re, json, asyncio

sys.path = [p for p in sys.path if '.hermes/installs/' not in p]
from telethon import TelegramClient
from telethon.sessions import StringSession

SESSION_PATH = os.path.expanduser('~/.hermes/data/telegram-userbot.session.json')
CREDS_PATH = os.path.expanduser('~/.hermes/data/telegram-userbot.env')

def parse_url(url):
    m = re.match(r'https?://t\.me/c/(\d+)/(\d+)', url)
    if m:
        return int('-100' + m.group(1)), int(m.group(2))
    m = re.match(r'https?://t\.me/([^/c][^/]*)/(\d+)', url)
    if m:
        return m.group(1), int(m.group(2))
    raise SystemExit('unrecognized t.me url')

def load_creds():
    env = {}
    with open(CREDS_PATH) as f:
        for line in f:
            if '=' in line and not line.strip().startswith('#'):
                k, v = line.strip().split('=', 1)
                env[k] = v
    return int(env['TG_API_ID']), env['TG_API_HASH']

def generalize(line):
    """Escape a line but replace embedded URLs with a generic token pattern."""
    parts = re.split(r'(https?://\S+)', line)
    out = []
    for part in parts:
        if part.startswith('http'):
            out.append(r'https?://\S+')
        else:
            out.append(re.escape(part))
    return ''.join(out)

def is_separator(line):
    return bool(re.fullmatch(r'[\s_=\-*.\u2013\u2014]{6,}', line))

def main_sync(url, n):
    target, msg_id = parse_url(url)
    api_id, api_hash = load_creds()
    d = json.load(open(SESSION_PATH))
    client = TelegramClient(StringSession(d['session']), api_id, api_hash)

    async def run():
        await asyncio.wait_for(client.connect(), timeout=40)
        chat = await client.get_entity(target)
        msgs = await client.get_messages(chat, limit=n)
        texts = [(m.id, (m.message or '').strip()) for m in msgs if (m.message or '').strip()]
        max_id = max(m.id for m in msgs) if msgs else 0
        title = getattr(chat, 'title', str(target))
        kind = 'channel' if getattr(chat, 'is_channel', False) and not getattr(chat, 'megroup', False) else 'supergroup'
        await client.disconnect()
        return chat, title, kind, max_id, texts

    chat, title, kind, max_id, texts = asyncio.run(asyncio.wait_for(run(), timeout=120))
    n_texts = len(texts)
    thresh = max(2, int(0.6 * n_texts))

    def edge_lines(side, depth):
        out = []
        for _, t in texts:
            lines = t.splitlines()
            zone = lines[-depth:] if side == 'suffix' else lines[:depth]
            out.extend(l.strip() for l in zone)
        return out

    detected = {'suffix': [], 'prefix': []}
    regexes = {'suffix': [], 'prefix': []}
    for side in ('suffix', 'prefix'):
        for depth in range(1, 5):
            counter = {}
            gen_counter = {}
            for _, t in texts:
                lines = t.splitlines()
                zone = [l.strip() for l in (lines[-depth:] if side == 'suffix' else lines[:depth])]
                for l in zone:
                    if not l:
                        continue
                    counter[l] = counter.get(l, 0) + 1
                    if 'http' in l or 't.me/' in l:
                        pat = '^' + generalize(l) + '$'
                        gen_counter[pat] = gen_counter.get(pat, 0) + 1
            for line, cnt in counter.items():
                if cnt >= thresh and line not in detected[side] and len(line) <= 300:
                    detected[side].append(line)
            for pat, cnt in gen_counter.items():
                if cnt >= thresh and pat not in regexes[side]:
                    # URL-bearing line: use the generalized pattern
                    regexes[side].append((r'\n*' if side == 'suffix' else '^') + pat.lstrip('^') + (r'\s*$' if side == 'suffix' else r'\n*'))

    # separator runs at edges are always junk when frequent
    sep_cnt = sum(1 for _, t in texts
                  if (t.splitlines() and is_separator(t.splitlines()[-1])) or
                  (t.splitlines() and is_separator(t.splitlines()[0])))
    if sep_cnt >= thresh:
        regexes['suffix'].append(r'\n*_{8,}\s*$')
        regexes['prefix'].append(r'^_{8,}\n*')

    print(json.dumps({'entity': chat.id if not isinstance(chat.id, str) else str(chat.id),
                      'title': title, 'kind': kind, 'watermark': max_id,
                      'samples': n_texts, 'threshold': thresh,
                      'detected_lines': detected,
                      'suffix_regexes': regexes['suffix'],
                      'prefix_regexes': regexes['prefix']}, ensure_ascii=False))

if __name__ == '__main__':
    url = sys.argv[1]
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 25
    main_sync(url, n)
