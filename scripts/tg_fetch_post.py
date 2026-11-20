#!/usr/bin/env python3
"""Fetch a Telegram post (media + caption) by t.me URL.

Usage: tg_fetch_post.py <t.me-url> [dest-dir]
  https://t.me/c/<internal-id>/<msg-id>   private channel/group
  https://t.me/<channel>/<msg-id>         public channel
Prints JSON: {path, caption, media_type, size, chat_title, msg_id}
Media downloads to dest-dir (default: ~/.hermes/cache/scratch/tg-mirror).
Caller is responsible for deleting the file after sending (storage rule).
"""
import os, sys, json, re, asyncio

sys.path = [p for p in sys.path if '.hermes/installs/' not in p]
from telethon import TelegramClient
from telethon.sessions import StringSession

SESSION_PATH = os.path.expanduser('~/.hermes/data/telegram-userbot.session.json')
CREDS_PATH = os.path.expanduser('~/.hermes/data/telegram-userbot.env')

def load_creds():
    env = {}
    with open(CREDS_PATH) as f:
        for line in f:
            if '=' in line and not line.strip().startswith('#'):
                k, v = line.strip().split('=', 1)
                env[k] = v
    return int(env['TG_API_ID']), env['TG_API_HASH']

def parse_url(url):
    m = re.match(r'https?://t\.me/c/(\d+)/(\d+)', url)
    if m:
        return int('-100' + m.group(1)), int(m.group(2))  # private: -100<internal-id>
    m = re.match(r'https?://t\.me/([^/c][^/]*)/(\d+)', url)
    if m:
        return m.group(1), int(m.group(2))  # public username
    raise SystemExit('unrecognized t.me url: ' + url)

async def main():
    url = sys.argv[1]
    dest = sys.argv[2] if len(sys.argv) > 2 else os.path.expanduser('~/.hermes/cache/scratch/tg-mirror')
    os.makedirs(dest, exist_ok=True)
    target, msg_id = parse_url(url)
    api_id, api_hash = load_creds()
    d = json.load(open(SESSION_PATH))
    client = TelegramClient(StringSession(d['session']), api_id, api_hash)
    await client.connect()
    if not await client.is_user_authorized():
        print(json.dumps({'error': 'session dead — re-run scripts/tg_login_qr.py'}))
        return
    chat = await client.get_entity(target)
    msgs = await client.get_messages(chat, ids=[msg_id])
    m = msgs[0]
    if m is None:
        print(json.dumps({'error': 'message not found', 'msg_id': msg_id}))
        return
    out = {'chat_title': getattr(chat, 'title', str(target)), 'msg_id': msg_id,
           'date': m.date.isoformat(), 'caption': (m.message or '').strip()}
    if m.media:
        path = await client.download_media(m, file=os.path.join(dest, 'tg_'))
        out['path'] = path
        out['size'] = os.path.getsize(path)
        ext = os.path.splitext(path)[1].lower()
        out['media_type'] = 'video' if ext in ('.mp4', '.m4v', '.webm', '.mov') else 'image'
        if path.endswith('.m4v'):  # WAHA/hub prefer .mp4 (same container)
            newp = path[:-4] + '.mp4'
            os.rename(path, newp)
            out['path'] = newp
    else:
        out['path'] = None
        out['media_type'] = 'text'
    print(json.dumps(out))
    await client.disconnect()

asyncio.run(main())
