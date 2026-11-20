#!/usr/bin/env python3
"""Send a local media file to a WhatsApp chat via chatlytics, then clean up.

Usage: tg_send_wa.py <file> <chat-jid> [caption] [--type video|image] [--keep]
Default chat: <target group> group. Default type guessed from extension.
Serve-copy pattern (reddit-watch wa_send): inline uploads cap at 1MB, so the file
is served from <serve-base-host> and passed as file.url. Storage rule: serve copy
and source file are DELETED after success unless --keep is passed.
Prints JSON: {ok, message_id, cleaned}
"""
import os, sys, json, shutil, uuid
from pathlib import Path
import requests

sys.path = [p for p in sys.path if '.hermes/installs/' not in p]

DEFAULT_CHAT = '<TARGET_GROUP_JID>'  # <target group>
SERVE_DIR = Path('/tmp/reddit-watch-serve')
SERVE_BASE = 'http://localhost:8080'
API = 'https://your-chatlytics-host.example/api/v1/send'

def load_token():
    env = {}
    with open(os.path.expanduser('~/.hermes/data/reddit-watch.env')) as f:
        for line in f:
            if '=' in line and not line.strip().startswith('#'):
                k, v = line.strip().split('=', 1)
                env[k] = v
    return env['CHATLYTICS_BOT_TOKEN']

def main():
    args = [a for a in sys.argv[1:]]
    keep = '--keep' in args
    args = [a for a in args if a != '--keep']
    fpath = args[0]
    chat = args[1] if len(args) > 1 else DEFAULT_CHAT
    caption = args[2] if len(args) > 2 else ''
    mtype = 'video'
    if '--type' in args:
        mtype = args[args.index('--type') + 1]
    else:
        ext = os.path.splitext(fpath)[1].lower()
        if ext in ('.jpg', '.jpeg', '.png', '.gif', '.webp'):
            mtype = 'image'

    assert os.path.exists(fpath), 'file missing: ' + fpath
    SERVE_DIR.mkdir(parents=True, exist_ok=True)
    token_name = uuid.uuid4().hex + os.path.splitext(fpath)[1].lower()
    dest = SERVE_DIR / token_name
    shutil.copy2(fpath, dest)
    send_url = f'{SERVE_BASE}/{token_name}'

    payload = {'chatId': chat, 'type': mtype, 'file': {'url': send_url},
               'caption': (caption or '')[:1024]}
    r = requests.post(API, json=payload,
                      headers={'Content-Type': 'application/json',
                               'Authorization': 'Bearer ' + load_token()},
                      timeout=300)
    ok = False
    msg_id = None
    try:
        resp = r.json()
        ok = bool(resp.get('ok'))
        res = resp.get('result') or {}
        msg_id = res.get('message_id') or resp.get('message_id')
    except Exception:
        pass
    cleaned = False
    if ok and not keep:
        try:
            dest.unlink()
            os.remove(fpath)
            cleaned = True
        except Exception:
            pass
    print(json.dumps({'ok': ok, 'status': r.status_code, 'message_id': msg_id,
                      'cleaned': cleaned, 'resp_head': r.text[:160]}))

if __name__ == '__main__':
    main()
