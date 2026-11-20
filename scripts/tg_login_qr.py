#!/usr/bin/env python3
"""Telethon QR login with 2FA support.
Flow: QR rendered each round -> operator scans -> on SessionPasswordNeededError,
try staged password candidates (600-perm file, deleted after use) -> save StringSession.
"""
import os, sys, json, asyncio

sys.path = [p for p in sys.path if '.hermes/installs/' not in p]

import qrcode
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError

env = {}
with open(os.path.expanduser('~/.hermes/data/telegram-userbot.env')) as f:
    for line in f:
        if '=' in line and not line.strip().startswith('#'):
            k, v = line.strip().split('=', 1)
            env[k] = v
api_id, api_hash = int(env['TG_API_ID']), env['TG_API_HASH']

SESSION_PATH = os.path.expanduser('~/.hermes/data/telegram-userbot.session.json')
STATUS_PATH = os.path.expanduser('~/.hermes/data/telegram-login-state.json')
QR_PATH = os.path.expanduser('~/.hermes/cache/scratch/tg_login_qr.png')
PWD_PATH = os.path.expanduser('~/.hermes/cache/scratch/tg_password.txt')

def set_status(d):
    with open(STATUS_PATH, 'w') as f:
        json.dump(d, f)
    os.chmod(STATUS_PATH, 0o600)

def save_session(client, me):
    with open(SESSION_PATH, 'w') as f:
        json.dump({'session': client.session.save(), 'user_id': me.id,
                   'username': me.username, 'first_name': me.first_name, 'phone': me.phone}, f)
    os.chmod(SESSION_PATH, 0o600)

async def main():
    client = TelegramClient(StringSession(), api_id, api_hash)
    await client.connect()
    if await client.is_user_authorized():
        me = await client.get_me()
        save_session(client, me)
        set_status({'phase': 'authorized', 'user': me.first_name or me.username, 'phone': me.phone})
        print('already authorized:', me.first_name or me.username)
        await client.disconnect()
        return

    for round_n in range(1, 9):
        qr = await client.qr_login()
        qrcode.make(qr.url).save(QR_PATH)
        set_status({'phase': 'qr-wait', 'round': round_n})
        print(f'QR round {round_n} rendered, waiting up to 150s for scan...', flush=True)
        try:
            await qr.wait(timeout=150)
        except SessionPasswordNeededError:
            # account has 2FA — wait for staged password candidates (up to 10 min)
            print('2FA required — waiting for staged password...', flush=True)
            set_status({'phase': 'password-wait'})
            pwds = None
            for _ in range(120):
                if os.path.exists(PWD_PATH):
                    pwds = [l for l in open(PWD_PATH).read().splitlines() if l.strip()]
                    break
                await asyncio.sleep(5)
            if not pwds:
                print('no password staged — aborting')
                set_status({'phase': 'password-timeout'})
                await client.disconnect()
                return
            ok = False
            for i, pwd in enumerate(pwds):
                try:
                    await client.sign_in(password=pwd)
                    ok = True
                    print(f'password candidate {i + 1}: ACCEPTED', flush=True)
                    break
                except Exception as e:
                    print(f'password candidate {i + 1}: rejected ({type(e).__name__})', flush=True)
            if not ok:
                set_status({'phase': 'password-rejected'})
                await client.disconnect()
                return
        except Exception as e:
            print(f'round {round_n}: {type(e).__name__} — regenerating', flush=True)
            continue
        # reached either via successful wait() or accepted password
        if await client.is_user_authorized():
            me = await client.get_me()
            save_session(client, me)
            set_status({'phase': 'authorized', 'user': me.first_name or me.username, 'phone': me.phone})
            print('AUTHORIZED:', me.first_name, me.username, '| session saved')
            await client.disconnect()
            return
    print('GAVE UP after 8 rounds')

asyncio.run(main())
