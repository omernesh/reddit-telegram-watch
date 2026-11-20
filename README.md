# reddit-telegram-watch

A Hermes Agent skill that watches **Reddit subreddits** and **Telegram
channels/groups** (including private ones) and forwards posts — media and
captions — into a **WhatsApp group**, with pacing, daily line caps, failover,
boilerplate stripping and a strict storage rule: media is deleted locally the
moment a send is acknowledged.

## What's inside

| Leg | Ingestion | Outbound |
|-----|-----------|----------|
| Reddit | RSS per subreddit, media-hash dedupe | shared send pipeline |
| Telegram | MTProto userbot (telethon), per-channel watermarks | shared send pipeline |

Shared pipeline: download → serve copy on any static HTTP host → gateway send
with `file.url` → ack → delete both copies. Large media must go by URL (inline
uploads cap at ~1MB on most gateways).

## Quick start

```bash
# reddit side
python3 scripts/reddit-add.py https://www.reddit.com/r/<sub>/

# telegram side (one-time)
python3 scripts/tg_login_qr.py        # QR + 2FA login, saves the session
# add channels to ~/.hermes/data/tg-mirror/watchlist.json (schema in SKILL.md)
python3 scripts/tg_autodetect_filters.py 'https://t.me/<chat>/<msg-id>'   # learn junk filters

# cron (no_agent, silent on success)
23 * * * *  python3 scripts/reddit-watch-job.py
48 * * * *  python3 scripts/tg_monitor_run.py
```

See `SKILL.md` for the full runbook, config schemas and the live-learned
gotchas.

## Requirements

- Python 3.10+, `telethon`, `qrcode[pil]`, `requests`
- A WhatsApp gateway exposing a Chatlytics-style `POST /api/v1/send`
  (`chatId` + `file.url`), with bot tokens in env files
- Telegram API credentials (`my.telegram.org` → api_id/api_hash) for the
  userbot leg

## Status

Sanitized template extracted from a live deployment (Nov 2026). The live
instance carries real JIDs/tokens/group names — none of that is in this repo;
everything environment-specific is read from env files and the JSON watch
lists under `~/.hermes/data/`.

## License

MIT
