---
name: reddit-telegram-watch
description: Watch Reddit subs and Telegram channels/groups, forward media to WhatsApp.
category: productivity
---

# reddit-telegram-watch

Hermes Agent skill: a Reddit watcher (RSS → media → WhatsApp) and a Telegram
mirror (MTProto userbot → WhatsApp), sharing one send pipeline (serve-copy +
`file.url` through a Chatlytics-style gateway API), one cap/failover policy and
one storage rule: **media is deleted from local disk after a successful send**.

> This repo is a sanitized template. Point it at your own WhatsApp gateway,
> target group, and API tokens via env files — see *Configuration* below.

## Layout

```
SKILL.md                  this runbook
scripts/
  reddit-watch-run.py     reddit engine: RSS fetch → classify → download → send
  reddit-add.py           add a subreddit to the watch list
  reddit-watch-send.py    manual re-send of queued posts
  reddit-watch-job.py     cron wrapper (no_agent) with alarm path
  tg_login_qr.py          one-time Telegram QR login (MTProto userbot session)
  tg_fetch_post.py        resolve a t.me URL, download the post's media + caption
  tg_send_wa.py           send a local media file to a WhatsApp chat (+ cleanup)
  tg_monitor_run.py       poll watched TG channels past a watermark, forward new posts
  tg_autodetect_filters.py  # learn a chat's boilerplate prefix/suffix from recent posts
  ph_clips.py             pornhub leg: listing -> mp4 -> <=5 min cut -> send -> delete
README.md
```

## Architecture

Two ingestion legs, one outbound leg:

1. **Reddit leg** (`reddit-watch-run.py`, cron every hour): pull each watched
   subreddit's RSS, classify posts (media type, dedupe via media hashes),
   download media, send to the target WhatsApp group with pacing and daily caps.
   Failover to a second WhatsApp line when the primary line is capped or
   unpaired. Delivery bookkeeping in a local log DB; a watchdog cron alerts when
   a tick stops delivering.
2. **Pornhub leg** (`ph_clips.py`, cron a couple of times a day): scrape a
   category listing (public HTML, no key), resolve the direct mp4 through the
   page's `mediaDefinitions` → `video/get_media` hop, cut a random <=N minute
   segment with ffmpeg over HTTP byte ranges, send, delete. Random category per
   run from an approved id list.
3. **Telegram leg** (`tg_monitor_run.py`, cron hourly): each watched
   channel/group has a numeric watermark (last processed message id). New posts
   past the watermark are forwarded — media downloaded via MTProto, caption
   cleaned through per-channel text filters, sent through the same outbound
   leg. Albums are batched with pauses. A message that hard-fails 3 times is
   skipped (poison guard); watermarks advance only on success, so missed ticks
   self-heal.

### Outbound send (shared)

Inline uploads to the gateway cap at ~1MB, so larger media must be handed over
as a URL: the file is copied into a local serve directory (any static HTTP host
works), and the send request references its public URL:

```json
POST <CHATLYTICS_API_BASE>/api/v1/send
{"chatId": "<target group JID>", "type": "video",
 "file": {"url": "https://<serve-host>/<token>.mp4"}, "caption": "..."}
```

Both the serve copy and the local download are deleted once the send is
acknowledged.

### Random source selection (default on)

Volume stays whatever the operator wants; *which* clip goes out is randomised at
both levels:

- **Across sources** — the three legs run on their own schedules, so successive
  sends come from different sources without a shared cursor.
- **Across sub-sources** — `tg_monitor_run.py` shuffles the channel order every
  tick and draws a random per-channel budget (`TG_MIRROR_PER_CHANNEL_MAX`,
  default 3); posts inside a channel are shuffled too, and a post that loses the
  draw is skipped for good (watermark advances past it). `reddit-watch-run.py`
  groups candidates by subreddit, shuffles inside each group, then deals one
  random post per sub per pass (`REDDIT_WATCH_RANDOM=0` restores newest-first).
  `ph_clips.py` shuffles the approved category ids and the candidate pool, and
  picks a random start offset inside the source video.

## Setup

1. Python venv with `telethon`, `qrcode[pil]`, `requests` (see
   `tg_login_qr.py` docstring for the login flow: QR scan + 2FA password).
2. An env file per line/token, e.g. `~/.hermes/data/reddit-watch.env`:
   `CHATLYTICS_BOT_TOKEN=...` (primary), optional failover token file.
3. Telegram credentials: `TG_API_ID` / `TG_API_HASH` from my.telegram.org in
   `~/.hermes/data/telegram-userbot.env`, plus the session JSON produced by
   `tg_login_qr.py`.
4. Cron (no_agent, silent on success):
   - `23 * * * *` → `scripts/reddit-watch-job.py` (reddit leg)
   - `48 * * * *` → `scripts/tg_monitor_run.py` (telegram leg)
   - `0 7,19 * * *` → `scripts/ph_clips.py run --count 1 --send` (pornhub leg)

## Configuration

- Reddit watch list: `~/.hermes/data/reddit-watch-list.json` (add via
  `reddit-add.py <subreddit-url>`).
- Pornhub categories: `~/.hermes/data/ph_categories_approved.json`
  (`[{"id": 9, "name": "Blonde"}, ...]`). Category ids are public site ids
  (`/video?c=<id>`); build the list once from `/categories` + `sitemap_core.xml`
  and prune it to taste. `min_duration=10` is the site's own floor, so every
  candidate is >=10 min and a 5 min clip always means trimming.
- Telegram watch list: `~/.hermes/data/tg-mirror/watchlist.json`:

```json
{"target_chat": "<group JID>",
 "channels": [{"entity": -1001234567890, "title": "...",
               "watermark": 12345, "enabled": true,
               "text_filters": {"builtin": ["suffix_separator_promo",
                                            "suffix_subscribe_line"],
                                "custom": ["[^\\n]*link-to\\.net/[^\\n]*"]}}]}
```

`text_filters` strips boilerplate (separator runs, "subscribe" promos, invite
links) from captions. `tg_autodetect_filters.py <sample-message-url>` reads the
chat's recent messages and proposes the regexes for you — frequency-analyzed
first/last lines, URL-bearing promo lines generalized so variable tokens still
match. Content hashtags (e.g. `#Studio`) are intentionally *not* stripped.

## Feed + failure realities

- Reddit RSS is unreliable from cloud/VPS IPs (404/429 on most subs). The Arctic
  Shift archive (`arctic-shift.photon-reddit.com/api/posts/search`) is the real
  feed: keep `ARCTIC_FEED_MAX` above the watch-list size so every RSS-failed sub
  is covered each tick.
- Count ATTEMPTS against the per-tick budget, not successes, or a busy channel
  with a refusing gateway retries its whole backlog every tick.
- Re-encode large videos before sending (`TG_MIRROR_SHRINK_MB`, default 45):
  gateway upload limits are often far below the source file size.
- Record the first send error per channel in the tick summary — otherwise a
  failure count tells you nothing about why.
- The gateway's mimicry layer refuses sends inside a drifting nightly window
  (e.g. 22:14–06:35, 00:13–07:30). Cache the window end from the first refusal
  (`state.quiet_until`) and exit ticks quickly until it passes; treat quiet
  refusals as "not yet", never as media failures (they must not burn the poison
  counter).

## Gotchas (all learned live)

- Bot-API revocations can't delete messages sent by a different line; WhatsApp
  only honors delete-for-everyone from the original sender.
- Telegram albums are one message with N media → N WhatsApp sends; pause
  between them.
- It's a re-upload, not a true forward: no "forwarded" label across platforms.
- Big Telegram videos shrink ~35–40% under WhatsApp compression. `.m4v` works
  renamed to `.mp4`.
- Private channels expose no web preview — MTProto userbot is the only path.
- Login codes to a *new* Telegram app often never arrive; go straight to QR
  login, and expect the cloud password to be demanded by the API client itself.
- Keep dry-run ticks from advancing watermarks, or you silently skip posts.
