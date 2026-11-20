#!/usr/bin/env python3
"""
Reddit Watcher — download and send posts
Usage: python3 reddit-watch-send.py [--limit N]

Reads:  ~/.hermes/data/reddit-watch-list.json
        ~/.hermes/data/reddit-sent-posts.json
        /tmp/reddit_to_send.json (from reddit-watch-fetch.py)

Outputs: posts to stdout for cron auto-delivery
         MEDIA:/tmp/reddit_img_{hash}.{ext} inline
"""

import json
import re
import os
import subprocess
import hashlib
import time
import sqlite3
from datetime import datetime, timezone

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
WATCH_FILE = os.path.expanduser("~/.hermes/data/reddit-watch-list.json")
SENT_FILE = os.path.expanduser("~/.hermes/data/reddit-sent-posts.json")
HASH_DB = os.path.expanduser("~/.hermes/data/reddit-media-hashes.db")
OUTPUT_FILE = "/tmp/reddit_to_send.json"


def init_hash_db():
    """Ensure the hash DB exists with the right schema."""
    conn = sqlite3.connect(HASH_DB)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS media_hashes (
            hash TEXT PRIMARY KEY,
            filename TEXT NOT NULL,
            file_size INTEGER NOT NULL,
            first_post_id TEXT NOT NULL,
            first_seen TEXT NOT NULL,
            send_count INTEGER DEFAULT 1
        )
    """)
    conn.commit()
    conn.close()


def file_sha256(path):
    """Compute SHA256 hash of a file."""
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(65536), b''):
            h.update(chunk)
    return h.hexdigest()


def is_duplicate_hash(file_hash, post_id):
    """
    Check if a file hash already exists in the DB.
    Returns True if duplicate (file was already sent before).
    If not a duplicate, inserts it and returns False.
    """
    conn = sqlite3.connect(HASH_DB)
    try:
        cur = conn.execute("SELECT hash, send_count FROM media_hashes WHERE hash = ?", (file_hash,))
        row = cur.fetchone()
        if row:
            # Already seen — increment send_count and return True
            conn.execute("UPDATE media_hashes SET send_count = send_count + 1 WHERE hash = ?", (file_hash,))
            conn.commit()
            return True
        return False
    finally:
        conn.close()


def mark_hash_sent(file_hash, filename, file_size, post_id):
    """Record a new file hash in the DB after successful send."""
    conn = sqlite3.connect(HASH_DB)
    try:
        conn.execute(
            "INSERT OR IGNORE INTO media_hashes (hash, filename, file_size, first_post_id, first_seen) VALUES (?, ?, ?, ?, ?)",
            (file_hash, filename, file_size, post_id, datetime.now(timezone.utc).isoformat())
        )
        conn.commit()
    finally:
        conn.close()

def load_json(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except:
        return default if default is not None else []

def load_sent_ids(path):
    """Load sent post IDs, handling both dict {"sent": [...]} and flat list formats."""
    try:
        with open(path) as f:
            raw = json.load(f)
        if isinstance(raw, dict) and 'sent' in raw:
            ids = raw['sent']
        elif isinstance(raw, list):
            ids = raw
        else:
            ids = []
        # Clean double t3_ prefix (from a previous dedup bug)
        cleaned = []
        for pid in ids:
            p = pid.replace('t3_t3_', 't3_')
            if p not in cleaned:
                cleaned.append(p)
        return cleaned
    except:
        return []

def save_sent(path, data_list):
    """Save sent post IDs as dict with 'sent' key for forward-compat."""
    with open(path, 'w') as f:
        json.dump({"sent": data_list}, f, ensure_ascii=False)

def parse_feed(xml_text, subreddit):
    entries = []
    for block in re.split(r'<entry>', xml_text)[1:]:
        id_m = re.search(r'<id>(t3_\w+)</id>', block)
        if not id_m:
            continue
        author_m = re.search(r'<author>.*?<name>/u/(\w+)</name>', block, re.DOTALL)
        title_m = re.search(r'<title>(.*?)</title>', block)
        date_m = re.search(r'<updated>(.*?)</updated>', block)
        if not date_m:
            date_m = re.search(r'<published>(.*?)</published>', block)
        link_m = re.search(r'<link[^>]+href="(https://www\.reddit\.com/r/[^"]+)"', block)
        thumb_m = re.search(r'media:thumbnail[^>]+url="([^"]+)"', block)
        content_m = re.search(r'<content[^>]*>(.*?)</content>', block, re.DOTALL)
        
        img_urls = []
        redgifs = []
        l3n_urls = []  # alternate domains used by NewYorkNine etc.
        if content_m:
            content = content_m.group(1)
            img_urls = re.findall(r'<img[^>]+src="([^"]+)"', content)
            img_urls += re.findall(r'<a[^>]+href="(https://i\.redd\.it/[^"]+)"', content)
            img_urls += re.findall(r'<a[^>]+href="(https://external-preview\.redd\.it/[^"]+)"', content)
            # l3n.co alternate domains — these are the REAL source for some subs
            l3n_urls = re.findall(r'<a[^>]+href="(https://[abcd]\.l3n\.co/[^"]+)"', content)
            redgifs = re.findall(r'href="(https://www\.redgifs\.com/watch/[^"]+)"', content)

        media_url = None
        # Priority: l3n.co (actual source) > i.redd.it > converted preview
        for url in l3n_urls:
            if url.endswith(('.jpg', '.jpeg', '.png', '.gif')):
                media_url = url
                break
        if not media_url:
            for url in img_urls:
                if "width=140" in url:
                    continue
                if 'preview.redd.it' in url:
                    media_url = url.replace('preview.redd.it', 'i.redd.it').split('?')[0]
                    break
                elif 'external-preview.redd.it' in url:
                    media_url = url.replace('external-preview.redd.it', 'i.redd.it').split('?')[0]
                    break
                elif 'i.redd.it' in url:
                    media_url = url.split('?')[0]
                    break
        
        # external-i = dead, skip
        if media_url and 'external-i.redd.it' in media_url:
            media_url = None
        
        if not media_url and thumb_m:
            t = thumb_m.group(1)
            if "width=140" not in t:
                if 'preview.redd.it' in t:
                    media_url = t.replace('preview.redd.it', 'i.redd.it').split('?')[0]
                elif 'external-preview.redd.it' in t:
                    media_url = t.replace('external-preview.redd.it', 'i.redd.it').split('?')[0]
        
        title = (title_m.group(1) or "").replace('&#32;', ' ').replace('&amp;', '&').replace('&lt;', '<').replace('&gt;', '>').replace('&quot;', '"').strip()
        
        entries.append({
            'id': id_m.group(1),
            'author': (author_m.group(1) if author_m else 'unknown'),
            'title': title,
            'pub_date': (date_m.group(1) if date_m else ''),
            'link': (link_m.group(1) if link_m else ''),
            'media_url': media_url,
            'has_redgifs': bool(redgifs),
            'subreddit': subreddit
        })
    return entries

def time_ago(pub_date):
    try:
        dt = datetime.fromisoformat(pub_date.replace('+00:00', '+00:00'))
        delta = datetime.now(timezone.utc) - dt.replace(tzinfo=timezone.utc)
        h = int(delta.total_seconds() / 3600)
        if h < 1: return f"{int(delta.total_seconds()/60)}m ago"
        if h < 24: return f"{h}h ago"
        return f"{h//24}d ago"
    except:
        return ""

def get_ext(url):
    if '.gif' in url.lower() or url.endswith('.gif'): return 'gif'
    if '.png' in url.lower(): return 'png'
    return 'jpg'

def download_and_compress(post, tmp_path):
    url = post['media_url']
    ext = get_ext(url)
    result = subprocess.run(
        ['curl', '-s', '--max-time', '30', '-A', UA, '-L', '-o', tmp_path, url],
        capture_output=True
    )
    if result.returncode != 0 or not os.path.exists(tmp_path) or os.path.getsize(tmp_path) == 0:
        return False
    size = os.path.getsize(tmp_path)
    if size > 10 * 1024 * 1024:
        comp = tmp_path.replace(f'.{ext}', '_comp.{ext}')
        r = subprocess.run([
            'ffmpeg', '-y', '-i', tmp_path,
            '-vf', "scale='min(2000,iw)':min'(2000,ih)':force_original_aspect_ratio=decrease",
            '-q:v', '3', comp
        ], capture_output=True)
        if r.returncode == 0 and os.path.exists(comp) and os.path.getsize(comp) > 0:
            os.remove(tmp_path)
            return True
    return True

def main():
    import sys
    limit = 25
    if '--limit' in sys.argv:
        idx = sys.argv.index('--limit')
        limit = int(sys.argv[idx+1])

    watch_list = load_json(WATCH_FILE, [])
    sent_posts = load_sent_ids(SENT_FILE)

    all_entries = []
    for item in watch_list:
        # u_ prefix = user profile, not subreddit
        if item.startswith('u_'):
            username = item[2:]
            url = f"https://www.reddit.com/user/{username}/.rss"
            subreddit = item
        else:
            subreddit = item
            url = f"https://www.reddit.com/r/{subreddit}/.rss"
        r = subprocess.run(['curl', '-s', '--max-time', '15', '-A', UA, '-H', 'Accept: application/rss+xml', url],
                         capture_output=True, text=True)
        if r.returncode == 0 and r.stdout:
            all_entries.extend(parse_feed(r.stdout, subreddit))

    new = [e for e in all_entries if e['id'] not in sent_posts]
    with_media = [e for e in new if e['media_url'] or e['has_redgifs']]
    with_media.sort(key=lambda e: e['pub_date'], reverse=True)
    to_send = with_media[:limit]

    init_hash_db()
    downloaded = {}
    skipped_dups = 0
    for post in to_send:
        if not post['media_url'] or 'external-i' in post['media_url']:
            continue
        h = hashlib.md5(post['id'].encode()).hexdigest()[:12]
        ext = get_ext(post['media_url'])
        path = f"/tmp/reddit_img_{h}.{ext}"
        if not download_and_compress(post, path):
            continue
        # Check content hash against DB
        file_hash = file_sha256(path)
        if is_duplicate_hash(file_hash, post['id']):
            # Already sent this exact file before — delete and skip
            os.remove(path)
            skipped_dups += 1
            print(f"  [dedup] Skipped duplicate file (SHA256 match), post: {post['id']}", file=sys.stderr)
            continue
        # Will mark as sent after successful delivery
        downloaded[post['id']] = (path, file_hash)

    # Output for cron auto-delivery
    for post in to_send:
        if post['id'] not in downloaded:
            continue
        path, file_hash = downloaded[post['id']]
        author = post['author'].replace('_', r'\_')
        title = post['title'][:200]
        print(f"**r/{post['subreddit']}** · u/{author} · {time_ago(post['pub_date'])}")
        print(title)
        print(post['link'])
        print(f"MEDIA:{path}")
        print("---")

    # Update sent posts
    all_ids = list(dict.fromkeys(sent_posts + [p['id'] for p in to_send if p['id'] in downloaded]))[-500:]
    save_sent(SENT_FILE, all_ids)
    # Mark hashes as sent (for files that were actually delivered)
    # ⚠️ NOTE: This runs unconditionally after MEDIA: output. If cron delivery
    # fails (the MEDIA: inline text is not processed), these hashes are still
    # recorded and will block retry. For reliable delivery, use the Telegram
    # Bot API directly and only mark hashes sent after confirmation.
    for post_id, (path, file_hash) in downloaded.items():
        if os.path.exists(path):  # only if file still exists (should always be true here)
            fsize = os.path.getsize(path)
            mark_hash_sent(file_hash, os.path.basename(path), fsize, post_id)
    print(f"[reddit-watch] Downloaded: {len(downloaded)}, Skipped (hash-duplicate): {skipped_dups}", file=sys.stderr)

if __name__ == '__main__':
    main()
