import os
import re
import json
import hashlib
import sqlite3
import unicodedata
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from io import BytesIO
from PIL import Image

BASE_UPLOAD_URL = "https://cdn.programacaotvhoje.com/wp-content/uploads/downloaded-images"
MAX_THREADS = 15
TIMEOUT = 20
ROOT_DIR = os.getcwd()
SCHEDULE_DIR = os.path.join(ROOT_DIR, "schedule")
DOWNLOAD_DIR = os.path.join(ROOT_DIR, "downloaded-images")
DB_PATH = os.path.join(ROOT_DIR, "images.db")


def init_db(db_path=DB_PATH):
    """Initializes the SQLite database tracking downloaded show images."""
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS images (
            channel_slug TEXT NOT NULL,
            show_slug TEXT NOT NULL,
            source_url TEXT NOT NULL,
            filename TEXT NOT NULL,
            PRIMARY KEY (channel_slug, show_slug)
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_images_channel_url ON images (channel_slug, source_url)"
    )
    conn.commit()
    return conn


def slugify_show_name(show_name, fallback_url=""):
    """Converts a show title like 'Love Island' into 'love-island'."""
    normalized = unicodedata.normalize("NFKD", show_name or "")
    ascii_text = normalized.encode("ascii", "ignore").decode("ascii").lower()
    slug = re.sub(r"[^a-z0-9]+", "-", ascii_text).strip("-")
    if len(slug) > 120:
        slug = slug[:120].rstrip("-")
    if not slug:
        slug = hashlib.sha256((fallback_url or "show").encode("utf-8")).hexdigest()[:16]
    return slug


def load_channel_cache(conn, channel_slug):
    """Returns (by_show_slug, by_source_url) dicts for a channel from SQLite."""
    by_show = {}
    by_url = {}
    cur = conn.execute(
        "SELECT show_slug, source_url, filename FROM images WHERE channel_slug = ?",
        (channel_slug,),
    )
    for show_slug, source_url, filename in cur.fetchall():
        by_show[show_slug] = filename
        by_url[source_url] = filename
    return by_show, by_url


def download_and_convert(task):
    """Downloads an image URL, converts it to WebP (<=10 KB target), and saves it."""
    channel_slug, show_slug, url, save_path = task
    try:
        r = requests.get(url, timeout=TIMEOUT)
        r.raise_for_status()
        image = Image.open(BytesIO(r.content))
        if image.mode in ("RGBA", "LA", "P"):
            image = image.convert("RGBA")
        else:
            image = image.convert("RGB")

        max_size_bytes = 10 * 1024
        quality = 85
        min_quality = 20

        while quality >= min_quality:
            buffer = BytesIO()
            image.save(buffer, "WEBP", quality=quality)
            if buffer.tell() <= max_size_bytes:
                buffer.seek(0)
                with open(save_path, "wb") as f:
                    f.write(buffer.read())
                return True, channel_slug, show_slug, url, os.path.basename(save_path)
            quality -= 5

        image.save(save_path, "WEBP", quality=min_quality)
        return True, channel_slug, show_slug, url, os.path.basename(save_path)
    except Exception:
        return False, channel_slug, show_slug, url, ""


def process_json(json_path, conn):
    """Deduplicates by URL then show name, downloads missing images, and updates JSON."""
    channel_slug = os.path.splitext(os.path.basename(json_path))[0]
    output_dir = os.path.join(DOWNLOAD_DIR, channel_slug)
    os.makedirs(output_dir, exist_ok=True)

    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    by_show, by_url = load_channel_cache(conn, channel_slug)
    pending_tasks = {}  # (show_slug) -> (channel_slug, show_slug, url, save_path)
    pending_urls = {}   # url -> show_slug (to deduplicate identical URLs in same run)
    show_refs = []      # (show_dict, show_slug, logo_url)

    schedules = data.get("schedules", {})
    for _, show_list in schedules.items():
        for show in show_list:
            logo_url = show.get("logo", "").strip()
            if not logo_url or logo_url.startswith(BASE_UPLOAD_URL):
                continue

            show_slug = slugify_show_name(show.get("show", ""), logo_url)
            show_refs.append((show, show_slug, logo_url))

            # 1. Already in DB by matching URL
            if logo_url in by_url:
                continue
            # 2. Already in DB by matching show name
            if show_slug in by_show:
                continue
            # 3. Already queued in this run by matching URL or show name
            if logo_url in pending_urls or show_slug in pending_tasks:
                continue

            filename = f"{show_slug}.webp"
            save_path = os.path.join(output_dir, filename)
            if os.path.exists(save_path):
                by_show[show_slug] = filename
                by_url[logo_url] = filename
                conn.execute(
                    "INSERT OR IGNORE INTO images (channel_slug, show_slug, source_url, filename) VALUES (?, ?, ?, ?)",
                    (channel_slug, show_slug, logo_url, filename),
                )
                continue

            pending_urls[logo_url] = show_slug
            pending_tasks[show_slug] = (channel_slug, show_slug, logo_url, save_path)

    if pending_tasks:
        with ThreadPoolExecutor(max_workers=MAX_THREADS) as executor:
            futures = [executor.submit(download_and_convert, t) for t in pending_tasks.values()]
            for future in as_completed(futures):
                ok, c_slug, s_slug, src_url, fname = future.result()
                if ok:
                    by_show[s_slug] = fname
                    by_url[src_url] = fname
                    conn.execute(
                        "INSERT OR IGNORE INTO images (channel_slug, show_slug, source_url, filename) VALUES (?, ?, ?, ?)",
                        (c_slug, s_slug, src_url, fname),
                    )
        conn.commit()

    # Rewrite JSON logo URLs using resolved filenames
    for show, show_slug, logo_url in show_refs:
        fname = by_url.get(logo_url) or by_show.get(show_slug)
        if not fname and logo_url in pending_urls:
            fname = by_show.get(pending_urls[logo_url])
        if fname:
            show["logo"] = f"{BASE_UPLOAD_URL}/{channel_slug}/{fname}"

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))


def process_all_channels_json(json_path, conn):
    """Updates image URLs in all-channel.json using the SQLite image database."""
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    channels_data = data.get("channels", {})
    for channel_slug, channel_info in channels_data.items():
        by_show, by_url = load_channel_cache(conn, channel_slug)
        for show in channel_info.get("schedule", []):
            logo_url = show.get("logo", "").strip()
            if not logo_url or logo_url.startswith(BASE_UPLOAD_URL):
                continue
            show_slug = slugify_show_name(show.get("show", ""), logo_url)
            fname = by_url.get(logo_url) or by_show.get(show_slug)
            if fname:
                show["logo"] = f"{BASE_UPLOAD_URL}/{channel_slug}/{fname}"

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))


def main():
    if not os.path.isdir(SCHEDULE_DIR):
        print(f"Schedule directory not found at {SCHEDULE_DIR}")
        return

    conn = init_db()
    try:
        all_channels_path = os.path.join(SCHEDULE_DIR, "all-channel.json")

        for file in sorted(os.listdir(SCHEDULE_DIR)):
            if file.endswith(".json") and file != "all-channel.json":
                json_path = os.path.join(SCHEDULE_DIR, file)
                print(f"Processing: {file}")
                process_json(json_path, conn)

        if os.path.exists(all_channels_path):
            print("Processing master file: all-channel.json")
            process_all_channels_json(all_channels_path, conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
