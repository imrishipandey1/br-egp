import os
import json
import hashlib
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urlparse
from io import BytesIO
from PIL import Image

BASE_UPLOAD_URL = "https://cdn.programacaotvhoje.com/wp-content/uploads/downloaded-images"
MAX_THREADS = 15
TIMEOUT = 20
ROOT_DIR = os.getcwd()
SCHEDULE_DIR = os.path.join(ROOT_DIR, "schedule")
DOWNLOAD_DIR = os.path.join(ROOT_DIR, "downloaded-images")

def webp_filename(url):
    name = os.path.basename(urlparse(url).path)
    base, _ = os.path.splitext(name)
    if not base or len(base) > 180:
        base = hashlib.sha256(url.encode("utf-8")).hexdigest()[:32]
    return f"{base}.webp"

def download_and_convert(task):
    url, save_path = task
    try:
        r = requests.get(url, timeout=TIMEOUT)
        r.raise_for_status()
        image = Image.open(BytesIO(r.content)).convert("RGB")
        
        # Compress to keep under 10 KB
        max_size_kb = 10
        max_size_bytes = max_size_kb * 1024
        quality = 85
        min_quality = 20
        
        while quality >= min_quality:
            buffer = BytesIO()
            image.save(buffer, "WEBP", quality=quality)
            size = buffer.tell()
            
            if size <= max_size_bytes:
                buffer.seek(0)
                with open(save_path, "wb") as f:
                    f.write(buffer.read())
                return True, url
            
            quality -= 5
        
        # If still too large, save with minimum quality
        image.save(save_path, "WEBP", quality=min_quality)
        return True, url
        
    except Exception:
        return False, url

def process_json(json_path):
    channel_slug = os.path.splitext(os.path.basename(json_path))[0]
    
    # New output directory format: downloaded-images/{channel-slug}
    output_dir = os.path.join(DOWNLOAD_DIR, channel_slug)
    os.makedirs(output_dir, exist_ok=True)
    
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    unique_urls = {}
    download_tasks = []
    
    # Iterate through the nested 'schedules' structure
    schedules = data.get("schedules", {})
    for date_str, show_list in schedules.items():
        for show in show_list:
            logo_url = show.get("logo", "").strip()
            
            if not logo_url:
                continue
            
            # Deduplicate URLs across all dates in this file
            if logo_url not in unique_urls:
                filename = webp_filename(logo_url)
                local_path = os.path.join(output_dir, filename)
                unique_urls[logo_url] = filename
                
                if not os.path.exists(local_path):
                    download_tasks.append((logo_url, local_path))
            
            # Reassign the JSON key to point to your CDN
            show["logo"] = f"{BASE_UPLOAD_URL}/{channel_slug}/{unique_urls[logo_url]}"
    
    if download_tasks:
        with ThreadPoolExecutor(max_workers=MAX_THREADS) as executor:
            futures = [executor.submit(download_and_convert, t) for t in download_tasks]
            for _ in as_completed(futures):
                pass
    
    # Save the updated JSON back out, maintaining the minified state
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(',', ':'))

def process_all_channels_json(json_path):
    """
    Updates the image URLs in the master all-channel.json file.
    Assumes images are already downloaded by process_json().
    """
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)
    
    channels_data = data.get("channels", {})
    
    # Iterate through the distinct structure of all-channel.json
    for channel_slug, channel_info in channels_data.items():
        schedule = channel_info.get("schedule", [])
        for show in schedule:
            logo_url = show.get("logo", "").strip()
            
            if not logo_url:
                continue
            
            # Skip if it already contains the CDN base URL
            if not logo_url.startswith(BASE_UPLOAD_URL):
                filename = webp_filename(logo_url)
                # Apply the same URL rules
                show["logo"] = f"{BASE_UPLOAD_URL}/{channel_slug}/{filename}"
                
    # Save the updated master JSON, maintaining the minified state
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(',', ':'))

def main():
    if not os.path.isdir(SCHEDULE_DIR):
        print(f"Schedule directory not found at {SCHEDULE_DIR}")
        return

    all_channels_path = os.path.join(SCHEDULE_DIR, "all-channel.json")

    # 1. Process all individual channel files FIRST to ensure images download
    for file in os.listdir(SCHEDULE_DIR):
        if file.endswith(".json") and file != "all-channel.json":
            json_path = os.path.join(SCHEDULE_DIR, file)
            print(f"Processing: {file}")
            process_json(json_path)
            
    # 2. Process the master file LAST to simply update the URLs
    if os.path.exists(all_channels_path):
        print("Processing master file: all-channel.json")
        process_all_channels_json(all_channels_path)

if __name__ == "__main__":
    main()
