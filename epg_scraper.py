import requests
from bs4 import BeautifulSoup
import datetime
import pytz
import os
import json
import re
import gzip
import zipfile
from io import BytesIO
import xml.etree.ElementTree as ET

# --- CONFIGURATION ---
CHANNEL_FILE = "channel.txt"
LOG_FILE = "epg.log"
OUTPUT_DIR = "schedule"
TIMEZONE = pytz.timezone('America/Sao_Paulo')

URL_TEMPLATES = {
    "yesterday": "https://mi.tv/br/async/channel/{slug}/ontem/-180",
    "today":     "https://mi.tv/br/async/channel/{slug}/-180",
    "tomorrow":  "https://mi.tv/br/async/channel/{slug}/amanha/-180"
}

IPTV_EPG_URL = "https://iptv-epg.org/files/epg-br.xml"
EPGSHARE_URLS = [
    "https://epgshare01.online/epgshare01/epg_ripper_BR2.xml.gz",
    "https://epgshare01.online/epgshare01/epg_ripper_BR1.xml.gz",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
    "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7"
}

def log(message):
    """Writes to the log file and console."""
    timestamp = datetime.datetime.now(TIMEZONE).strftime("%Y-%m-%d %H:%M:%S")
    msg = f"[{timestamp}] {message}"
    print(msg)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(msg + "\n")

def get_soup(url):
    """Fetches a URL and returns a BeautifulSoup object."""
    try:
        response = requests.get(url, headers=HEADERS, timeout=15)
        response.raise_for_status()
        return BeautifulSoup(response.text, 'html.parser')
    except Exception as e:
        log(f"ERROR fetching {url}: {e}")
        return None

def parse_page(soup):
    """
    Parses a single HTML page into a list of show dictionaries.
    Also extracts the channel display name.
    """
    if not soup:
        return None, []

    channel_name = "Unknown"
    info_div = soup.find("div", class_="channel-info")
    if info_div:
        img_tag = info_div.find("img")
        if img_tag and img_tag.get("title"):
            channel_name = img_tag.get("title")

    schedule_items = []
    ul = soup.find("ul", class_="broadcasts")
    if not ul:
        return channel_name, []

    lis = ul.find_all("li")
    for li in lis:
        try:
            h2 = li.find("h2")
            show_name = h2.get_text(strip=True) if h2 else ""

            time_span = li.find("span", class_="time")
            start_time = time_span.get_text(strip=True) if time_span else ""

            sub_title = li.find("span", class_="sub-title")
            category = sub_title.get_text(strip=True) if sub_title else ""

            p_synopsis = li.find("p", class_="synopsis")
            desc = p_synopsis.get_text(strip=True) if p_synopsis else ""

            logo_url = ""
            img_div = li.find("div", class_="image")
            if img_div and img_div.has_attr("style"):
                style_text = img_div["style"]
                match = re.search(r"url\('?(.*?)'?\)", style_text)
                if match:
                    logo_url = match.group(1)

            if start_time and show_name:
                item = {
                    "show": show_name,
                    "start": start_time
                }
                if logo_url: item["logo"] = logo_url
                if category: item["category"] = category
                if desc: item["episode"] = desc
                
                schedule_items.append(item)

        except Exception as e:
            log(f"Warning: Failed to parse a list item: {e}")
            continue

    return channel_name, schedule_items

def split_schedule_at_midnight(schedule_list):
    """
    Splits a list into [Part1 (Day), Part2 (Next Morning)].
    Detects when time drops (e.g. 23:59 -> 00:00).
    """
    if not schedule_list:
        return [], []

    split_index = len(schedule_list)

    for i in range(1, len(schedule_list)):
        prev_time_str = schedule_list[i-1]['start']
        curr_time_str = schedule_list[i]['start']
        
        try:
            prev_hour = int(prev_time_str.split(':')[0])
            curr_hour = int(curr_time_str.split(':')[0])
            
            if curr_hour < prev_hour:
                split_index = i
                break
        except:
            continue
            
    part_1 = schedule_list[:split_index]
    part_2 = schedule_list[split_index:]
    return part_1, part_2

def calculate_end_times(current_day_list, next_day_first_item=None):
    """
    Sets end_time = start_time of the NEXT show.
    """
    for i in range(len(current_day_list)):
        if i < len(current_day_list) - 1:
            current_day_list[i]['end'] = current_day_list[i+1]['start']
        else:
            if next_day_first_item:
                current_day_list[i]['end'] = next_day_first_item['start']
    return current_day_list

def save_json(filename, channel_name, combined_schedule):
    """Saves the combined data for a single channel to a highly-compressed JSON file."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    
    file_path = os.path.join(OUTPUT_DIR, f"{filename}.json")
    
    final_json = {
        "channel": channel_name,
        "schedules": combined_schedule
    }
    
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(final_json, f, ensure_ascii=False, separators=(',', ':'))
    log(f"Saved: {file_path}")

def save_all_channels_json(data, date_str):
    """Saves the combined today's schedule for all channels into one master file."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    file_path = os.path.join(OUTPUT_DIR, "all-channel.json")
    
    final_json = {
        "date": date_str,
        "channels": data
    }
    
    with open(file_path, "w", encoding="utf-8") as f:
        json.dump(final_json, f, ensure_ascii=False, separators=(',', ':'))
    log(f"Saved master file: {file_path}")

def load_channel_entries(path):
    """
    Parses channel.txt lines of the form:
      slug | iptv_epg_id | epgshare_id
    or plain `slug` lines. Returns a list of (slug, iptv_epg_id, epgshare_id).
    """
    entries = []
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            parts = [p.strip() for p in line.split("|")]
            slug = parts[0]
            iptv_id = parts[1] if len(parts) > 1 and parts[1] not in ("", "-") else ""
            epgshare_id = parts[2] if len(parts) > 2 and parts[2] not in ("", "-") else ""
            entries.append((slug, iptv_id, epgshare_id))
    return entries

def decompress_if_needed(raw_bytes, source_name):
    """Decompresses gzip or zip payloads if needed and returns XML bytes."""
    if raw_bytes[:2] == b"\x1f\x8b" or source_name.endswith(".gz"):
        return gzip.decompress(raw_bytes)
    if raw_bytes[:2] == b"PK" or source_name.endswith(".zip"):
        with zipfile.ZipFile(BytesIO(raw_bytes)) as zf:
            for name in zf.namelist():
                if name.endswith(".xml"):
                    return zf.read(name)
            return zf.read(zf.namelist()[0])
    return raw_bytes

def fetch_xmltv_root(url):
    """Downloads (or reads from EPG_LOCAL_DIR) and parses an XMLTV file."""
    local_dir = os.environ.get("EPG_LOCAL_DIR", "").strip()
    filename = os.path.basename(url.split("?")[0])
    try:
        if local_dir and os.path.exists(os.path.join(local_dir, filename)):
            local_path = os.path.join(local_dir, filename)
            log(f"Loading local XMLTV: {local_path}")
            with open(local_path, "rb") as f:
                raw_bytes = f.read()
        else:
            log(f"Downloading XMLTV: {url}")
            response = requests.get(url, headers=HEADERS, timeout=60)
            response.raise_for_status()
            raw_bytes = response.content

        xml_bytes = decompress_if_needed(raw_bytes, filename)
        return ET.fromstring(xml_bytes)
    except Exception as e:
        log(f"ERROR loading XMLTV {url}: {e}")
        return None

def parse_xmltv_timestamp(ts_str):
    """Parses an XMLTV timestamp (e.g. '20261210064800 +0000') into America/Sao_Paulo."""
    ts_str = ts_str.strip()
    try:
        dt = datetime.datetime.strptime(ts_str, "%Y%m%d%H%M%S %z")
        return dt.astimezone(TIMEZONE)
    except ValueError:
        dt = datetime.datetime.strptime(ts_str[:14], "%Y%m%d%H%M%S")
        return TIMEZONE.localize(dt)

def clean_show_desc(desc_raw, ep_no=""):
    """Normalizes whitespace and strips leading episode prefix like 'S3 E16 — ' from desc."""
    desc = " ".join((desc_raw or "").split())
    if not desc:
        return ""
    if ep_no:
        esc = re.escape(ep_no.strip())
        desc = re.sub(rf"^{esc}\s*[—–\-:]\s*", "", desc)
    desc = re.sub(r"^(?:S\d+\s*E\d+|E\d+)\s*[—–\-:]\s*", "", desc)
    return desc.strip()

def normalize_title(title):
    """Normalizes a show title for cross-source matching."""
    return " ".join((title or "").lower().split())

def merge_xmltv_schedules(primary_list, secondary_list):
    """
    Enriches primary (iptv-epg) programme items with missing fields
    (show_category, logo, show_desc, ep_no, category) from secondary (epgshare).
    """
    if not primary_list or not secondary_list:
        return primary_list

    by_start = {}
    by_title = {}
    for sec in secondary_list:
        by_start.setdefault(sec.get("start", ""), sec)
        nt = normalize_title(sec.get("show", ""))
        if nt and nt not in by_title:
            by_title[nt] = sec

    merged = []
    for item in primary_list:
        new_item = dict(item)
        match = by_start.get(new_item.get("start", ""))
        if not match or normalize_title(match.get("show", "")) != normalize_title(new_item.get("show", "")):
            title_match = by_title.get(normalize_title(new_item.get("show", "")))
            if title_match:
                match = title_match

        if match:
            for field in ("show_category", "logo", "show_desc", "ep_no", "category"):
                if not new_item.get(field) and match.get(field):
                    new_item[field] = match[field]
        merged.append(new_item)
    return merged

def build_xmltv_index(root, target_dates):
    """
    Indexes an XMLTV ElementTree into:
      {channel_id: {"channel": display_name, "dates": {date_str: [show_items...]}}}
    converting all times to America/Sao_Paulo and filtering to target_dates.
    """
    if root is None:
        return {}

    index = {}
    for ch in root.findall("channel"):
        cid = ch.attrib.get("id", "").strip()
        if not cid:
            continue
        dn = (ch.findtext("display-name") or "").strip()
        if dn.startswith("BR - "):
            dn = dn[5:].strip()
        index[cid] = {"channel": dn or cid, "dates": {}}

    temp_items = {}
    for prog in root.findall("programme"):
        cid = prog.attrib.get("channel", "").strip()
        if not cid:
            continue
        start_raw = prog.attrib.get("start", "")
        if not start_raw:
            continue
        try:
            start_dt = parse_xmltv_timestamp(start_raw)
        except Exception:
            continue

        date_key = start_dt.strftime("%d/%m/%Y")
        if date_key not in target_dates:
            continue

        title = (prog.findtext("title") or "").strip()
        if not title:
            continue

        item = {
            "show": title,
            "start": start_dt.strftime("%H:%M"),
        }

        icon_el = prog.find("icon")
        if icon_el is not None:
            src = (icon_el.attrib.get("src") or "").strip()
            if src:
                item["logo"] = src

        categories = list(dict.fromkeys(
            c.text.strip() for c in prog.findall("category") if c.text and c.text.strip()
        ))
        if categories:
            item["show_category"] = "/".join(categories)

        release_date = (prog.findtext("date") or "").strip()
        cat_parts = []
        if categories:
            cat_parts.append(" / ".join(categories))
        if release_date:
            cat_parts.append(release_date)
        if cat_parts:
            item["category"] = " / ".join(cat_parts)

        ep_no = (prog.findtext("episode-num") or "").strip()
        if ep_no:
            item["ep_no"] = ep_no

        show_desc = clean_show_desc(prog.findtext("desc") or "", ep_no)
        if show_desc:
            item["show_desc"] = show_desc

        stop_raw = prog.attrib.get("stop", "")
        if stop_raw:
            try:
                stop_dt = parse_xmltv_timestamp(stop_raw)
                item["end"] = stop_dt.strftime("%H:%M")
            except Exception:
                pass

        temp_items.setdefault(cid, {}).setdefault(date_key, []).append((start_dt, item))

    for cid, by_date in temp_items.items():
        if cid not in index:
            index[cid] = {"channel": cid, "dates": {}}
        for date_key, pairs in by_date.items():
            pairs.sort(key=lambda x: x[0])
            items = [it for _, it in pairs]
            for i in range(len(items) - 1):
                if "end" not in items[i]:
                    items[i]["end"] = items[i + 1]["start"]
            index[cid]["dates"][date_key] = items

    return index

def scrape_mitv_channel(slug):
    """Original mi.tv scraper logic (unchanged)."""
    soup_yest = get_soup(URL_TEMPLATES["yesterday"].format(slug=slug))
    soup_today = get_soup(URL_TEMPLATES["today"].format(slug=slug))
    soup_tom = get_soup(URL_TEMPLATES["tomorrow"].format(slug=slug))

    name_y, list_y = parse_page(soup_yest)
    name_t, list_t = parse_page(soup_today)
    name_tm, list_tm = parse_page(soup_tom)

    channel_name = name_t if name_t != "Unknown" else slug

    _, yest_post_midnight = split_schedule_at_midnight(list_y)
    today_day_part, today_post_midnight = split_schedule_at_midnight(list_t)
    tom_day_part, _ = split_schedule_at_midnight(list_tm)

    full_today_schedule = yest_post_midnight + today_day_part
    full_tomorrow_schedule = today_post_midnight + tom_day_part

    first_show_tm = full_tomorrow_schedule[0] if full_tomorrow_schedule else None
    full_today_schedule = calculate_end_times(full_today_schedule, first_show_tm)
    full_tomorrow_schedule = calculate_end_times(full_tomorrow_schedule, None)

    return channel_name, full_today_schedule, full_tomorrow_schedule

# --- MAIN EXECUTION ---
def main():
    with open(LOG_FILE, "w") as f:
        f.write(f"Starting Scraper run at {datetime.datetime.now(TIMEZONE)}\n")

    if not os.path.exists(CHANNEL_FILE):
        log(f"Error: {CHANNEL_FILE} not found.")
        return

    channel_entries = load_channel_entries(CHANNEL_FILE)

    today_dt = datetime.datetime.now(TIMEZONE)
    tomorrow_dt = today_dt + datetime.timedelta(days=1)
    
    date_str_today = today_dt.strftime("%d/%m/%Y")
    date_str_tomorrow = tomorrow_dt.strftime("%d/%m/%Y")
    target_dates = {date_str_today, date_str_tomorrow}

    # Preload XMLTV sources (Source 1: iptv-epg, Source 3: epgshare BR2 & BR1)
    iptv_epg_index = build_xmltv_index(fetch_xmltv_root(IPTV_EPG_URL), target_dates)
    epgshare_indexes = [
        build_xmltv_index(fetch_xmltv_root(url), target_dates)
        for url in EPGSHARE_URLS
    ]

    # Master dictionary to hold all 'today' schedules
    all_channels_today = {}

    for slug, iptv_id, epgshare_id in channel_entries:
        log(f"Processing channel: {slug}")

        channel_name = slug
        full_today_schedule = []
        full_tomorrow_schedule = []
        source_used = None

        # Helper to look up epgshare entry across BR2 & BR1
        epgshare_entry = None
        epgshare_label = None
        if epgshare_id:
            for idx, es_index in enumerate(epgshare_indexes):
                if epgshare_id in es_index:
                    es_cand = es_index[epgshare_id]
                    if es_cand["dates"].get(date_str_today) or es_cand["dates"].get(date_str_tomorrow):
                        epgshare_entry = es_cand
                        epgshare_label = f"epgshare[{idx + 1}] ({epgshare_id})"
                        break

        # Priority 1: iptv-epg.org (enriched with missing fields from epgshare)
        if iptv_id and iptv_id in iptv_epg_index:
            entry = iptv_epg_index[iptv_id]
            t_list = entry["dates"].get(date_str_today, [])
            tm_list = entry["dates"].get(date_str_tomorrow, [])
            if t_list or tm_list:
                channel_name = entry["channel"]
                if epgshare_entry:
                    t_list = merge_xmltv_schedules(t_list, epgshare_entry["dates"].get(date_str_today, []))
                    tm_list = merge_xmltv_schedules(tm_list, epgshare_entry["dates"].get(date_str_tomorrow, []))
                    source_used = f"iptv-epg ({iptv_id}) + {epgshare_label}"
                else:
                    source_used = f"iptv-epg ({iptv_id})"
                full_today_schedule = t_list
                full_tomorrow_schedule = tm_list

        # Priority 2: Original mi.tv source (unchanged time logic)
        if not source_used:
            channel_name, full_today_schedule, full_tomorrow_schedule = scrape_mitv_channel(slug)
            if full_today_schedule or full_tomorrow_schedule:
                source_used = "mi.tv"

        # Priority 3: epgshare01.online (BR2 & BR1)
        if not source_used and epgshare_entry:
            channel_name = epgshare_entry["channel"]
            full_today_schedule = epgshare_entry["dates"].get(date_str_today, [])
            full_tomorrow_schedule = epgshare_entry["dates"].get(date_str_tomorrow, [])
            source_used = epgshare_label

        if source_used:
            log(f"  -> Source used for {slug}: {source_used} (today={len(full_today_schedule)}, tomorrow={len(full_tomorrow_schedule)})")

        # 1. Populate the master dictionary for the 'all-channel.json' file (Today only)
        if full_today_schedule:
            all_channels_today[slug] = {
                "channel": channel_name,
                "schedule": full_today_schedule
            }

        # 2. Save the individual channel JSON files (Today + Tomorrow)
        combined_schedule = {}
        if full_today_schedule:
            combined_schedule[date_str_today] = full_today_schedule
        if full_tomorrow_schedule:
            combined_schedule[date_str_tomorrow] = full_tomorrow_schedule

        if combined_schedule:
            save_json(slug, channel_name, combined_schedule)
        else:
            log(f"Warning: No schedule found for {slug} (Today or Tomorrow)")

    # Save the compiled master file
    if all_channels_today:
        save_all_channels_json(all_channels_today, date_str_today)

    log("Scraper finished.")

if __name__ == "__main__":
    main()
