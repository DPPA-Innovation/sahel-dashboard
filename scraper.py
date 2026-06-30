#!/usr/bin/env python3
"""
Sahel OSINT Dashboard - Backend Scraper
----------------------------------------
Pulls tweets from twitterapi.io for a fixed list of accounts, extracts geo
coordinates, classifies events, merges nearby posts into single map pins,
writes data.json atomically, serves the dashboard locally, and loops forever
refreshing the data every REFRESH_MINUTES minutes.

The API key is NEVER hard-coded. It is requested at runtime and lives only
in this process's memory. dashboard.html never sees it.
"""

import json
import math
import os
import re
import sys
import time
import threading
import webbrowser
import http.server
import socketserver
from datetime import datetime, timezone

import requests  # pip install requests

# ============================================================================
# EDITABLE SETTINGS
# ============================================================================

ACCOUNTS = [
    "AfricaaTT",
    "GeoConfirmed",
    "WillUnderhill23",
    "federicoborsar1",
]

START_DATE = "2026-06-01"          # YYYY-MM-DD, window start
REFRESH_MINUTES = 5                # how often to re-pull data
PORT = 8000                        # local web server port
DATA_FILE = "data.json"
DASHBOARD_FILE = "dashboard.html"

# Skip any tweet whose text contains any of these strings (case-insensitive)
EXCLUSION_STRINGS = ["2025"]

# Merge radius for pins, in meters
MERGE_RADIUS_M = 100

# Country bounding boxes used both to FILTER tweets (only keep posts inside
# one of these boxes) and to power the country filter buttons.
# Format: (lat_min, lat_max, lon_min, lon_max)
COUNTRIES = {
    "Mali":          (10.0, 25.0, -12.5, 4.5),
    "Niger":         (11.5, 23.5,  0.0, 16.0),
    "Burkina Faso":  (9.0, 15.5, -5.5,  2.5),
    "Togo":          (6.0, 11.5, -0.5,  1.8),
    "Benin":         (6.0, 12.5,  0.5,  3.9),
}

# Keyword -> category map. Lower-case keywords. Edit freely.
# Checked in this order; first category whose keyword list matches wins.
CATEGORY_KEYWORDS = {
    "Strike": [
        "drone strike", "air strike", "airstrike", "missile strike",
        "missile", "artillery", "shelling", "bombed", "bombing",
        "rocket strike", "guided bomb", "glide bomb",
    ],
    "Air Defence": [
        "intercepted", "shot down", "shootdown", "sam launch",
        "air defence", "air defense", "anti-air", "downed drone",
        "downed aircraft", "manpads",
    ],
    "Combat Activity": [
        "firefight", "ground assault", "counterattack", "ambush",
        "clashes", "engaged", "offensive", "stormed", "raid",
        "skirmish", "gun battle", "assault on",
    ],
    "Military Movement": [
        "convoy", "troop movement", "redeploy", "reinforcements",
        "armored column", "naval movement", "deploying", "mobilized",
        "equipment transfer", "logistics column",
    ],
    "Infrastructure Incident": [
        "power plant", "substation", "railway", "rail line", "bridge",
        "pipeline", "refinery", "communications tower", "grid",
        "industrial site", "power outage", "blackout",
    ],
}
DEFAULT_CATEGORY = "Military Movement"

# Decimal lat,lon pair e.g. "14.4974, -4.2058" or "14.4974,-4.2058"
COORD_RE = re.compile(
    r'(-?\d{1,2}\.\d{3,8})\s*,\s*(-?\d{1,3}\.\d{3,8})'
)

API_URL = "https://api.twitterapi.io/twitter/tweet/advanced_search"

# ============================================================================
# HELPERS
# ============================================================================

def haversine_m(lat1, lon1, lat2, lon2):
    R = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlambda / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))


def classify(text):
    t = text.lower()
    for category, keywords in CATEGORY_KEYWORDS.items():
        for kw in keywords:
            if kw in t:
                return category
    return DEFAULT_CATEGORY


def country_for(lat, lon):
    for name, (lat_min, lat_max, lon_min, lon_max) in COUNTRIES.items():
        if lat_min <= lat <= lat_max and lon_min <= lon <= lon_max:
            return name
    return None


def fetch_account_tweets(username, api_key):
    """Pull all pages of tweets for one account since START_DATE."""
    tweets = []
    cursor = ""
    query = f"from:{username} since:{START_DATE}_00:00:00_UTC"
    headers = {"X-API-Key": api_key}

    while True:
        params = {"query": query, "queryType": "Latest"}
        if cursor:
            params["cursor"] = cursor
        try:
            resp = requests.get(API_URL, headers=headers, params=params, timeout=30)
            resp.raise_for_status()
            payload = resp.json()
        except Exception as e:
            print(f"  [!] Error fetching @{username}: {e}")
            break

        # twitterapi.io returns tweets under "tweets"; adjust here if the
        # API's field names differ for your account/plan.
        page_tweets = payload.get("tweets", [])
        tweets.extend(page_tweets)

        has_next = payload.get("has_next_page", False)
        next_cursor = payload.get("next_cursor", "")
        if has_next and next_cursor:
            cursor = next_cursor
        else:
            break

    return tweets


def build_dataset(api_key):
    all_posts = []

    for username in ACCOUNTS:
        print(f"  Fetching @{username} ...")
        raw_tweets = fetch_account_tweets(username, api_key)
        print(f"    -> {len(raw_tweets)} raw tweets")

        for tw in raw_tweets:
            text = tw.get("text", "") or ""
            url = tw.get("url", "") or f"https://x.com/{username}/status/{tw.get('id','')}"
            created_at = tw.get("createdAt", "") or tw.get("created_at", "")

            # exclusion filter
            if any(ex.lower() in text.lower() for ex in EXCLUSION_STRINGS):
                continue

            # must have a decimal coordinate pair
            m = COORD_RE.search(text)
            if not m:
                continue

            try:
                lat, lon = float(m.group(1)), float(m.group(2))
            except ValueError:
                continue

            country = country_for(lat, lon)
            if not country:
                continue  # outside our 5 countries of interest

            category = classify(text)

            all_posts.append({
                "account": username,
                "text": text,
                "url": url,
                "createdAt": created_at,
                "lat": lat,
                "lon": lon,
                "country": country,
                "category": category,
            })

    # sort newest first
    def sort_key(p):
        try:
            return datetime.fromisoformat(p["createdAt"].replace("Z", "+00:00"))
        except Exception:
            return datetime.min.replace(tzinfo=timezone.utc)

    all_posts.sort(key=sort_key, reverse=True)

    # assign ids
    for i, p in enumerate(all_posts):
        p["id"] = f"post_{i}"

    # merge into pins (within MERGE_RADIUS_M, regardless of category/account)
    pins = []
    used = [False] * len(all_posts)

    for i, p in enumerate(all_posts):
        if used[i]:
            continue
        group = [p]
        used[i] = True
        for j in range(i + 1, len(all_posts)):
            if used[j]:
                continue
            q = all_posts[j]
            if haversine_m(p["lat"], p["lon"], q["lat"], q["lon"]) <= MERGE_RADIUS_M:
                group.append(q)
                used[j] = True

        # pin's headline category = category of the most recent post in group
        group_sorted = sorted(group, key=lambda x: x["id"])  # already newest-first order
        primary = group[0]
        pin_id = f"pin_{len(pins)}"
        for g in group:
            g["pinId"] = pin_id

        pins.append({
            "id": pin_id,
            "lat": primary["lat"],
            "lon": primary["lon"],
            "country": primary["country"],
            "category": primary["category"],
            "accounts": sorted(set(g["account"] for g in group)),
            "postIds": [g["id"] for g in group],
            "count": len(group),
        })

    dataset = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "window_start": START_DATE,
        "countries": list(COUNTRIES.keys()),
        "categories": list(CATEGORY_KEYWORDS.keys()),
        "pins": pins,
        "posts": all_posts,
    }
    return dataset


def write_data_file_atomic(dataset, path=DATA_FILE):
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(dataset, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, path)  # atomic on Windows and POSIX


# ============================================================================
# LOCAL WEB SERVER
# ============================================================================

def start_server():
    handler = http.server.SimpleHTTPRequestHandler
    httpd = socketserver.TCPServer(("127.0.0.1", PORT), handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return httpd


# ============================================================================
# MAIN
# ============================================================================

def main():
    print("=" * 70)
    print("Sahel OSINT Dashboard - Scraper")
    print("=" * 70)
    api_key = input("Paste your twitterapi.io X-API-Key and press Enter: ").strip()
    if not api_key:
        print("No API key entered. Exiting.")
        sys.exit(1)

    # make sure we run from the folder this script lives in, so the
    # web server can find dashboard.html and data.json
    script_dir = os.path.dirname(os.path.abspath(__file__))
    os.chdir(script_dir)

    if not os.path.exists(DASHBOARD_FILE):
        print(f"[!] Warning: {DASHBOARD_FILE} not found in {script_dir}")

    print("\nStarting local web server...")
    start_server()
    url = f"http://127.0.0.1:{PORT}/{DASHBOARD_FILE}"
    print(f"Serving at {url}")
    webbrowser.open(url)

    print("\nEntering refresh loop. Press Ctrl+C to stop.\n")
    while True:
        try:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Pulling fresh data...")
            dataset = build_dataset(api_key)
            write_data_file_atomic(dataset)
            print(f"  -> wrote {len(dataset['posts'])} posts / {len(dataset['pins'])} pins to {DATA_FILE}\n")
        except KeyboardInterrupt:
            raise
        except Exception as e:
            print(f"  [!] Error during refresh: {e}\n")

        try:
            time.sleep(REFRESH_MINUTES * 60)
        except KeyboardInterrupt:
            break

    print("\nStopped.")


if __name__ == "__main__":
    main()
