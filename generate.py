#!/usr/bin/env python3
"""
Plex Free Live TV - M3U + XMLTV generator (rewrite)

Flow:
  1. Fetch a short-lived anonymous token per region.
  2. Load channels from channels.json (per-region freshness); re-discover
     only the regions that are missing/stale (falls back to stale data if
     discovery fails).
  3. Write playlists/plex_{region}.m3u, plex_{region}.xml.gz, plus the
     combined plex_all.m3u / plex_all.xml.gz.

Usage:
  python generate.py                       # all regions, use cache
  python generate.py --regions us ca gb    # specific regions
  python generate.py --refresh-channels    # ignore cache
  python generate.py --no-epg              # skip EPG
  python generate.py --days 3              # 3 days of EPG
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import random
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from xml.etree import ElementTree as ET
from xml.sax.saxutils import escape, quoteattr

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

OUTPUT_DIR = Path("playlists")
CACHE_FILE = Path("channels.json")
CACHE_MAX_AGE_HOURS = 24
MAX_WORKERS = 6
EPG_DAYS = 2
TIMEOUT = 30
DEFAULT_GROUP = "Fast Plex"

# Raw (not /tree/) URL so players can actually download the EPG.
REPO_RAW_BASE = "https://raw.githubusercontent.com/demonlive-SAS/plex-fast-channels/main"

GENERATOR_NAME = "plex-fast-channels"
GENERATOR_URL = "https://github.com/demonlive-SAS/plex-fast-channels"

# region -> (display name, IP used for X-Forwarded-For). Update if a region stops returning channels.
REGIONS: dict[str, tuple[str, str]] = {
    "us": ("United States", "76.81.9.69"),
    "ca": ("Canada", "192.206.151.131"),
    "gb": ("United Kingdom", "193.62.157.66"),
    "au": ("Australia", "110.33.122.75"),
    "nz": ("New Zealand", "203.86.207.83"),
    "mx": ("Mexico", "200.68.128.83"),
    "es": ("Spain", "88.26.241.248"),
    "fr": ("France", "176.31.84.249"),
    "de": ("Germany", "217.0.117.58"),
    "br": ("Brazil", "177.75.44.30"),
    "in": ("India", "49.36.80.10"),
    "jp": ("Japan", "126.82.100.100"),
    "kr": ("South Korea", "175.209.10.10"),
    "se": ("Sweden", "94.254.2.100"),
    "nl": ("Netherlands", "77.249.128.10"),
}

PLEX_EPG = "https://epg.provider.plex.tv"

BASE_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en",
    "Connection": "keep-alive",
    "Origin": "https://app.plex.tv",
    "Referer": "https://app.plex.tv/",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-site",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/132.0.0.0 Safari/537.36"
    ),
    "sec-ch-ua": '"Not A(Brand";v="8", "Chromium";v="132", "Google Chrome";v="132"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
}

BASE_PARAMS = {
    "X-Plex-Product": "Plex Web",
    "X-Plex-Version": "4.145.1",
    "X-Plex-Platform": "Chrome",
    "X-Plex-Platform-Version": "132.0",
    "X-Plex-Features": "external-media,indirect-media,hub-style-list",
    "X-Plex-Model": "standalone",
    "X-Plex-Device": "Windows",
    "X-Plex-Device-Screen-Resolution": "1920x1080",
    "X-Plex-Provider-Version": "7.2",
    "X-Plex-Text-Format": "plain",
    "X-Plex-Language": "en",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("plex-gen")

# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

_local = threading.local()


def http() -> requests.Session:
    """One retrying Session per thread (Sessions aren't guaranteed thread-safe)."""
    s = getattr(_local, "session", None)
    if s is None:
        s = requests.Session()
        retry = Retry(total=3, backoff_factor=2.0, status_forcelist=[429, 500, 502, 503, 504],
                      raise_on_status=False)
        adapter = HTTPAdapter(max_retries=retry, pool_maxsize=MAX_WORKERS * 2)
        s.mount("https://", adapter)
        s.mount("http://", adapter)
        _local.session = s
    return s


@dataclass(frozen=True)
class Auth:
    token: str
    client_id: str
    region: str

    @property
    def ip(self) -> str:
        return REGIONS[self.region][1]

    def headers(self) -> dict:
        return {**BASE_HEADERS, "X-Forwarded-For": self.ip}

    def params(self) -> dict:
        return {**BASE_PARAMS, "X-Plex-Token": self.token, "X-Plex-Client-Identifier": self.client_id}


def _extract_token(resp: requests.Response) -> str | None:
    try:
        return resp.json().get("authToken")
    except ValueError:
        pass
    try:
        return ET.fromstring(resp.text).attrib.get("authToken")
    except ET.ParseError:
        return None


def get_auth(region: str) -> Auth | None:
    """Fetch a fresh anonymous token (expires in ~6h) for *region*."""
    client_id = uuid.uuid4().hex
    headers = {**BASE_HEADERS, "X-Forwarded-For": REGIONS[region][1]}
    params = {**BASE_PARAMS, "X-Plex-Client-Identifier": client_id}

    for attempt in range(4):
        try:
            resp = http().post("https://clients.plex.tv/api/v2/users/anonymous",
                               headers=headers, params=params, timeout=15)
            if resp.status_code == 429:
                wait = (2 ** attempt) * 10 + random.uniform(0, 5)
                log.warning("429 on token (%s, attempt %d) - waiting %.0fs", region, attempt + 1, wait)
                time.sleep(wait)
                continue
            if resp.status_code in (200, 201):
                token = _extract_token(resp)
                if token:
                    log.info("Token OK for %s", region)
                    return Auth(token, client_id, region)
                log.warning("Token attempt %d (%s): no authToken, body=%r",
                            attempt + 1, region, resp.text[:200])
            else:
                log.warning("Token attempt %d (%s): HTTP %d", attempt + 1, region, resp.status_code)
        except requests.RequestException as exc:
            log.warning("Token attempt %d (%s): %s", attempt + 1, region, exc)
        time.sleep(5)

    log.error("Could not get token for %s", region)
    return None


def get_all_auth(regions: list[str]) -> dict[str, Auth]:
    auths: dict[str, Auth] = {}
    for region in regions:
        auth = get_auth(region)
        if auth:
            auths[region] = auth
    return auths


# ---------------------------------------------------------------------------
# Small utilities
# ---------------------------------------------------------------------------

_ILLEGAL_XML = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def clean(text) -> str:
    """Strip XML-illegal control characters."""
    return _ILLEGAL_XML.sub("", str(text or ""))


def m3u_attr(text) -> str:
    """M3U attributes can't contain double quotes or newlines."""
    return clean(text).replace('"', "'").replace("\n", " ").replace("\r", " ")


def to_int(value) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def xmltv_time(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y%m%d%H%M%S +0000")


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Channel discovery
# ---------------------------------------------------------------------------

def fetch_genres(auth: Auth) -> dict[str, str]:
    try:
        resp = http().get(f"{PLEX_EPG}/", headers=auth.headers(), params=auth.params(), timeout=TIMEOUT)
        if resp.status_code != 200:
            log.warning("Genre API HTTP %d (%s)", resp.status_code, auth.region)
            return {}
        for feature in resp.json().get("MediaProvider", {}).get("Feature", []):
            if "GridChannelFilter" in feature:
                return {g["identifier"]: g["title"] for g in feature["GridChannelFilter"]}
    except (requests.RequestException, ValueError, KeyError) as exc:
        log.warning("Genre fetch error (%s): %s", auth.region, exc)
    return {}


def fetch_channels_for_genre(slug: str, auth: Auth) -> list[dict]:
    try:
        resp = http().get(f"{PLEX_EPG}/lineups/plex/channels", headers=auth.headers(),
                          params={**auth.params(), "genre": slug}, timeout=TIMEOUT)
        if resp.status_code != 200:
            return []
        raw = resp.json().get("MediaContainer", {}).get("Channel", [])
    except (requests.RequestException, ValueError) as exc:
        log.warning("Channel fetch error (%s/%s): %s", auth.region, slug, exc)
        return []

    out = []
    for ch in raw:
        media = ch.get("Media", [])
        if any(m.get("drm") for m in media):
            continue  # skip DRM-locked channels
        keys = [p["key"] for m in media for p in m.get("Part", []) if p.get("key")]
        out.append({
            "id": ch.get("id", ""),
            "slug": ch.get("slug", ""),
            "gridKey": ch.get("gridKey", ""),
            "name": ch.get("title", ""),
            "logo": ch.get("thumb", ""),
            "callSign": ch.get("callSign", ""),
            "key": keys[0] if keys else "",
        })
    return out


def discover_channels(auth: Auth) -> dict[str, dict]:
    """Return {gridKey: channel} for one region, merging genres per channel."""
    genres = fetch_genres(auth) or {"all": "All", "news": "News", "sports": "Sports", "movies": "Movies"}
    log.info("  %s: %d genre slugs", auth.region, len(genres))

    channels: dict[str, dict] = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(fetch_channels_for_genre, slug, auth): title for slug, title in genres.items()}
        for fut in as_completed(futures):
            title = futures[fut]
            for ch in fut.result():
                gk = ch["gridKey"]
                if not gk:
                    continue
                entry = channels.setdefault(gk, {**ch, "genres": [], "region": auth.region})
                if title not in entry["genres"]:
                    entry["genres"].append(title)

    log.info("  %s: %d unique channels", auth.region, len(channels))
    return channels


# ---------------------------------------------------------------------------
# channels.json cache  (per-region timestamps)
# ---------------------------------------------------------------------------

def load_cache() -> tuple[dict[str, dict], dict[str, datetime]]:
    if not CACHE_FILE.exists():
        return {}, {}
    try:
        data = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
        channels = data.get("channels", {})
        gen = data.get("generated")
        stamps: dict[str, datetime] = {}
        if isinstance(gen, dict):  # new format
            for region, iso in gen.items():
                stamps[region] = datetime.fromisoformat(iso)
        elif isinstance(gen, str):  # old format: one timestamp for everything
            ts = datetime.fromisoformat(gen)
            stamps = {region: ts for region in channels}
        return channels, stamps
    except (OSError, ValueError, TypeError) as exc:
        log.warning("Could not read %s: %s", CACHE_FILE, exc)
        return {}, {}


def save_cache(channels: dict[str, dict], stamps: dict[str, datetime]) -> None:
    payload = {
        "generated": {r: ts.isoformat() for r, ts in stamps.items()},
        "channels": channels,
    }
    CACHE_FILE.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    log.info("Saved %s (%d regions)", CACHE_FILE, len(channels))


def get_channels(regions: list[str], auths: dict[str, Auth], force: bool) -> dict[str, dict]:
    cached, stamps = load_cache()
    now = utcnow()
    max_age = timedelta(hours=CACHE_MAX_AGE_HOURS)
    result: dict[str, dict] = {}
    changed = False

    for region in regions:
        fresh = (not force and region in cached and region in stamps and now - stamps[region] < max_age)
        if fresh:
            result[region] = cached[region]
            log.info("%s: using cached channels (%d)", region, len(cached[region]))
            continue

        auth = auths.get(region)
        channels = discover_channels(auth) if auth else {}
        if channels:
            result[region] = cached[region] = channels
            stamps[region] = now
            changed = True
        elif region in cached:
            log.warning("%s: discovery failed - falling back to stale cache", region)
            result[region] = cached[region]

    if changed:
        save_cache(cached, stamps)
    return result


# ---------------------------------------------------------------------------
# M3U
# ---------------------------------------------------------------------------

def build_m3u(channels: dict[str, dict], auths: dict[str, Auth], epg_url: str, default_region: str) -> str:
    lines = [f'#EXTM3U url-tvg="{epg_url}"']
    for gk, ch in sorted(channels.items(), key=lambda kv: kv[1].get("name", "").lower()):
        key = ch.get("key")
        auth = auths.get(ch.get("region", default_region))
        if not key or not auth:
            continue
        name = m3u_attr(ch.get("name") or gk)
        genres = ch.get("genres") or []
        group = m3u_attr(genres[0]) if genres else DEFAULT_GROUP
        lines.append(
            f'#EXTINF:-1 channel-id="plex-{m3u_attr(gk)}" tvg-id="{m3u_attr(gk)}" '
            f'tvg-name="{name}" tvg-logo="{m3u_attr(ch.get("logo"))}" group-title="{group}",{name}'
        )
        lines.append(f"{PLEX_EPG}{key}?X-Plex-Token={auth.token}")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# EPG / XMLTV
# ---------------------------------------------------------------------------

class XmltvWriter:
    """Streams an XMLTV .xml.gz file; drops duplicate (channel, start) programmes."""

    def __init__(self, path: Path, channels: dict[str, dict]):
        self.path = path
        self.count = 0
        self._seen: set[tuple[str, int]] = set()
        self._fh = gzip.open(path, "wt", encoding="utf-8")
        self._fh.write(
            '<?xml version="1.0" encoding="UTF-8"?>\n<!DOCTYPE tv SYSTEM "xmltv.dtd">\n'
            f"<tv generator-info-name={quoteattr(GENERATOR_NAME)} "
            f"generator-info-url={quoteattr(GENERATOR_URL)}>\n"
        )
        for gk, ch in channels.items():
            self._fh.write(f"  <channel id={quoteattr(gk)}>\n"
                           f"    <display-name>{escape(clean(ch.get('name') or gk))}</display-name>\n")
            if ch.get("logo"):
                self._fh.write(f"    <icon src={quoteattr(ch['logo'])} />\n")
            self._fh.write("  </channel>\n")

    def add(self, gk: str, start: int, xml: str) -> None:
        key = (gk, start)
        if key in self._seen:
            return
        self._seen.add(key)
        self._fh.write(xml + "\n")
        self.count += 1

    def close(self) -> None:
        self._fh.write("</tv>\n")
        self._fh.close()
        log.info("Wrote %s (%d programmes, %d bytes)", self.path, self.count, self.path.stat().st_size)


def _videos_from_response(resp: requests.Response) -> list[dict]:
    """Normalise JSON or XML grid responses to a list of video dicts."""
    raw = resp.text.strip()
    if not raw:
        return []
    if "json" in resp.headers.get("Content-Type", "") or raw.startswith("{"):
        try:
            mc = resp.json().get("MediaContainer", {})
        except ValueError:
            return []
        return mc.get("Metadata") or mc.get("Video") or []
    try:
        root = ET.fromstring(raw)
    except ET.ParseError:
        return []
    return [
        {**v.attrib,
         "Genre": [dict(g.attrib) for g in v.findall("Genre")],
         "Media": [dict(m.attrib) for m in v.findall("Media")]}
        for v in root.iter("Video")
    ]


def video_to_programmes(video: dict, gk: str) -> list[tuple[int, str]]:
    """Convert one Plex video entry to [(start_ts, <programme> xml), ...]."""
    genres = [clean(g.get("tag")) for g in video.get("Genre", []) if g.get("tag")]
    is_movie = str(video.get("type", "")).lower() == "movie"

    subtitle = art = season = episode = None
    if is_movie:
        title = clean(video.get("title"))
        year = video.get("year")
        if year and not any(g.lower() == "news" for g in genres):
            title = f"{title} ({year})"
    else:
        title = clean(video.get("grandparentTitle") or video.get("title") or "Unknown")
        sub = clean(video.get("title"))
        subtitle = sub if sub and sub != title else None
        season, episode = to_int(video.get("parentIndex")), to_int(video.get("index"))
        art = video.get("grandparentArt") or video.get("art")

    desc = clean(video.get("summary"))
    rating = clean(video.get("contentRating"))
    orig_date = str(video.get("originallyAvailableAt") or "")[:10].replace("-", "")

    out = []
    for media in video.get("Media", []):
        start, stop = to_int(media.get("beginsAt")), to_int(media.get("endsAt"))
        if start is None or stop is None:
            continue
        try:
            s, e = xmltv_time(start), xmltv_time(stop)
        except (OverflowError, OSError, ValueError):
            continue

        p = [f'<programme start="{s}" stop="{e}" channel={quoteattr(gk)}>',
             f'<title lang="en">{escape(title)}</title>']
        if subtitle:
            p.append(f'<sub-title lang="en">{escape(subtitle)}</sub-title>')
        if desc:
            p.append(f'<desc lang="en">{escape(desc)}</desc>')
        for cat in (genres or [DEFAULT_GROUP]):
            p.append(f'<category lang="en">{escape(cat)}</category>')
        if art:
            p.append(f"<icon src={quoteattr(art)} />")
        if orig_date:
            p.append(f"<date>{orig_date}</date>")
        if season is not None and episode is not None:
            p.append(f'<episode-num system="onscreen">S{season}E{episode}</episode-num>')
            p.append(f'<episode-num system="xmltv_ns">{max(season - 1, 0)}.{max(episode - 1, 0)}.</episode-num>')
        elif episode is not None:
            p.append(f'<episode-num system="onscreen">E{episode}</episode-num>')
        if rating:
            p.append(f"<rating><value>{escape(rating)}</value></rating>")
        p.append("</programme>")
        out.append((start, "".join(p)))
    return out


def fetch_programmes(gk: str, date_str: str, auth: Auth) -> list[tuple[int, str]]:
    headers = {
        **auth.headers(),
        "Accept": "application/json",
        "x-plex-client-identifier": auth.client_id,
        "x-plex-platform-version": BASE_PARAMS["X-Plex-Platform-Version"],
        "x-plex-provider-version": BASE_PARAMS["X-Plex-Provider-Version"],
        "x-plex-token": auth.token,
        "x-plex-version": BASE_PARAMS["X-Plex-Version"],
    }
    try:
        resp = http().get(f"{PLEX_EPG}/grid", headers=headers,
                          params={"channelGridKey": gk, "date": date_str}, timeout=TIMEOUT)
        if resp.status_code != 200:
            return []
        return [p for v in _videos_from_response(resp) for p in video_to_programmes(v, gk)]
    except requests.RequestException as exc:
        log.debug("EPG fetch error %s/%s: %s", gk, date_str, exc)
        return []


def write_epg(
    channels: dict[str, dict],
    auth: Auth,
    days: int,
    writers: list[XmltvWriter],
    memo: dict[tuple[str, str], list[tuple[int, str]]],
) -> None:
    """Fetch EPG for *channels* and feed every writer. `memo` avoids re-fetching
    channels that appear in several regions during the same run."""
    today = utcnow()
    dates = [(today + timedelta(days=d)).strftime("%Y-%m-%d") for d in range(days)]
    todo = [(gk, d) for gk in channels for d in dates if (gk, d) not in memo]
    log.info("  EPG: %d channels x %d days (%d requests)", len(channels), days, len(todo))

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_programmes, gk, d, auth): (gk, d) for gk, d in todo}
        for fut in as_completed(futures):
            memo[futures[fut]] = fut.result()

    for gk in channels:
        for d in dates:
            for start, xml in memo.get((gk, d), []):
                for w in writers:
                    w.add(gk, start, xml)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Generate Plex free live TV playlists")
    p.add_argument("--regions", nargs="+", default=list(REGIONS), choices=list(REGIONS),
                   help="Region codes to generate (default: all)")
    p.add_argument("--refresh-channels", action="store_true", help="Ignore channels.json and re-fetch")
    p.add_argument("--no-epg", action="store_true", help="Skip EPG / XMLTV generation")
    p.add_argument("--days", type=int, default=EPG_DAYS, help=f"Days of EPG (default: {EPG_DAYS})")
    p.add_argument("--repo", default=REPO_RAW_BASE, help="Raw base URL used in url-tvg= links")
    return p.parse_args()


def clean_output_dir() -> None:
    OUTPUT_DIR.mkdir(exist_ok=True)
    for f in OUTPUT_DIR.glob("plex_*"):
        if f.is_file():
            f.unlink()


def main() -> None:
    args = parse_args()
    clean_output_dir()

    auths = get_all_auth(args.regions)
    if not auths:
        log.error("No tokens obtained - aborting.")
        return

    regions = [r for r in args.regions if r in auths]
    channels_by_region = get_channels(regions, auths, args.refresh_channels)
    if not channels_by_region:
        log.error("No channel data - aborting.")
        return

    # Combined set: first region to list a channel wins (its token is used for the stream).
    all_channels: dict[str, dict] = {}
    for region in regions:
        for gk, ch in channels_by_region.get(region, {}).items():
            all_channels.setdefault(gk, {**ch, "region": region})

    all_writer = None
    if not args.no_epg:
        all_writer = XmltvWriter(OUTPUT_DIR / "plex_all.xml.gz", all_channels)
    memo: dict[tuple[str, str], list[tuple[int, str]]] = {}

    try:
        for region in regions:
            channels = channels_by_region.get(region)
            if not channels:
                log.warning("No channels for %s - skipping.", region)
                continue
            channels = {gk: {**ch, "region": region} for gk, ch in channels.items()}
            log.info("=== %s (%d channels) ===", REGIONS[region][0], len(channels))

            m3u = build_m3u(channels, auths, f"{args.repo}/playlists/plex_{region}.xml.gz", region)
            (OUTPUT_DIR / f"plex_{region}.m3u").write_text(m3u, encoding="utf-8")

            if all_writer:
                region_writer = XmltvWriter(OUTPUT_DIR / f"plex_{region}.xml.gz", channels)
                try:
                    write_epg(channels, auths[region], args.days, [region_writer, all_writer], memo)
                finally:
                    region_writer.close()

        log.info("=== plex_all (%d channels) ===", len(all_channels))
        all_m3u = build_m3u(all_channels, auths, f"{args.repo}/playlists/plex_all.xml.gz", regions[0])
        (OUTPUT_DIR / "plex_all.m3u").write_text(all_m3u, encoding="utf-8")
    finally:
        if all_writer:
            all_writer.close()

    log.info("Done - files in ./%s/", OUTPUT_DIR)


if __name__ == "__main__":
    main()
