#!/usr/bin/env python3
"""Discover and verify IPTV backups without changing live playlists."""
from __future__ import annotations

import argparse
import base64
import collections
import concurrent.futures
import fcntl
import hashlib
import itertools
import json
import os
import re
import sys
import tempfile
import time
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qsl

sys.dont_write_bytecode = True
from iptv_spares_media import ProbeError, get, probe, url_parts
from iptv_spares_xc import read_catalog as read_xc_catalog, read_xc_providers
from iptv_xc_refs import private_text
from iptv_spares_events import LIVE_EVENTS, collect_events

HOME = Path.home() / ".hermes"
DATA = HOME / "data"
KEY_FILE = DATA / "iptv_key_channels.json"
POOL_FILE = DATA / "iptv_spares.json"
XC_PROVIDERS_FILE = DATA / "iptv_xc_providers.json"
REVIEW_FILE = DATA / "iptv_spares_review.json"
EVENTS_FILE = DATA / "iptv_event_spares.json"
TVLIVE = Path("/srv/tvlive")
LEGACY_LEDGER = DATA / "iptv_spares_dead.tsv"
REPORTS = HOME / "profiles/code/reports/iptv-spares"
BJ = timezone(timedelta(hours=8))
STATIC_SOURCE = "https://raw.githubusercontent.com/"
IPTV_ORG = STATIC_SOURCE + "iptv-org/iptv/master/streams/"
MAX_PER_CHANNEL = 3
COOLDOWN_LIMIT = 5000
SIGNED_KEYS = re.compile(r"^(?:auth.*|access.?token|token|sig(?:nature)?|jwt|expires?|exp|policy|key|key.?pair.?id|password|pass|username|session(?:id)?|hdnts?|hdnea|st|e|wssecret|wstime|x-amz-.*)$", re.I)
LOCAL_BACKUPS = {
    "github-china-backup": ("china-backup.m3u", {"央视卫视", "北京", "青岛"}),
    "github-beijing-full": ("beijing-full.m3u", {"北京", "央视卫视"}),
    "github-japan-backup": ("japan-backup.m3u", {"日本地上波"}),
    "github-taiwan-backup": ("taiwan-backup.m3u", {"港澳台", "港澳台重点"}),
    "github-shandong-unicom": ("shandong-unicom.m3u", {"央视卫视", "北京", "青岛"}),
}
SOURCES = {
    **{name: str(TVLIVE / filename) for name, (filename, _) in LOCAL_BACKUPS.items()},
    "iptv-org-cn": IPTV_ORG + "cn.m3u",
    "iptv-org-jp": IPTV_ORG + "jp.m3u",
    "iptv-org-hk": IPTV_ORG + "hk.m3u",
    "iptv-org-tw": IPTV_ORG + "tw.m3u",
    "iptv-org-mo": IPTV_ORG + "mo.m3u",
    "iptv-org-us": IPTV_ORG + "us.m3u",
    "iptv-org-uk": IPTV_ORG + "uk.m3u",
    "iptv-org-ca": IPTV_ORG + "ca.m3u",
    "cs3306": STATIC_SOURCE + "cs3306/IPTV-Sources/main/data/output/iptv_collection.m3u",
    "guovin": "https://guovin.github.io/iptv-api/result.m3u",
    "free-tv-jp": STATIC_SOURCE + "Free-TV/IPTV/master/playlists/playlist_japan.m3u8",
    "buddychewchew": STATIC_SOURCE + "BuddyChewChew/My-Streams/main/tv.m3u",
    "jaychou123": STATIC_SOURCE + "wliqi495-create/jaychou123/main/mylist.m3u",
    "judy-gotv": STATIC_SOURCE + "judy-gotv/iptv/main/UDPTV.m3u",
}
# Explicit aliases for the priority additions. Sports events have their own
# schedule and lifetime and do not enter a permanent channel's reserve.
EXTRA = {
    "央视卫视": [
        ("CCTV-1", "CCTV1.cn", "CCTV1", "CCTV-1 综合"),
        ("CCTV-4", "CCTV4.cn", "CCTV4", "CCTV-4 中文国际"),
        ("CCTV-5", "CCTV5.cn", "CCTV5", "CCTV-5 体育"),
        ("CCTV-5+", "CCTV5Plus.cn", "CCTV5+", "CCTV-5+ 体育赛事"),
        ("CCTV-13", "CCTV13.cn", "CCTV13", "CCTV-13 新闻"),
        ("CCTV-16", "CCTV16.cn", "CCTV16", "CCTV-16 奥林匹克"),
        ("湖南卫视", "HunanSatelliteTV.cn"),
        ("山东卫视", "ShandongSatelliteTV.cn"),
        ("浙江卫视", "ZhejiangSatelliteTV.cn"),
        ("江苏卫视", "JiangsuSatelliteTV.cn"),
        ("东方卫视", "DragonTV.cn"),
    ],
    "青岛": [
        ("青岛新闻综合", "青岛电视台新闻综合", "青岛电视台1套", "QTV-1"),
        ("青岛经济生活", "青岛生活服务", "青岛电视台2套", "QTV-2"),
        ("青岛银色年华",),
        ("青岛教育",),
    ],
    "港澳台重点": [
        ("台視", "台视", "台視主頻", "TTV.tw"),
        ("台視綜合", "台视综合", "TTVVariety.tw"),
        ("ViuTV", "ViuTV.hk"),
        ("翡翠台", "TVBJade.hk", "Jade"),
        ("港台電視31", "港台电视31", "RTHKTV31.hk", "RTHK TV 31"),
    ],
    "美国体育补充": [
        ("CBS Sports Golazo Network", "CBSSportsGolazoNetwork.us"),
        ("beIN SPORTS XTRA", "beINSPORTSXTRA.us"),
    ],
}
EXISTING_IDS = {
    "ESPN": ("ESPN.us", "ESPN HD"),
    "ESPN2": ("ESPN2.us", "ESPN 2 HD"),
    "ESPNU": ("ESPNU.us",),
    "ESPNEWS": ("ESPNEWS.us",),
    "FS1": ("FoxSports1.us", "Fox Sports 1"),
    "FS2": ("FoxSports2.us", "Fox Sports 2"),
    "NBA TV": ("NBATV.us",),
    "MLB Network": ("MLBNetwork.us",),
    "NHK G": ("JOAKDTV.jp", "NHK総合 (東京)", "NHK G (FHD)"),
    "NHK E": ("JOABDTV.jp", "NHK Eテレ（東京）"),
    "NTV": ("NipponTV.jp", "JOAXDTV.jp", "日本テレビ"),
    "TV Asahi": ("TVAsahi.jp", "JOEXDTV.jp", "テレビ朝日"),
    "TBS": ("TBSTelevision.jp", "JORXDTV.jp", "TBSテレビ"),
    "TV Tokyo": ("TVTokyo.jp", "JOTXDTV.jp", "テレビ東京"),
    "Fuji TV": ("FujiTV.jp", "JOCXDTV.jp", "フジテレビ"),
    "北京卫视": ("BeijingSatelliteTV.cn", "BRTV 北京卫视"),
    "北京体育休闲": ("BRTV体育休闲", "BRTV 体育休闲"),
}
SPORTS_GROUPS = {"英国体育", "北美体育", "加拿大体育", "美国体育补充"}
XC_GROUPS = SPORTS_GROUPS | {"欧洲体育", "欧美新闻", "欧美4K"}
FORMAL_FILES = {
    "china.m3u": ("China.m3u", {"央视卫视"}),
    "beijing.m3u": ("Beijing.m3u", {"北京"}),
    "japan.m3u": ("japan.m3u", {"日本地上波"}),
    "taiwan.m3u": ("taiwan.m3u", {"港澳台", "港澳台重点"}),
    "sports.m3u": ("Sports.m3u", SPORTS_GROUPS | {"欧洲体育"}),
    "news.m3u": ("News.m3u", {"欧美新闻"}),
    "international4k.m3u": ("International4K.m3u", {"欧美4K"}),
    "qingdao.m3u": (None, {"青岛"}),
}
PRIORITY = {"CCTV-1","CCTV-5","CCTV-5+","山东卫视","湖南卫视","北京卫视","北京体育休闲",
            "NHK G","NHK E","NTV","TBS","台視","台視綜合","ViuTV","ESPN","ESPN2","FS1",
            "TNT Sports 1 UK","TNT Sports 2 UK","TNT Sports 3 UK","TNT Sports 4 UK"}
REGIONAL = {
    "cn": {"央视卫视", "青岛", "北京"},
    "hk": {"港澳台", "港澳台重点"},
    "tw": {"港澳台", "港澳台重点"},
    "mo": {"港澳台", "港澳台重点"},
    "jp": {"日本地上波"},
    "us": {"北美体育", "美国体育补充"},
    "uk": {"英国体育"},
    "ca": {"加拿大体育"},
}
QUALITY_SUFFIX = re.compile(
    r"\s*(?:\(\d{3,4}[pi]\)|\[(?:geo-blocked|not 24/7)\]|[ⒼⓈⓎ])\s*$", re.I
)


@dataclass(frozen=True)
class Candidate:
    channel: str
    href: str
    source: str
    key: str
    host: str
    ephemeral: bool
    signed_age: int | None
    xc: dict | None = None


def normalize(value):
    value = unicodedata.normalize("NFKC", value).casefold().strip()
    while match := QUALITY_SUFFIX.search(value):
        value = value[:match.start()].rstrip()
    return re.sub(r"[\s_\-（）()·]+", "", value)


def entries(raw, *, include_group=False):
    name, attrs = "", {}
    for line in raw.lstrip("\ufeff").splitlines():
        line = line.strip()
        if line.startswith("#EXTINF:"):
            # Quotes may contain commas in group names or other attributes.
            parts = re.split(r',(?=(?:[^"]*"[^"]*")*[^"]*$)', line, maxsplit=1)
            name = parts[1].strip() if len(parts) == 2 else ""
            attrs = dict(re.findall(r'([\w-]+)="([^"]*)"', parts[0]))
        elif name and line and not line.startswith("#"):
            if line.startswith(("http://", "https://")):
                row = (name, attrs.get("tvg-id", ""), line)
                yield (*row, attrs.get("group-title", "")) if include_group else row
            name, attrs = "", {}


def identifier(url):
    p, port = url_parts(url)
    host = p.hostname.lower().rstrip(".")
    params = parse_qsl(p.query, max_num_fields=64)
    channel = re.fullmatch(r"/secure/api/v1/([^/]+)/playlist\.m3u8", p.path)
    time_issued = None
    if host == "cdnlivetv.tv" and channel:
        token = next((v for k, v in params if k.casefold() == "token"), "")
        try:
            decoded = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
            stamp = re.fullmatch(rb"([^:]+):(\d{13}):cdnlivetv\.tv:.+", decoded)
            if stamp and stamp[1].decode() == channel[1]:
                time_issued = int(stamp[2]) // 1000
        except (ValueError, UnicodeError):
            pass
        return f"{host}:{port}|{channel[1]}", host, True, time_issued
    comparison = sorted((k, v) for k, v in params if not SIGNED_KEYS.match(k))
    sig = (len(comparison) != len(params) or
           bool(re.fullmatch(r"/(?:(?:live|movie|series)/)?[^/]+/[^/]+/\d+(?:\.(?:m3u8|ts|mp4))?", p.path, re.I)))
    data = json.dumps((host, port, p.path or "/", comparison), separators=(",", ":"))
    return hashlib.sha256(data.encode()).hexdigest()[:32], host, sig, time_issued


def declared_expiry(url):
    for key, value in parse_qsl(url_parts(url)[0].query, max_num_fields=64):
        if key.casefold() not in ("expires", "expiry", "exp") or not re.fullmatch(r"\d{10}|\d{13}", value):
            continue
        epoch = int(value) // (1000 if len(value) == 13 else 1)
        if 1_500_000_000 <= epoch <= 4_102_444_800:
            return epoch
    return None


def make_candidate(channel, url, source):
    key, host, sig, timestamp = identifier(url)
    return Candidate(channel, url, source, key, host, sig, timestamp)


def source_allows(source, groups):
    if source in LOCAL_BACKUPS:
        return bool(groups & LOCAL_BACKUPS[source][1])
    if source.startswith("iptv-org-"):
        return bool(groups & REGIONAL[source.rsplit("-", 1)[1]])
    if source in ("cs3306", "guovin"):
        return source == "cs3306" or bool(groups & REGIONAL["cn"])
    if source == "free-tv-jp":
        return "日本地上波" in groups
    return True


def xc_formal_group(filename, name, tvgid, group):
    country = re.search(r"\.(us|ca|uk|gb|de|fr|it|es|pt|nl|pl|ie|eu|se|no|dk|fi|be|ch|at)\d*$",
                        tvgid, re.I)
    if filename == "sports.m3u":
        if group == "Sports - EU":
            if country and country[1].casefold() in {"uk", "gb"}:
                return "英国体育"
            return "欧洲体育"
        if group == "Sports - NA":
            return "加拿大体育" if country and country[1].casefold() == "ca" else "北美体育"
    if filename == "news.m3u" and (country or name in {"CNN", "BBC News", "Reuters"}):
        return "欧美新闻"
    if filename == "international4k.m3u" and (country or tvgid.startswith("USBA")):
        return "欧美4K"
    return ""


def read_targets(cfg):
    aliases = collections.defaultdict(set)
    ids = collections.defaultdict(set)
    groups = collections.defaultdict(set)
    online = set()
    per_channel_hosts = collections.defaultdict(set)
    read = {}
    explicit = set()
    for group, spec in cfg["groups"].items():
        path = spec.get("source_file")
        if path and path not in read:
            read[path] = list(entries(Path(path).read_text(encoding="utf-8", errors="replace")))
        if spec.get("channels") == "ALL":
            rows = read.get(path, [])
            for name, tvgid, _ in rows:
                aliases[normalize(name)].add(name)
                groups[name].add(group)
                if tvgid:
                    ids[normalize(tvgid.split("@", 1)[0])].add(name)
            continue
        for ch in spec["channels"]:
            name = ch["name"]
            groups[name].add(group)
            explicit.add(name)
            for alias in (name, *ch.get("aliases", ()), *EXISTING_IDS.get(name, ())):
                aliases[normalize(alias)].add(name)
                if re.fullmatch(r"[\w-]+\.[a-z]{2}", alias, re.I):
                    ids[normalize(alias)].add(name)
    for group, names in EXTRA.items():
        for name, *other in names:
            groups[name].add(group)
            explicit.add(name)
            for alias in (name, *other):
                aliases[normalize(alias)].add(name)
                if re.fullmatch(r"[\w-]+\.[a-z]{2}", alias, re.I):
                    ids[normalize(alias)].add(name)
    for filename in ("sports.m3u", "news.m3u", "international4k.m3u"):
        path = TVLIVE / filename
        if not path.is_file():
            continue
        formal = list(entries(path.read_text(encoding="utf-8", errors="replace"), include_group=True))
        read[str(path)] = [row[:3] for row in formal]
        for name, tvgid, _, category in formal:
            group = xc_formal_group(filename, name, tvgid, category)
            if not group:
                continue
            matches = aliases[normalize(name)]
            if len(matches) > 1:
                continue
            channel = next(iter(matches), name)
            matches.add(channel)
            groups[channel].add(group)
            if tvgid:
                ids[normalize(tvgid.split("@", 1)[0])].add(channel)
    for filename, group in (("china.m3u", "央视卫视"), ("qingdao.m3u", "青岛")):
        path = str(TVLIVE / filename)
        if path not in read and Path(path).is_file():
            read[path] = list(entries(Path(path).read_text(encoding="utf-8", errors="replace")))
        for name, tvgid, _ in read.get(path, ()):
            normalized = normalize(name)
            matches = {channel for channel in aliases[normalized] if group in groups[channel]}
            if not matches:
                matches = {name}
            if len(matches) == 1:
                channel = next(iter(matches))
                groups[channel].add(group)
                aliases[normalized].add(channel)
                if tvgid:
                    ids[normalize(tvgid.split("@", 1)[0])].add(channel)
    primary = collections.defaultdict(list)
    for path, rows in read.items():
        github_file, file_groups = FORMAL_FILES.get(Path(path).name, (None, set()))
        for name, tvgid, url in rows:
            try:
                key, host, _, _ = identifier(url)
            except (ValueError, ProbeError):
                continue
            online.add(key)
            for canonical in aliases[normalize(name)]:
                if file_groups and not file_groups & groups[canonical]:
                    continue
                per_channel_hosts[canonical].add(host)
                primary[canonical].append({"path": path, "github_file": github_file, "name": name,
                                           "tvg_id": tvgid, "url": url, "key": key})
    return aliases, ids, groups, explicit, online, per_channel_hosts, primary


def now_bj():
    return datetime.now(BJ)


def atomic_json(path, value):
    write_atomic(path, json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def write_atomic(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=path.name+".", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(value)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def load_pool(path):
    if not path.exists():
        return {"version":2, "channels":{}, "cooldown":{}}
    data = json.loads(path.read_text(encoding="utf-8"))
    if (data.get("version") not in (1,2) or not isinstance(data.get("channels"),dict)
            or not isinstance(data.get("cooldown",{}), dict)):
        raise ValueError("pool_schema_invalid")
    data.setdefault("cooldown", {})
    return data


def parse_time(value):
    try:
        parsed = datetime.fromisoformat(value)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=BJ)
    except (ValueError, TypeError):
        return datetime.fromtimestamp(0, BJ)


def stale(row, now):
    return (row.get("proof_version") != 2 or
            now - parse_time(row.get("verified_at", "")) > timedelta(hours=36))


def source_report(source, url, deadline):
    try:
        if source in LOCAL_BACKUPS:
            with open(url, "rb") as handle:
                raw = handle.read(5*1024*1024+1)
            if len(raw) > 5*1024*1024:
                return source, None, "body_limit"
            rows = list(entries(raw.decode("utf-8", "replace")))
            return (source, rows, None) if rows else (source, None, "empty_backup")
        final, raw = get(url, 5*1024*1024, min(deadline, time.monotonic()+10))
        del final
        if not raw.removeprefix(b"\xef\xbb\xbf").lstrip().startswith(b"#EXTM3U"):
            return source, None, "not_m3u"
        return source, list(entries(raw.decode("utf-8","replace"))), None
    except ProbeError as exc:
        return source, None, exc.code
    except OSError:
        return source, None, "backup_unavailable"


def catalog(targets, pool, now, deadline, providers):
    aliases, ids, groups, explicit, online, current_hosts, _ = targets
    stats = {}
    candidates = collections.defaultdict(dict)
    candidate_ids = set()
    seen_pool = {row["key"] for ch in pool["channels"].values() for row in ch["spares"]}
    volatile = {key:{**value,"status":"needs_fresh_url"}
                for key,value in pool.get("volatile_candidates",{}).items()}
    accounts = {}
    xc_links = {}
    xc_env = os.environ
    credential_file = DATA / "iptv_xc_credentials.json"
    if providers and credential_file.exists():
        credentials = json.loads(private_text(credential_file))
        if not isinstance(credentials, dict) or any(
            not isinstance(value, str) for value in credentials.values()
        ):
            raise ValueError("xc_credential_schema")
        xc_env = {**os.environ, **credentials}
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        futures = [(None, executor.submit(source_report, src, url, deadline))
                   for src, url in SOURCES.items() if src in LOCAL_BACKUPS]
        futures.extend((provider, executor.submit(read_xc_catalog, provider, xc_env, now, deadline))
                       for provider in providers)
        futures.extend((None, executor.submit(source_report, src, url, deadline))
                       for src, url in SOURCES.items() if src not in LOCAL_BACKUPS)
        for provider, f in futures:
            if provider is None:
                src, plain_rows, error = f.result()
                rows = [(name, tvgid, href, None) for name, tvgid, href in plain_rows or ()]
            else:
                src, account, rows = f.result()
                accounts[provider["id"]] = account
                error = None if account["status"] == "loaded" else account["status"]
            counts = collections.Counter()
            stats[src] = counts
            if error:
                counts[error] += 1
                continue
            counts["loaded"] = 1
            counts["entries"] = len(rows)
            for name, tvgid, href, xc in rows:
                id_base = tvgid.split("@",1)[0]
                by_id = ids.get(normalize(id_base), set()) if id_base else set()
                by_name = aliases.get(normalize(name), set())
                identities = by_id & by_name if provider and by_id and by_name else by_id or by_name
                eligible = {ch for ch in identities
                            if source_allows(src, groups[ch])
                            and (not provider or groups[ch].intersection(provider["groups"]))}
                # Domestic TBS Japan and the US cable network share the display name.
                if ("TBS" in eligible and src not in ("iptv-org-jp","free-tv-jp","github-japan-backup")
                        and "TBS" not in by_id):
                    eligible.remove("TBS")
                if len(eligible) != 1:
                    if eligible:
                        counts["ambiguous"] += 1
                    continue
                channel = next(iter(eligible))
                counts["matched"] += 1
                try:
                    cand = make_candidate(channel, href, src)
                    if xc:
                        key = hashlib.sha256(f"xc:{xc['provider_id']}:{xc['stream_id']}:{channel}".encode()).hexdigest()[:32]
                        cand = Candidate(channel, href, src, key, cand.host, False, None, xc)
                        if cand.host not in current_hosts[channel]:
                            xc_links[cand.key] = cand
                except (ValueError, ProbeError):
                    counts["invalid_url"] += 1
                    continue
                if cand.ephemeral:
                    # Keep expiry and provenance without retaining signed or account URLs.
                    counts["signed"] += 1
                    if cand.host == "cdnlivetv.tv":
                        expires = declared_expiry(cand.href)
                        status = ("fresh_in_catalog" if expires is not None and expires > now.timestamp()
                                  else "needs_fresh_url" if expires is not None else "expiry_unknown")
                        previous = volatile.get(cand.key, {})
                        if not previous.get("source") or previous["status"] == "needs_fresh_url" or status == "fresh_in_catalog":
                            volatile[cand.key] = {"channel":channel, "source":src, "status":status,
                                                  "signed_at":cand.signed_age, "link_expires_at":expires}
                    continue
                if cand.key in seen_pool or cand.key in online or cand.host in current_hosts[channel]:
                    counts["existing"] += 1
                    continue
                if cand.key in candidate_ids:
                    counts["duplicate"] += 1
                    continue
                candidate_ids.add(cand.key)
                candidates[channel][cand.key] = cand
                counts["distinct"] += 1
    return candidates, stats, volatile, accounts, xc_links


def migrate_ledger(pool, now):
    if pool.get("legacy_ledger_migration") or not LEGACY_LEDGER.is_file():
        return 0
    volatile = pool.setdefault("volatile_candidates", {})
    moved = 0
    for line in LEGACY_LEDGER.read_text().splitlines():
        fields = line.split("\t",2)
        if len(fields)!=3:
            continue
        date,name,url = fields
        try:
            key,host,signed,_ = identifier(url)
        except (ProbeError,ValueError):
            continue
        if host=="cdnlivetv.tv" and signed:
            volatile.setdefault(key,{"channel":name,"status":"needs_fresh_url","legacy_date":date})
            moved += 1
    pool["legacy_ledger_migration"] = {"at":now.isoformat(timespec="seconds"),"signed_rows":moved}
    return moved


def results_for(pool, now):
    recheck = []
    for channel, body in pool["channels"].items():
        for row in body["spares"]:
            if row.get("not_before", 0) > now.timestamp():
                continue
            # Start the next daily check before the proof can become stale.
            if (row["status"] == "active" and row.get("proof_version") == 2 and
                    now - parse_time(row.get("checked_at", "")) < timedelta(hours=20)):
                continue
            recheck.append((channel,row))
    recheck.sort(key=lambda pair: (
        pair[1].get("proof_version") == 2, pair[1].get("checked_at",""), pair[0],
    ))
    return recheck


def wait_seconds(error, failures):
    if error.code in ("http_429","http_503"):
        return min(43200, max(error.retry_after or 0, 900*failures))
    if error.code in ("http_404","http_410","http_403","encrypted_manifest","dash_unsupported"):
        return min(3*86400, 21600*failures)
    return min(43200, 1200*(2**min(failures,5)))


def test_candidate(cand, budget_end, groups):
    min_height = 2160 if "欧美4K" in groups else 720 if groups & (SPORTS_GROUPS | {"欧洲体育"}) else 360
    try:
        return probe(cand.href, min_height, min(budget_end,time.monotonic()+14)), None
    except ProbeError as exc:
        return None, exc


def accepted(row, cand, result, now):
    previous = parse_time(row.get("verified_at", ""))
    eligible = row.get("proof_version") == 2 and not row.get("failure")
    prior = int(row.get("ok_days",0)) if eligible else 0
    hours = (now - previous).total_seconds()/3600
    sequence_unchanged = result.sequence and result.sequence == row.get("sequence")
    if not prior:
        count = 1
    elif hours > 48:
        count = 1
    elif hours >= 6 and not sequence_unchanged:
        count = min(2,prior+1)
    else:
        count = prior
    verified = now.isoformat(timespec="seconds") if not sequence_unchanged else row.get("verified_at")
    if prior and hours < 6 and count < 2:
        verified = row.get("verified_at")
    row.update(url=cand.href, src=SOURCES.get(cand.source,row.get("src","")), source=cand.source,
               key=cand.key, host=cand.host, proof_version=2, status="active" if count>=2 else "pending",
               first_ok=row.get("first_ok") or now.date().isoformat(), last_ok=now.date().isoformat(),
               verified_at=verified, checked_at=now.isoformat(timespec="seconds"), res=result.res,
               codec=result.codec, audio=result.audio, ok_days=count, sequence=result.sequence,
               failure=None, not_before=0, failures=0, proof_route="oracle")
    if cand.xc:
        row["xc"] = cand.xc
        row.pop("url", None)
        row["src"] = cand.source
    if sequence_unchanged and hours > 36:
        row["status"] = "degraded"


def failed(pool, row, cand, exc, now):
    old = row or pool["cooldown"].get(cand.key,{})
    failures = int(old.get("failures",0))+1
    expires = int(now.timestamp()) + wait_seconds(exc,failures)
    if row:
        row.update(status="degraded", checked_at=now.isoformat(timespec="seconds"),
                   failure=exc.code, failures=failures, not_before=expires, ok_days=0)
    pool["cooldown"][cand.key] = {"until":expires, "failures":failures,
                                  "reason":exc.code, "source":cand.source, "channel":cand.channel}


def convert(pool, online, groups):
    removed = 0
    source_by_url = {url: name for name,url in SOURCES.items()}
    for channel, ch in pool["channels"].items():
        current = {}
        for row in ch["spares"]:
            if row.get("xc"):
                current[row["key"]] = row
                continue
            try:
                cand = make_candidate(channel,row["url"],source_by_url.get(row.get("src"),"legacy"))
            except (KeyError, TypeError, ValueError, ProbeError):
                removed += 1
                continue
            wrong_tbs = (channel=="TBS" and
                         (cand.host=="warnermediacdn.com" or cand.host.endswith(".warnermediacdn.com")))
            if wrong_tbs or cand.ephemeral or cand.key in online or cand.key in current:
                removed += 1
                continue
            row.update(key=cand.key,host=cand.host,source=row.get("source") or cand.source)
            if row.get("proof_version") != 2:
                row.update(status="pending", ok_days=0)
            if not groups.get(channel) and cand.source == "legacy":
                row["status"] = "degraded"
            current[cand.key] = row
        ch["spares"] = list(current.values())
    return removed


def queue_channels(candidates, pool, explicit, seed):
    channels = pool["channels"]
    def ready(ch):
        return sum(row.get("status") in ("active","pending") for row in channels.get(ch,{}).get("spares",[]))
    ordered = sorted(candidates, key=lambda ch:(
        ch not in explicit, ready(ch), ch not in PRIORITY,
        hashlib.sha256(f"{seed}:{ch}".encode()).digest(),
    ))
    rows = [iter(candidates[ch].values()) for ch in ordered]
    return (c for cycle in itertools.zip_longest(*rows) for c in cycle if c is not None)


def review_candidates(pool, primary, now):
    output = []
    for name, bucket in sorted(pool["channels"].items()):
        targets = primary.get(name, [])
        if len(targets) != 1:
            continue
        target = targets[0]
        for standby in bucket["spares"]:
            if standby.get("status") != "active" or stale(standby, now):
                continue
            output.append({"channel":name,"formal_file":target["github_file"],
                           "published_file":Path(target["path"]).name,
                           "formal_name":target["name"],"tvg_id":target["tvg_id"],
                           "formal_source_key":target["key"],"reserve_key":standby["key"],
                           "source":standby["source"],"verified_at":standby["verified_at"],
                           "proof_route":"oracle",
                           "status":"needs_formal_failure_and_player_check",
                           "needs_protected_source":bool(standby.get("xc"))})
    return output


def main(args):
    now = now_bj()
    start = time.monotonic()
    if args.events_only:
        event_pool = collect_events(LIVE_EVENTS, entries, now, start+min(args.max_seconds, 25))
        if not args.dry_run:
            atomic_json(EVENTS_FILE, event_pool)
        print(json.dumps({k:v for k,v in event_pool.items() if k!="events"},ensure_ascii=False),flush=True)
        return 0
    pool = load_pool(POOL_FILE)
    cfg = json.loads(KEY_FILE.read_text())
    targets = read_targets(cfg)
    _, _, groups, explicit, online, _, primary = targets
    dropped_redundant = convert(pool, online, groups)
    migrated = migrate_ledger(pool, now)
    providers = read_xc_providers(XC_PROVIDERS_FILE, XC_GROUPS)
    candidates, sources, volatile, accounts, xc_links = catalog(
        targets, pool, now, start+min(args.max_seconds/3,45), providers,
    )
    if not any(v["loaded"] for v in sources.values()):
        raise ProbeError("all_catalogs_unavailable")
    pool["volatile_candidates"] = volatile
    pool["xc_accounts"] = accounts
    for channel in pool["channels"].values():
        for row in channel["spares"]:
            if row.get("xc"):
                cand = xc_links.get(row["key"])
                if cand is None:
                    account = accounts.get(row["xc"]["provider_id"], {})
                    reason = account.get("status") or "provider_not_configured"
                    row.update(status="degraded", failure=reason if reason != "loaded" else "stream_unavailable")
                else:
                    row["xc"] = cand.xc
            if row.get("status")=="active" and stale(row,now):
                row["status"]="stale"
    stats = collections.Counter()
    forstat = collections.defaultdict(collections.Counter)
    if not args.catalog_only:
        discovery_deadline = start + args.max_seconds
        for channel,row in results_for(pool,now):
            if stats["rechecked"]>=args.recheck_limit or time.monotonic()>=start+args.max_seconds*.45:
                break
            if row.get("xc"):
                cand = xc_links.get(row["key"])
                if not cand:
                    continue
            else:
                cand = make_candidate(channel,row["url"],row["source"])
            stats["rechecked"] += 1
            result,error = test_candidate(cand,start+args.max_seconds*.45,groups[channel])
            if error:
                failed(pool,row,cand,error,now)
                stats["failed_rechecks"] += 1
                forstat["recheck"][error.code] += 1
            else:
                before=row["status"]
                accepted(row,cand,result,now)
                stats["promoted"] += int(before!="active" and row["status"]=="active")
                pool["cooldown"].pop(cand.key,None)
        attempted = collections.Counter()
        for cand in queue_channels(candidates,pool,explicit,now.date()):
            if stats["discovery_tested"]>=args.new_limit or time.monotonic()>=discovery_deadline:
                break
            state=pool["cooldown"].get(cand.key,{})
            if state.get("until",0)>now.timestamp() or attempted[cand.host]>=3:
                continue
            entry=pool["channels"].get(cand.channel,{}).get("spares",[])
            if any(row["host"]==cand.host for row in entry if row["status"]!="degraded"):
                continue
            if sum(r["status"]!="degraded" for r in entry)>=MAX_PER_CHANNEL:
                continue
            stats["discovery_tested"]+=1
            attempted[cand.host]+=1
            result,error=test_candidate(cand,discovery_deadline,groups[cand.channel])
            if error:
                failed(pool,None,cand,error,now)
                forstat[cand.source][error.code]+=1
            else:
                entry=pool["channels"].setdefault(cand.channel,{"spares":[],"status":"collecting"})["spares"]
                if len(entry)>=MAX_PER_CHANNEL:
                    removed=next(r for r in entry if r["status"]=="degraded")
                    entry.remove(removed)
                row={}
                accepted(row,cand,result,now)
                entry.append(row)
                pool["cooldown"].pop(cand.key,None)
                stats["accepted"]+=1
                forstat[cand.source]["accepted"]+=1
    nowstr = now.isoformat(timespec="seconds")
    cooldown=sorted(pool["cooldown"].items(),key=lambda kv:kv[1]["until"],reverse=True)
    pool.update(version=2, updated=nowstr, cooldown=dict(cooldown[:COOLDOWN_LIMIT]))
    states=collections.Counter()
    covered=[]
    for name,entry in pool["channels"].items():
        statuses={row["status"] for row in entry["spares"]}
        states.update(row["status"] for row in entry["spares"])
        entry["status"] = next((s for s in ("active","pending","degraded","stale") if s in statuses), "empty")
        if entry["status"]=="active":
            covered.append(name)
    review = review_candidates(pool, primary, now)
    event_summary = None
    if EVENTS_FILE.is_file():
        try:
            saved = json.loads(EVENTS_FILE.read_text(encoding="utf-8"))
            event_summary = {k:v for k,v in saved.items() if k != "events"}
            event_summary["currently_valid"] = sum(
                parse_time(e.get("valid_until")) > now_bj() for e in saved.get("events", ())
            )
        except (OSError, ValueError, TypeError, AttributeError):
            event_summary = {"status":"invalid_event_report"}
    report={"started":nowstr,"elapsed":round(time.monotonic()-start,1),
            "explicit_channels":len(explicit), "channels":len(groups),
            "routed_candidates":len(candidates),"states":dict(states),"active_channels":len(covered),
            "active_explicit":len(set(covered)&explicit),"removed_redundant":dropped_redundant,
            "counts":dict(stats),"sources":sources,"checks":forstat,
            "candidate_groups":dict(collections.Counter(
                group for name in candidates for group in groups[name])),
            "signature_candidates":len(volatile),
            "signature_fresh_in_catalog":sum(v["status"]=="fresh_in_catalog" for v in volatile.values()),
            "legacy_signed_rows_migrated":migrated,
            "xc_accounts":accounts, "review_candidates":len(review), "event_reserve":event_summary,
            "mode":"catalog" if args.catalog_only else "dry-run" if args.dry_run else "write"}
    print(json.dumps(report,ensure_ascii=False),flush=True)
    if not (args.dry_run or args.catalog_only):
        atomic_json(POOL_FILE,pool)
        atomic_json(REVIEW_FILE, {"updated": nowstr, "candidates": review})
        write_atomic(REPORTS/f"{now.date()}.md","# IPTV 备用池\n\n```json\n"+json.dumps(report,ensure_ascii=False,indent=2)+"\n```\n")
    return 0


def cli():
    parser=argparse.ArgumentParser()
    parser.add_argument("--dry-run",action="store_true")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--catalog-only",action="store_true")
    mode.add_argument("--events-only",action="store_true")
    parser.add_argument("--recheck-limit",type=int,default=16)
    parser.add_argument("--new-limit",type=int,default=24)
    parser.add_argument("--limit",type=int)
    parser.add_argument("--max-seconds",type=int,default=155)
    args=parser.parse_args()
    if args.limit is not None:
        args.recheck_limit,args.new_limit=args.limit*2//5,args.limit-args.limit*2//5
    if min(args.recheck_limit,args.new_limit)<0 or args.max_seconds<10:
        parser.error("invalid limit")
    if args.dry_run or args.catalog_only:
        return main(args)
    lock_name = "iptv_event_spares.lock" if args.events_only else "iptv_spares.lock"
    with (DATA/lock_name).open("a") as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            print("iptv_spares already running",flush=True)
            return 75
        return main(args)


if __name__=="__main__":
    try:
        raise SystemExit(cli())
    except (ValueError, OSError, KeyError, TypeError, ProbeError) as error:
        print("IPTV spare pool aborted:", error.code if isinstance(error,ProbeError) else type(error).__name__,flush=True)
        raise SystemExit(2)

