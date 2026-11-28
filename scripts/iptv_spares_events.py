"""Validate short-lived match alternatives from the existing sports feed."""

import collections
import concurrent.futures
import hashlib
import os
import re
import time
from datetime import datetime, timedelta
from pathlib import Path

from iptv_spares_media import ProbeError, probe, url_parts

LIVE_EVENTS = Path("/srv/iptv/live_merged.m3u")
MAX_BYTES = 700_000
MATCH = re.compile(
    r"^(?P<source>\S+)\s+(?P<league>\S+)\s+(?P<home>[^·]+?)\s*vs\s*"
    r"(?P<away>[^·]+?)\s+(?P<hour>\d{2}):(?P<minute>\d{2})(?:\s*·.*)?$",
    re.I,
)


def event(label, now):
    match = MATCH.fullmatch(label)
    if not match:
        return None
    values = match.groupdict()
    try:
        today = now.replace(hour=int(values["hour"]), minute=int(values["minute"]),
                            second=0, microsecond=0)
    except ValueError:
        return None
    kickoff = next((start for start in (today - timedelta(days=1), today, today + timedelta(days=1))
                    if start - timedelta(minutes=30) <= now <= start + timedelta(hours=3)), None)
    if kickoff is None:
        return None
    names = [values[k].strip() for k in ("league", "home", "away")]
    if any(not name or len(name) > 80 for name in names):
        return None
    league, home, away = names
    key = "\x1f".join([kickoff.isoformat(timespec="minutes"), *(value.casefold() for value in names)])
    return {"id": hashlib.sha256(key.encode()).hexdigest()[:24], "league": league, "home": home,
            "away": away, "kickoff": kickoff.isoformat(timespec="minutes"), "source": values["source"]}


def collect_events(path, entries, now, deadline, limit=6):
    report = {"updated": now.isoformat(timespec="seconds"), "events": [],
              "attempted": 0, "proved": 0, "failures": {}}
    try:
        with path.open("rb") as handle:
            mtime = os.fstat(handle.fileno()).st_mtime
            raw = handle.read(MAX_BYTES + 1)
    except OSError:
        report["status"] = "missing_feed"
        return report
    if len(raw) > MAX_BYTES or not 0 <= now.timestamp() - mtime < 900:
        report["status"] = "feed_outside_window"
        return report
    report["feed_sha256"] = hashlib.sha256(raw).hexdigest()
    report["status"] = "checked"
    candidates, seen = collections.defaultdict(dict), set()
    for label, _, url in entries(raw.decode("utf-8-sig", "replace")):
        match = event(label, now)
        if not match or url in seen:
            continue
        try:
            host = url_parts(url)[0].hostname
        except ProbeError:
            continue
        seen.add(url)
        candidates[match["id"]].setdefault(host, (match, url))
    report["timed_matches"] = len(candidates)
    groups = sorted(candidates.values(), key=lambda group: next(iter(group.values()))[0]["kickoff"], reverse=True)
    slots = [list(group.values()) for group in groups]
    ordered = [slot[pos] for pos in range(2) for slot in slots if pos < len(slot)]

    def verify(item):
        if time.monotonic() >= deadline:
            return None
        match, url = item
        try:
            proof = probe(url, 360, min(deadline, time.monotonic() + 7))
        except ProbeError as error:
            return error.code
        expiry = min(datetime.fromisoformat(match["kickoff"]) + timedelta(hours=3),
                     now + timedelta(minutes=15))
        return {**match, "media_key": hashlib.sha256(url.encode()).hexdigest(),
                "verified_at": now.isoformat(timespec="seconds"), "valid_until": expiry.isoformat(timespec="seconds"),
                "res": proof.res, "codec": proof.codec, "audio": proof.audio, "proof_route": "oracle"}

    failures = collections.Counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as workers:
        for result in workers.map(verify, ordered[:limit]):
            if result is None:
                continue
            report["attempted"] += 1
            if isinstance(result, dict):
                report["events"].append(result)
            else:
                failures[result] += 1
    report["proved"] = len(report["events"])
    report["failures"] = dict(failures)
    return report
