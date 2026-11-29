"""Switch a confirmed outage in the formal M3U to a verified XC reference."""

import base64
import collections
import fcntl
import hashlib
import json
import os
import re
import subprocess
import time
from datetime import timedelta
from urllib.parse import urlsplit

from iptv_spares_build import DATA, POOL_FILE, REVIEW_FILE, atomic_json, entries, identifier
from iptv_spares_build import load_pool, now_bj, parse_time, stale
from iptv_spares_media import ProbeError, get, probe
from iptv_xc_refs import PUBLISH_FILES, proof_ticket, read_key, read_reference, reference_format, reference_url, url_hash


REPO = "Shincyann128/iptv"
STATE = DATA / "iptv_xc_switch_state.json"
ROUTE = "https://livem3u-dmit.shincyann.com"
SHA = re.compile(r"[0-9a-f]{40}")
FAILURE_GAP = 5 * 60
POST_VERIFY_SECONDS = 4 * 3600 + 30 * 60
MAX_CHECKS = 5


class SwitchError(Exception):
    pass


def github(method, endpoint, payload=None):
    cmd = ["gh", "api", "--method", method, f"repos/{REPO}/{endpoint}"]
    if payload is not None:
        cmd.extend(("--input", "-"))
    try:
        result = subprocess.run(
            cmd, input=json.dumps(payload) if payload is not None else "", text=True,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=20,
        )
        if result.returncode or len(result.stdout) > 2_000_000:
            raise SwitchError("github_api_failed")
        return json.loads(result.stdout)
    except (ValueError, OSError, subprocess.TimeoutExpired):
        raise SwitchError("github_api_failed") from None


def document(filename, blob=None):
    if filename not in PUBLISH_FILES or blob is not None and not SHA.fullmatch(blob):
        raise SwitchError("unexpected_formal_file")
    path = f"git/blobs/{blob}" if blob else f"contents/{filename}?ref=main"
    reply = github("GET", path)
    sha = reply["sha"]
    if not SHA.fullmatch(sha) or reply["encoding"] != "base64":
        raise SwitchError("bad_github_blob")
    content = base64.b64decode(reply["content"])
    digest = hashlib.sha1(f"blob {len(content)}\0".encode("ascii") + content).hexdigest()
    if digest != sha or blob and sha != blob:
        raise SwitchError("bad_github_blob")
    data = content.decode("utf-8")
    if not data.lstrip("\ufeff").startswith("#EXTM3U"):
        raise SwitchError("bad_formal_playlist")
    return data.splitlines(keepends=True), sha


def locate(lines, name, tvg_id):
    extinf = ""
    matches = []
    for index, line in enumerate(lines):
        if line.lstrip("\ufeff").startswith("#EXTINF:"):
            extinf = line
        elif line.strip() and not line.lstrip().startswith("#"):
            for label, epg, url in entries(extinf.rstrip("\r\n") + "\n" + line):
                if label == name and epg == tvg_id:
                    matches.append((index, url))
            extinf = ""
    return matches[0] if len(matches) == 1 else None


def replace_line(lines, index, url):
    old = lines[index]
    ending = old[len(old.rstrip("\r\n")):]
    updated = list(lines)
    updated[index] = url + ending
    return updated


def publish(filename, lines, sha, message):
    packet = {
        "branch": "main", "sha": sha, "message": message,
        "content": base64.b64encode("".join(lines).encode("utf-8")).decode("ascii"),
    }
    response = github("PUT", f"contents/{filename}", packet)
    return response["commit"]["sha"]


def sync_published():
    try:
        result = subprocess.run(
            ["bash", str(DATA.parents[1] / "iptv-epg/scripts/sync_tvlive.sh")],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180,
        )
        return result.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def proof(key, kind, target, *, min_height=1):
    """Verify the CCS route through DMIT, with the proof header scoped to it."""
    ticket = proof_ticket(key, kind, target)
    edge = urlsplit(ROUTE)

    def fetch(uri, limit, deadline, **options):
        pos = urlsplit(uri)
        if (pos.scheme, pos.netloc) != (edge.scheme, edge.netloc) or not pos.path.startswith("/xc-check/"):
            raise ProbeError("xc_unexpected_proof_route")
        return get(uri, limit, deadline, same_origin=True, proof_header=ticket, **options)

    try:
        probe(ROUTE + "/xc-check/index", min_height, time.monotonic() + 20, fetch=fetch)
    except ProbeError as exc:
        return exc.code
    return "playable"


def locator(record, url):
    return [record["formal_file"], record["formal_name"], record["tvg_id"], url_hash(url)]


def pending_step(state, key, now, save):
    record = state["pending"]
    filename, name, tvg_id = (record[field] for field in ("formal_file", "formal_name", "tvg_id"))
    lines, sha = document(filename)
    row = locate(lines, name, tvg_id)
    if not row or row[1] != record["reference"]:
        state["pending"] = None
        save(state)
        return {"status": "no_pending_reference", "file": filename, "channel": name}
    result = proof(key, "published", locator(record, row[1]),
                   min_height=2160 if filename == "International4K.m3u" else 1)
    if result == "playable":
        state["pending"] = None
        save(state)
        return {"status": "switch_verified", "file": filename, "channel": name}
    if now < record["verify_by"]:
        return {"status": "awaiting_post_switch_proof", "file": filename, "channel": name, "proof": result}
    old_lines, _ = document(filename, record["before"])
    old = locate(old_lines, name, tvg_id)
    if not old or url_hash(old[1]) != record["old_digest"]:
        raise SwitchError("rollback_original_line_not_unique")
    commit = publish(filename, replace_line(lines, row[0], old[1]), sha, "Restore previous IPTV source after route check")
    state["pending"] = None
    state["cooldown"][record["slot"]] = now + 24 * 3600
    save(state)
    return {"status": "switch_rolled_back", "file": filename, "channel": name,
            "proof": result, "commit": commit, "publisher_ok": sync_published()}


def eligible(data, review, now):
    for item in review.get("candidates", ()):
        if item.get("formal_file") not in PUBLISH_FILES or not item.get("needs_protected_source"):
            continue
        rows = data["channels"].get(item["channel"], {}).get("spares", ())
        for row in rows:
            if row.get("key") != item["reserve_key"] or row.get("status") != "active" or stale(row, now):
                continue
            xc = row.get("xc")
            account = data.get("xc_accounts", {}).get(xc["provider_id"], {}) if xc else {}
            if account.get("status") != "loaded":
                continue
            expiry = xc.get("account_expires_at")
            if expiry and parse_time(expiry) <= now + timedelta(minutes=90):
                continue
            yield item, xc


def run(pool, review, key, state, when, save):
    now = when.timestamp()
    if state.get("pending"):
        return pending_step(state, key, now, save)
    stats = collections.Counter()
    checks = list(eligible(pool, review, when))
    state["failures"] = {
        k: v for k, v in state["failures"].items() if now - v["last"] < 24 * 3600
    }
    state["cooldown"] = {k: v for k, v in state["cooldown"].items() if v > now}
    if not checks:
        save(state)
        return {"status": "no_verified_xc_candidates"}
    checks.sort(key=lambda pair: state["cursor"].get(pair[0]["reserve_key"], 0))
    state["cursor"] = {k: v for k, v in state["cursor"].items() if now - v < 2 * 86400}
    for record, xc in checks[:MAX_CHECKS]:
        state["cursor"][record["reserve_key"]] = now
        filename, name, tvg_id = (record[field] for field in ("formal_file", "formal_name", "tvg_id"))
        lines, sha = document(filename)
        row = locate(lines, name, tvg_id)
        if not row or identifier(row[1])[0] != record["formal_source_key"]:
            stats["formal_changed_or_ambiguous"] += 1
            continue
        identity = locator(record, row[1])
        slot = url_hash(json.dumps(identity, ensure_ascii=True, separators=(",", ":")))
        ref = reference_url(key, xc["provider_id"], xc["stream_id"], xc["format"])
        if ref == row[1] or slot in state["cooldown"]:
            continue
        if reference_format(row[1]) and read_reference(key, row[1])[0] == xc["provider_id"]:
            continue
        result = proof(key, "published", identity)
        stats[result] += 1
        if result == "playable":
            state["failures"].pop(slot, None)
            continue
        if result in {"http_409", "http_401", "xc_unexpected_proof_route", "below_resolution"}:
            continue
        prior = state["failures"].get(slot)
        if prior is None:
            state["failures"][slot] = {"last": now}
            continue
        if now - prior["last"] < FAILURE_GAP:
            continue
        ready = proof(key, "source", [identity, ref],
                      min_height=2160 if filename == "International4K.m3u" else 1)
        if ready != "playable":
            stats["candidate_" + ready] += 1
            continue
        state["pending"] = {
            **{k: record[k] for k in ("formal_file", "formal_name", "tvg_id")},
            "slot": slot, "before": sha, "old_digest": identity[-1],
            "reference": ref, "verify_by": now + POST_VERIFY_SECONDS,
        }
        save(state)
        commit = publish(filename, replace_line(lines, row[0], ref), sha, "Switch failed IPTV channel to verified XC source")
        return {"status": "switch_published", "file": filename, "channel": name, "commit": commit,
                "publisher_ok": sync_published()}
    save(state)
    return {"status": "checked", "candidates": len(checks), "checks": dict(stats)}


def cli():
    # The timer always uses the owner's Oracle profile and its existing gh authentication.
    with (DATA / "iptv_xc_switch.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = json.loads(STATE.read_text()) if STATE.exists() else {
            "pending": None, "failures": {}, "cooldown": {}, "cursor": {},
        }
        pool = load_pool(POOL_FILE)
        review = json.loads(REVIEW_FILE.read_text()) if REVIEW_FILE.exists() else {}
        if not state["pending"] and not any(pool.get("xc_accounts", {}).values()):
            print(json.dumps({"status": "no_xc_accounts"}))
            return 0
        key = read_key(DATA / "iptv_xc_reference.key")
        outcome = run(pool, review, key, state, now_bj(), lambda data: atomic_json(STATE, data))
        print(json.dumps(outcome, ensure_ascii=False), flush=True)
        return 0


if __name__ == "__main__":
    try:
        raise SystemExit(cli())
    except (OSError, ValueError, TypeError, KeyError, SwitchError, ProbeError) as exc:
        print(json.dumps({"status": "switch_error", "error": type(exc).__name__}), flush=True)
        raise SystemExit(1) from None
