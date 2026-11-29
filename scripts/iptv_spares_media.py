"""Bounded public HTTP(S) reads with offline IPTV media decoding."""
from __future__ import annotations

import http.client
import ipaddress
import json
import re
import socket
import subprocess
import time
from dataclasses import dataclass
from urllib.parse import urljoin, urlsplit

UA = "Mozilla/5.0 IPTV-Spare-Check/2.0"
MANIFEST_LIMIT = 512_000
MEDIA_LIMIT = 1_048_576


class ProbeError(Exception):
    def __init__(self, code, retry_after=None):
        super().__init__(code)
        self.code = code
        self.retry_after = retry_after


@dataclass(frozen=True)
class Result:
    res: str
    codec: str
    audio: int
    sequence: str


def public_addresses(host, port):
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    ips = list(dict.fromkeys(i[4][0] for i in infos))
    for ip in ips:
        addr = ipaddress.ip_address(ip)
        addr = getattr(addr, "ipv4_mapped", None) or addr
        if (not addr.is_global or addr.is_multicast or addr.is_unspecified
                or addr.is_reserved or addr.is_loopback or addr.is_link_local
                or getattr(addr, "is_site_local", False) or "%" in ip or getattr(addr, "teredo", None)
                or getattr(addr, "sixtofour", None)):
            raise ProbeError("blocked_address")
        if addr.version == 6 and any(addr in network for network in NOT_DIRECT_V6):
            raise ProbeError("blocked_address")
    return sorted(ips, key=lambda ip: ":" in ip)


NOT_DIRECT_V6 = tuple(map(ipaddress.ip_network, ("64:ff9b::/96", "64:ff9b:1::/48")))


def url_parts(url):
    try:
        p = urlsplit(url)
        if (p.scheme not in ("http", "https") or not p.hostname or p.username is not None
                or p.password is not None or not p.hostname.isascii() or "%" in p.hostname
                or any(ord(c) <= 32 or ord(c) == 127 for c in url)):
            raise ProbeError("unsupported_url")
        port = p.port or (443 if p.scheme == "https" else 80)
        return p, port
    except ValueError as exc:
        raise ProbeError("unsupported_url") from exc


def get(url, limit, deadline, *, sample=False, use_range=True, same_origin=False, proof_header=None):
    if proof_header is not None and not same_origin:
        raise ValueError("xc_proof_requires_same_origin")
    origin = None
    for _ in range(4):
        p, port = url_parts(url)
        if same_origin:
            current = (p.scheme, p.hostname.lower().rstrip("."), port)
            if origin is not None and origin != current:
                raise ProbeError("cross_origin_redirect")
            origin = current
        try:
            addresses = public_addresses(p.hostname, port)
        except OSError as exc:
            raise ProbeError("dns") from exc
        if not addresses:
            raise ProbeError("dns")
        scheme = http.client.HTTPSConnection if p.scheme == "https" else http.client.HTTPConnection
        target = p.path or "/"
        if p.query:
            target += "?" + p.query
        headers = {"User-Agent": UA, "Accept-Encoding": "identity"}
        if proof_header is not None:
            headers["X-XC-Proof"] = proof_header
        if sample and use_range:
            headers["Range"] = f"bytes=0-{limit-1}"
        for ip in addresses[:4]:
            window = deadline - time.monotonic()
            if window <= 0:
                raise ProbeError("timeout")
            conn = scheme(p.hostname, port=port, timeout=min(4, window))
            # Keep original Host and TLS SNI, connect only to the validated address.
            conn._create_connection = lambda address, timeout, source_address: socket.create_connection(
                (ip, address[1]), timeout, source_address)
            try:
                conn.connect()
            except (OSError, http.client.HTTPException):
                conn.close()
                continue
            break
        else:
            raise ProbeError("connect_failed")
        try:
            sock = conn.sock
            conn.request("GET", target, headers=headers)
            response = conn.getresponse()
            if response.status in (301, 302, 303, 307, 308):
                location = response.getheader("Location")
                if not location:
                    raise ProbeError("redirect_missing_location")
                url = urljoin(url, location)
                continue
            if response.status not in (200, 206):
                retry = response.getheader("Retry-After")
                raise ProbeError(f"http_{response.status}", int(retry) if retry and retry.isdecimal() and len(retry)<8 else None)
            if not sample and response.status == 206:
                raise ProbeError("partial_manifest")
            body = bytearray()
            cap = limit if sample else limit+1
            while len(body) < cap:
                window = deadline - time.monotonic()
                if window <= 0:
                    raise ProbeError("timeout")
                sock.settimeout(min(4, window))
                chunk = response.read1(min(65536, cap - len(body)))
                if not chunk:
                    break
                body.extend(chunk)
            if len(body) > limit:
                raise ProbeError("body_limit")
            return url, bytes(body)
        except TimeoutError as exc:
            raise ProbeError("timeout") from exc
        except (OSError, http.client.HTTPException, UnicodeError) as exc:
            raise ProbeError("transport") from exc
        finally:
            conn.close()
    raise ProbeError("too_many_redirects")


def manifest(lines):
    out = []
    variant = None
    for line in lines:
        if line.startswith("#EXT-X-STREAM-INF:"):
            match = re.search(r"RESOLUTION=\d+x(\d+)", line)
            variant = int(match[1]) if match else 0
        elif line and not line.startswith("#"):
            out.append((variant, line))
            variant = None
    return out


def media_samples(url, deadline, *, fetch=None, min_height=0):
    fetch = fetch or get
    for _ in range(4):
        # The first request can also be a continuous, extensionless TS.
        final, body = fetch(url, MANIFEST_LIMIT, deadline, sample=True, use_range=False)
        body = body.removeprefix(b"\xef\xbb\xbf")
        if not body.startswith(b"#EXTM3U"):
            if b"<MPD" in body[:32768] or b"ContentProtection" in body[:32768]:
                raise ProbeError("dash_unsupported")
            ts = any(body[i:i+1] == body[i+188:i+189] == body[i+376:i+377] == b"\x47"
                     for i in range(min(188,max(0,len(body)-376))))
            if not ts:
                raise ProbeError("invalid_media")
            yield body, ""
            return
        if len(body) >= MANIFEST_LIMIT:
            raise ProbeError("body_limit")
        lines = [line.strip() for line in body.decode("utf-8", "replace").splitlines()]
        if any(l.startswith(("#EXT-X-KEY:", "#EXT-X-SESSION-KEY:")) and "METHOD=NONE" not in l for l in lines):
            raise ProbeError("encrypted_manifest")
        if any(l.startswith("#EXT-X-BYTERANGE:") for l in lines):
            raise ProbeError("byterange_unsupported")
        pairs = manifest(lines)
        variants = [(height, uri) for height, uri in pairs if height is not None]
        if variants:
            ceiling = max(1080, min_height)
            def preference(item):
                height = item[0]
                return (height <= ceiling, height if height <= ceiling else -height)
            url = urljoin(final, max(variants, key=preference)[1])
            continue
        segments = [uri for _, uri in pairs]
        if len(segments) < 2 or "#EXT-X-ENDLIST" in lines:
            raise ProbeError("no_live_segments")
        init = b""
        for line in lines:
            if line.startswith("#EXT-X-MAP:"):
                match = re.search(r'URI="([^"]+)"', line)
                if not match or "BYTERANGE" in line:
                    raise ProbeError("byterange_unsupported")
                init = fetch(urljoin(final, match[1]), 131072, deadline)[1]
        seq = next((l.split(":")[-1] for l in lines if l.startswith("#EXT-X-MEDIA-SEQUENCE:")), "")
        # Two recent complete segments, away from the live edge when possible.
        recent = segments[-3:-1] if len(segments) >= 3 else segments
        if len(set(recent)) != 2:
            raise ProbeError("no_live_segments")
        for segment in recent:
            payload = fetch(urljoin(final, segment), MEDIA_LIMIT, deadline, sample=True)[1]
            yield init + payload, seq if seq.isdecimal() else ""
        return
    raise ProbeError("manifest_depth")


def decode_sample(data, deadline):
    if data.startswith(b"ARCVIDEO"):
        raise ProbeError("unsupported_container")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ProbeError("timeout")
    # Media arrives via a pipe, with network and filesystem protocols disabled.
    cmd = ["ffprobe", "-v", "error", "-protocol_whitelist", "pipe", "-max_alloc", "67108864",
           "-threads", "1", "-probesize", "1048576", "-analyzeduration", "2000000",
           "-read_intervals", "%+#140", "-show_frames", "-show_streams",
           "-show_entries", "frame=media_type,width,height:stream=codec_type,codec_name",
           "-of", "json", "pipe:0"]
    try:
        proc = subprocess.run(cmd, input=data, capture_output=True, timeout=min(4, remaining))
    except subprocess.TimeoutExpired as exc:
        raise ProbeError("decode_timeout") from exc
    try:
        report = json.loads(proc.stdout)
    except ValueError as exc:
        raise ProbeError("no_decoded_video") from exc
    frames = report.get("frames", [])
    video = next((f for f in frames if f.get("media_type") == "video" and f.get("width") and f.get("height")), None)
    audio = sum(1 for s in report.get("streams", []) if s.get("codec_type") == "audio")
    if proc.returncode or not video:
        raise ProbeError("no_decoded_video")
    if not audio or not any(f.get("media_type") == "audio" for f in frames):
        raise ProbeError("no_decoded_audio")
    codec = next((s.get("codec_name","unknown") for s in report.get("streams", []) if s.get("codec_type") == "video"), "unknown")
    return video["width"], video["height"], codec, audio


def probe(url, min_height, deadline, *, fetch=None):
    result = None
    sequence = ""
    for data, sequence in media_samples(url, deadline, fetch=fetch, min_height=min_height):
        width, height, codec, audio = decode_sample(data, deadline)
        if height < min_height:
            raise ProbeError("below_resolution")
        result = Result(f"{width}x{height}", codec, audio, sequence)
    if result is None:
        raise ProbeError("no_media")
    return result

