"""Authenticated, credential-free references in the formal M3U."""

import base64
import hashlib
import hmac
import json
import os
import re
import stat
import time


REFERENCE_BASE = "https://xc-source.invalid/v1/"
PUBLISH_FILES = frozenset({"Sports.m3u", "International4K.m3u", "News.m3u"})
FORMATS = frozenset({"m3u8", "ts"})
PROVIDER_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,39}")
ENCODED = re.compile(r"[A-Za-z0-9_-]{1,1100}\.[0-9a-f]{48}")


def private_text(path):
    with path.open(encoding="utf-8") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_size > 262144:
            raise ValueError("xc_private_file_required")
        return handle.read()


def read_key(path):
    key = bytes.fromhex(private_text(path).strip())
    if len(key) != 32:
        raise ValueError("xc_key_length")
    return key


def _signature(key, scope, body):
    data = (scope + "\0" + body).encode("ascii")
    return hmac.new(key, data, hashlib.sha256).hexdigest()[:48]


def _seal(key, scope, payload):
    content = json.dumps(payload, ensure_ascii=True, separators=(",", ":")).encode("ascii")
    body = base64.urlsafe_b64encode(content).rstrip(b"=").decode("ascii")
    ticket = f"{body}.{_signature(key, scope, body)}"
    if not ENCODED.fullmatch(ticket):
        raise ValueError("xc_reference_size")
    return ticket


def _open(key, scope, ticket):
    if not ENCODED.fullmatch(ticket):
        raise ValueError("xc_reference_invalid")
    body, signature = ticket.split(".")
    if not hmac.compare_digest(signature, _signature(key, scope, body)):
        raise ValueError("xc_reference_signature")
    return json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))


def reference_url(key, provider, stream_id, fmt):
    if not PROVIDER_ID.fullmatch(provider) or type(stream_id) is not int or not 0 < stream_id < 10**14 or fmt not in FORMATS:
        raise ValueError("xc_locator_invalid")
    return f"{REFERENCE_BASE}{_seal(key, 'source', [provider, stream_id, fmt])}.{fmt}"


def reference_format(url):
    if not isinstance(url, str) or not url.startswith(REFERENCE_BASE):
        return None
    value, _, fmt = url[len(REFERENCE_BASE):].rpartition(".")
    return fmt if fmt in FORMATS and ENCODED.fullmatch(value) else None


def read_reference(key, url):
    fmt = reference_format(url)
    if fmt is None:
        raise ValueError("xc_reference_invalid")
    provider, stream_id, declared = _open(key, "source", url[len(REFERENCE_BASE):].rsplit(".", 1)[0])
    if fmt != declared or url != reference_url(key, provider, stream_id, fmt):
        raise ValueError("xc_reference_invalid")
    return provider, stream_id, fmt


def url_hash(url):
    return hashlib.sha256(url.encode("utf-8")).hexdigest()


def proof_ticket(key, kind, target, *, clock=time.time):
    return _seal(key, "route-check", [int(clock()), kind, target])


def read_ticket(key, ticket, *, clock=time.time):
    issued, kind, target = _open(key, "route-check", ticket)
    if type(issued) is not int or not -5 <= clock() - issued <= 150:
        raise ValueError("xc_proof_expired")
    if kind not in {"published", "source"}:
        raise ValueError("xc_proof_scope")
    row = target if kind == "published" else target[0]
    filename, name, tvg_id, digest = row
    if filename not in PUBLISH_FILES or not name or not re.fullmatch(r"[a-f0-9]{64}", digest):
        raise ValueError("xc_proof_locator")
    if kind == "source":
        read_reference(key, target[1])
    return kind, target
