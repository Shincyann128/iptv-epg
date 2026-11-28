"""Read explicitly configured Xtream live catalogs for the IPTV spare pool."""

import json
import re
import stat
import time
from datetime import datetime, timezone
from urllib.parse import quote, urlencode

from iptv_spares_media import ProbeError, get, url_parts

CATALOG_LIMIT = 5 * 1024 * 1024
ENV_NAME = re.compile(r"[A-Z_][A-Z0-9_]{0,63}")


def read_xc_providers(path, groups):
    if not path.exists():
        return []
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) & 0o077:
        raise ValueError("xc_config_must_be_private")
    config = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(config, dict):
        raise ValueError("xc_config_schema")
    providers = config.get("providers")
    if config.get("version") != 1 or not isinstance(providers, list):
        raise ValueError("xc_config_schema")
    seen = set()
    for item in providers:
        if not isinstance(item, dict):
            raise ValueError("xc_provider_schema")
        name = item.get("id")
        if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,39}", name) or name in seen:
            raise ValueError("xc_provider_id")
        seen.add(name)
        url = item.get("base_url")
        if not isinstance(url, str):
            raise ValueError("xc_provider_origin")
        parsed, _ = url_parts(url)
        if parsed.scheme != "https" or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
            raise ValueError("xc_provider_requires_https_origin")
        names = item.get("groups")
        if not isinstance(names, list) or not names or any(not isinstance(g, str) or g not in groups for g in names):
            raise ValueError("xc_provider_groups")
        for key in ("username_env", "password_env"):
            if not isinstance(item.get(key), str) or not ENV_NAME.fullmatch(item[key]):
                raise ValueError("xc_provider_credential_env")
    return providers


def integer(value):
    text = str(value)
    return int(text) if text.isascii() and text.isdecimal() and len(text) < 15 else None


def read_catalog(provider, env, now, deadline):
    source = "xc:" + provider["id"]
    account = {"provider_id": provider["id"], "checked_at": now.isoformat(timespec="seconds"),
               "account_expires_at": None, "status": "missing_credentials"}
    username, password = (env.get(provider[k]) for k in ("username_env", "password_env"))
    if not username or not password:
        return source, account, []
    base = provider["base_url"].rstrip("/")
    api = base + "/player_api.php"

    def api_get(action=None):
        params = {"username": username, "password": password}
        if action:
            params["action"] = action
        _, content = get(api + "?" + urlencode(params), CATALOG_LIMIT,
                         min(deadline, time.monotonic() + 10), same_origin=True)
        return json.loads(content)

    try:
        reply = api_get()
        info = reply.get("user_info") if isinstance(reply, dict) else None
        if not isinstance(info, dict):
            account["status"] = "invalid_account_response"
            return source, account, []
        if info.get("auth") not in (1, "1", True):
            account["status"] = "auth_declined"
            return source, account, []
        expiry = integer(info.get("exp_date"))
        if expiry and expiry < 4_102_444_800:
            account["account_expires_at"] = datetime.fromtimestamp(expiry, timezone.utc).isoformat()
            if expiry <= now.timestamp():
                account["status"] = "expired"
                return source, account, []
        if str(info.get("status", "Active")).casefold() != "active":
            account["status"] = "inactive"
            return source, account, []
        maximum = integer(info.get("max_connections"))
        active = integer(info.get("active_cons"))
        account.update(max_connections=maximum, active_connections=active)
        if maximum and active is not None and active >= maximum:
            account["status"] = "at_connection_limit"
            return source, account, []
        formats = info.get("allowed_output_formats")
        extension = "ts" if isinstance(formats, list) and "ts" in formats and "m3u8" not in formats else "m3u8"
        items = api_get("get_live_streams")
        if not isinstance(items, list):
            account["status"] = "invalid_live_catalog"
            return source, account, []
        prefix = "/".join((base, "live", quote(username, safe=""), quote(password, safe="")))
        rows = []
        for item in items:
            if not isinstance(item, dict) or item.get("stream_type", "live") != "live":
                continue
            stream_id = integer(item.get("stream_id"))
            name = item.get("name")
            if not stream_id or not isinstance(name, str) or not name.strip():
                continue
            tvgid = item.get("epg_channel_id")
            locator = {"provider_id": provider["id"], "stream_id": stream_id, "format": extension,
                       "account_expires_at": account["account_expires_at"], "link_expires_at": None}
            rows.append((name, tvgid if isinstance(tvgid, str) else "",
                         f"{prefix}/{stream_id}.{extension}", locator))
        account.update(status="loaded", stream_count=len(rows), format=extension)
        return source, account, rows
    except ProbeError as error:
        account["status"] = error.code
    except (ValueError, TypeError, OSError):
        account["status"] = "invalid_catalog_response"
    return source, account, []
