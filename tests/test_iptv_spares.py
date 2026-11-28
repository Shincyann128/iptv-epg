from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import iptv_spares_build as build
import iptv_spares_xc as xc
from iptv_spares_events import event
from iptv_spares_media import Result


class TestReservePool(unittest.TestCase):
    now = datetime(2026, 11, 29, tzinfo=timezone.utc)
    provider = {
        "id": "fixture", "base_url": "https://example.com",
        "groups": ["北美体育"], "username_env": "TEST_XC_USER",
        "password_env": "TEST_XC_PASSWORD",
    }
    env = {"TEST_XC_USER": "user-fixture", "TEST_XC_PASSWORD": "private-fixture"}

    def fixture_get(self, url, limit, deadline, **options):
        self.assertTrue(options["same_origin"])
        self.assertIn("username=user-fixture", url)
        self.assertIn("password=private-fixture", url)
        if "action=get_live_streams" in url:
            data = [
                {"stream_id": 21, "name": "ESPN", "epg_channel_id": "ESPN.us"},
                {"stream_id": 22, "name": "Movie", "stream_type": "movie"},
            ]
        else:
            data = {"user_info": {"auth": 1, "status": "Active", "exp_date": "1800000000",
                                  "max_connections": "2", "active_cons": "0",
                                  "allowed_output_formats": ["m3u8", "ts"]}}
        return url, json.dumps(data).encode()

    def test_xtream_metadata_and_media_proofs_do_not_persist_credentials(self):
        with patch.object(xc, "get", side_effect=self.fixture_get):
            source, account, rows = xc.read_catalog(self.provider, self.env, self.now, 10**30)
        self.assertEqual(account["status"], "loaded")
        self.assertEqual(account["stream_count"], 1)
        self.assertIsNotNone(account["account_expires_at"])
        _, _, url, locator = rows[0]
        self.assertEqual(locator["stream_id"], 21)
        self.assertIsNone(locator["link_expires_at"])
        candidate = build.Candidate("ESPN", url, source, "key", "example.com", False, None, locator)
        row = {}
        build.accepted(row, candidate, Result("1920x1080", "h264", 1, "20"), self.now)
        self.assertEqual(row["status"], "pending")
        build.accepted(row, candidate, Result("1920x1080", "h264", 1, "99"), self.now+timedelta(hours=7))
        self.assertEqual(row["status"], "active")
        self.assertNotIn("private-fixture", json.dumps(row))
        self.assertNotIn("user-fixture", json.dumps(row))
        self.assertNotIn("url", row)

    def test_expired_subscription_skips_channel_requests(self):
        payload = {"user_info": {"auth": "1", "status": "Active", "exp_date": "1700000000"}}
        with patch.object(xc, "get", return_value=("https://example.com", json.dumps(payload).encode())) as fetch:
            _, account, rows = xc.read_catalog(self.provider, self.env, self.now, 10**30)
        self.assertEqual(account["status"], "expired")
        self.assertEqual(rows, [])
        self.assertEqual(fetch.call_count, 1)

    def test_private_config_and_existing_headerless_m3u(self):
        with tempfile.TemporaryDirectory() as root:
            config = Path(root) / "providers.json"
            config.write_text(json.dumps({"version": 1, "providers": [self.provider]}))
            config.chmod(0o644)
            with self.assertRaisesRegex(ValueError, "xc_config_must_be_private"):
                xc.read_xc_providers(config, {"北美体育"})
            config.chmod(0o600)
            self.assertEqual(xc.read_xc_providers(config, {"北美体育"}), [self.provider])
            listing = Path(root) / "backup.m3u"
            listing.write_text('#EXTINF:-1 tvg-id="ESPN.us",ESPN\nhttps://example.com/es.m3u8\n')
            _, rows, error = build.source_report("github-china-backup", str(listing), 10**30)
            self.assertIsNone(error)
            self.assertEqual(rows[0][:2], ("ESPN", "ESPN.us"))

    def test_signed_urls_without_expiry_metadata_stay_unknown(self):
        self.assertIsNone(build.declared_expiry("https://example.com/channel.m3u8?token=fixture"))
        self.assertEqual(build.declared_expiry("https://example.com/channel.m3u8?exp=1800000000"),
                         1800000000)


    def test_match_windows_use_the_correct_day_at_midnight(self):
        now = datetime(2026, 11, 29, 0, 20, tzinfo=timezone(timedelta(hours=8)))
        good = event("看球通 法甲 昂热vs朗斯 00:15·官方", now)
        previous = event("看球通 英超 利兹联vs考文垂 23:00·官方", now)
        self.assertEqual(good["kickoff"], "2026-11-29T00:15+08:00")
        self.assertEqual(previous["kickoff"], "2026-11-28T23:00+08:00")
        self.assertIsNone(event("看球通 英超 曼联vs布伦特福德 14:00·官方", now))
        self.assertIsNone(event("看球吧 曼联vs布伦特福德·直播", now))


if __name__ == "__main__":
    unittest.main()
