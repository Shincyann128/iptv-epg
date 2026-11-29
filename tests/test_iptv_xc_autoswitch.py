from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import iptv_xc_autoswitch as switch
from iptv_spares_build import identifier, xc_formal_group
from iptv_xc_refs import proof_ticket, read_reference, read_ticket, reference_url


KEY = b"q" * 32
OLD_URL = "https://broken.example.net/watch.m3u8"
AUX = "https://other.example.net/live.m3u8"
FORMAL = "Sports.m3u"
NOW = datetime(2026, 11, 29, 20, 0, tzinfo=timezone.utc)


class Switching(unittest.TestCase):
    def setUp(self):
        self.original = [
            "#EXTM3U\r\n", '#EXTINF:-1 tvg-id="ESPN.us",ESPN\r\n', OLD_URL + "\r\n",
            "#EXTINF:-1,Other\n", AUX + "\n",
        ]
        self.lines = self.original.copy()
        self.state = {"pending": None, "failures": {}, "cursor": {}, "cooldown": {}}
        self.review = {"candidates": [{
            "channel": "ESPN", "formal_file": FORMAL, "formal_name": "ESPN", "tvg_id": "ESPN.us",
            "reserve_key": "backup", "formal_source_key": identifier(OLD_URL)[0], "needs_protected_source": True,
        }]}
        self.pool = {
            "channels": {"ESPN": {"spares": [{
                "key": "backup", "status": "active", "proof_version": 2, "verified_at": NOW.isoformat(),
                "xc": {"provider_id": "usa", "stream_id": 22, "format": "m3u8", "account_expires_at": None},
            }]}},
            "xc_accounts": {"usa": {"status": "loaded"}},
        }
        self.ref = reference_url(KEY, "usa", 22, "m3u8")
        self.checked = []
        self.verdict = "playable"
        self.backup_verdict = "playable"
        self.post_verdict = "playable"
        self.commits = []

    def docs(self, filename, blob=None):
        self.assertEqual(filename, FORMAL)
        return (self.original.copy() if blob else self.lines.copy(), "a" * 40)

    def put(self, filename, lines, sha, message):
        self.assertEqual((filename, sha), (FORMAL, "a" * 40))
        self.commits.append(message)
        self.lines = lines
        return "b" * 40

    def verify(self, key, kind, target, **_):
        self.assertEqual(key, KEY)
        self.checked.append(kind)
        if kind == "source":
            self.assertEqual(read_reference(KEY, target[1]), ("usa", 22, "m3u8"))
            return self.backup_verdict
        return self.post_verdict if self.lines[2].startswith(self.ref) else self.verdict

    def tick(self, offset=0):
        with (patch.object(switch, "document", side_effect=self.docs),
              patch.object(switch, "publish", side_effect=self.put),
              patch.object(switch, "proof", side_effect=self.verify),
              patch.object(switch, "sync_published", return_value=True)):
            return switch.run(self.pool, self.review, KEY, self.state, NOW + timedelta(seconds=offset), lambda _: None)

    def test_healthy_and_lagging_import_never_replace(self):
        self.tick()
        self.verdict = "http_409"
        self.tick(900)
        self.assertEqual(self.state["failures"], {})
        self.assertEqual(self.lines, self.original)

    def test_outage_preflight_and_post_publish_verify(self):
        self.verdict = "http_503"
        self.tick()
        self.tick(20)
        self.assertFalse(self.commits)
        result = self.tick(901)
        self.assertEqual(result["status"], "switch_published")
        self.assertEqual(self.lines[2], self.ref + "\r\n")
        self.assertEqual(self.lines[:2] + self.lines[3:], self.original[:2] + self.original[3:])
        self.assertEqual(self.tick(1801)["status"], "switch_verified")
        self.assertIsNone(self.state["pending"])

    def test_failed_preflight_leaves_formal_source(self):
        self.verdict = "http_503"
        self.backup_verdict = "invalid_media"
        self.tick()
        self.tick(901)
        self.assertEqual(self.lines, self.original)
        self.assertIsNone(self.state["pending"])

    def test_rollback_restores_one_line_and_keeps_other_changes(self):
        self.verdict = "http_503"
        self.tick()
        self.tick(901)
        self.lines[-1] = "https://owner.example.net/another-live.m3u8\n"
        self.post_verdict = "http_503"
        result = self.tick(901 + switch.POST_VERIFY_SECONDS + 1)
        self.assertEqual(result["status"], "switch_rolled_back")
        self.assertEqual(self.lines[2], self.original[2])
        self.assertIn("owner.example.net", self.lines[-1])

    def test_duplicate_and_expired_backup_skip(self):
        self.lines.extend(self.original[1:3])
        self.tick()
        self.assertFalse(self.checked)
        self.pool["channels"]["ESPN"]["spares"][0]["xc"]["account_expires_at"] = NOW.isoformat()
        self.lines = self.original.copy()
        result = self.tick()
        self.assertEqual(result["status"], "no_verified_xc_candidates")

    def test_region_and_proof_access_are_scoped(self):
        self.assertEqual(xc_formal_group("sports.m3u", "Sky F1", "SkyF1.uk", "Sports - EU"), "英国体育")
        self.assertEqual(xc_formal_group("international4k.m3u", "Now Sports", "NowSports.hk", "4K UHD"), "")
        identity = [FORMAL, "ESPN", "ESPN.us", "a" * 64]
        stamp = proof_ticket(KEY, "source", [identity, self.ref], clock=lambda: 1000)
        self.assertEqual(read_ticket(KEY, stamp, clock=lambda: 1000), ("source", [identity, self.ref]))
        with self.assertRaises(ValueError):
            read_ticket(KEY, stamp, clock=lambda: 1500)
        with self.assertRaises(ValueError):
            read_reference(b"d" * 32, self.ref)
