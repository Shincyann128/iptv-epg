"""Regression coverage for recoverable M3U and XMLTV publication failures."""

import base64
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

PUBLISHER = Path(__file__).resolve().parents[1] / "scripts" / "sync_tvlive.sh"


def blob(data):
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


GH = """#!/usr/bin/env python3
import base64, json, os, pathlib, sys
root = pathlib.Path(os.environ["TEST_MEDIA_DIR"])
if os.environ.get("IMPORTED_HERMES_FIXTURE"):
    raise SystemExit("unexpected shared environment")
token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
if token == "expired-hermes-fixture":
    raise SystemExit("HTTP 401")
if token == "forbidden-fixture":
    raise SystemExit("HTTP 403")
if os.environ.get("REQUIRE_FIXTURE_TOKEN") and token != "valid-fixture":
    raise SystemExit("caller identity lost")
source = json.loads((root / "listing.json").read_text())
url = sys.argv[2]
if "/ref/" in url:
    print("1" * 40)
elif "/contents/epg?" in url:
    for name in ("epg.xml", "epg.xml.gz"):
        print(name, source[name], (root / source[name]).stat().st_size, sep="\t")
elif "/contents?" in url:
    for name in sorted(source):
        if name.endswith(".m3u"):
            print(name, source[name], sep="\t")
elif "/blobs/" in url:
    print(base64.b64encode((root / url.split("/")[-1]).read_bytes()).decode())
else:
    raise SystemExit(1)
"""

CURL = """#!/usr/bin/env python3
import json, os, pathlib, shutil, sys
root = pathlib.Path(os.environ["TEST_MEDIA_DIR"])
sha = json.loads((root / "listing.json").read_text())["epg.xml.gz"]
shutil.copyfile(root / sha, sys.argv[sys.argv.index("-o") + 1])
"""

MOVE = """#!/usr/bin/env python3
import os, pathlib, signal, sys
src, dest = map(pathlib.Path, sys.argv[-2:])
if src.parent.name.startswith(".tvlive-sync.") and dest.name == os.environ.get("TEST_FAIL_ON"):
    if os.environ.get("TEST_FAIL_SIGNAL"):
        os.kill(os.getppid(), getattr(signal, os.environ["TEST_FAIL_SIGNAL"]))
    raise SystemExit(51)
os.execv("/usr/bin/mv", ["/usr/bin/mv"] + sys.argv[1:])
"""


def m3u(title):
    return f"#EXTM3U\n#EXTINF:-1,{title}\nhttps://fixture.invalid/{title}\n".encode()


def epg(title):
    return f'<tv><channel id="cam"/><programme channel="cam"><title>{title}</title></programme></tv>'.encode()


@unittest.skipUnless(sys.platform.startswith("linux"), "publisher uses GNU utilities")
class PublishBatches(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.dest = self.root / "published"
        self.dest.mkdir()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        for name, text in {"gh": GH, "curl": CURL, "mv": MOVE}.items():
            f = self.bin / name
            f.write_text(text)
            f.chmod(0o700)
        self.script = self.root / "sync.sh"
        self.script.write_text(
            PUBLISHER.read_text().replace("/home/ubuntu/.hermes/.env", str(self.root / "hermes.env"))
            .replace("/srv/tvlive", str(self.dest))
            .replace("/home/ubuntu/iptv-epg/tvlive_sync.log", str(self.root / "log"))
        )
        self.write_release("old")
        self.assertEqual(self.run_publisher().returncode, 0)

    def write_release(self, version):
        xml = epg(version)
        files = {"a.m3u": m3u("a" + version), "b.m3u": m3u("b" + version),
                 "epg.xml": xml, "epg.xml.gz": gzip.compress(xml)}
        listing = {}
        for name, data in files.items():
            digest = blob(data)
            (self.root / digest).write_bytes(data)
            listing[name] = digest
        (self.root / "listing.json").write_text(json.dumps(listing))
        return files

    def run_publisher(self, fail=None, signal_name=None, *, epg_only=False, credentials=None):
        env = dict(os.environ, TEST_MEDIA_DIR=str(self.root),
                   PATH=str(self.bin) + ":" + os.environ["PATH"])
        for key in ("GITHUB_TOKEN", "GH_TOKEN"):
            env.pop(key, None)
        env.update(credentials or {})
        if fail:
            env["TEST_FAIL_ON"] = fail
        if signal_name:
            env["TEST_FAIL_SIGNAL"] = signal_name
        return subprocess.run(["bash", str(self.script)] + (["--epg-only"] if epg_only else []),
                              env=env, capture_output=True, timeout=30)

    def snapshot(self):
        return {p.name: (p.read_bytes(), p.stat().st_ino, p.stat().st_mode, p.stat().st_mtime_ns)
                for p in self.dest.iterdir()}

    def test_publisher_does_not_import_hermes_token(self):
        (self.root / "hermes.env").write_text("GITHUB_TOKEN=expired-hermes-fixture\nIMPORTED_HERMES_FIXTURE=1\n")
        self.assertEqual(self.run_publisher().returncode, 0)

    def test_rejected_inherited_token_uses_publisher_login(self):
        for key in ("GH_TOKEN", "GITHUB_TOKEN"):
            for epg_only in (False, True):
                with self.subTest(key=key, epg_only=epg_only):
                    result = self.run_publisher(epg_only=epg_only, credentials={key: "expired-hermes-fixture"})
                    self.assertEqual(result.returncode, 0)

    def test_valid_caller_token_is_preserved(self):
        result = self.run_publisher(credentials={"GH_TOKEN": "valid-fixture", "REQUIRE_FIXTURE_TOKEN": "1"})
        self.assertEqual(result.returncode, 0)

    def test_forbidden_token_does_not_switch_identity(self):
        before = self.snapshot()
        result = self.run_publisher(credentials={"GH_TOKEN": "forbidden-fixture"})
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.snapshot(), before)

    def test_fail_second_playlist_restores_entire_previous_batch_then_retries(self):
        before = self.snapshot()
        target = self.write_release("new")
        self.assertNotEqual(self.run_publisher("b.m3u").returncode, 0)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.run_publisher().returncode, 0)
        self.assertTrue(all((self.dest / name).read_bytes() == b for name, b in target.items()))

    def test_marker_failure_restores_both_playlists(self):
        before = self.snapshot()
        self.write_release("new")
        self.assertNotEqual(self.run_publisher("b.m3u.sha").returncode, 0)
        self.assertEqual(self.snapshot(), before)

    def test_rollback_removes_a_newly_created_file(self):
        (self.dest / "a.m3u").unlink()
        (self.dest / "a.m3u.sha").unlink()
        before = self.snapshot()
        self.write_release("new")
        self.assertNotEqual(self.run_publisher("b.m3u").returncode, 0)
        self.assertEqual(self.snapshot(), before)

    def test_termination_restores_epg(self):
        before = self.snapshot()
        self.write_release("new")
        self.assertNotEqual(self.run_publisher("epg.xml.gz", "SIGTERM", epg_only=True).returncode, 0)
        self.assertEqual(self.snapshot(), before)

    def test_repeat_uses_same_inode_and_mtime(self):
        before = self.snapshot()
        self.assertEqual(self.run_publisher().returncode, 0)
        self.assertEqual(self.snapshot(), before)


if __name__ == "__main__":
    unittest.main()
