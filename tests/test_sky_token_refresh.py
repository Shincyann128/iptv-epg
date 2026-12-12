from argparse import Namespace
import base64
import importlib.util
import json
from pathlib import Path
import sys

SCRIPTS = Path(__file__).resolve().parents[1] / 'scripts'
sys.path.insert(0, str(SCRIPTS))
try:
    spec = importlib.util.spec_from_file_location('sky_refresh_test_target', SCRIPTS / 'sky_token_refresh.py')
    refresh = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(refresh)
finally:
    sys.path.remove(str(SCRIPTS))

CHANNEL = 'Sky Sports F1 UK'
OTHER = 'Sky Sports Action UK'
OLD = 'https://example.invalid/current.m3u8'


def patch_inputs(monkeypatch, upstream):
    body = f'#EXTM3U\n#EXTINF:-1,{CHANNEL}\n{OLD}\n'.encode()
    fields = {'content': base64.b64encode(body).decode(), 'sha': refresh.blob(body)}
    monkeypatch.setattr(refresh, 'gh', lambda _: fields)
    monkeypatch.setattr(refresh, 'candidates', lambda: upstream)


def test_all_rejected_is_failure(monkeypatch, capsys):
    patch_inputs(monkeypatch, {})
    assert refresh.refresh(Namespace(channel=[CHANNEL, OTHER], dry_run=True)) == 1
    report = json.loads(capsys.readouterr().out)
    assert report['status'] == 'failed' and not report['ok']
    assert report['rejected'] == {CHANNEL: 'candidate_missing', OTHER: 'target_missing'}


def test_equal_link_is_reported_without_claiming_probe_success(monkeypatch, capsys):
    patch_inputs(monkeypatch, {CHANNEL: OLD})
    assert refresh.refresh(Namespace(channel=[CHANNEL, OTHER], dry_run=True)) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['status'] == 'partial' and report['ok']
    assert report['media'] == {} and report['already_selected'] == [CHANNEL]
