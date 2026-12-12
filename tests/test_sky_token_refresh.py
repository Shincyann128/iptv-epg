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
NEW = 'https://example.invalid/spare.m3u8'
NOW = 2_000_000_000


def patch_inputs(monkeypatch, upstream, prior=None):
    body = f'#EXTM3U\n#EXTINF:-1,{CHANNEL}\n{OLD}\n'.encode()
    fields = {'content': base64.b64encode(body).decode(), 'sha': refresh.blob(body)}
    monkeypatch.setattr(refresh, 'gh', lambda _: fields)
    monkeypatch.setattr(refresh, 'candidates', lambda: upstream)
    monkeypatch.setattr(refresh, 'load_state', lambda: {'outages': {CHANNEL: prior}})
    monkeypatch.setattr(refresh.time, 'time', lambda: NOW)


def outage(code):
    def raise_error(*args):
        raise refresh.ProbeError(code)
    return raise_error


def prior(age=1800, url=OLD):
    return {'digest': refresh.blob(url.encode()), 'at': NOW - age}


def test_all_rejected_is_failure(monkeypatch, capsys):
    patch_inputs(monkeypatch, {}, prior())
    monkeypatch.setattr(refresh, 'probe', outage('http_404'))
    assert refresh.refresh(Namespace(channel=[CHANNEL, OTHER], dry_run=True)) == 1
    report = json.loads(capsys.readouterr().out)
    assert report['status'] == 'failed' and not report['ok']
    assert report['rejected'] == {CHANNEL: 'candidate_missing', OTHER: 'target_missing'}


def test_healthy_primary_never_reads_candidate_source(monkeypatch, capsys):
    patch_inputs(monkeypatch, {CHANNEL: NEW})
    def unexpected():
        raise AssertionError('candidate source should not be read')
    monkeypatch.setattr(refresh, 'candidates', unexpected)
    monkeypatch.setattr(refresh, 'probe', lambda *args: refresh_probe_result())
    assert refresh.refresh(Namespace(channel=[CHANNEL, OTHER], dry_run=True)) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['status'] == 'partial' and report['ok']
    assert report['media'] == {} and report['primary'][CHANNEL]['status'] == 'playable'


def refresh_probe_result():
    from iptv_spares_media import Result
    return Result('1280x720', 'h264', 1, '12:13')


def test_pending_or_wrong_digest_cannot_replace(monkeypatch, capsys):
    monkeypatch.setattr(refresh, 'probe', outage('http_404'))
    for old in (None, prior(age=120), prior(url=NEW), prior(age=10_000)):
        patch_inputs(monkeypatch, {CHANNEL: NEW}, old)
        assert refresh.refresh(Namespace(channel=[CHANNEL], dry_run=True)) == 1
        report = json.loads(capsys.readouterr().out)
        assert report['rejected'] == {CHANNEL: 'primary_confirmation_pending'}
        assert not report['changed']


def test_same_failed_url_or_timeout_cannot_replace(monkeypatch, capsys):
    patch_inputs(monkeypatch, {CHANNEL: OLD}, prior())
    for code, result in (('http_404', 'candidate_same_as_failed_primary'),
                         ('timeout', 'primary_inconclusive')):
        monkeypatch.setattr(refresh, 'probe', outage(code))
        assert refresh.refresh(Namespace(channel=[CHANNEL], dry_run=True)) == 1
        report = json.loads(capsys.readouterr().out)
        assert report['rejected'][CHANNEL] == result and not report['changed']


def test_after_two_confirmed_outages_verify_candidate(monkeypatch, capsys):
    patch_inputs(monkeypatch, {CHANNEL: NEW}, prior())
    def probe(url, height, deadline):
        if url == OLD:
            raise refresh.ProbeError('http_410')
        assert url == NEW and height == 576
        return refresh_probe_result()
    monkeypatch.setattr(refresh, 'probe', probe)
    assert refresh.refresh(Namespace(channel=[CHANNEL], dry_run=True)) == 0
    report = json.loads(capsys.readouterr().out)
    assert report['status'] == 'changed' and report['changed'] == [CHANNEL]
    assert not report['outages']
