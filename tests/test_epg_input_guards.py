from datetime import datetime, timedelta
import json
from pathlib import Path
import subprocess
import sys
import xml.etree.ElementTree as ET

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts'))
import auto_sync_channel_map as sync
import build_epg as build
import supplement_jptw as supplement


def channel(root, cid, *names):
    element = ET.SubElement(root, 'channel', id=cid)
    for name in names:
        ET.SubElement(element, 'display-name').text = name


def programme(root, cid, start, stop, title):
    row = ET.SubElement(root, 'programme', channel=cid, start=start, stop=stop)
    ET.SubElement(row, 'title').text = title
    return row


def test_invalid_intervals_are_skipped_instead_of_turning_into_all_day_items(monkeypatch):
    root = ET.Element('tv')
    channel(root, 'one', 'CCTV 4K')
    programme(root, 'one', '20261212120000 +0000', '20261212120000 +0000', 'Invalid equal')
    programme(root, 'one', '20261212140000 +0000', '20261212130000 +0000', 'Invalid reverse')
    programme(root, 'one', 'invalid_date', '20261212150000 +0000', 'Invalid start')
    programme(root, 'one', '20261212160000 +0000', '20261212170000 +0000', 'Normal')
    monkeypatch.setattr(build, 'fetch_bytes', lambda _: ET.tostring(root))
    result = ET.Element('tv')
    counts = build.parse_source('CN', 'offline', {'CCTV 4K': ['CCTV 4K']}, result)
    assert counts['invalid_times'] == 3
    assert [p.findtext('title') for p in result.findall('programme')] == ['Normal']


def test_known_japanterebi_stop_date_correction_preserves_cross_midnight():
    local = ET.Element('tv')
    wrong_date = programme(local, 'jp', '20261211235000 +0900', '20261211001000 +0900', 'Midnight')
    assert build.programme_times(wrong_date, 'JP') == ('20261211225000 +0800', '20261211231000 +0800')
    correct_date = programme(local, 'jp', '20261211235000 +0900', '20261212001000 +0900', 'Midnight')
    assert build.programme_times(correct_date, 'JP') == build.programme_times(wrong_date, 'JP')
    zero = programme(local, 'jp', '20261211235000 +0900', '20261211235000 +0900', 'Zero')
    assert build.programme_times(zero, 'JP') is None


def test_duplicate_winner_does_not_steal_the_older_sources_other_names(monkeypatch):
    root = ET.Element('tv')
    channel(root, 'one', 'unshared', 'shared')
    channel(root, 'two', 'shared')
    programme(root, 'one', '20261212120000 +0000', '20261212123000 +0000', 'First')
    programme(root, 'two', '20261212120000 +0000', '20261212123000 +0000', 'Second')
    programme(root, 'two', '20261212123000 +0000', '20261212130000 +0000', 'Next')
    monkeypatch.setattr(build, 'fetch_bytes', lambda _: ET.tostring(root))
    out = ET.Element('tv')
    counts = build.parse_source('CN', 'offline', {'unshared': ['Unique'], 'shared': ['One', 'Alias']}, out)
    assert counts['channels'] == 3
    assert counts['programmes'] == 5
    assert [p.findtext('title') for p in out.findall('programme[@channel="Unique"]')] == ['First']
    assert [p.findtext('title') for p in out.findall('programme[@channel="Alias"]')] == ['Second', 'Next']


def schedules(root, cid, now, hours, label):
    for hour in hours:
        start = (now + timedelta(hours=hour)).strftime('%Y%m%d%H%M%S %z')
        stop = (now + timedelta(hours=hour+1)).strftime('%Y%m%d%H%M%S %z')
        programme(root, cid, start, stop, label)


@pytest.mark.parametrize('hours', [(22,), (0, 22), range(19)])
def test_overlay_keeps_current_base_against_sparse_input(hours):
    now = datetime(2026, 12, 12, 12, tzinfo=supplement.BJ)
    root, incoming = ET.Element('tv'), ET.Element('tv')
    channel(root, 'base', '台視')
    schedules(root, 'base', now, range(-1, 25), 'Base')
    schedules(incoming, 'feed', now, hours, 'Supplement')
    applied, aliases, missing = supplement.overlay(root, [(incoming, {'feed': 'base'})], [], [], now)
    complete = list(hours) == list(range(19))
    assert applied == int(complete)
    assert aliases == 0 and not missing
    assert [p.findtext('title') for p in root.findall('programme') if p.get('start') == '20261212120000 +0800'] == ['Supplement' if complete else 'Base']


@pytest.fixture
def map_checkout(tmp_path, monkeypatch):
    checkout = tmp_path / 'checkout'
    checkout.mkdir()
    subprocess.run(['git', 'init', '-q', str(checkout)], check=True)
    path = tmp_path / 'map.json'
    original = {'channels': {'Retained': {'enabled': True}, 'Stale': {'enabled': True}}}
    path.write_text(json.dumps(original), encoding='utf-8')
    monkeypatch.setattr(sync, 'IPTV_REPO', checkout)
    monkeypatch.setattr(sync, 'MAP_PATH', path)
    return checkout, path, original


def git_commit(checkout):
    subprocess.run(['git', '-C', str(checkout), 'add', '.'], check=True)
    subprocess.run(['git', '-C', str(checkout), '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid',
                    'commit', '-qm', 'Fixture'], check=True)


def m3u(name):
    return f'#EXTM3U\n#EXTINF:-1,{name}\nhttps://example.invalid/channel\n'


@pytest.mark.parametrize('fault', ['absent', 'truncated', 'committed-empty'])
def test_invalid_input_cannot_delete_channel_mappings(map_checkout, fault):
    checkout, path, original = map_checkout
    primary, other = checkout/'A.m3u', checkout/'B.m3u'
    primary.write_text(m3u('Retained'), encoding='utf8')
    other.write_text('#EXTM3U\n' if fault == 'committed-empty' else m3u('Stale'), encoding='utf8')
    git_commit(checkout)
    if fault == 'absent':
        other.unlink()
    elif fault == 'truncated':
        other.write_text(m3u('Unrelated'), encoding='utf8')
    with pytest.raises(RuntimeError):
        sync.sync_map()
    assert json.loads(path.read_text(encoding='utf8')) == original


def test_healthy_checkout_allows_ordinary_map_changes(map_checkout):
    checkout, path, _ = map_checkout
    (checkout/'A.m3u').write_text(m3u('Retained') + m3u('New'), encoding='utf8')
    git_commit(checkout)
    (checkout/'B.m3u').write_text(m3u('Untracked'), encoding='utf8')
    assert sync.sync_map() == (['New'], ['Stale'])
    sync.verify_exact()
    channels = json.loads(path.read_text(encoding='utf8'))['channels']
    assert channels['Retained']['enabled']
    assert not channels['New']['enabled']


def test_cleanup_prevents_overlapping_airtimes():
    root = ET.Element('tv')
    channel(root, 'x', 'x')
    a,b,c = [f'20261219{h}0000 +0800' for h in (10,11,12)]
    for start, stop in [(a,c),(a,c),(b,c),(c,a)]:
        programme(root,'x',start,stop,'show')
    supplement.clean(root)
    assert [(p.get('start'),p.get('stop')) for p in root.findall('programme')] == [(a,b),(b,c)]


def test_taiwan_failure_is_local(monkeypatch):
    tw = supplement.tw
    monkeypatch.setattr(supplement.time,'sleep',lambda _:None)
    monkeypatch.setattr(tw,'fetch',lambda _:b'')
    def bad(_):
        raise ValueError()
    def ok(_):
        today = datetime.now(supplement.BJ).replace(hour=0,minute=0,second=0,microsecond=0)
        return [(today+timedelta(hours=i),today+timedelta(hours=i+1),'title') for i in range(48)]
    monkeypatch.setattr(tw,'parse_cti',bad)
    monkeypatch.setattr(tw,'parse_ls',ok)
    monkeypatch.setattr(tw,'parse_cna',ok)
    monkeypatch.setattr(supplement,'previous_rows',lambda *_:{})
    assert {p.get('channel') for p in supplement.tw_extras()} == {'龍祥時代','cna'}
