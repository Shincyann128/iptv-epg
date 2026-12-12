from scripts import kqt_m3u
import ssl


def fetch_with_pages(monkeypatch, pages, total=''):
    requests = []

    def api_get(path):
        requests.append(path)
        if '/page?' in path:
            ids = pages[len(requests) - 1]
        else:
            ids = [901]
        return {'code': 200, 'data': {'list': [{'roomId': rid} for rid in ids], 'total': total}}

    monkeypatch.setattr(kqt_m3u, 'api_get', api_get)
    rooms = kqt_m3u.fetch_all_rooms()
    return [e['roomId'] for e in rooms], requests


def test_stops_at_cumulative_total_and_keeps_hot_fallback(monkeypatch):
    monkeypatch.setattr(kqt_m3u, 'PAGE_SIZE', 2)
    rooms, requests = fetch_with_pages(monkeypatch, [[1, 2], [3, 4]], '4')
    assert rooms == [1, 2, 3, 4, 901]
    assert len(requests) == 3


def test_repeated_page_stops_when_no_room_is_new(monkeypatch):
    monkeypatch.setattr(kqt_m3u, 'PAGE_SIZE', 2)
    rooms, requests = fetch_with_pages(monkeypatch, [[1, 2], [1, 2]], 600)
    assert rooms == [1, 2, 901]
    assert len(requests) == 3


def test_broken_total_is_bounded(monkeypatch):
    monkeypatch.setattr(kqt_m3u, 'PAGE_SIZE', 2)
    monkeypatch.setattr(kqt_m3u, 'MAX_PAGES', 2)
    rooms, requests = fetch_with_pages(monkeypatch, [[1, 2], [3, 4]], None)
    assert rooms == [1, 2, 3, 4, 901]
    assert len(requests) == 3


def test_tls_verifies_hostnames():
    assert kqt_m3u.ctx.check_hostname
    assert kqt_m3u.ctx.verify_mode == ssl.CERT_REQUIRED
