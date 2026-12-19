"""Per-request HTTP timeout and the curl_cffi transport. No live Realtor calls."""

import socketserver
import threading
import time
from unittest.mock import patch

import pytest

from homeharvest import scrape_property
from homeharvest.core import scrapers
from homeharvest.core.scrapers import DEFAULT_REQUEST_TIMEOUT, ScraperInput, USE_CURL_CFFI, curl_transport
from homeharvest.core.scrapers.curl_transport import CurlTransport
from homeharvest.core.scrapers.models import ListingType
from homeharvest.core.scrapers.realtor import RealtorScraper
from homeharvest.exceptions import NetworkError


def _scraper(**overrides) -> RealtorScraper:
    scraper = RealtorScraper(ScraperInput(location="44137", listing_type=ListingType.FOR_SALE, **overrides))
    scraper._sleep = lambda seconds: None
    return scraper


def test_default_request_timeout_is_30():
    assert _scraper().request_timeout == DEFAULT_REQUEST_TIMEOUT == 30


def test_requests_go_through_curl_cffi_with_timeout_and_proxy():
    assert USE_CURL_CFFI, "the scraper service runs on curl_cffi"
    scraper = _scraper(request_timeout=12, proxy="user:pass@gw.example.com:823")
    assert isinstance(scraper.http.transport, CurlTransport)
    with patch.object(curl_transport.curl_requests, "post") as post:
        post.return_value.status_code = 200
        post.return_value.content = b'{"data": {}}'
        assert scraper._graphql_post("query Q { x }", {}, "Q") == {"data": {}}
    kwargs = post.call_args.kwargs
    assert kwargs["timeout"] == 12
    assert kwargs["proxies"]["https"] == "http://user:pass@gw.example.com:823"
    assert kwargs["impersonate"] in curl_transport.IMPERSONATE_PROFILES


def test_falls_back_to_httpx2_without_curl_cffi(monkeypatch):
    monkeypatch.setattr(scrapers, "USE_CURL_CFFI", False)
    client = _scraper(request_timeout=12).http
    assert client.transport is None
    assert client.timeout == 12


def test_scrape_property_forwards_request_timeout():
    captured = {}

    class _FakeSite:
        def __init__(self, scraper_input):
            captured["timeout"] = scraper_input.request_timeout

        def search(self):
            return []

    with patch("homeharvest.RealtorScraper", _FakeSite):
        scrape_property(location="44137", listing_type="sold", request_timeout=7, parallel=False)

    assert captured["timeout"] == 7


def test_hanging_socket_aborts_within_timeout():
    """A server that accepts and never answers must fail fast, or it pins the only executor thread.

    The message must say "timed out": the scraper service classifies the failure by it.
    """
    release = threading.Event()

    class _HangHandler(socketserver.BaseRequestHandler):
        def handle(self):
            release.wait(30)

    class _HangServer(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    server = _HangServer(("127.0.0.1", 0), _HangHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        scraper = _scraper(request_timeout=0.5)
        scraper.SEARCH_GQL_URL = f"http://127.0.0.1:{server.server_address[1]}/"
        started = time.perf_counter()
        with pytest.raises(NetworkError, match="timed out"):
            scraper._graphql_post("query Q { x }", {}, "Q")
        elapsed = time.perf_counter() - started
        attempts = 1 + scraper.NETWORK_RETRIES
        assert 0.4 * attempts <= elapsed < 1.0 * attempts + 1
    finally:
        release.set()
        server.shutdown()
        server.server_close()
