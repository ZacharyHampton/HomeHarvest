"""
curl_cffi transport (HomeHarvestLocal addition, not in upstream).

The scraper service runs on curl_cffi, so ``HttpClient`` sends requests through it when it
is installed and falls back to upstream's httpx2 client otherwise. Each request opens its
own connection: a curl_cffi session can't be shared between threads.
"""

from __future__ import annotations

import logging
import random
from typing import Mapping

from ...exceptions import NetworkError
from .http import HttpResponse

logger = logging.getLogger("homeharvest.core.scrapers")

IMPERSONATE_PROFILES = [
    "chrome120",
    "chrome116",
    "chrome110",
    "safari15_3",
    "safari15_5",
    "edge99",
    "edge101",
]

try:
    from curl_cffi import requests as curl_requests

    USE_CURL_CFFI = True
    DEFAULT_IMPERSONATE = "chrome120"
except Exception as exc:  #: not installed, or its native library can't load
    curl_requests = None
    USE_CURL_CFFI = False
    DEFAULT_IMPERSONATE = None
    logger.warning("[HOMEHARVEST] curl_cffi not available, using httpx2: %s: %s", type(exc).__name__, exc)


class CurlTransport:
    """Blocking POST through curl_cffi, with one impersonation profile per search."""

    def __init__(self, proxy: str | None = None, timeout: float | None = 30):
        self.proxy = proxy
        self.timeout = timeout
        self.impersonate = random.choice(IMPERSONATE_PROFILES)

    def post(self, url: str, *, data: str | bytes, headers: Mapping[str, str] | None = None) -> HttpResponse:
        try:
            response = curl_requests.post(
                url,
                data=data,
                headers=dict(headers or {}),
                proxies={"http": self.proxy, "https": self.proxy} if self.proxy else None,
                timeout=self.timeout,
                impersonate=self.impersonate,
            )
        except curl_requests.exceptions.RequestException as exc:
            raise NetworkError(f"{type(exc).__name__}: {exc}") from exc
        return HttpResponse(
            status_code=response.status_code,
            headers=response.headers,
            content=response.content,
            url=str(response.url),
        )
