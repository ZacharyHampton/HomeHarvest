import pytest

from homeharvest.core.scrapers.realtor import RealtorScraper


@pytest.fixture(autouse=True)
def no_request_pacing(monkeypatch):
    """Skip the politeness pause between requests, so offline tests stay fast."""
    monkeypatch.setattr(RealtorScraper, "REQUEST_DELAY", (0, 0))
    monkeypatch.setattr(RealtorScraper, "DETAIL_REQUEST_DELAY", (0, 0))
