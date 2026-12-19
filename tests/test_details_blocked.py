"""Realtor refuses the per-property `home` query (403) while search still works. No live calls."""

from unittest.mock import MagicMock, patch

import pytest

from homeharvest.core.scrapers import ScraperInput
from homeharvest.core.scrapers.models import ListingType, ReturnType
from homeharvest.core.scrapers.realtor import RealtorScraper
from homeharvest.exceptions import AuthenticationError, HomeHarvestWarning, NetworkError, PropertyLookupError

PAGE = 200

pytestmark = pytest.mark.filterwarnings("ignore::homeharvest.exceptions.HomeHarvestWarning")


def _scraper(**overrides) -> RealtorScraper:
    params = dict(
        location="44131",
        listing_type=ListingType.SOLD,
        extra_property_data=True,
        return_type=ReturnType.raw,
        parallel=False,
        limit=10000,
    )
    params.update(overrides)
    return RealtorScraper(ScraperInput(**params))


def _blocked():
    return AuthenticationError("Received 403 Forbidden from Realtor.com API.", response=MagicMock())


def _fake_post(calls, details, total=1):
    def post(query, variables, operation_name):
        calls.append(operation_name)
        if operation_name == "GetHomeSearch":
            offset = variables.get("offset", 0)
            count = min(PAGE, total - offset)
            results = [
                {"property_id": str(offset + i), "location": {"address": {}}, "flags": {}}
                for i in range(count)
            ]
            return {"data": {"homeSearch": {"count": count, "total": total, "results": results}}}
        return details()

    return post


def _search(scraper, post):
    area = {"area_type": "postal_code", "text": "44131"}
    with patch.object(scraper, "_graphql_post", side_effect=post):
        with patch.object(scraper, "handle_location", return_value=area):
            return scraper.search()


def _raise(exc):
    def details():
        raise exc

    return details


def test_search_results_survive_blocked_details():
    homes = _search(_scraper(), _fake_post([], _raise(_blocked())))
    assert [h["property_id"] for h in homes] == ["0"]


def test_search_results_survive_a_details_network_error():
    homes = _search(_scraper(), _fake_post([], _raise(NetworkError("connection reset"))))
    assert len(homes) == 1


def test_missing_details_are_reported():
    with pytest.warns(HomeHarvestWarning, match="403"):
        _search(_scraper(), _fake_post([], _raise(_blocked())))


def test_details_are_not_requested_again_after_a_block():
    calls = []
    homes = _search(_scraper(), _fake_post(calls, _raise(_blocked()), total=450))
    assert len(homes) == 450
    assert calls.count("GetHomeSearch") == 3
    assert calls.count("GetHomeDetails") == 1


def test_details_are_merged_when_available():
    def details():
        return {"data": {"home_0": {"taxHistory": [{"year": 2025, "tax": 100}]}}}

    homes = _search(_scraper(), _fake_post([], details))
    assert homes[0]["taxHistory"] == [{"year": 2025, "tax": 100}]


def test_thread_exhaustion_in_details_still_propagates():
    """The scraper service recycles its worker on this error, so it must not be hidden."""
    with pytest.raises(RuntimeError, match="can't start new thread"):
        _search(_scraper(), _fake_post([], _raise(RuntimeError("can't start new thread"))))


def test_blocked_search_still_raises():
    def post(query, variables, operation_name):
        raise _blocked()

    with pytest.raises(AuthenticationError):
        _search(_scraper(), post)


def test_blocked_address_lookup_is_not_reported_as_missing():
    scraper = _scraper()
    with patch.object(scraper, "_graphql_post", side_effect=_blocked()):
        with pytest.raises(PropertyLookupError, match="403"):
            scraper.handle_home("123")


def test_address_lookup_returns_empty_when_home_does_not_exist():
    scraper = _scraper()
    with patch.object(scraper, "_graphql_post", return_value={"data": {"home": None}}):
        assert scraper.handle_home("123") == []


@pytest.mark.parametrize("split, searches", [(True, 2), (False, 1)])
def test_date_filter_over_several_listing_types(split, searches):
    """split_dated_listing_types=False keeps homes listed before the window."""
    queries = []

    def post(query, variables, operation_name):
        queries.append(query)
        return {"data": {"homeSearch": {"count": 0, "total": 0, "results": []}}}

    _search(
        _scraper(
            listing_type=[ListingType.FOR_SALE, ListingType.SOLD], last_x_days=180, split_dated_listing_types=split
        ),
        post,
    )
    assert len(queries) == searches
    assert any("$today-180D" in q for q in queries) is split
