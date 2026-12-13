"""
Offline tests: no network. These run in CI on every pull request.

The live API tests are in test_realtor.py (marked `live`).
"""

import asyncio
import json
import re
import threading
import time
import warnings

import pytest

from homeharvest.core.scrapers import ScraperInput
from homeharvest.core.scrapers.models import ListingType, ReturnType
from homeharvest.core.scrapers.http import HttpClient, HttpResponse
from homeharvest.core.scrapers.realtor import RealtorScraper
from homeharvest.core.scrapers.realtor.processors import process_property, process_extra_property_details, get_key
from homeharvest.exceptions import AuthenticationError, RateLimitError, HomeHarvestWarning, NetworkError, HTTPStatusError
from homeharvest.utils import process_result


AREA = {"text": "Warren, MI", "area_type": "city", "city": "Warren", "state_code": "MI", "centroid": None}


def make_home(property_id, status="for_sale", **extra):
    home = {
        "property_id": str(property_id),
        "listing_id": "1",
        "href": f"https://www.realtor.com/realestateandhomes-detail/M{property_id}",
        "permalink": None,
        "status": status,
        "list_price": 300000,
        "list_price_min": None,
        "list_price_max": None,
        "list_date": "2026-11-20T10:00:00Z",
        "last_sold_date": None,
        "pending_date": None,
        "last_status_change_date": None,
        "last_update_date": None,
        "flags": {"is_pending": None, "is_contingent": None, "is_new_construction": None},
        "source": {"id": "MLS", "listing_id": "A1"},
        "description": {"beds": 3, "baths_full": 2, "sqft": 1500, "type": "single_family"},
        "location": {
            "address": {
                "line": "1 Main St",
                "street_number": "1",
                "street_name": "Main",
                "street_suffix": "St",
                "street_direction": None,
                "unit": None,
                "city": "Warren",
                "state_code": "MI",
                "postal_code": "48089",
                "coordinate": {"lat": 42.5, "lon": -83.0},
            },
            "county": {"name": "Macomb", "fips_code": "26099"},
            "neighborhoods": None,
        },
    }
    home.update(extra)
    return home


def make_scraper(**kwargs):
    defaults = dict(location="Warren, MI", listing_type=None, return_type=ReturnType.raw, extra_property_data=False)
    defaults.update(kwargs)
    scraper = RealtorScraper(ScraperInput(**defaults))
    scraper._sleep = lambda seconds: None
    scraper.handle_location = lambda: AREA
    return scraper


class FakeResponse:
    def __init__(self, status_code=200, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.headers = headers or {}

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise HTTPStatusError(f"{self.status_code} error", response=self)


# ---------------------------------------------------------------- #143 past_days with several listing types


def test_split_only_when_date_filter_and_several_types():
    assert make_scraper(listing_type=None)._split_listing_types() is None
    assert make_scraper(listing_type=None, last_x_days=1)._split_listing_types() == [
        ListingType.FOR_SALE, ListingType.FOR_RENT, ListingType.SOLD, ListingType.PENDING,
    ]
    assert make_scraper(
        listing_type=[ListingType.SOLD, ListingType.FOR_SALE], date_from="2026-01-01", date_to="2026-02-01"
    )._split_listing_types() == [ListingType.SOLD, ListingType.FOR_SALE]
    assert make_scraper(listing_type=ListingType.SOLD, last_x_days=1)._split_listing_types() is None


def test_each_listing_type_uses_its_own_date_field_and_results_are_deduped():
    scraper = make_scraper(listing_type=None, last_x_days=7)
    queries = []

    def fake_post(query, variables, operation_name):
        queries.append(query)
        if "status: sold" in query:
            results = [make_home(1, "sold", last_sold_date="2026-11-21")]
        elif "or_filters" in query:  #: pending
            results = [make_home(2, "for_sale", pending_date="2026-11-21", flags={"is_pending": True})]
        elif "status: for_rent" in query:
            results = [make_home(3, "for_rent")]
        else:  #: for_sale, also returns the pending home
            results = [make_home(4), make_home(2, "for_sale", pending_date="2026-11-21", flags={"is_pending": True})]
        return {"data": {"homeSearch": {"total": len(results), "count": len(results), "results": results}}}

    scraper._graphql_post = fake_post
    homes = scraper.search()

    assert len(queries) == 4
    by_status = {re.search(r"status: (\w+)", q).group(1) + ("+pending" if "or_filters" in q else ""): q for q in queries}
    assert 'sold_date: { min: "$today-7D" }' in by_status["sold"]
    assert 'list_date: { min: "$today-7D" }' in by_status["for_sale"]
    assert 'list_date: { min: "$today-7D" }' in by_status["for_rent"]
    #: pending dates are filtered client-side, never server-side
    assert "pending_date: {" not in by_status["for_sale+pending"]
    assert "list_date: {" not in by_status["for_sale+pending"]

    ids = [h["property_id"] for h in homes]
    assert sorted(ids) == ["1", "2", "3", "4"]  #: property 2 came back twice, kept once


def test_blocked_listing_type_keeps_earlier_types():
    scraper = make_scraper(listing_type=None, last_x_days=7)

    def fake_post(query, variables, operation_name):
        if "status: sold" in query:
            raise AuthenticationError("Received 403 Forbidden", response=None)
        results = [make_home(len(query) % 1000)]
        return {"data": {"homeSearch": {"total": 1, "count": 1, "results": results}}}

    scraper._graphql_post = fake_post
    with pytest.warns(HomeHarvestWarning, match="sold search failed"):
        homes = scraper.search()
    assert len(homes) >= 1  #: for_sale / for_rent results kept


def test_blocked_first_listing_type_raises():
    scraper = make_scraper(listing_type=None, last_x_days=7)

    def fake_post(query, variables, operation_name):
        raise AuthenticationError("Received 403 Forbidden", response=None)

    scraper._graphql_post = fake_post
    with pytest.raises(AuthenticationError):
        scraper.search()


def test_pending_with_dates_filters_before_fetching_details():
    """The API rejects sort/filter on pending_date: filter client-side, then enrich only the matches."""
    scraper = make_scraper(listing_type=ListingType.PENDING, last_x_days=7, sort_by="pending_date",
                           extra_property_data=True, return_type=ReturnType.pydantic)
    searches, detail_ids = [], []
    recent = "2099-01-01T00:00:00Z"  #: always inside the window
    results = [
        make_home(1, pending_date=recent, flags={"is_pending": True}),
        make_home(2, pending_date="2000-01-01T00:00:00Z", flags={"is_pending": True}),
        make_home(3, last_status_change_date=recent, flags={"is_contingent": True}),
        make_home(4, last_status_change_date="2000-01-01T00:00:00Z", flags={"is_contingent": True}),
    ]

    def fake_post(query, variables, operation_name):
        if operation_name == "GetHomeDetails":
            ids = re.findall(r"home_(\d+):", query)
            detail_ids.extend(ids)
            return {"data": {f"home_{pid}": {"property_id": pid} for pid in ids}}
        searches.append(query)
        return {"data": {"homeSearch": {"total": len(results), "count": len(results),
                                        "results": [dict(r) for r in results]}}}

    scraper._graphql_post = fake_post
    homes = scraper.search()

    assert "field: pending_date" not in searches[0]
    assert sorted(h.property_id for h in homes) == ["1", "3"]
    assert sorted(detail_ids) == ["1", "3"]  #: no details fetched for filtered-out homes


def test_one_item_list_is_a_single_type():
    scraper = make_scraper(listing_type=[ListingType.SOLD], last_x_days=3)
    queries = []

    def fake_post(query, variables, operation_name):
        queries.append(query)
        return {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}}

    scraper._graphql_post = fake_post
    scraper.search()
    assert len(queries) == 1
    assert 'sold_date: { min: "$today-3D" }' in queries[0]


# ---------------------------------------------------------------- extra property details


def test_extra_details_are_fetched_in_small_batches():
    scraper = make_scraper(extra_property_data=True)
    calls = []

    def fake_post(query, variables, operation_name):
        ids = re.findall(r"home_(\d+): home\(property_id: (\d+)\)", query)
        calls.append(len(ids))
        assert "...HomeExtraData" in query and "fragment HomeExtraData on Home" in query
        return {"data": {f"home_{pid}": {"property_id": pid, "taxHistory": [{"year": 2025, "tax": 100}]} for pid, _ in ids}}

    scraper._graphql_post = fake_post
    details = scraper.get_bulk_prop_details([str(i) for i in range(45)])

    assert sorted(calls) == [5, 20, 20]
    assert len(details) == 45


def test_extra_details_errors_are_not_silent():
    scraper = make_scraper(extra_property_data=True)
    scraper._graphql_post = lambda *a: {"errors": [{"message": "parsing error: token limit reached"}]}

    with pytest.warns(HomeHarvestWarning, match="token limit reached"):
        details = scraper.get_bulk_prop_details([str(i) for i in range(30)])
    assert details == {}


def test_extra_details_stop_when_blocked():
    scraper = make_scraper(extra_property_data=True)
    calls = []

    def fake_post(query, variables, operation_name):
        calls.append(1)
        raise AuthenticationError("403", response=None)

    scraper._graphql_post = fake_post
    with pytest.warns(HomeHarvestWarning, match="missing for 60 of 60"):
        scraper.get_bulk_prop_details([str(i) for i in range(60)])
    assert len(calls) == 1  #: no hammering after a 403


def test_extra_details_partial_field_errors_do_not_warn():
    scraper = make_scraper(extra_property_data=True)
    scraper._graphql_post = lambda *a: {
        "data": {"home_1": {"property_id": "1"}},
        "errors": [{"message": "The user aborted a request."}],
    }
    with warnings.catch_warnings():
        warnings.simplefilter("error", HomeHarvestWarning)
        assert scraper.get_bulk_prop_details(["1"]) == {"1": {"property_id": "1"}}


def test_extra_property_data_parameter_is_honored():
    assert make_scraper(extra_property_data=True).extra_property_data is True
    assert make_scraper(extra_property_data=False).extra_property_data is False


# ---------------------------------------------------------------- 429 / 403 resilience


def test_429_is_retried_with_backoff(monkeypatch):
    scraper = make_scraper()
    responses = [
        FakeResponse(429, headers={"Retry-After": "2"}),
        FakeResponse(503),
        FakeResponse(200, {"data": {"ok": True}}),
    ]
    sleeps = []
    scraper._sleep = sleeps.append
    monkeypatch.setattr(scraper.http, "post", lambda *a, **k: responses.pop(0))

    assert scraper._graphql_post("query X { x }", {}, "X") == {"data": {"ok": True}}
    assert len(sleeps) == 2
    assert 2 <= sleeps[0] <= 3  #: honors Retry-After (+ jitter)


def test_429_gives_up_with_rate_limit_error(monkeypatch):
    scraper = make_scraper()
    monkeypatch.setattr(scraper.http, "post", lambda *a, **k: FakeResponse(429))
    with pytest.raises(RateLimitError):
        scraper._graphql_post("query X { x }", {}, "X")


def test_backoff_grows_and_is_capped():
    scraper = make_scraper()
    for attempt in range(10):
        delay = scraper._backoff_seconds(attempt)
        cap = min(scraper.BACKOFF_CAP, scraper.BACKOFF_BASE * 2 ** attempt)
        assert cap / 2 <= delay <= cap


@pytest.mark.parametrize("parallel", [True, False])
def test_403_mid_search_keeps_fetched_pages(parallel):
    scraper = make_scraper(listing_type=ListingType.FOR_SALE, parallel=parallel)

    def fake_general_search(variables, search_type, finish=True):
        offset = variables["offset"]
        if offset >= 400:
            raise AuthenticationError("Received 403 Forbidden", response=None)
        return {"total": 1000, "properties": [make_home(offset + i) for i in range(200)]}

    scraper.general_search = fake_general_search
    with pytest.warns(HomeHarvestWarning, match="403"):
        homes = scraper.search()

    assert len(homes) == 400
    assert [h["property_id"] for h in homes[:3]] == ["0", "1", "2"]


def test_page_fan_out_is_polite():
    assert RealtorScraper.MAX_PAGE_WORKERS <= 4
    #: pages and detail batches together never have more than 4 requests in flight (same as 0.9.0)
    assert HttpClient().max_in_flight <= 4


def test_network_errors_are_retried_then_raised(monkeypatch):
    scraper = make_scraper()
    calls = []

    def flaky(*a, **k):
        calls.append(1)
        if len(calls) <= 2:
            raise NetworkError("ReadError: connection reset")
        return FakeResponse(200, {"data": {"ok": True}})

    monkeypatch.setattr(scraper.http, "post", flaky)
    assert scraper._graphql_post("query X { x }", {}, "X") == {"data": {"ok": True}}
    assert len(calls) == 3

    def down(*a, **k):
        calls.append(1)
        raise NetworkError("ConnectError: down")

    calls.clear()
    monkeypatch.setattr(scraper.http, "post", down)
    with pytest.raises(NetworkError):
        scraper._graphql_post("query X { x }", {}, "X")
    assert len(calls) == 1 + RealtorScraper.NETWORK_RETRIES


@pytest.mark.parametrize("parallel", [True, False])
def test_network_error_mid_search_keeps_fetched_pages(parallel):
    scraper = make_scraper(listing_type=ListingType.FOR_SALE, parallel=parallel)

    def fake_general_search(variables, search_type, finish=True):
        offset = variables["offset"]
        if offset >= 400:
            raise NetworkError("ReadTimeout")
        return {"total": 1000, "properties": [make_home(offset + i) for i in range(200)]}

    scraper.general_search = fake_general_search
    with pytest.warns(HomeHarvestWarning, match="NetworkError"):
        homes = scraper.search()
    assert len(homes) == 400


def _detail_fake(log, delay=0.02):
    """Fake _graphql_post for detail batches that records how many run at once."""
    state = {"now": 0, "max": 0}
    lock = threading.Lock()

    def fake_post(query, variables, operation_name):
        ids = [pid for pid, _ in re.findall(r"home_(\d+): home\(property_id: (\d+)\)", query)]
        with lock:
            state["now"] += 1
            state["max"] = max(state["max"], state["now"])
            log.append(("start", ids[0]))
        time.sleep(delay)
        with lock:
            state["now"] -= 1
            log.append(("end", ids[0]))
        return {"data": {f"home_{pid}": {"property_id": pid, "taxHistory": [{"year": 2025, "tax": 1}]} for pid in ids}}

    return fake_post, state


def test_detail_batches_run_concurrently_but_bounded():
    scraper = make_scraper(extra_property_data=True)
    log = []
    scraper._graphql_post, state = _detail_fake(log)
    details = scraper.get_bulk_prop_details([str(i) for i in range(200)])

    assert len(details) == 200
    assert 1 < state["max"] <= RealtorScraper.DETAIL_WORKERS
    assert log[:2] == [("start", "0"), ("end", "0")]  #: the first batch goes alone (a 403 costs 1 request)


def test_detail_batches_are_sequential_when_parallel_is_off():
    scraper = make_scraper(extra_property_data=True, parallel=False)
    scraper._graphql_post, state = _detail_fake([], delay=0.001)
    assert len(scraper.get_bulk_prop_details([str(i) for i in range(100)])) == 100
    assert state["max"] == 1


def test_first_page_details_overlap_later_pages():
    scraper = make_scraper(listing_type=ListingType.FOR_SALE, extra_property_data=True, limit=400)
    events = []
    detail_post, _ = _detail_fake(events, delay=0.05)

    def fake_post(query, variables, operation_name):
        if operation_name == "GetHomeSearch":
            offset = variables["offset"]
            events.append(("page", offset))
            results = [make_home(offset + i) for i in range(200)]
            return {"data": {"homeSearch": {"total": 400, "count": 200, "results": results}}}
        return detail_post(query, variables, operation_name)

    scraper._graphql_post = fake_post
    homes = scraper.search()

    assert [h["property_id"] for h in homes] == [str(i) for i in range(400)]  #: API order kept
    assert all(h.get("taxHistory") for h in homes)  #: every home got its details
    #: page 2 was requested before page 1's last detail batch finished
    assert events.index(("page", 200)) < events.index(("end", "180"))


def test_http_client_caps_requests_in_flight():
    client = HttpClient(max_in_flight=3)
    state = {"now": 0, "max": 0}
    lock = threading.Lock()

    async def fake_post(self, http, url, data, headers, fresh):
        with lock:
            state["now"] += 1
            state["max"] = max(state["max"], state["now"])
        await asyncio.sleep(0.02)
        with lock:
            state["now"] -= 1
        return HttpResponse(200, {}, b'{"ok": true}')

    client._post = fake_post.__get__(client)
    try:
        threads = [threading.Thread(target=client.post, args=("https://x",), kwargs={"data": "{}"}) for _ in range(12)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    finally:
        client.close()
    assert state["max"] == 3


def test_http_client_with_proxy_opens_a_connection_per_request():
    assert HttpClient().reuse_connections is True
    assert HttpClient(proxy="http://user:pass@127.0.0.1:8080").reuse_connections is False


def test_proxy_without_scheme_is_http():
    assert HttpClient(proxy="127.0.0.1:8080").proxy == "http://127.0.0.1:8080"
    assert HttpClient(proxy="user:pass@127.0.0.1:8080").proxy == "http://user:pass@127.0.0.1:8080"
    assert HttpClient(proxy="socks5://127.0.0.1:1080").proxy == "socks5://127.0.0.1:1080"


def test_http_errors_become_network_errors():
    import httpx2

    client = HttpClient()

    async def broken(self, http, url, data, headers, fresh):
        raise httpx2.DecodingError("bad gzip")

    client._post = broken.__get__(client)
    try:
        with pytest.raises(NetworkError, match="DecodingError"):
            client.post("https://x", data="{}")
    finally:
        client.close()


def test_429_pauses_other_requests(monkeypatch):
    scraper = make_scraper()
    responses = [FakeResponse(429, headers={"Retry-After": "5"}), FakeResponse(200, {"data": {}})]
    monkeypatch.setattr(scraper.http, "post", lambda *a, **k: responses.pop(0))
    scraper._graphql_post("query X { x }", {}, "X")
    assert scraper.http.pause_remaining() > 4  #: other threads wait before sending


# ---------------------------------------------------------------- open houses


def test_open_house_filter():
    assert make_scraper()._open_house_param() == ""
    assert make_scraper(open_house=True)._open_house_param() == 'open_house: { min: "$today" }'
    assert (
        make_scraper(open_house_from="2026-11-28", open_house_to="2026-11-29")._open_house_param()
        == 'open_house: { min: "2026-11-28", max: "2026-11-30" }'  #: the API's max is exclusive
    )
    assert make_scraper(open_house_to="2026-11-29")._open_house_param() == 'open_house: { min: "$today", max: "2026-11-30" }'


# ---------------------------------------------------------------- parsing of new fields


def _process(home, extra=True):
    return process_property(home, False, extra, False, ListingType.SOLD, get_key, process_extra_property_details)


def test_sold_list_date_after_sold_date_is_recovered_from_history():
    """#159: the sold record's list_date is the record creation time, after the sale."""
    home = make_home(
        1, "sold",
        list_date="2026-09-04T19:02:31Z",
        last_sold_date="2026-06-30",
        last_status_change_date="2026-09-04T19:02:31Z",
        source={"id": "BEFL", "listing_id": "F10543474"},
        property_history=[
            {"date": "2026-06-30", "event_name": "Sold", "price": 540000, "source_listing_id": "F10543474"},
            {"date": "2026-02-17", "event_name": "Price Changed", "price": 609000, "source_listing_id": "F10543474"},
            {"date": "2026-01-26", "event_name": "Listed", "price": 649000, "source_listing_id": "F10543474"},
            {"date": "2024-09-24", "event_name": "Listed for rent", "price": 3800, "source_listing_id": "F1"},
        ],
    )
    prop = _process(home)
    assert prop.list_date.date().isoformat() == "2026-01-26"
    assert prop.days_on_mls == (prop.last_sold_date.date() - prop.list_date.date()).days
    assert prop.original_list_price == 649000
    assert len(prop.property_history) == 4


def test_sold_list_date_after_sold_date_without_history_is_dropped():
    home = make_home(1, "sold", list_date="2026-08-12T07:12:10Z", last_sold_date="2025-12-31")
    prop = _process(home, extra=False)
    assert prop.list_date is None
    assert prop.days_on_mls is None


def test_price_change_fields():
    home = make_home(1, "for_sale", list_price=650000, last_price_change_amount=-29000.0,
                     last_price_change_date="2026-09-11T18:17:53.607Z", price_reduced_amount=29000.0)
    prop = _process(home, extra=False)
    assert prop.previous_list_price == 679000
    assert prop.last_price_change_amount == -29000
    assert prop.price_reduced_amount == 29000


def test_buyer_agent_median_rent_and_insurance():
    home = make_home(
        1, "sold", last_sold_date="2026-11-10", list_date="2026-07-23T00:00:00Z",
        buyers=[{
            "type": "buyer", "name": "Pat Buyer", "email": "pat@example.com", "fulfillment_id": "123",
            "phones": [{"number": "5550100", "type": "Mobile", "primary": True}],
            "office": {"name": "Buyer Office"}, "broker": {"name": "Buyer Broker"},
        }],
        mortgage={
            "insurance_rate": 0.0099, "property_tax_rate": 0.0155,
            "estimate": {"monthly_payment_details": [{"type": "home_insurance", "amount": 606}]},
        },
    )
    home["location"]["neighborhoods"] = [
        {"name": "Far North Dallas", "geo_statistics": {"housing_market": {"median_rent_price": 1390}}}
    ]
    home["location"]["postal_code"] = {"geo_statistics": {"housing_market": {"median_rent_price": 1210.0}}}

    prop = _process(home)
    assert prop.advertisers.buyer_agent.name == "Pat Buyer"
    assert prop.advertisers.buyer_office.name == "Buyer Office"
    assert prop.neighborhood_median_rent == 1390
    assert prop.zip_median_rent == 1210
    assert prop.insurance_rate == 0.0099
    assert prop.monthly_home_insurance == 606

    row = process_result(prop).iloc[0]
    assert row["buyer_agent_email"] == "pat@example.com"
    assert row["buyer_broker_name"] == "Buyer Broker"
    assert row["zip_median_rent"] == 1210


def test_one_dataframe_matches_concatenating_one_frame_per_home():
    """properties_to_dataframe must give the same values and dtypes as the 0.9.0 per-row concat."""
    import pandas as pd
    from homeharvest.utils import properties_to_dataframe, ordered_properties

    homes = [
        make_home(1, "sold", last_sold_date="2026-11-10", list_date="2026-07-23T00:00:00Z", hoa={"fee": 120}),
        make_home(2, "for_sale", description={"beds": None, "baths_full": 1, "sqft": 900, "type": "condos"}),
        make_home(3, "for_sale", last_price_change_amount=-1000.0, list_price=None),
        make_home(4, "for_rent", open_houses=[{"start_date": "2026-11-28T15:00:00Z", "end_date": "2026-11-28T17:00:00Z"}]),
    ]
    props = [_process(home, extra=False) for home in homes]

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        old = pd.concat([process_result(p) for p in props], ignore_index=True)[ordered_properties]
    new = properties_to_dataframe(props)

    pd.testing.assert_frame_equal(new, old)
    assert properties_to_dataframe([]).empty


def test_homes_with_field_errors_are_fetched_again_once():
    """'The user aborted a request.' leaves a field empty for some homes: ask again for just those."""
    scraper = make_scraper(extra_property_data=True)
    calls = []

    def fake_post(query, variables, operation_name):
        ids = [pid for pid, _ in re.findall(r"home_(\d+): home\(property_id: (\d+)\)", query)]
        calls.append(ids)
        if len(calls) == 1:  #: first pass: homes 2 and 3 lose property_history
            return {
                "data": {f"home_{pid}": {"property_id": pid, "property_history": None if pid in "23" else [{"event_name": "Sold"}]} for pid in ids},
                "errors": [
                    {"message": "The user aborted a request.", "path": ["home_2", "property_history"]},
                    {"message": "The user aborted a request.", "path": ["home_3", "property_history"]},
                ],
            }
        #: retry: home 2 comes back whole, home 3 fails again
        return {
            "data": {f"home_{pid}": {"property_id": pid, "property_history": None if pid == "3" else [{"event_name": "Sold"}]} for pid in ids},
            "errors": [{"message": "The user aborted a request.", "path": ["home_3", "property_history"]}],
        }

    scraper._graphql_post = fake_post
    details = scraper.get_bulk_prop_details(["1", "2", "3"])

    assert calls == [["1", "2", "3"], ["2", "3"]]  #: one retry, only for the homes with errors
    assert details["2"]["property_history"] == [{"event_name": "Sold"}]
    assert details["3"]["property_history"] is None  #: still bad: the first copy is kept


# ---------------------------------------------------------------- Pyodide / Cloudflare Python Workers (fetch, no threads)


def test_headers_are_case_insensitive():
    from homeharvest.core.scrapers.http import Headers

    headers = Headers({"retry-after": "3", "Content-Type": "application/json"})
    assert headers.get("Retry-After") == "3"
    assert headers["CONTENT-TYPE"] == "application/json"
    assert "Content-Type" in headers and headers.get("missing") is None


def test_inline_executor_runs_in_order_without_threads():
    from concurrent.futures import as_completed
    from homeharvest.core.scrapers.runtime import InlineExecutor

    calls = []
    with InlineExecutor() as executor:
        futures = [executor.submit(calls.append, n) for n in range(3)]
        failed = executor.submit(lambda: 1 / 0)
        assert list(executor.map(lambda n: n * 2, [1, 2])) == [2, 4]
    assert calls == [0, 1, 2]
    assert len(list(as_completed(futures))) == 3
    with pytest.raises(ZeroDivisionError):
        failed.result()


def test_fetch_transport_skips_the_http_thread():
    from homeharvest.core.scrapers.http import FetchTransport

    sent = []

    async def fake_fetch(url, *, method, headers, body, timeout):
        sent.append((url, method, body, timeout))
        return HttpResponse(200, {}, b'{"ok": true}', url=url)

    client = HttpClient(timeout=7, transport=FetchTransport(timeout=7, fetch=fake_fetch, run_sync=asyncio.run))
    assert client.post("https://x", data="{}").json() == {"ok": True}
    assert client._thread is None and client._client is None
    assert sent == [("https://x", "POST", "{}", 7)]
    client.close()


@pytest.fixture
def pyodide(monkeypatch):
    """Pretend to be Pyodide: no threads, no httpx2, fetch + run_sync (JSPI) for HTTP."""
    import sys
    import types

    import homeharvest.core.scrapers as scrapers
    from homeharvest.core.scrapers import http, runtime

    for module in (runtime, http, scrapers):
        monkeypatch.setattr(module, "IN_PYODIDE", True)

    ffi = types.ModuleType("pyodide.ffi")
    ffi.can_run_sync = lambda: True
    ffi.run_sync = asyncio.run
    monkeypatch.setitem(sys.modules, "pyodide", types.ModuleType("pyodide"))
    monkeypatch.setitem(sys.modules, "pyodide.ffi", ffi)

    def no_threads(self):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Thread, "start", no_threads)

    requests = []
    replies = []

    async def fake_fetch(url, *, method, headers, body, timeout):
        requests.append(json.loads(body))
        status, payload = replies.pop(0)
        return HttpResponse(status, http.Headers({"retry-after": "0"}), json.dumps(payload).encode(), url=url)

    monkeypatch.setattr(http, "js_fetch", fake_fetch)
    return types.SimpleNamespace(requests=requests, replies=replies)


def test_scrape_property_under_pyodide_uses_fetch_and_no_threads(pyodide):
    from homeharvest import scrape_property

    geo = {"text": "Austin, TX", "geo": {"area_type": "city", "city": "Austin", "state_code": "TX"}}
    homes = [
        make_home(n, open_houses=[{"start_date": "2026-11-28T11:00:00", "end_date": "2026-11-28T13:00:00"}])
        for n in (1, 2)
    ]
    pyodide.replies.extend([
        (429, {}),  #: retried after a (JS timer) sleep
        (200, {"data": {"search_suggestions": {"geo_results": [geo]}}}),
        (200, {"data": {"homeSearch": {"total": 2, "count": 2, "results": homes}}}),
    ])

    results = scrape_property(
        "Austin, TX", listing_type="for_sale", open_house_from="2026-11-28", open_house_to="2026-11-29",
        return_type="pydantic", extra_property_data=False,
    )

    assert [home.property_id for home in results] == ["1", "2"]
    assert results[0].open_houses
    assert [r["operationName"] for r in pyodide.requests] == ["Search_suggestions", "Search_suggestions", "GetHomeSearch"]
    assert 'open_house: { min: "2026-11-28", max: "2026-11-30" }' in pyodide.requests[-1]["query"]


def test_proxies_are_refused_under_pyodide(pyodide):
    with pytest.raises(ValueError, match="Pyodide"):
        HttpClient(proxy="http://127.0.0.1:8080")


# ---------------------------------------------------------------- live SearchHome fields & bugfixes


def test_search_query_includes_live_fields_and_excludes_null_only_fields():
    from homeharvest.core.scrapers.realtor.queries import SEARCH_HOMES_DATA

    desc_block = re.search(r"(?m)^    description\s*\{([^}]+)\}", SEARCH_HOMES_DATA).group(1)
    flags_block = re.search(r"flags\s*\{([^}]+)\}", SEARCH_HOMES_DATA).group(1)
    source_block = re.search(r"source\s*\{([^}]+)\}", SEARCH_HOMES_DATA).group(1)
    tax_block = re.search(r"tax_record\s*\{([^}]+)\}", SEARCH_HOMES_DATA).group(1)

    for field in ("sold_price", "sub_type", "styles", "baths_3qtr"):
        assert re.search(rf"\b{field}\b", desc_block), f"missing description.{field}"
    for field in (
        "is_foreclosure",
        "is_short_sale",
        "is_coming_soon",
        "is_garage_present",
        "is_price_reduced",
        "is_usda_eligible",
    ):
        assert re.search(rf"\b{field}\b", flags_block), f"missing flags.{field}"
    for field in ("name", "type", "contract_date"):
        assert re.search(rf"\b{field}\b", source_block), f"missing source.{field}"
    for token in (
        "historic_fee",
        "street_post_direction",
        "street_view_url",
        "listing_key",
        "when_indexed",
        "matterport",
        "price_reduced_date",
        "other_listings",
    ):
        assert re.search(rf"\b{token}\b", SEARCH_HOMES_DATA), f"missing {token}"

    # Verified null-only fields must stay excluded
    assert not re.search(r"\bdays_on_market\b", SEARCH_HOMES_DATA)
    assert not re.search(r"\bdays_on_mls\b", source_block)
    assert not re.search(r"\baccuracy\b", SEARCH_HOMES_DATA)
    assert not re.search(r"\bowner\b", tax_block)
    assert not re.search(r"\bdescription\b", tax_block)


def test_homes_data_and_search_homes_data_match_introspection_schema():
    import json
    from pathlib import Path
    from homeharvest.core.scrapers.realtor import queries

    # Dead/unreferenced module-level market trends constants removed
    assert not hasattr(queries, "GEO_MARKET_TRENDS_QUERY")
    assert not hasattr(queries, "MARKET_TRENDS_BATCH_QUERY")

    # SearchHome-only fields must be in SEARCH_HOMES_DATA and absent from HOMES_DATA
    home_desc = re.search(r"(?m)^    description\s*\{([^}]+)\}", queries.HOMES_DATA).group(1)
    search_desc = re.search(r"(?m)^    description\s*\{([^}]+)\}", queries.SEARCH_HOMES_DATA).group(1)
    assert re.search(r"\bsold_price\b", search_desc)
    assert not re.search(r"\bsold_price\b", home_desc)
    for field in ("when_indexed", "price_reduced_date", "matterport"):
        assert re.search(rf"\b{field}\b", queries.SEARCH_HOMES_DATA), f"missing {field} in SEARCH_HOMES_DATA"
        assert not re.search(rf"\b{field}\b", queries.HOMES_DATA), f"unexpected {field} in HOMES_DATA"

    # Full recursive validation of field names and scalar-vs-object kinds against introspection.json
    introspection_path = Path(__file__).resolve().parent.parent / "homeharvest/core/scrapers/realtor/introspection.json"
    schema = json.loads(introspection_path.read_text(encoding="utf-8"))["data"]["__schema"]
    types = {t["name"]: t for t in schema["types"]}

    def unwrap(gql_type: dict) -> dict:
        while gql_type.get("ofType"):
            gql_type = gql_type["ofType"]
        return gql_type

    def parse_selection(text: str, pos: int = 0):
        fields = []
        length = len(text)
        while pos < length:
            while pos < length and text[pos] in " \t\n\r,":
                pos += 1
            if pos >= length or text[pos] == "}":
                return fields, pos + 1
            match = re.match(r"([A-Za-z_][A-Za-z0-9_]*)(?:\s*:\s*([A-Za-z_][A-Za-z0-9_]*))?", text[pos:])
            assert match, f"unexpected GraphQL token at {pos}: {text[pos:pos + 40]!r}"
            field_name = match.group(2) or match.group(1)
            pos += match.end()
            while pos < length and text[pos] in " \t\n\r":
                pos += 1
            if pos < length and text[pos] == "(":
                depth = 1
                pos += 1
                while pos < length and depth:
                    if text[pos] == "(":
                        depth += 1
                    elif text[pos] == ")":
                        depth -= 1
                    pos += 1
                while pos < length and text[pos] in " \t\n\r":
                    pos += 1
            sub = None
            if pos < length and text[pos] == "{":
                sub, pos = parse_selection(text, pos + 1)
            fields.append((field_name, sub))
        return fields, pos

    def validate(fields, type_name: str, path: str) -> list[str]:
        type_fields = {f["name"]: f for f in (types[type_name].get("fields") or [])}
        errors: list[str] = []
        for name, sub in fields:
            if name not in type_fields:
                errors.append(f"{path}.{name} does not exist on {type_name}")
                continue
            leaf = unwrap(type_fields[name]["type"])
            if leaf["kind"] in ("OBJECT", "INTERFACE", "UNION"):
                if sub is None:
                    errors.append(f"{path}.{name} ({leaf['name']}) requires a subfield selection")
                else:
                    errors.extend(validate(sub, leaf["name"], f"{path}.{name}"))
            elif sub is not None:
                errors.append(f"{path}.{name} ({leaf['name']}) must not select subfields")
        return errors

    for label, selection_text, root_type in (
        ("HOMES_DATA", queries.HOMES_DATA, "Home"),
        ("SEARCH_HOMES_DATA", queries.SEARCH_HOMES_DATA, "SearchHome"),
    ):
        stripped = selection_text.strip()
        assert stripped.startswith("{")
        parsed, _ = parse_selection(stripped, 1)
        errors = validate(parsed, root_type, root_type)
        assert errors == [], f"{label} schema errors against {root_type}: {errors}"


def test_process_property_maps_bugfixes_floats_and_live_search_fields():
    home = make_home(
        901,
        status="sold",
        last_sold_price=None,
        last_sold_date="2026-06-25",
        listing_key="abc123",
        when_indexed="2026-12-09T00:58:51.320Z",
        price_reduced_date="2026-05-01T12:00:00Z",
        matterport=True,
        hoa={"fee": 29.5, "historic_fee": True},
        source={
            "id": "MLS1",
            "listing_id": "1000001",
            "name": "ExampleMLS",
            "type": "mls",
            "contract_date": "2026-06-03",
        },
        flags={
            "is_pending": False,
            "is_contingent": False,
            "is_new_construction": False,
            "is_foreclosure": True,
            "is_short_sale": False,
            "is_coming_soon": False,
            "is_garage_present": True,
            "is_price_reduced": True,
            "is_usda_eligible": True,
        },
        description={
            "beds": 3,
            "baths_full": 2,
            "baths_3qtr": 1,
            "sqft": 1300,
            "type": "single_family",
            "sub_type": "single_family",
            "styles": ["contemporary"],
            "sold_price": 237000.5,
        },
        other_listings={"rdc": [{"listing_id": "1000001", "status": "sold"}]},
    )
    home["location"]["address"]["street_post_direction"] = "NE"
    home["location"]["street_view_url"] = "https://maps.googleapis.com/maps/api/streetview?x=1"
    prop = process_property(home)
    assert prop.description.sold_price == 237000
    assert prop.hoa_fee == 30
    assert prop.description.sub_type == "single_family"
    assert prop.description.styles == ["contemporary"]
    assert prop.description.baths_3qtr == 1
    assert prop.flags.is_foreclosure is True
    assert prop.flags.is_short_sale is False
    assert prop.flags.is_coming_soon is False
    assert prop.flags.is_garage_present is True
    assert prop.flags.is_price_reduced is True
    assert prop.flags.is_usda_eligible is True
    assert prop.mls_name == "ExampleMLS"
    assert prop.source_type == "mls"
    assert prop.contract_date.strftime("%Y-%m-%d") == "2026-06-03"
    assert prop.when_indexed.strftime("%Y-%m-%d") == "2026-12-09"
    assert prop.price_reduced_date.strftime("%Y-%m-%d") == "2026-05-01"
    assert prop.hoa_historic_fee is True
    assert prop.address.street_post_direction == "NE"
    assert prop.address.street.endswith("NE")
    assert prop.street_view_url == "https://maps.googleapis.com/maps/api/streetview?x=1"
    assert prop.listing_key == "abc123"
    assert prop.matterport is True
    assert prop.other_listings == [{"listing_id": "1000001", "status": "sold"}]


def test_to_int_and_parse_datetime_shared_in_parsers_and_edge_cases():
    from homeharvest.core.scrapers.realtor import parsers, processors

    assert processors._to_int is parsers._to_int
    assert processors._parse_datetime is parsers._parse_datetime

    _to_int = parsers._to_int
    assert _to_int(None) is None
    assert _to_int(True) is None
    assert _to_int(False) is None
    assert _to_int(0) == 0
    assert _to_int(42) == 42
    assert _to_int(237000.5) == 237000
    assert _to_int(237000.6) == 237001
    assert _to_int(29.5) == 30
    assert _to_int(1899.6) == 1900
    assert _to_int(-29000.0) == -29000
    assert _to_int("$4,250.50") == 4250
    assert _to_int("$4,250.60") == 4251
    assert _to_int("  $1,200 ") == 1200
    assert _to_int("") is None
    assert _to_int("not-a-number") is None
    assert _to_int(float("nan")) is None
    assert _to_int(float("inf")) is None
    assert _to_int(float("-inf")) is None
    assert _to_int("1e400") is None


def test_parse_description_handles_missing_list_price_key():
    from homeharvest.core.scrapers.realtor.parsers import parse_description

    desc = parse_description({"description": {"sold_price": 250000.5, "baths_3qtr": "2"}})
    assert desc.sold_price == 250000
    assert desc.baths_3qtr == 2

    desc_none = parse_description({"description": {"sold_price": None}})
    assert desc_none.sold_price is None


def test_parse_details_extracts_mls_fields():
    from homeharvest import ParsedDetails
    from homeharvest.core.scrapers.realtor.parsers import parse_details

    details = [
        {
            "parent_category": "Listing",
            "category": "Other Property Info",
            "text": [
                "Annual Tax Amount: 3178",
                "Tax Year: 2025",
                "Parcel Number: 001-234-567",
                "Subdivision: Oak Ridge",
                "Property Subtype: Single Family Residence",
            ],
        },
        {
            "parent_category": "Listing",
            "category": "Agent Only Data",
            "text": [
                "Days on Market: 12",
                "Purchase Contract Date: 2026-06-15",
                "Sale Date: 2026-06-25 00:00:00.000",
            ],
        },
        {
            "parent_category": "Listing",
            "category": "Private Data",
            "text": [
                "Original List Price: 229999",
                "Cumulative Days On Market: 15",
            ],
        },
        {
            "parent_category": "Features",
            "category": "Building and Construction",
            "text": [
                "Building Area Source: Public Records",
                "Construction Materials: Vinyl Siding",
                "Foundation Details: Slab",
                "Roof: Shingle",
                "Architectural Style: Traditional",
                "Property Condition: Resale",
            ],
        },
        {
            "parent_category": "Interior",
            "category": "Heating and Cooling",
            "text": [
                "Heating Features: Central",
                "Cooling Features: Ceiling Fan(s), Central Air",
                "Number of Fireplaces: 1",
            ],
        },
        {
            "parent_category": "Interior",
            "category": "Interior Features",
            "text": ["Recessed Lighting", "Flooring: Hardwood"],
        },
        {
            "parent_category": "Exterior",
            "category": "Land Info",
            "text": ["Land Lease: Yes", "Lot Size Source: Public Records"],
        },
        {"parent_category": "Exterior", "category": "Home Features", "text": ["View: Trees/Woods"]},
        {
            "parent_category": "Features",
            "category": "Utilities",
            "text": ["Sewer: Public Sewer", "Water Source: Public"],
        },
        {
            "parent_category": "Community",
            "category": "School Information",
            "text": [
                "Elementary School: Oak Elementary",
                "Middle School: Central Middle",
                "High School: Lincoln High",
            ],
        },
    ]
    parsed = parse_details(details)
    assert isinstance(parsed, ParsedDetails)
    assert parsed.annual_tax_amount == 3178
    assert parsed.tax_year == 2025
    assert parsed.parcel_number == "001-234-567"
    assert parsed.purchase_contract_date.strftime("%Y-%m-%d") == "2026-06-15"
    assert parsed.original_list_price == 229999
    assert parsed.mls_days_on_market == 12
    assert parsed.cumulative_days_on_market == 15
    assert parsed.architectural_style == "Traditional"
    assert parsed.construction_materials == "Vinyl Siding"
    assert parsed.roof == "Shingle"
    assert parsed.foundation == "Slab"
    assert parsed.heating == "Central"
    assert parsed.cooling == "Ceiling Fan(s), Central Air"
    assert parsed.flooring == "Hardwood"
    assert parsed.fireplaces == 1
    assert parsed.building_area_source == "Public Records"
    assert parsed.lot_size_source == "Public Records"
    assert parsed.property_condition == "Resale"
    assert parsed.property_subtype == "Single Family Residence"
    assert parsed.water_source == "Public"
    assert parsed.sewer == "Public Sewer"
    assert parsed.view == "Trees/Woods"
    assert parsed.subdivision == "Oak Ridge"
    assert parsed.land_lease is True
    assert (parsed.elementary_school, parsed.middle_school, parsed.high_school) == (
        "Oak Elementary",
        "Central Middle",
        "Lincoln High",
    )


def test_parse_details_handles_malformed_lines_synonyms_and_false_booleans():
    from copy import deepcopy
    from homeharvest.core.scrapers.realtor.parsers import parse_details

    assert parse_details(None) is None
    assert parse_details([]) is None
    assert parse_details([{"category": "Other", "text": ["Dishwasher"]}]) is None
    assert (
        parse_details(
            [
                None,
                "not-a-dict",
                {"category": "Other", "text": None},
                {"text": "not-a-list"},
                {"text": [123, " : ", "Roof:   "]},
            ]
        )
        is None
    )

    # A single False boolean must still return a ParsedDetails object (is not None check)
    only_false = parse_details([{"category": "Land Info", "text": ["Land Lease: No"]}])
    assert only_false is not None and only_false.land_lease is False

    details = [
        {
            "category": "Other",
            "text": [
                "Dishwasher",
                "Tax Annual Amount: $4,250.50",
                "Roofing: Metal",
                "Tax Parcel Letter: 12-34-56",
                "Purchase Contract Date: 2026-06-15 14:30:00.000",
                "Number of Fireplaces: unknown",
                "Land Lease: No",
            ],
        }
    ]
    snapshot = deepcopy(details)
    parsed = parse_details(details)
    assert details == snapshot  # raw details preserved untouched
    assert parsed.annual_tax_amount == 4250
    assert parsed.roof == "Metal"
    assert parsed.parcel_number == "12-34-56"
    assert parsed.purchase_contract_date.strftime("%Y-%m-%d %H:%M:%S") == "2026-06-15 14:30:00"
    assert parsed.fireplaces is None
    assert parsed.land_lease is False


def test_parse_details_synonyms_precedence_and_normalization():
    from datetime import datetime, timezone
    from homeharvest.core.scrapers.realtor.parsers import _parse_datetime, parse_details

    # _parse_datetime guards: datetime input, non-str input, whitespace, space-separated timestamp
    dt_aware = datetime(2026, 6, 15, 14, 30, tzinfo=timezone.utc)
    assert _parse_datetime(dt_aware) == datetime(2026, 6, 15, 14, 30)
    assert _parse_datetime(12345) is None
    assert _parse_datetime("   ") is None
    assert _parse_datetime(" 2026-06-15 14:30:00.000 ") == datetime(2026, 6, 15, 14, 30)

    # First valid parsed value wins; earlier unparseable entry does not block later valid synonym;
    # extra whitespace in key is collapsed; colons in value are preserved via split(":", 1)
    details = [
        {
            "text": [
                "Number of Fireplaces: unknown",
                "  Fireplaces : 2 ",
                "DOM: 7",
                "Days on Market: 99",
                "CDOM: 14",
                "APN: APN-001",
                "Foundation: Crawl Space",
                "Heating: Forced Air",
                "Cooling: Central",
                "Source Neighborhood: Oakridge",
                "Land Lease: 1",
            ]
        },
        {
            "text": [
                "Land Lease: false",
                "Elementary School: Time: 8:00 AM",
            ]
        },
    ]
    parsed = parse_details(details)
    assert parsed is not None
    assert parsed.fireplaces == 2
    assert parsed.mls_days_on_market == 7
    assert parsed.cumulative_days_on_market == 14
    assert parsed.parcel_number == "APN-001"
    assert parsed.foundation == "Crawl Space"
    assert parsed.heating == "Forced Air"
    assert parsed.cooling == "Central"
    assert parsed.subdivision == "Oakridge"
    assert parsed.land_lease is True
    assert parsed.elementary_school == "Time: 8:00 AM"

    # Unparseable non-ISO dates / suffixed numbers / N/A strings fail safely without crashing
    edge_details = [
        {
            "text": [
                "Days on Market: 12 days",
                "Annual Tax Amount: N/A",
                "Purchase Contract Date: 06/15/2026",
                "Land Lease: N/A",
                "Roof: N/A",
            ]
        }
    ]
    edge_parsed = parse_details(edge_details)
    assert edge_parsed is not None
    assert edge_parsed.mls_days_on_market is None
    assert edge_parsed.annual_tax_amount is None
    assert edge_parsed.purchase_contract_date is None
    assert edge_parsed.land_lease is None
    assert edge_parsed.roof == "N/A"


def test_details_fallbacks_precedence_and_issue159_dom_preservation():
    from datetime import datetime

    home = make_home(
        902,
        status="sold",
        last_sold_date="2026-06-25",
        list_date="2026-07-01T12:00:00Z",  # #159: list_date > sold_date
        source={"id": "MLS1", "listing_id": "1000001", "name": "ExampleMLS", "contract_date": "2026-06-03"},
        tax_record={"apn": None, "tax_parcel_id": None},
        details=[
            {
                "category": "Other Property Info",
                "text": [
                    "Annual Tax Amount: 3178",
                    "Tax Year: 2025",
                    "Parcel Number: 001-234-567",
                    "Subdivision: Oak Ridge",
                ],
            },
            {"category": "Agent Only Data", "text": ["Days on Market: 12", "Purchase Contract Date: 2026-06-15"]},
            {"category": "Private Data", "text": ["Original List Price: 229999"]},
            {
                "category": "School Information",
                "text": ["Elementary School: Oak Elementary", "High School: Lincoln High"],
            },
        ],
    )
    prop = process_property(home, extra_property_data=False)
    assert prop.parsed_details is not None
    assert prop.tax == 3178
    assert prop.original_list_price == 229999
    assert prop.parcel_number == "001-234-567"
    assert prop.days_on_mls == 12  # preserved even though list_date > last_sold_date (#159)
    assert prop.list_date is None
    assert prop.contract_date.strftime("%Y-%m-%d") == "2026-06-15"
    assert prop.nearby_schools is None  # school names stay on parsed_details, not mixed into districts

    # tax_record.apn wins over parsed_details.parcel_number; extra_property_data wins for tax/original_list_price
    home_apn = dict(home, tax_record={"apn": "APN-FROM-TAX"})
    prop_with_extra = process_property(
        home_apn,
        extra_property_data=True,
        process_extra_property_details_func=lambda _: {
            "tax": 4000,
            "original_list_price": 235000,
            "schools": ["District A"],
            "listing_start_date": datetime(2026, 6, 1),
        },
    )
    assert prop_with_extra.parcel_number == "APN-FROM-TAX"
    assert prop_with_extra.tax == 4000
    assert prop_with_extra.original_list_price == 235000
    assert prop_with_extra.nearby_schools == ["District A"]
    assert prop_with_extra.list_date == datetime(2026, 6, 1)
    # Non-destructive fallback: #159 history recovery computes 24 days and wins over MLS DOM (12),
    # while parsed_details.mls_days_on_market keeps the raw MLS value
    assert prop_with_extra.days_on_mls == 24
    assert prop_with_extra.parsed_details.mls_days_on_market == 12

    # When calculate_days_on_mls produces a valid value (list_date <= last_sold_date), computed DOM wins
    home_valid_dates = dict(home, list_date="2026-06-01T00:00:00Z")
    prop_valid = process_property(home_valid_dates, extra_property_data=False)
    assert prop_valid.days_on_mls == 24
    assert prop_valid.parsed_details.mls_days_on_market == 12

    # When list_date is missing (calculate_days_on_mls returns None), parsed_details.mls_days_on_market rescues days_on_mls
    home_no_list_date = dict(home, list_date=None)
    prop_no_list = process_property(home_no_list_date, extra_property_data=False)
    assert prop_no_list.days_on_mls == 12


def test_details_fallbacks_zero_dom_and_parcel_precedence():
    from datetime import datetime

    # mls_days_on_market == 0 must be preserved (including across #159 both with and without history)
    home_zero_dom = make_home(
        904,
        status="sold",
        last_sold_date="2026-06-25",
        list_date="2026-07-01T12:00:00Z",  # #159
        source={"id": "MLS1", "listing_id": "1000001", "name": "ExampleMLS", "contract_date": "2026-06-03"},
        details=[
            {"category": "Agent Only Data", "text": ["Days on Market: 0"]},
            {"category": "Other Property Info", "text": ["Annual Tax Amount: 3178", "Parcel Number: PARCEL-DETAILS"]},
            {"category": "Private Data", "text": ["Original List Price: 229999"]},
        ],
    )
    prop_no_hist = process_property(home_zero_dom, extra_property_data=False)
    assert prop_no_hist.days_on_mls == 0
    assert prop_no_hist.contract_date.strftime("%Y-%m-%d") == "2026-06-03"  # falls back to source.contract_date

    prop_with_hist_and_zeros = process_property(
        home_zero_dom,
        extra_property_data=True,
        process_extra_property_details_func=lambda _: {
            "tax": 0,
            "original_list_price": 0,
            "listing_start_date": datetime(2026, 6, 1),
        },
    )
    assert prop_with_hist_and_zeros.days_on_mls == 24  # recovered history DOM wins
    assert prop_with_hist_and_zeros.parsed_details.mls_days_on_market == 0
    assert prop_with_hist_and_zeros.tax == 0
    assert prop_with_hist_and_zeros.original_list_price == 0

    # parcel_number precedence: tax_record.apn -> tax_record.tax_parcel_id -> location.parcel.parcel_id -> parsed_details.parcel_number
    home_parcel_tax_id = make_home(
        905,
        tax_record={"apn": "   ", "tax_parcel_id": "TAX-PARCEL-2"},
        details=[{"category": "Other Property Info", "text": ["Parcel Number: PARCEL-DETAILS"]}],
    )
    home_parcel_tax_id["location"]["parcel"] = {"parcel_id": "LOC-PARCEL-3"}
    assert process_property(home_parcel_tax_id).parcel_number == "TAX-PARCEL-2"

    home_parcel_loc = make_home(
        906,
        tax_record={"apn": None, "tax_parcel_id": ""},
        details=[{"category": "Other Property Info", "text": ["Parcel Number: PARCEL-DETAILS"]}],
    )
    home_parcel_loc["location"]["parcel"] = {"parcel_id": "LOC-PARCEL-3"}
    assert process_property(home_parcel_loc).parcel_number == "LOC-PARCEL-3"

    home_parcel_none = make_home(907, tax_record=None, details=None)
    assert process_property(home_parcel_none).parcel_number is None


def test_dataframe_preserves_full_88_column_prefix_and_appends_new_columns():
    import pandas as pd
    from homeharvest.utils import ordered_properties, properties_to_dataframe

    # Literal snapshot of the 88 pre-existing columns through alt_photos (verbatim from HEAD)
    legacy_88 = [
        "property_url",
        "property_id",
        "listing_id",
        "permalink",
        "mls",
        "mls_id",
        "status",
        "mls_status",
        "text",
        "style",
        "formatted_address",
        "full_street_line",
        "street",
        "unit",
        "city",
        "state",
        "zip_code",
        "beds",
        "full_baths",
        "half_baths",
        "sqft",
        "year_built",
        "days_on_mls",
        "list_price",
        "list_price_min",
        "list_price_max",
        "previous_list_price",
        "original_list_price",
        "last_price_change_amount",
        "last_price_change_date",
        "price_reduced_amount",
        "list_date",
        "pending_date",
        "sold_price",
        "last_sold_date",
        "last_sold_price",
        "last_status_change_date",
        "last_update_date",
        "assessed_value",
        "estimated_value",
        "tax",
        "tax_history",
        "property_history",
        "new_construction",
        "lot_sqft",
        "price_per_sqft",
        "latitude",
        "longitude",
        "neighborhoods",
        "county",
        "fips_code",
        "neighborhood_median_rent",
        "zip_median_rent",
        "stories",
        "hoa_fee",
        "insurance_rate",
        "property_tax_rate",
        "monthly_home_insurance",
        "parking_garage",
        "agent_id",
        "agent_name",
        "agent_email",
        "agent_phones",
        "agent_mls_set",
        "agent_nrds_id",
        "broker_id",
        "broker_name",
        "builder_id",
        "builder_name",
        "office_id",
        "office_mls_set",
        "office_name",
        "office_email",
        "office_phones",
        "buyer_agent_id",
        "buyer_agent_name",
        "buyer_agent_email",
        "buyer_agent_phones",
        "buyer_agent_mls_set",
        "buyer_agent_nrds_id",
        "buyer_broker_name",
        "buyer_office_name",
        "nearby_schools",
        "next_open_house_start",
        "next_open_house_end",
        "open_houses",
        "primary_photo",
        "alt_photos",
    ]
    assert len(legacy_88) == 88
    assert len(ordered_properties) == 112
    assert ordered_properties[:88] == legacy_88
    assert ordered_properties[88:] == [
        "mls_name",
        "contract_date",
        "parcel_number",
        "tax_year",
        "subdivision",
        "property_subtype",
        "architectural_style",
        "construction_materials",
        "roof",
        "foundation",
        "heating",
        "cooling",
        "water_source",
        "sewer",
        "view",
        "building_area_source",
        "lot_size_source",
        "land_lease",
        "elementary_school",
        "middle_school",
        "high_school",
        "street_view_url",
        "is_foreclosure",
        "is_short_sale",
    ]
    home = make_home(
        903,
        status="sold",
        source={"id": "MLS1", "listing_id": "1000001", "name": "ExampleMLS", "contract_date": "2026-06-03"},
        flags={
            "is_pending": False,
            "is_contingent": False,
            "is_new_construction": False,
            "is_foreclosure": True,
            "is_short_sale": False,
        },
        details=[
            {
                "category": "Other Property Info",
                "text": [
                    "Tax Year: 0",
                    "Parcel Number: 001-234-567",
                    "Subdivision: Oak Ridge",
                    "Property Subtype: Single Family Residence",
                ],
            },
            {
                "category": "Building and Construction",
                "text": [
                    "Roof: Shingle",
                    "Architectural Style: Traditional",
                    "Construction Materials: Brick",
                    "Foundation Details: Slab",
                    "Building Area Source: Public Records",
                ],
            },
            {"category": "Heating and Cooling", "text": ["Heating Features: Central", "Cooling Features: Central Air"]},
            {"category": "Utilities", "text": ["Water Source: Public", "Sewer: Public Sewer"]},
            {"category": "Home Features", "text": ["View: Trees/Woods"]},
            {"category": "Land Info", "text": ["Land Lease: No", "Lot Size Source: Tax Records"]},
            {
                "category": "School Information",
                "text": [
                    "Elementary School: Oak Elementary",
                    "Middle School: Central Middle",
                    "High School: Lincoln High",
                ],
            },
        ],
    )
    home["location"]["street_view_url"] = "https://maps.googleapis.com/maps/api/streetview?x=1"
    df = properties_to_dataframe([process_property(home)])
    assert list(df.columns) == ordered_properties
    assert df.loc[0, "mls_name"] == "ExampleMLS"
    assert df.loc[0, "contract_date"] == "2026-06-03 00:00:00"
    assert df.loc[0, "parcel_number"] == "001-234-567"
    assert df.loc[0, "tax_year"] == 0
    assert df.loc[0, "subdivision"] == "Oak Ridge"
    assert df.loc[0, "property_subtype"] == "Single Family Residence"
    assert df.loc[0, "architectural_style"] == "Traditional"
    assert df.loc[0, "construction_materials"] == "Brick"
    assert df.loc[0, "roof"] == "Shingle"
    assert df.loc[0, "foundation"] == "Slab"
    assert df.loc[0, "heating"] == "Central"
    assert df.loc[0, "cooling"] == "Central Air"
    assert df.loc[0, "water_source"] == "Public"
    assert df.loc[0, "sewer"] == "Public Sewer"
    assert df.loc[0, "view"] == "Trees/Woods"
    assert df.loc[0, "building_area_source"] == "Public Records"
    assert df.loc[0, "lot_size_source"] == "Tax Records"
    assert df.loc[0, "land_lease"] == False
    assert df.loc[0, "elementary_school"] == "Oak Elementary"
    assert df.loc[0, "middle_school"] == "Central Middle"
    assert df.loc[0, "high_school"] == "Lincoln High"
    assert df.loc[0, "street_view_url"] == "https://maps.googleapis.com/maps/api/streetview?x=1"
    assert df.loc[0, "is_foreclosure"] == True
    assert df.loc[0, "is_short_sale"] == False

    # Safe when parsed_details and flags are None
    home_empty = make_home(908, flags=None, details=None)
    df_empty = properties_to_dataframe([process_property(home_empty)])
    assert list(df_empty.columns) == ordered_properties
    for col in (
        "tax_year",
        "roof",
        "land_lease",
        "elementary_school",
        "is_foreclosure",
        "is_short_sale",
        "contract_date",
        "parcel_number",
    ):
        assert pd.isna(df_empty.loc[0, col]), f"expected NaN/None for {col}"


# ---------------------------------------------------------------- table-driven filters & GeoJSON boundary


def test_boundary_unwraps_feature_skips_location_and_paginates_with_boundary():
    from homeharvest.utils import validate_boundary

    poly = {
        "type": "Polygon",
        "coordinates": [[[-96.85, 32.75], [-96.70, 32.75], [-96.70, 32.85], [-96.85, 32.85], [-96.85, 32.75]]],
    }
    multipoly = {"type": "MultiPolygon", "coordinates": [[poly["coordinates"][0]]]}
    feature = {"type": "Feature", "properties": {}, "geometry": poly}

    assert validate_boundary(None) is None
    assert validate_boundary(feature) == poly
    assert validate_boundary(multipoly) == multipoly

    for bad_boundary in (
        {"type": "Point", "coordinates": [-96.7970, 32.7767]},
        {"type": "Polygon", "coordinates": []},
        {"type": "Polygon"},
        {"type": "Feature", "properties": {}, "geometry": None},
        {"type": "Feature", "geometry": {"type": "LineString", "coordinates": [[-96.85, 32.75], [-96.70, 32.75]]}},
        "not-a-dict",
    ):
        with pytest.raises(ValueError):
            validate_boundary(bad_boundary)

    scraper = make_scraper(
        location=None,
        boundary=poly,
        listing_type=ListingType.SOLD,
        sold_price_min=200000,
        sold_price_max=250000,
        parallel=False,
    )
    scraper.handle_location = lambda: (_ for _ in ()).throw(AssertionError("should not call handle_location"))
    calls = []

    def fake_post(query, variables, operation_name):
        calls.append((query, variables))
        page_results = [
            make_home(i + variables["offset"], status="sold") for i in range(200 if variables["offset"] == 0 else 1)
        ]
        return {"data": {"homeSearch": {"total": 201, "count": len(page_results), "results": page_results}}}

    scraper._graphql_post = fake_post
    res = scraper.search()
    assert len(res) == 201
    assert len(calls) == 2
    assert [v["offset"] for _, v in calls] == [0, 200]
    for query, variables in calls:
        assert "$boundary: GeoJSON" in query
        assert "boundary: $boundary" in query
        assert "property_id: $property_id" not in query
        assert "$search_location" not in query
        assert "sold_price: { min: 200000 max: 250000 }" in query
        assert variables["boundary"] == poly


def test_split_listing_types_works_with_boundary_and_location_none():
    poly = {
        "type": "Polygon",
        "coordinates": [[[-96.85, 32.75], [-96.70, 32.75], [-96.70, 32.85], [-96.85, 32.85], [-96.85, 32.75]]],
    }
    scraper = make_scraper(location=None, boundary=poly, listing_type=None, last_x_days=7)
    scraper.handle_location = lambda: (_ for _ in ()).throw(AssertionError("should not call handle_location"))
    queries = []

    def fake_post(query, variables, operation_name):
        queries.append((query, variables))
        home = (
            make_home(len(queries), status="for_sale", pending_date="2099-01-01T00:00:00Z", flags={"is_pending": True})
            if "or_filters" in query
            else make_home(len(queries), status="sold")
        )
        return {"data": {"homeSearch": {"total": 1, "count": 1, "results": [home]}}}

    scraper._graphql_post = fake_post
    res = scraper.search()
    assert len(queries) == 4  # for_sale, for_rent, sold, pending
    assert all(v["boundary"] == poly for _, v in queries)
    assert all("$boundary: GeoJSON" in q and "$search_location" not in q for q, _ in queries)
    assert len(res) == 4

    # Verify _search_pending_with_dates works with location=None and boundary
    pending_scraper = make_scraper(
        location=None,
        boundary=poly,
        listing_type=ListingType.PENDING,
        last_x_days=7,
        sort_by="pending_date",
        extra_property_data=True,
        return_type=ReturnType.pydantic,
    )
    pending_scraper.handle_location = lambda: (_ for _ in ()).throw(AssertionError("should not call handle_location"))
    pending_calls = []
    detail_ids = []
    recent = "2099-01-01T00:00:00Z"
    pending_results = [
        make_home(11, pending_date=recent, flags={"is_pending": True}),
        make_home(12, pending_date="2000-01-01T00:00:00Z", flags={"is_pending": True}),
    ]

    def fake_pending_post(query, variables, operation_name):
        if operation_name == "GetHomeDetails":
            ids = re.findall(r"home_(\d+):", query)
            detail_ids.extend(ids)
            return {"data": {f"home_{pid}": {"property_id": pid} for pid in ids}}
        pending_calls.append((query, variables))
        return {
            "data": {
                "homeSearch": {
                    "total": len(pending_results),
                    "count": len(pending_results),
                    "results": [dict(r) for r in pending_results],
                }
            }
        }

    pending_scraper._graphql_post = fake_pending_post
    pending_homes = pending_scraper.search()
    assert len(pending_calls) == 1
    assert "$boundary: GeoJSON" in pending_calls[0][0]
    assert "boundary: $boundary" in pending_calls[0][0]
    assert "$search_location" not in pending_calls[0][0]
    assert pending_calls[0][1]["boundary"] == poly
    assert [h.property_id for h in pending_homes] == ["11"]
    assert detail_ids == ["11"]


def test_location_scoping_validation_and_all_filters_escaped(monkeypatch):
    from homeharvest import scrape_property
    from homeharvest.utils import validate_filters

    monkeypatch.setattr(
        RealtorScraper,
        "_graphql_post",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("offline test hit network")),
    )
    monkeypatch.setattr(
        RealtorScraper,
        "handle_location",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("offline test hit handle_location")),
    )
    poly = {
        "type": "Polygon",
        "coordinates": [[[-96.85, 32.75], [-96.70, 32.75], [-96.70, 32.85], [-96.85, 32.85], [-96.85, 32.75]]],
    }

    with pytest.raises(ValueError):
        scrape_property(location=None)
    with pytest.raises(ValueError):
        scrape_property(location="   ")
    with pytest.raises(ValueError):
        scrape_property(location=None, source_id="MLS1")
    with pytest.raises(ValueError):
        scrape_property(location="Dallas, TX", boundary=poly)

    # New range validations (min > max and negative bounds)
    with pytest.raises(ValueError):
        validate_filters(sold_price_min=300000, sold_price_max=200000)
    with pytest.raises(ValueError):
        validate_filters(garage_min=3, garage_max=1)
    with pytest.raises(ValueError):
        validate_filters(hoa_fee_min=500, hoa_fee_max=100)
    with pytest.raises(ValueError):
        validate_filters(sold_price_min=-1)
    with pytest.raises(ValueError):
        validate_filters(garage_max=-1)
    with pytest.raises(ValueError):
        validate_filters(hoa_fee_min=-10)

    # Filter serialization: escaping, uniform bool semantics, scalar/list normalization
    scraper = make_scraper(
        location=None,
        source_id=["MLS1"],
        source_listing_id="1000001",
        exclude_property_ids=["9990001111"],
        garage_min=2,
        hoa_fee_min=10,
        hoa_fee_max=100,
        foreclosure=False,
        no_hoa_fee=False,
        new_construction=True,
        short_sale=False,
        tags=["garage_2_or_more"],
        exclude_tags=["fixer_upper"],
        keywords=['chef"s kitchen'],
    )
    filter_str, var_decls, extra_vars = scraper._build_property_filters()
    assert var_decls == [] and extra_vars == {}
    assert 'keywords: ["chef\\"s kitchen"]' in filter_str
    assert 'source_id: ["MLS1"]' in filter_str
    assert 'source_listing_id: "1000001"' in filter_str
    assert 'exclude_property_ids: ["9990001111"]' in filter_str
    assert "garage: { min: 2 }" in filter_str
    assert "hoa_fee: { min: 10 max: 100 }" in filter_str
    assert "foreclosure: false" in filter_str
    assert "no_hoa_fee: false" in filter_str
    assert "new_construction: true" in filter_str
    assert "short_sale: false" in filter_str
    assert 'tags: ["garage_2_or_more"]' in filter_str
    assert 'exclude_tags: ["fixer_upper"]' in filter_str

    # String inputs normalize to JSON list, empty lists and None booleans are omitted
    norm_scraper = make_scraper(
        location=None,
        source_id="MLS1",
        keywords="pool",
        tags=[],
        exclude_tags=[],
        exclude_property_ids=[],
        foreclosure=None,
        no_hoa_fee=None,
        new_construction=None,
        short_sale=None,
    )
    norm_str, norm_decls, norm_vars = norm_scraper._build_property_filters()
    assert norm_decls == [] and norm_vars == {}
    assert 'source_id: ["MLS1"]' in norm_str
    assert 'keywords: ["pool"]' in norm_str
    for omitted in (
        "tags:",
        "exclude_tags:",
        "exclude_property_ids:",
        "foreclosure:",
        "no_hoa_fee:",
        "new_construction:",
        "short_sale:",
    ):
        assert omitted not in norm_str

    # End-to-end source_listing_id with location=None skips handle_location & emits no unused vars
    seen_calls = []

    def fake_post(self_scraper, query, variables, operation_name):
        seen_calls.append((query, variables))
        return {"data": {"homeSearch": {"total": 1, "count": 1, "results": [make_home(77, status="for_sale")]}}}

    monkeypatch.setattr(RealtorScraper, "_graphql_post", fake_post)
    res = scrape_property(
        location=None,
        source_id="MLS1",
        source_listing_id="1000001",
        return_type="raw",
        extra_property_data=False,
    )
    assert len(res) == 1
    assert len(seen_calls) == 1
    q, v = seen_calls[0]
    assert 'source_listing_id: "1000001"' in q
    assert 'source_id: ["MLS1"]' in q
    assert "$boundary" not in q
    assert "$search_location" not in q
    assert "property_id: $property_id" not in q
    assert v == {"offset": 0}

    # End-to-end scrape_property unwraps GeoJSON Feature boundary before sending GraphQL variable
    seen_calls.clear()
    feature = {"type": "Feature", "properties": {}, "geometry": poly}
    res_feat = scrape_property(
        location="   ",
        boundary=feature,
        listing_type="sold",
        return_type="raw",
        extra_property_data=False,
    )
    assert len(res_feat) == 1
    assert seen_calls[0][1]["boundary"] == poly
    assert "$boundary: GeoJSON" in seen_calls[0][0]
    assert "$search_location" not in seen_calls[0][0]


def test_range_filters_reject_booleans_and_non_finite_floats():
    from homeharvest.utils import validate_filters

    for bad_kwargs in (
        dict(sold_price_min=True),
        dict(garage_max=False),
        dict(beds_min=True),
        dict(baths_min=float("nan")),
        dict(baths_max=float("inf")),
        dict(baths_min=float("-inf")),
    ):
        with pytest.raises(ValueError):
            validate_filters(**bad_kwargs)

    # Direct RealtorScraper._build_property_filters() must also reject bools & non-finite floats
    for attr, bad_val in (
        ("sold_price_min", True),
        ("garage_max", False),
        ("baths_min", float("nan")),
        ("baths_max", float("inf")),
        ("baths_min", float("-inf")),
    ):
        scraper = make_scraper()
        setattr(scraper, attr, bad_val)
        with pytest.raises(ValueError):
            scraper._build_property_filters()


# ---------------------------------------------------------------- expanded sort fields & _apply_sort


def test_validate_sort_accepts_new_live_fields_and_rejects_target_location():
    from homeharvest.utils import SERVER_SORT_FIELDS, VALID_SORT_FIELDS, validate_sort

    expected_server_fields = {
        "list_date",
        "sold_date",
        "list_price",
        "sold_price",
        "sqft",
        "lot_sqft",
        "beds",
        "baths",
        "year_built",
        "last_update_date",
        "open_house_date",
        "price_reduced_date",
        "photo_count",
        "when_indexed",
    }
    assert set(SERVER_SORT_FIELDS) == expected_server_fields
    assert len(SERVER_SORT_FIELDS) == 14
    assert set(VALID_SORT_FIELDS) == expected_server_fields | {"pending_date"}
    assert len(VALID_SORT_FIELDS) == 15
    assert RealtorScraper.SERVER_SORT_FIELDS == expected_server_fields
    assert "pending_date" not in RealtorScraper.SERVER_SORT_FIELDS
    assert "target_location" not in RealtorScraper.SERVER_SORT_FIELDS

    for field in expected_server_fields | {"pending_date"}:
        validate_sort(field, "asc")
        validate_sort(field, "desc")

    with pytest.raises(ValueError):
        validate_sort("target_location", "asc")
    with pytest.raises(ValueError):
        validate_sort("invalid_field", "desc")


def test_apply_sort_handles_property_and_raw_dict_nested_and_date_fields():
    from datetime import datetime, timezone

    raw1 = make_home(
        1,
        status="sold",
        list_price=220000,
        list_date="2026-01-01T00:00:00Z",
        last_sold_price=200000,
        last_sold_date="2026-01-10",
        pending_date="2026-01-06T00:00:00Z",
        last_update_date="2026-01-11T00:00:00Z",
        price_reduced_date="2026-01-05T00:00:00Z",
        when_indexed="2026-12-01T00:00:00Z",
        description={
            "beds": 2,
            "baths_full": 1,
            "baths_half": 1,
            "sqft": 1200,
            "lot_sqft": 8000,
            "year_built": 1990,
            "type": "single_family",
        },
        photos=[{"href": "https://a.com/1s.jpg"}],
        open_houses=[
            {"start_date": None},
            {"start_date": "2026-12-25T14:00:00Z"},
            {"start_date": "2026-12-20T14:00:00Z"},
        ],
    )
    raw2 = make_home(
        2,
        status="sold",
        list_price=275000,
        list_date="2026-05-01T12:00:00",  # naive ISO string (no Z) mixed with aware Z string
        last_sold_price=250000,
        last_sold_date="2026-06-15",
        pending_date="2026-06-01T08:00:00Z",
        last_update_date="2026-06-16T00:00:00Z",
        price_reduced_date="2026-05-01T00:00:00Z",
        when_indexed="2026-12-10T00:00:00Z",
        description={
            "beds": 4,
            "baths_full": 3,
            "sqft": 1400,
            "lot_sqft": None,
            "year_built": 1998,
            "type": "single_family",
        },
        photos=[{"href": "https://a.com/1s.jpg"}, {"href": "https://a.com/2s.jpg"}],
        open_houses=[
            {"start_date": "2026-12-18T14:00:00Z"},
            {"start_date": "2026-12-15T14:00:00Z"},
        ],
    )
    raw3 = make_home(
        3,
        status="sold",
        list_price=None,
        list_date=None,
        last_sold_price=None,
        last_sold_date=None,
        pending_date=None,
        last_update_date=None,
        price_reduced_date=None,
        when_indexed=None,
        description={
            "beds": 3,
            "baths_full": 2,
            "baths_3qtr": 1,
            "sqft": 1300,
            "lot_sqft": 12000,
            "year_built": None,
            "type": "single_family",
        },
        photos=[],
        open_houses=None,
    )
    props = [process_property(r) for r in (raw1, raw2, raw3)]

    cases = [
        ("sold_price", "desc", ["2", "1", "3"]),
        ("sold_price", "asc", ["1", "2", "3"]),
        ("sold_date", "desc", ["2", "1", "3"]),
        ("sold_date", "asc", ["1", "2", "3"]),
        ("lot_sqft", "desc", ["3", "1", "2"]),
        ("lot_sqft", "asc", ["1", "3", "2"]),
        ("year_built", "asc", ["1", "2", "3"]),
        ("year_built", "desc", ["2", "1", "3"]),
        ("photo_count", "desc", ["2", "1", "3"]),
        ("photo_count", "asc", ["3", "1", "2"]),
        ("open_house_date", "asc", ["2", "1", "3"]),
        ("open_house_date", "desc", ["1", "2", "3"]),  # None stays last in desc too
        ("price_reduced_date", "desc", ["2", "1", "3"]),
        ("when_indexed", "desc", ["2", "1", "3"]),
        ("list_price", "desc", ["2", "1", "3"]),
        ("list_price", "asc", ["1", "2", "3"]),
        ("list_date", "desc", ["2", "1", "3"]),
        ("list_date", "asc", ["1", "2", "3"]),
        ("pending_date", "desc", ["2", "1", "3"]),
        ("pending_date", "asc", ["1", "2", "3"]),
        ("last_update_date", "desc", ["2", "1", "3"]),
        ("sqft", "desc", ["2", "3", "1"]),
        ("beds", "desc", ["2", "3", "1"]),
        ("baths", "desc", ["2", "3", "1"]),  # 3.0 > 2.75 > 1.5
        ("baths", "asc", ["1", "3", "2"]),
    ]
    for field, direction, expected in cases:
        s = make_scraper(sort_by=field, sort_direction=direction)
        assert [p.property_id for p in s._apply_sort(props)] == expected, f"Property failed for {field} {direction}"
        assert [
            r["property_id"] for r in s._apply_sort([raw1, raw2, raw3])
        ] == expected, f"dict failed for {field} {direction}"

    # Direct mixed naive/aware datetime + ISO string sorting & photo_count None vs 0 & sold_price fallback
    mixed_dicts = [
        {
            "property_id": "a",
            "list_date": datetime(2026, 3, 1, 10, 0),
            "photos": None,
            "last_sold_price": 100000,
            "description": {"sold_price": None},
        },
        {
            "property_id": "b",
            "list_date": datetime(2026, 4, 1, 10, 0, tzinfo=timezone.utc),
            "photos": [],
            "last_sold_price": 300000,
            "description": None,
        },
        {
            "property_id": "c",
            "list_date": "2026-02-01T10:00:00Z",
            "photos": [{"href": "x"}],
            "last_sold_price": 200000,
            "description": {"sold_price": 250000},
        },
        {"property_id": "d", "list_date": None, "photos": None, "last_sold_price": None, "description": None},
    ]
    assert [
        r["property_id"] for r in make_scraper(sort_by="list_date", sort_direction="asc")._apply_sort(mixed_dicts)
    ] == ["c", "a", "b", "d"]
    assert [
        r["property_id"] for r in make_scraper(sort_by="list_date", sort_direction="desc")._apply_sort(mixed_dicts)
    ] == ["b", "a", "c", "d"]
    assert [
        r["property_id"] for r in make_scraper(sort_by="photo_count", sort_direction="asc")._apply_sort(mixed_dicts)
    ] == ["b", "c", "a", "d"]
    assert [
        r["property_id"] for r in make_scraper(sort_by="photo_count", sort_direction="desc")._apply_sort(mixed_dicts)
    ] == ["c", "b", "a", "d"]
    assert [
        r["property_id"] for r in make_scraper(sort_by="sold_price", sort_direction="desc")._apply_sort(mixed_dicts)
    ] == ["b", "c", "a", "d"]

    # Property fallback when description.sold_price is None and last_sold_price is set
    p_fallback = process_property(raw1).model_copy(deep=True)
    p_fallback.description.sold_price = None
    p_fallback.last_sold_price = 999999
    p_other = process_property(raw2)
    assert [
        p.property_id
        for p in make_scraper(sort_by="sold_price", sort_direction="desc")._apply_sort([p_other, p_fallback])
    ] == ["1", "2"]

    # baths sorting with numeric strings (e.g. baths_3qtr="1", baths_full="2", baths="2.5")
    baths_str_dicts = [
        {"property_id": "s1", "description": {"baths_full": "2", "baths_3qtr": "1"}},  # 2.75
        {"property_id": "s2", "description": {"baths_full": 2, "baths_half": "1"}},  # 2.5
        {"property_id": "s3", "description": {"baths": "3.5"}},  # 3.5
        {"property_id": "s4", "description": {"baths_full": None, "baths": None}},  # None
    ]
    assert [
        r["property_id"] for r in make_scraper(sort_by="baths", sort_direction="desc")._apply_sort(baths_str_dicts)
    ] == ["s3", "s1", "s2", "s4"]
    assert [
        r["property_id"] for r in make_scraper(sort_by="baths", sort_direction="asc")._apply_sort(baths_str_dicts)
    ] == ["s2", "s1", "s3", "s4"]

    # photo_count parity between raw dict and Property when primary_photo is {} or {"href": None}
    photo_raws = [
        make_home(10, photos=None, primary_photo={}),  # missing -> None (always last)
        make_home(11, photos=[], primary_photo={"href": None}),  # 0 photos
        make_home(12, photos=None, primary_photo={"href": "https://a.com/main.jpg"}),  # 1 primary photo
    ]
    photo_props = [process_property(r) for r in photo_raws]
    for direction, expected_ids in (("desc", ["12", "11", "10"]), ("asc", ["11", "12", "10"])):
        s = make_scraper(sort_by="photo_count", sort_direction=direction)
        assert [r["property_id"] for r in s._apply_sort(photo_raws)] == expected_ids
        assert [p.property_id for p in s._apply_sort(photo_props)] == expected_ids


def test_pending_date_sort_is_client_side_only_and_new_fields_sent_to_server():
    queries = []
    for field in ("photo_count", "open_house_date", "pending_date"):
        queries.clear()
        s = make_scraper(listing_type=ListingType.FOR_SALE, sort_by=field, sort_direction="asc")
        s._graphql_post = lambda q, v, op: (
            queries.append(q),
            {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
        )[1]
        s.search()
        assert len(queries) == 1
        if field == "pending_date":
            assert "field: pending_date" not in queries[0]
        else:
            assert f"sort: [{{ field: {field}, direction: asc }}]" in queries[0]


# ---------------------------------------------------------------- property_search & closings_search endpoints


def test_handle_location_returns_slug_id_and_neighborhood():
    scraper = RealtorScraper(ScraperInput(location="South Congress, Austin, TX", return_type=ReturnType.raw))
    scraper._graphql_post = lambda query, variables, op: {
        "data": {
            "search_suggestions": {
                "geo_results": [
                    {
                        "type": "neighborhood",
                        "text": "South Congress, Austin, TX",
                        "geo": {
                            "area_type": "neighborhood",
                            "city": "Austin",
                            "state_code": "TX",
                            "postal_code": None,
                            "county": "Travis",
                            "centroid": {"lat": 30.25, "lon": -97.75},
                            "neighborhood": "South Congress",
                            "slug_id": "South-Congress_Austin_TX",
                        },
                    }
                ]
            }
        }
    }
    loc = scraper.handle_location()
    assert loc["text"] == "South Congress, Austin, TX"
    assert loc["area_type"] == "neighborhood"
    assert loc["city"] == "Austin"
    assert loc["state_code"] == "TX"
    assert loc["county"] == "Travis"
    assert loc["centroid"] == {"lat": 30.25, "lon": -97.75}
    assert loc["neighborhood"] == "South Congress"
    assert loc["slug_id"] == "South-Congress_Austin_TX"
    assert loc["line"] is None

    addr_scraper = RealtorScraper(ScraperInput(location="123 Main St, Dallas, TX 75201", return_type=ReturnType.raw))
    addr_scraper._graphql_post = lambda query, variables, op: {
        "data": {
            "search_suggestions": {
                "geo_results": [
                    {
                        "type": "address",
                        "text": "123 Main St, Dallas, TX 75201",
                        "geo": {
                            "area_type": "address",
                            "line": "123 Main St",
                            "city": "Dallas",
                            "state_code": "TX",
                            "postal_code": "75201",
                            "mpr_id": "999000",
                            "centroid": {"lat": 32.7767, "lon": -96.7970},
                        },
                    }
                ]
            }
        }
    }
    addr_loc = addr_scraper.handle_location()
    assert addr_loc["line"] == "123 Main St"
    assert addr_loc["postal_code"] == "75201"
    assert addr_loc["mpr_id"] == "999000"


def test_closings_search_and_property_search_queries_omit_bucket_and_decompose_location(monkeypatch):
    from homeharvest import scrape_property

    poly = {
        "type": "Polygon",
        "coordinates": [[[-96.85, 32.75], [-96.70, 32.75], [-96.70, 32.85], [-96.85, 32.85], [-96.85, 32.75]]],
    }

    # 1. closings_search with postal_code, listing_type=None, last_x_days=30, plus multi-page pagination
    zip_scraper = make_scraper(
        location="75214",
        listing_type=None,
        last_x_days=30,
        search_endpoint="closings_search",
        parallel=False,
    )
    zip_scraper.handle_location = lambda: {
        "text": "75214",
        "area_type": "postal_code",
        "postal_code": "75214",
        "city": "Dallas",
        "state_code": "TX",
        "centroid": {"lat": 32.7767, "lon": -96.7970},
    }
    assert zip_scraper._split_listing_types() is None
    zip_calls = []

    def fake_zip_post(query, variables, operation_name):
        zip_calls.append((query, variables))
        page_results = [
            make_home(i + variables["offset"], status="sold") for i in range(200 if variables["offset"] == 0 else 1)
        ]
        return {"data": {"homeSearch": {"total": 201, "count": len(page_results), "results": page_results}}}

    zip_scraper._graphql_post = fake_zip_post
    res = zip_scraper.search()
    assert len(res) == 201
    assert len(zip_calls) == 2
    assert [v["offset"] for _, v in zip_calls] == [0, 200]
    for q, v in zip_calls:
        assert "homeSearch: closings_search(" in q
        assert "bucket:" not in q
        assert "search_location" not in q
        assert "status:" not in q
        assert 'postal_code: "75214"' in q
        assert 'sold_date: { min: "$today-30D" }' in q
        assert set(v.keys()) == {"offset"}

    # 2. closings_search with city containing quotes verifies json.dumps() escaping
    city_scraper = make_scraper(location='O\'Fallon "West", MO', search_endpoint="closings_search")
    city_scraper.handle_location = lambda: {
        "text": 'O\'Fallon "West", MO',
        "area_type": "city",
        "city": 'O\'Fallon "West"',
        "state_code": "MO",
        "centroid": None,
    }
    city_calls = []
    city_scraper._graphql_post = lambda q, v, op: (
        city_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    city_scraper.search()
    assert len(city_calls) == 1
    assert 'city: "O\'Fallon \\"West\\""' in city_calls[0][0]
    assert 'state_code: "MO"' in city_calls[0][0]
    assert "bucket:" not in city_calls[0][0]
    assert "search_location" not in city_calls[0][0]

    # 3. closings_search with address skips handle_home() and decomposes street line + postal_code
    addr_loc = {
        "text": "123 Main St, Dallas, TX 75201",
        "line": "123 Main St",
        "city": "Dallas",
        "state_code": "TX",
        "postal_code": "75201",
        "area_type": "address",
        "mpr_id": "999000",
        "centroid": {"lat": 32.7767, "lon": -96.7970},
    }
    addr_scraper = make_scraper(location=addr_loc["text"], search_endpoint="closings_search")
    addr_scraper.handle_location = lambda: addr_loc
    addr_scraper.handle_home = lambda pid: (_ for _ in ()).throw(AssertionError("should skip handle_home"))
    addr_calls = []
    addr_scraper._graphql_post = lambda q, v, op: (
        addr_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 1, "count": 1, "results": [make_home(501, status="sold")]}}},
    )[1]
    assert len(addr_scraper.search()) == 1
    assert "homeSearch: closings_search(" in addr_calls[0][0]
    assert 'address: "123 Main St"' in addr_calls[0][0]
    assert 'postal_code: "75201"' in addr_calls[0][0]
    assert 'address: "123 Main St, Dallas, TX 75201"' not in addr_calls[0][0]
    assert "city:" not in addr_calls[0][0]
    assert "bucket:" not in addr_calls[0][0]
    assert "search_location" not in addr_calls[0][0]
    assert "status:" not in addr_calls[0][0]

    # 4. closings_search with boundary + location=None + source_id + source_listing_id
    cb_scraper = make_scraper(
        location=None,
        boundary=poly,
        source_id="MLS1",
        source_listing_id="1000001",
        search_endpoint="closings_search",
    )
    cb_scraper.handle_location = lambda: (_ for _ in ()).throw(AssertionError("should not call handle_location"))
    cb_calls = []
    cb_scraper._graphql_post = lambda q, v, op: (
        cb_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    cb_scraper.search()
    assert "homeSearch: closings_search(" in cb_calls[0][0]
    assert "$boundary: GeoJSON" in cb_calls[0][0]
    assert "boundary: $boundary" in cb_calls[0][0]
    assert 'source_id: ["MLS1"]' in cb_calls[0][0]
    assert 'source_listing_id: "1000001"' in cb_calls[0][0]
    assert "bucket:" not in cb_calls[0][0]
    assert "search_location" not in cb_calls[0][0]
    assert cb_calls[0][1] == {"boundary": poly, "offset": 0}

    # 5. property_search with city, listing_type=SOLD, beds_min, last_x_days, new_construction
    prop_scraper = make_scraper(
        location="Warren, MI",
        listing_type=ListingType.SOLD,
        last_x_days=90,
        beds_min=3,
        new_construction=True,
        search_endpoint="property_search",
    )
    prop_calls = []
    prop_scraper._graphql_post = lambda q, v, op: (
        prop_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    prop_scraper.search()
    assert len(prop_calls) == 1
    pq = prop_calls[0][0]
    assert "homeSearch: property_search(" in pq
    assert "bucket:" not in pq
    assert "search_location" not in pq
    assert 'city: "Warren"' in pq
    assert 'state_code: "MI"' in pq
    assert "status: sold" in pq
    assert 'sold_date: { min: "$today-90D" }' in pq
    assert "beds: { min: 3 }" in pq
    assert "new_construction: true" in pq

    # 6. property_search with neighborhood -> [SearchAPINeighborhoods]
    nb_scraper = make_scraper(location="South Congress, Austin, TX", search_endpoint="property_search")
    nb_scraper.handle_location = lambda: {
        "text": "South Congress, Austin, TX",
        "area_type": "neighborhood",
        "neighborhood": "South Congress",
        "city": "Austin",
        "state_code": "TX",
        "centroid": {"lat": 30.25, "lon": -97.75},
    }
    nb_calls = []
    nb_scraper._graphql_post = lambda q, v, op: (
        nb_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    nb_scraper.search()
    assert 'neighborhoods: [{ name: "South Congress", city: "Austin", state_code: "TX" }]' in nb_calls[0][0]
    assert "bucket:" not in nb_calls[0][0]
    assert "search_location" not in nb_calls[0][0]

    # 7. property_search with radius + centroid -> nearby: { coordinates: [lon, lat], radius: "2.5mi" }
    rad_scraper = make_scraper(
        location=addr_loc["text"],
        radius=2.5,
        listing_type=ListingType.FOR_SALE,
        search_endpoint="property_search",
    )
    rad_scraper.handle_location = lambda: addr_loc
    rad_scraper.handle_home = lambda pid: (_ for _ in ()).throw(AssertionError("should skip handle_home"))
    rad_calls = []
    rad_scraper._graphql_post = lambda q, v, op: (
        rad_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    rad_scraper.search()
    assert 'nearby: { coordinates: [-96.797, 32.7767], radius: "2.5mi" }' in rad_calls[0][0]
    assert "bucket:" not in rad_calls[0][0]
    assert "search_location" not in rad_calls[0][0]

    # 8. property_search with address (no radius) skips handle_home() and uses property_id when mpr_id is present
    paddr_scraper = make_scraper(location=addr_loc["text"], search_endpoint="property_search")
    paddr_scraper.handle_location = lambda: addr_loc
    paddr_scraper.handle_home = lambda pid: (_ for _ in ()).throw(AssertionError("should skip handle_home"))
    paddr_calls = []
    paddr_scraper._graphql_post = lambda q, v, op: (
        paddr_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    paddr_scraper.search()
    assert 'property_id: ["999000"]' in paddr_calls[0][0]
    assert "address:" not in paddr_calls[0][0]
    assert "bucket:" not in paddr_calls[0][0]

    # 9. property_search with boundary + location=None end-to-end via scrape_property
    e2e_calls = []
    monkeypatch.setattr(
        RealtorScraper,
        "handle_location",
        lambda self_s: (_ for _ in ()).throw(AssertionError("should not call handle_location")),
    )
    monkeypatch.setattr(
        RealtorScraper,
        "_graphql_post",
        lambda self_s, q, v, op: (
            e2e_calls.append((q, v)),
            {"data": {"homeSearch": {"total": 1, "count": 1, "results": [make_home(701, status="for_sale")]}}},
        )[1],
    )
    e2e_res = scrape_property(
        location=None,
        boundary=poly,
        listing_type="for_sale",
        beds_min=2,
        return_type="raw",
        extra_property_data=False,
        search_endpoint="property_search",
    )
    assert len(e2e_res) == 1
    assert "homeSearch: property_search(" in e2e_calls[0][0]
    assert "$boundary: GeoJSON" in e2e_calls[0][0]
    assert "boundary: $boundary" in e2e_calls[0][0]
    assert "bucket:" not in e2e_calls[0][0]
    assert "search_location" not in e2e_calls[0][0]
    assert e2e_calls[0][1] == {"boundary": poly, "offset": 0}

    # 10. property_search with postal_code + listing_type=["sold"] + date_from/date_to
    pzip_scraper = make_scraper(
        location="75214",
        listing_type=[ListingType.SOLD],
        date_from="2026-01-01",
        date_to="2026-06-01",
        search_endpoint="property_search",
    )
    pzip_scraper.handle_location = lambda: {
        "text": "75214",
        "area_type": "postal_code",
        "postal_code": "75214",
    }
    pzip_calls = []
    pzip_scraper._graphql_post = lambda q, v, op: (
        pzip_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    pzip_scraper.search()
    assert 'postal_code: "75214"' in pzip_calls[0][0]
    assert "status: sold" in pzip_calls[0][0]
    assert 'sold_date: { min: "2026-01-01", max: "2026-06-01" }' in pzip_calls[0][0]
    assert "bucket:" not in pzip_calls[0][0]

    # 11. closings_search with listing_type=["sold"] + single-bound date_from
    csold_scraper = make_scraper(
        location="75214",
        listing_type=[ListingType.SOLD],
        date_from="2026-01-01",
        search_endpoint="closings_search",
    )
    csold_scraper.handle_location = lambda: {
        "text": "75214",
        "area_type": "postal_code",
        "postal_code": "75214",
    }
    csold_calls = []
    csold_scraper._graphql_post = lambda q, v, op: (
        csold_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    csold_scraper.search()
    assert "homeSearch: closings_search(" in csold_calls[0][0]
    assert 'sold_date: { min: "2026-01-01" }' in csold_calls[0][0]
    assert "status:" not in csold_calls[0][0]
    assert "bucket:" not in csold_calls[0][0]

    # 12. default home_search still emits bucket and search_location (regression check)
    hs_scraper = make_scraper(location="Warren, MI", listing_type=ListingType.FOR_SALE)
    hs_calls = []
    hs_scraper._graphql_post = lambda q, v, op: (
        hs_calls.append((q, v)),
        {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
    )[1]
    hs_scraper.search()
    assert "homeSearch: home_search(" in hs_calls[0][0]
    assert "bucket:" in hs_calls[0][0]
    assert "search_location: $search_location" in hs_calls[0][0]


def test_endpoint_allowlist_and_resolved_area_type_errors(monkeypatch):
    from homeharvest import scrape_property

    monkeypatch.setattr(
        RealtorScraper,
        "_graphql_post",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("offline test hit network")),
    )
    monkeypatch.setattr(
        RealtorScraper,
        "handle_location",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("offline test hit handle_location")),
    )

    # Invalid search_endpoint names
    for bad_ep in ("invalid", "", "HomeSearch", None):
        with pytest.raises(ValueError):
            scrape_property(location="Dallas, TX", return_type="raw", search_endpoint=bad_ep)

    # Disallowed filters & listing types on closings_search (zero network calls)
    closings_bad_cases = [
        dict(radius=1.0),
        dict(property_type=["single_family"]),
        dict(beds_min=3),
        dict(beds_max=4),
        dict(baths_min=2.0),
        dict(baths_max=3.0),
        dict(sqft_min=1000),
        dict(sqft_max=2000),
        dict(lot_sqft_min=5000),
        dict(lot_sqft_max=10000),
        dict(price_min=100000),
        dict(price_max=500000),
        dict(year_built_min=1990),
        dict(year_built_max=2020),
        dict(sold_price_min=100000),
        dict(sold_price_max=500000),
        dict(garage_min=1),
        dict(garage_max=3),
        dict(hoa_fee_min=10),
        dict(hoa_fee_max=100),
        dict(foreclosure=True),
        dict(foreclosure=False),
        dict(no_hoa_fee=True),
        dict(new_construction=True),
        dict(short_sale=True),
        dict(open_house=True),
        dict(open_house_from="2026-01-01"),
        dict(open_house_to="2026-01-10"),
        dict(tags=["pool"]),
        dict(exclude_tags=["fixer_upper"]),
        dict(keywords="pool"),
        dict(exclude_property_ids=["123"]),
        dict(listing_type="for_sale"),
        dict(listing_type="for_rent"),
        dict(listing_type="pending"),
        dict(listing_type="off_market"),
        dict(listing_type=["sold", "for_sale"]),
    ]
    for bad in closings_bad_cases:
        with pytest.raises(ValueError, match="."):
            scrape_property(
                location="Dallas, TX",
                return_type="raw",
                search_endpoint="closings_search",
                **bad,
            )

    # Disallowed filters & listing types on property_search (zero network calls)
    poly = {
        "type": "Polygon",
        "coordinates": [[[-96.85, 32.75], [-96.70, 32.75], [-96.70, 32.85], [-96.85, 32.85], [-96.85, 32.75]]],
    }
    property_bad_cases = [
        dict(listing_type="pending"),
        dict(listing_type=["for_sale", "pending"]),
        dict(past_days=30),  # listing_type=None -> not exclusively sold
        dict(listing_type="for_sale", past_days=30),
        dict(listing_type="for_rent", date_from="2026-01-01"),
        dict(listing_type=["sold", "for_sale"], date_to="2026-06-01"),
        dict(listing_type="for_sale", past_hours=24),
        dict(open_house=True),
        dict(open_house_from="2026-01-01"),
        dict(open_house_to="2026-01-10"),
        dict(tags=["pool"]),
        dict(exclude_tags=["fixer_upper"]),
        dict(keywords="pool"),
        dict(hoa_fee_min=10),
        dict(hoa_fee_max=100),
        dict(no_hoa_fee=True),
        dict(garage_min=1),
        dict(garage_max=2),
        dict(sold_price_min=100000),
        dict(sold_price_max=300000),
        dict(foreclosure=True),
        dict(short_sale=True),
        dict(source_id="MLS1"),
        dict(source_listing_id="1000001"),
        dict(exclude_property_ids=["123"]),
        dict(radius=0),
        dict(radius=-1.0),
        dict(radius=float("nan")),
    ]
    for bad in property_bad_cases:
        with pytest.raises(ValueError, match="."):
            scrape_property(
                location="Dallas, TX",
                return_type="raw",
                search_endpoint="property_search",
                **bad,
            )

    # radius with boundary (no location) on property_search must fail before network
    with pytest.raises(ValueError):
        scrape_property(
            location=None,
            boundary=poly,
            radius=1.0,
            return_type="raw",
            search_endpoint="property_search",
        )

    # Unsupported resolved area_type on closings_search (fails before _graphql_post)
    for bad_loc in (
        {"text": "Dallas County, TX", "area_type": "county", "county": "Dallas"},
        {"text": "South Congress, Austin, TX", "area_type": "neighborhood", "neighborhood": "South Congress"},
        {"text": "Texas", "area_type": "state", "state_code": "TX"},
    ):
        s = make_scraper(location=bad_loc["text"], search_endpoint="closings_search")
        s.handle_location = lambda loc=bad_loc: loc
        s._graphql_post = lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not call _graphql_post"))
        with pytest.raises(ValueError):
            s.search()

    # Unsupported resolved area_type & missing centroid on property_search (fails before _graphql_post)
    for bad_loc in (
        {"text": "Dallas County, TX", "area_type": "county", "county": "Dallas"},
        {"text": "Texas", "area_type": "state", "state_code": "TX"},
        {"text": "Some School", "area_type": "school"},
    ):
        s = make_scraper(location=bad_loc["text"], search_endpoint="property_search")
        s.handle_location = lambda loc=bad_loc: loc
        s._graphql_post = lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not call _graphql_post"))
        with pytest.raises(ValueError):
            s.search()

    # radius on property_search with missing centroid must raise ValueError before _graphql_post
    s_no_centroid = make_scraper(location="Warren, MI", radius=2.0, search_endpoint="property_search")
    s_no_centroid.handle_location = lambda: {
        "text": "Warren, MI",
        "area_type": "city",
        "city": "Warren",
        "state_code": "MI",
        "centroid": None,
    }
    s_no_centroid._graphql_post = lambda *a, **k: (_ for _ in ()).throw(AssertionError("should not call _graphql_post"))
    with pytest.raises(ValueError):
        s_no_centroid.search()

    # Direct RealtorScraper construction also enforces validate_search_endpoint
    with pytest.raises(ValueError):
        RealtorScraper(ScraperInput(location="Warren, MI", search_endpoint="closings_search", beds_min=3))
    with pytest.raises(ValueError):
        RealtorScraper(ScraperInput(location="Warren, MI", search_endpoint="property_search", foreclosure=True))


# ---------------------------------------------------------------- market trends


def test_get_market_trends_single_batch_return_types_and_warnings(monkeypatch):
    from homeharvest import get_market_trends, MarketTrends, HomeHarvestWarning

    geo_payload = {
        "geo_type": "postal_code",
        "slug_id": "75214",
        "state_code": "TX",
        "centroid": {"lat": 32.7767, "lon": -96.7970},
        "boundary": {
            "type": "Polygon",
            "coordinates": [[[-96.85, 32.75], [-96.70, 32.75], [-96.70, 32.85], [-96.85, 32.85], [-96.85, 32.75]]],
        },
        "geo_statistics": {
            "housing_market": {
                "median_listing_price": 329900.5,
                "median_sold_price": 302500,
                "median_days_on_market": 73,
                "median_price_per_sqft": 150.25,
                "median_rent_price": 2100,
                "listing_count": 639,
                "rental_listing_count": "42",
                "year_to_year": {
                    "median_listing_price_percent_change": -2.68,
                    "median_days_on_market_percent_change": -2.67,
                },
            },
            "geo_stat": {
                "elementary_school_rating_average": 5.02,
                "middle_school_rating_average": 4.52,
                "high_school_rating_average": 3.15,
            },
        },
    }
    calls = []

    def fake_post(self, query, variables, operation_name):
        calls.append((operation_name, query, variables))
        if operation_name == "GetGeoMarketTrends":
            return {"data": {"geo": geo_payload}}
        if operation_name == "GetMarketTrendsBatch":
            return {"data": {"get_market_trends_by_slug_ids": [None, geo_payload]}}
        if operation_name == "Search_suggestions":
            term = variables["searchInput"]["search_term"]
            if "123 Main" in term:
                return {
                    "data": {
                        "search_suggestions": {
                            "geo_results": [{"text": "123 Main St", "geo": {"area_type": "address", "slug_id": None}}]
                        }
                    }
                }
            return {
                "data": {
                    "search_suggestions": {
                        "geo_results": [
                            {
                                "text": "Dallas, TX",
                                "geo": {"area_type": "city", "slug_id": "Dallas_TX", "state_code": "TX"},
                            }
                        ]
                    }
                }
            }
        raise AssertionError(f"unexpected op {operation_name}")

    monkeypatch.setattr(RealtorScraper, "_graphql_post", fake_post)

    # Single ZIP without boundary: skips Search_suggestions, omits boundary, uses bare geo_statistics
    mt_no_b = get_market_trends("75214", include_boundary=False, return_type="pydantic")
    assert isinstance(mt_no_b, MarketTrends)
    assert mt_no_b.slug_id == "75214"
    assert mt_no_b.geo_type == "postal_code"
    assert mt_no_b.state_code == "TX"
    assert mt_no_b.latitude == 32.7767
    assert mt_no_b.longitude == -96.7970
    assert mt_no_b.median_listing_price == 329900.5
    assert mt_no_b.median_sold_price == 302500.0
    assert mt_no_b.median_price_per_sqft == 150.25
    assert mt_no_b.median_days_on_market == 73.0
    assert mt_no_b.median_rent_price == 2100.0
    assert mt_no_b.listing_count == 639
    assert mt_no_b.rental_listing_count == 42
    assert mt_no_b.median_listing_price_yoy_pct == -2.68
    assert mt_no_b.median_days_on_market_yoy_pct == -2.67
    assert mt_no_b.elementary_school_rating_avg == 5.02
    assert mt_no_b.middle_school_rating_avg == 4.52
    assert mt_no_b.high_school_rating_avg == 3.15
    assert mt_no_b.boundary is None
    assert len(calls) == 1 and calls[0][0] == "GetGeoMarketTrends"
    assert calls[0][2] == {"slug_id": "75214", "geo_type": "postal_code"}
    assert "boundary" not in calls[-1][1]
    assert "group_by" not in calls[-1][1]
    assert "median_sold_price_percent_change" not in calls[-1][1]

    # Single ZIP with boundary + raw & pandas return types
    raw = get_market_trends("75214", include_boundary=True, return_type="raw")
    assert raw["slug_id"] == "75214" and "boundary" in calls[-1][1]
    mt_with_b = get_market_trends("75214", include_boundary=True, return_type="pydantic")
    assert mt_with_b.boundary == geo_payload["boundary"]
    df = get_market_trends("75214", return_type="pandas")
    assert len(df) == 1 and df.loc[0, "slug_id"] == "75214"

    # Single unresolved/unsupported address -> warns and returns None (empty DF for pandas)
    with pytest.warns(HomeHarvestWarning):
        assert get_market_trends("123 Main St") is None
    with pytest.warns(HomeHarvestWarning):
        assert get_market_trends("123 Main St", return_type="pandas").empty

    # Batch deduplicates repeated entries, matches by slug_id skipping None, warns on unsupported address
    calls.clear()
    with pytest.warns(HomeHarvestWarning):
        batch = get_market_trends(["75214", "75214", "123 Main St"], return_type="pydantic")
    assert len(batch) == 1 and batch[0].slug_id == "75214"
    batch_ops = [op for op, _, _ in calls]
    assert batch_ops == ["Search_suggestions", "GetMarketTrendsBatch"]
    assert calls[-1][2] == {"slug_ids": ["75214"]}


def test_get_market_trends_validation_city_resolution_empty_and_http_cleanup(monkeypatch):
    from homeharvest import get_market_trends, MarketTrends, HomeHarvestWarning

    calls = []

    def fail_if_called(self, query, variables, operation_name):
        calls.append((operation_name, query, variables))
        raise AssertionError("should not hit network")

    monkeypatch.setattr(RealtorScraper, "_graphql_post", fail_if_called)

    # Invalid return_type raises ValueError before network
    for bad_rt in ("csv", "summary", "", None, 123):
        with pytest.raises(ValueError):
            get_market_trends("75214", return_type=bad_rt)

    # Invalid location raises ValueError before network
    for bad_loc in (None, "", "   ", 75214, ["75214", 123], ["75214", ""], ["75214", "  "]):
        with pytest.raises(ValueError):
            get_market_trends(bad_loc)

    # Empty list returns [] / empty DataFrame without hitting network
    assert get_market_trends([], return_type="pydantic") == []
    assert get_market_trends([], return_type="raw") == []
    empty_df = get_market_trends([], return_type="pandas")
    assert empty_df.empty
    assert calls == []

    # City string resolves via Search_suggestions -> geo (GetGeoMarketTrends)
    city_payload = {
        "geo_type": "city",
        "slug_id": "Dallas_TX",
        "state_code": "TX",
        "centroid": {"lat": 32.7767, "lon": -96.7970},
        "geo_statistics": {
            "housing_market": {"median_listing_price": 350000, "listing_count": 210},
            "geo_stat": None,
        },
    }
    zip_payload = {
        "geo_type": "postal_code",
        "slug_id": "75214",
        "state_code": "TX",
        "centroid": {"lat": 32.815, "lon": -96.745},
        "geo_statistics": {
            "housing_market": {"median_listing_price": 329900, "listing_count": 639},
            "geo_stat": None,
        },
    }

    def city_and_batch_post(self, query, variables, operation_name):
        calls.append((operation_name, query, variables))
        if operation_name == "Search_suggestions":
            term = variables["searchInput"]["search_term"]
            if "Dallas" in term:
                return {
                    "data": {
                        "search_suggestions": {
                            "geo_results": [
                                {
                                    "text": "Dallas, TX",
                                    "geo": {"area_type": "city", "slug_id": "Dallas_TX", "state_code": "TX"},
                                }
                            ]
                        }
                    }
                }
            return {"data": {"search_suggestions": {"geo_results": []}}}
        if operation_name == "GetGeoMarketTrends":
            if variables["slug_id"] == "99999":
                return {"data": {"geo": None}}
            return {"data": {"geo": city_payload}}
        if operation_name == "GetMarketTrendsBatch":
            # Return reversed order with None mixed in to verify order preservation
            return {"data": {"get_market_trends_by_slug_ids": [None, zip_payload, city_payload]}}
        raise AssertionError(f"unexpected op {operation_name}")

    monkeypatch.setattr(RealtorScraper, "_graphql_post", city_and_batch_post)

    city_mt = get_market_trends("Dallas, TX")
    assert isinstance(city_mt, MarketTrends)
    assert city_mt.slug_id == "Dallas_TX"
    assert city_mt.geo_type == "city"
    assert [op for op, _, _ in calls] == ["Search_suggestions", "GetGeoMarketTrends"]
    assert calls[1][2] == {"slug_id": "Dallas_TX", "geo_type": "city"}

    # Batch deduplicates two different strings resolving to same slug_id & preserves resolved order
    calls.clear()
    batch_df = get_market_trends(["Dallas, TX", "Dallas, Texas", "75214"], return_type="pandas")
    assert list(batch_df["slug_id"]) == ["Dallas_TX", "75214"]
    assert calls[-1][0] == "GetMarketTrendsBatch"
    assert calls[-1][2] == {"slug_ids": ["Dallas_TX", "75214"]}

    # Single valid ZIP where geo returns None warns and returns None / empty DataFrame
    with pytest.warns(HomeHarvestWarning):
        assert get_market_trends("99999") is None
    with pytest.warns(HomeHarvestWarning):
        assert get_market_trends("99999", return_type="pandas").empty

    # Batch where all locations are unresolved warns once and does NOT call GetMarketTrendsBatch
    calls.clear()
    with pytest.warns(HomeHarvestWarning):
        assert get_market_trends(["Nowhere, ZZ"], return_type="raw") == []
    assert [op for op, _, _ in calls] == ["Search_suggestions"]

    # scraper.http.close() is called even when _graphql_post raises
    close_calls = []
    orig_close = HttpClient.close

    def tracked_close(self_http):
        close_calls.append(True)
        return orig_close(self_http)

    monkeypatch.setattr(HttpClient, "close", tracked_close)
    monkeypatch.setattr(
        RealtorScraper,
        "_graphql_post",
        lambda self, q, v, op: (_ for _ in ()).throw(NetworkError("boom")),
    )
    with pytest.raises(NetworkError, match="boom"):
        get_market_trends("75214")
    assert len(close_calls) >= 1

    # Null/missing nested geo_statistics, housing_market, and centroid parse safely to None fields
    sparse_payloads = [
        {"slug_id": "75214", "geo_type": "postal_code", "state_code": "TX", "centroid": None, "geo_statistics": None},
        {"slug_id": "75215", "geo_type": "postal_code", "state_code": "TX"},
        {
            "slug_id": "75216",
            "geo_type": "postal_code",
            "state_code": "TX",
            "centroid": None,
            "geo_statistics": {"housing_market": None, "geo_stat": None},
        },
    ]
    for payload in sparse_payloads:
        monkeypatch.setattr(
            RealtorScraper,
            "_graphql_post",
            lambda self, q, v, op, p=payload: {"data": {"geo": p}},
        )
        sparse_mt = get_market_trends(payload["slug_id"], return_type="pydantic")
        assert isinstance(sparse_mt, MarketTrends)
        assert sparse_mt.slug_id == payload["slug_id"]
        assert sparse_mt.latitude is None
        assert sparse_mt.longitude is None
        assert sparse_mt.median_listing_price is None
        assert sparse_mt.median_sold_price is None
        assert sparse_mt.median_listing_price_yoy_pct is None
        assert sparse_mt.median_days_on_market_yoy_pct is None
        assert sparse_mt.listing_count is None
        assert sparse_mt.rental_listing_count is None
        assert sparse_mt.elementary_school_rating_avg is None
        assert sparse_mt.middle_school_rating_avg is None
        assert sparse_mt.high_school_rating_avg is None
        assert sparse_mt.boundary is None


def test_get_market_trends_lazy_pandas_without_pandas_installed(monkeypatch):
    import sys
    from homeharvest import get_market_trends, MarketTrends

    monkeypatch.setitem(sys.modules, "pandas", None)
    monkeypatch.setattr(
        RealtorScraper,
        "_graphql_post",
        lambda self, q, v, op: {
            "data": {
                "geo": {
                    "geo_type": "postal_code",
                    "slug_id": "75214",
                    "state_code": "TX",
                    "geo_statistics": {"housing_market": {"median_listing_price": 329900}},
                }
            }
        },
    )

    mt = get_market_trends("75214", return_type="pydantic")
    assert isinstance(mt, MarketTrends)
    assert mt.slug_id == "75214"
    assert mt.median_listing_price == 329900.0

    raw = get_market_trends("75214", return_type="raw")
    assert raw["slug_id"] == "75214"

    assert get_market_trends([], return_type="pydantic") == []

    # Invalid location must fail with ValueError before attempting to import pandas
    with pytest.raises(ValueError):
        get_market_trends("", return_type="pandas")

    # Valid location with return_type="pandas" raises ImportError when pandas is absent
    with pytest.raises(ImportError, match="pandas"):
        get_market_trends("75214", return_type="pandas")


def test_get_market_trends_batch_under_pyodide_uses_fetch_and_no_threads(pyodide):
    from homeharvest import get_market_trends, MarketTrends

    zip_geo = {
        "geo_type": "postal_code",
        "slug_id": "75214",
        "state_code": "TX",
        "centroid": {"lat": 32.815, "lon": -96.745},
        "geo_statistics": {"housing_market": {"median_listing_price": 329900, "listing_count": 639}},
    }
    city_geo = {
        "geo_type": "city",
        "slug_id": "Dallas_TX",
        "state_code": "TX",
        "centroid": {"lat": 32.7767, "lon": -96.7970},
        "geo_statistics": {"housing_market": {"median_listing_price": 350000, "listing_count": 210}},
    }
    pyodide.replies.extend(
        [
            (
                200,
                {
                    "data": {
                        "search_suggestions": {
                            "geo_results": [
                                {
                                    "text": "Dallas, TX",
                                    "geo": {"area_type": "city", "slug_id": "Dallas_TX", "state_code": "TX"},
                                }
                            ]
                        }
                    }
                },
            ),
            (200, {"data": {"get_market_trends_by_slug_ids": [city_geo, zip_geo]}}),
        ]
    )

    results = get_market_trends(["75214", "Dallas, TX"], return_type="pydantic")
    assert [r.slug_id for r in results] == ["75214", "Dallas_TX"]
    assert all(isinstance(r, MarketTrends) for r in results)
    assert results[0].median_listing_price == 329900.0
    assert results[1].median_listing_price == 350000.0
    assert [r["operationName"] for r in pyodide.requests] == ["Search_suggestions", "GetMarketTrendsBatch"]
    assert pyodide.requests[1]["variables"] == {"slug_ids": ["75214", "Dallas_TX"]}


# ---------------------------------------------------------------- aggregate properties


def test_aggregate_properties_summary_raw_empty_validation_and_pyodide(monkeypatch):
    import json
    import sys
    from pathlib import Path
    from homeharvest import aggregate_properties, InvalidListingType, InvalidDate
    from homeharvest.utils import VALID_AGGREGATE_FIELDS, validate_aggregate_field

    # Schema parity: VALID_AGGREGATE_FIELDS matches introspection.json SearchAPIAggregateField
    introspection_path = Path(__file__).resolve().parent.parent / "homeharvest/core/scrapers/realtor/introspection.json"
    schema = json.loads(introspection_path.read_text())
    agg_enum = next(t for t in schema["data"]["__schema"]["types"] if t["name"] == "SearchAPIAggregateField")
    schema_fields = {v["name"] for v in agg_enum["enumValues"]}
    assert set(VALID_AGGREGATE_FIELDS) == schema_fields
    assert len(VALID_AGGREGATE_FIELDS) == 11
    for field in VALID_AGGREGATE_FIELDS:
        validate_aggregate_field(field, 20)

    # Validation checks BEFORE any network call
    def fail_network(*args, **kwargs):
        raise AssertionError("network must not be called on validation error")

    monkeypatch.setattr(RealtorScraper, "_graphql_post", fail_network)
    monkeypatch.setattr(RealtorScraper, "handle_location", fail_network)

    for bad_field in ("invalid_field", "", None, 123, "PROP_TYPE"):
        with pytest.raises(ValueError):
            aggregate_properties(location="75214", field=bad_field)

    for bad_size in (0, -1, True, False, 1.5, "20", None):
        with pytest.raises(ValueError):
            aggregate_properties(location="75214", field="prop_type", size=bad_size)

    for bad_rt in ("pandas", "pydantic", "csv", "", None, 123):
        with pytest.raises(ValueError):
            aggregate_properties(location="75214", return_type=bad_rt)

    polygon = {
        "type": "Polygon",
        "coordinates": [[[-96.85, 32.75], [-96.70, 32.75], [-96.70, 32.85], [-96.85, 32.85], [-96.85, 32.75]]],
    }
    feature = {"type": "Feature", "properties": {}, "geometry": polygon}

    # Location/boundary scoping errors
    with pytest.raises(ValueError):
        aggregate_properties()
    with pytest.raises(ValueError):
        aggregate_properties(location="   ")
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", boundary=polygon)
    with pytest.raises(ValueError):
        aggregate_properties(boundary={"type": "Point", "coordinates": [0, 0]})

    # Invalid radius
    for bad_radius in (0, -2.5, True, float("nan"), float("inf")):
        with pytest.raises(ValueError):
            aggregate_properties(location="75214", radius=bad_radius)

    # Pending + date filters rejected
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", listing_type="pending", past_days=7)
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", listing_type="pending", date_from="2025-01-01")
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", listing_type="pending", date_to="2025-02-01")

    # Multi-listing-type / None + date filters rejected
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", listing_type=["for_sale", "sold"], past_days=30)
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", listing_type=None, past_days=30)
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", listing_type=["for_sale", "pending"], date_from="2025-01-01")
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", listing_type="off_market", past_days=30)

    # Invalid listing_type, property_type, filters, dates
    with pytest.raises(InvalidListingType):
        aggregate_properties(location="75214", listing_type="bogus")
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", property_type=["bogus_type"])
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", beds_min=5, beds_max=2)
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", price_min=True)
    with pytest.raises(ValueError):
        aggregate_properties(location="75214", past_days=True)
    with pytest.raises(InvalidDate):
        aggregate_properties(location="75214", date_from="2025-05-01", date_to="2025-01-01")

    # Summary & raw wire responses, filters, boundary, address+radius, empty/unresolved, no-pandas
    calls = []
    agg_wire = {
        "description.type": [
            {
                "key": "single_family",
                "doc_count": 436,
                "description.sub_type": [{"key": "single_family_detached", "doc_count": 400}],
            },
            {"key": "land", "doc_count": 108},
        ]
    }

    def fake_post(self, query, variables, operation_name):
        calls.append((operation_name, query, variables))
        if operation_name == "Search_suggestions":
            term = variables["searchInput"]["search_term"]
            if "Nowhere" in term:
                return {"data": {"search_suggestions": {"geo_results": []}}}
            if "123 Main" in term:
                return {
                    "data": {
                        "search_suggestions": {
                            "geo_results": [
                                {
                                    "text": "123 Main St, Dallas, TX 75201",
                                    "geo": {
                                        "area_type": "address",
                                        "mpr_id": "1234567890",
                                        "centroid": {"lon": -96.7970, "lat": 32.7767},
                                    },
                                }
                            ]
                        }
                    }
                }
            return {
                "data": {
                    "search_suggestions": {
                        "geo_results": [
                            {
                                "text": "75214",
                                "geo": {"area_type": "postal_code", "postal_code": "75214", "slug_id": "75214"},
                            }
                        ]
                    }
                }
            }
        if operation_name == "GetHomeAggregation":
            if 'tags: ["empty_bucket"]' in query:
                return {"data": {"homeSearch": {"total": 0, "aggregation": None}}}
            return {"data": {"homeSearch": {"total": 544, "aggregation": agg_wire}}}
        raise AssertionError(f"unexpected operation: {operation_name}")

    # Restore handle_location so it routes through fake_post
    monkeypatch.undo()
    monkeypatch.setattr(RealtorScraper, "_graphql_post", fake_post)

    # Works with pandas absent (Pyodide-safe / zero pandas usage)
    monkeypatch.setitem(sys.modules, "pandas", None)

    summary = aggregate_properties(
        location="75214",
        field="prop_type",
        size=15,
        listing_type="for_sale",
        property_type=["single_family", "land"],
        beds_min=3,
        price_max=600000,
        past_days=30,
        tags=["garage_2_or_more"],
        return_type="summary",
    )
    assert summary == {
        "total": 544,
        "field": "prop_type",
        "buckets": {"single_family": 436, "land": 108},
    }
    assert [op for op, _, _ in calls] == ["Search_suggestions", "GetHomeAggregation"]
    agg_query, agg_vars = calls[1][1], calls[1][2]
    assert "limit: 0" in agg_query
    assert "aggregate: { field: prop_type, size: 15 }" in agg_query
    assert "$search_location: SearchLocation" in agg_query
    assert "$offset" not in agg_query
    assert "status: for_sale" in agg_query
    assert 'list_date: { min: "$today-30D" }' in agg_query
    assert 'type: ["single_family", "land"]' in agg_query
    assert "beds: { min: 3 }" in agg_query
    assert "list_price: { max: 600000 }" in agg_query
    assert 'tags: ["garage_2_or_more"]' in agg_query
    assert agg_vars == {"search_location": {"location": "75214"}}

    # Raw return type preserves nested sub-buckets
    raw = aggregate_properties(location="75214", field="prop_type", return_type="raw")
    assert raw == {"total": 544, "field": "prop_type", "aggregation": agg_wire}

    # Pending without dates uses status: for_sale + or_filters, and timedelta past_days works
    from datetime import timedelta

    calls.clear()
    aggregate_properties(location="75214", listing_type="pending")
    assert "status: for_sale" in calls[-1][1]
    assert "or_filters: { contingent: true, pending: true }" in calls[-1][1]

    calls.clear()
    aggregate_properties(location="75214", listing_type="for_sale", past_days=timedelta(days=14))
    assert 'list_date: { min: "$today-14D" }' in calls[-1][1]

    # Empty/None aggregation response
    empty_summary = aggregate_properties(location="75214", field="prop_type", tags=["empty_bucket"])
    assert empty_summary == {"total": 0, "field": "prop_type", "buckets": {}}
    empty_raw = aggregate_properties(location="75214", field="prop_type", tags=["empty_bucket"], return_type="raw")
    assert empty_raw == {"total": 0, "field": "prop_type", "aggregation": {}}

    # Unresolved location returns zero-total empty result without calling GetHomeAggregation
    calls.clear()
    assert aggregate_properties(location="Nowhere, ZZ", field="city") == {
        "total": 0,
        "field": "city",
        "buckets": {},
    }
    assert [op for op, _, _ in calls] == ["Search_suggestions"]

    # Boundary with location=None skips handle_location() and passes unwrapped $boundary
    calls.clear()
    boundary_res = aggregate_properties(
        boundary=feature,
        field="postal_code",
        size=10,
        listing_type="sold",
        sold_price_min=200000,
        past_days=90,
    )
    assert boundary_res["total"] == 544
    assert [op for op, _, _ in calls] == ["GetHomeAggregation"]
    b_query, b_vars = calls[0][1], calls[0][2]
    assert "$boundary: GeoJSON" in b_query
    assert "$search_location" not in b_query
    assert "$offset" not in b_query
    assert "boundary: $boundary" in b_query
    assert 'sold_date: { min: "$today-90D" }' in b_query
    assert "sold_price: { min: 200000 }" in b_query
    assert b_vars == {"boundary": polygon}

    # Single street address without radius raises ValueError before GetHomeAggregation
    calls.clear()
    with pytest.raises(ValueError, match="aggregating a single street address requires radius"):
        aggregate_properties(location="123 Main St, Dallas, TX 75201")
    assert [op for op, _, _ in calls] == ["Search_suggestions"]

    # Single street address WITH radius uses nearby coordinates + radius
    calls.clear()
    addr_res = aggregate_properties(location="123 Main St, Dallas, TX 75201", radius=2.5)
    assert addr_res["total"] == 544
    assert [op for op, _, _ in calls] == ["Search_suggestions", "GetHomeAggregation"]
    addr_query, addr_vars = calls[1][1], calls[1][2]
    assert "$coordinates: [Float]!" in addr_query
    assert "$radius: String!" in addr_query
    assert "$search_location" not in addr_query
    assert "$offset" not in addr_query
    assert "nearby:" in addr_query
    assert addr_vars == {"coordinates": [-96.7970, 32.7767], "radius": "2.5mi"}

    # scraper.http.close() is called in finally even on error
    close_calls = []
    orig_close = HttpClient.close

    def tracked_close(self_http):
        close_calls.append(True)
        return orig_close(self_http)

    monkeypatch.setattr(HttpClient, "close", tracked_close)
    monkeypatch.setattr(
        RealtorScraper,
        "_graphql_post",
        lambda self, q, v, op: (_ for _ in ()).throw(NetworkError("agg boom")),
    )
    with pytest.raises(NetworkError, match="agg boom"):
        aggregate_properties(boundary=polygon)
    assert len(close_calls) >= 1


def test_aggregate_properties_under_pyodide_uses_fetch_and_no_threads(pyodide):
    from homeharvest import aggregate_properties

    pyodide.replies.extend(
        [
            (
                200,
                {
                    "data": {
                        "search_suggestions": {
                            "geo_results": [
                                {"text": "75214", "geo": {"area_type": "postal_code", "postal_code": "75214"}}
                            ]
                        }
                    }
                },
            ),
            (
                200,
                {
                    "data": {
                        "homeSearch": {
                            "total": 250,
                            "aggregation": {
                                "description.type": [
                                    {"key": "single_family", "doc_count": 200},
                                    {"key": "townhomes", "doc_count": 50},
                                ]
                            },
                        }
                    }
                },
            ),
        ]
    )

    result = aggregate_properties(location="75214", field="prop_type", size=10, listing_type="for_sale")
    assert result == {
        "total": 250,
        "field": "prop_type",
        "buckets": {"single_family": 200, "townhomes": 50},
    }
    assert [r["operationName"] for r in pyodide.requests] == ["Search_suggestions", "GetHomeAggregation"]
    assert "limit: 0" in pyodide.requests[1]["query"]
    assert "aggregate: { field: prop_type, size: 10 }" in pyodide.requests[1]["query"]


def test_all_homeharvest_modules_parse_under_python_311():
    import ast
    from pathlib import Path

    pkg_dir = Path(__file__).resolve().parent.parent / "homeharvest"
    py_files = sorted(pkg_dir.rglob("*.py"))
    assert py_files, "expected Python files under homeharvest/"
    for path in py_files:
        src = path.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=str(path), feature_version=(3, 11))
        # Python 3.12+ ast.parse(feature_version=(3, 11)) does not gate PEP 701 tokenizer
        # rules, so explicitly guard against backslashes inside f-string expressions.
        for node in ast.walk(tree):
            if isinstance(node, ast.FormattedValue):
                seg = ast.get_source_segment(src, node.value)
                assert not (seg and "\\" in seg), (
                    f"{path}:{node.lineno} has a backslash inside an f-string expression "
                    f"(SyntaxError on Python 3.11): {seg!r}"
                )


def test_validate_filters_and_property_filters_accept_numpy_real_numbers():
    import numpy as np
    from homeharvest.utils import validate_filters, _validate_positive_finite

    validate_filters(
        price_min=np.int64(250000),
        price_max=np.int64(500000),
        baths_min=np.float64(2.5),
        baths_max=np.float64(4.0),
    )
    _validate_positive_finite(np.float64(2.5), "radius")
    _validate_positive_finite(np.int64(5), "radius")

    for bad_val in (True, False, "250000", np.float64("nan"), np.float64("inf"), np.float64("-inf")):
        with pytest.raises(ValueError):
            validate_filters(price_min=bad_val)

    scraper = make_scraper(price_min=np.int64(250000), baths_min=np.float64(2.5))
    filters_str, var_decls, extra_vars = scraper._build_property_filters()
    assert "list_price: { min: 250000 }" in filters_str
    assert "baths: { min: 2.5 }" in filters_str
    assert var_decls == []
    assert extra_vars == {}


def test_validate_property_types_rejects_falsy_non_sequences():
    from homeharvest.utils import validate_property_types

    assert validate_property_types(None) is None
    assert validate_property_types([]) is None
    assert validate_property_types(()) is None

    for bad in ("", False, 0, "single_family"):
        with pytest.raises(ValueError, match="property_type must be a list of strings"):
            validate_property_types(bad)


def test_parallel_pagination_endpoints_has_date_filter_and_hardening(monkeypatch):
    from homeharvest import scrape_property
    from homeharvest.utils import _validate_finite_number

    # 1. No hidden mutable _endpoint_location_criteria state on RealtorScraper
    assert not hasattr(RealtorScraper, "_endpoint_location_criteria")

    # 2. parallel=True multi-page pagination on property_search & closings_search carries location scope on every page
    for endpoint, loc_info, expected_clause in (
        (
            "property_search",
            {"text": "Dallas, TX", "area_type": "city", "city": "Dallas", "state_code": "TX"},
            'city: "Dallas"',
        ),
        (
            "closings_search",
            {"text": "75214", "area_type": "postal_code", "postal_code": "75214"},
            'postal_code: "75214"',
        ),
    ):
        scraper = make_scraper(
            location=loc_info["text"],
            listing_type=ListingType.SOLD,
            search_endpoint=endpoint,
            parallel=True,
        )
        scraper.handle_location = lambda info=loc_info: info
        page_queries = []
        lock = threading.Lock()

        def fake_post(query, variables, operation_name, pq=page_queries, lk=lock):
            offset = variables["offset"]
            with lk:
                pq.append((offset, query, variables))
            count = 200 if offset < 400 else 1
            results = [make_home(offset + i, status="sold") for i in range(count)]
            return {"data": {"homeSearch": {"total": 401, "count": count, "results": results}}}

        scraper._graphql_post = fake_post
        homes = scraper.search()
        assert len(homes) == 401
        assert sorted(offset for offset, _, _ in page_queries) == [0, 200, 400]
        for _, query, _ in page_queries:
            assert f"homeSearch: {endpoint}(" in query
            assert expected_clause in query
            assert "bucket:" not in query
            assert "search_location" not in query

    # 3. _has_date_filter() treats 0 consistently with is not None
    zero_days_scraper = make_scraper(last_x_days=0)
    assert zero_days_scraper._has_date_filter() is True
    assert make_scraper()._has_date_filter() is False

    # 4. _validate_finite_number catches OverflowError on huge ints and raises ValueError
    with pytest.raises(ValueError, match="finite number"):
        _validate_finite_number(10**400, "price_min")

    # 5. ASCII-only ZIP regex rejects non-ASCII Unicode digits in _resolve_market_trends_location
    mt_scraper = RealtorScraper(ScraperInput(location="Dallas, TX", return_type=ReturnType.raw))
    suggestion_terms = []

    def fake_handle_loc(self_s):
        suggestion_terms.append(self_s.location)
        return None

    monkeypatch.setattr(RealtorScraper, "handle_location", fake_handle_loc)
    assert mt_scraper._resolve_market_trends_location("١٢٣٤٥") is None
    assert suggestion_terms == ["١٢٣٤٥"]
    assert mt_scraper._resolve_market_trends_location("75214") == ("postal_code", "75214")

    # 6. Single-bound date_from / date_to on home_search + foreclosure=False end-to-end query emission
    emitted = []
    monkeypatch.setattr(
        RealtorScraper,
        "handle_location",
        lambda self_s: {"text": "Dallas, TX", "area_type": "city", "city": "Dallas", "state_code": "TX"},
    )
    monkeypatch.setattr(
        RealtorScraper,
        "_graphql_post",
        lambda self_s, q, v, op: (
            emitted.append((q, v)),
            {"data": {"homeSearch": {"total": 0, "count": 0, "results": []}}},
        )[1],
    )
    scrape_property(location="Dallas, TX", listing_type="for_sale", date_from="2026-01-01", return_type="raw")
    assert 'list_date: { min: "2026-01-01" }' in emitted[-1][0]
    assert "max:" not in emitted[-1][0]

    scrape_property(location="Dallas, TX", listing_type="for_sale", date_to="2026-06-30", return_type="raw")
    assert 'list_date: { max: "2026-06-30" }' in emitted[-1][0]
    assert "min:" not in emitted[-1][0]

    scrape_property(location="Dallas, TX", listing_type="for_sale", foreclosure=False, return_type="raw")
    assert "foreclosure: false" in emitted[-1][0]


def test_decompose_location_address_cases_and_errors():
    # property_search with mpr_id -> property_id only (JSON-escaped)
    p_scraper = make_scraper(location="123 Main St, Dallas, TX 75201", search_endpoint="property_search")
    assert (
        p_scraper._decompose_location_for_endpoint(
            {
                "area_type": "address",
                "text": "123 Main St, Dallas, TX 75201",
                "line": "123 Main St",
                "postal_code": "75201",
                "city": "Dallas",
                "state_code": "TX",
                "mpr_id": "999000",
            }
        )
        == 'property_id: ["999000"]'
    )

    # property_search without mpr_id -> street line + postal_code (preferred over city/state)
    assert (
        p_scraper._decompose_location_for_endpoint(
            {
                "area_type": "address",
                "text": '123 "Oak" St #4B, Dallas, TX 75201',
                "line": '123 "Oak" St #4B',
                "postal_code": "75201",
                "city": "Dallas",
                "state_code": "TX",
            }
        )
        == 'address: "123 \\"Oak\\" St #4B"\npostal_code: "75201"'
    )

    # closings_search without postal_code -> street line + city + state_code
    c_scraper = make_scraper(location="123 Main St, Dallas, TX", search_endpoint="closings_search")
    assert (
        c_scraper._decompose_location_for_endpoint(
            {
                "area_type": "address",
                "text": "123 Main St, Dallas, TX",
                "line": "123 Main St",
                "city": "Dallas",
                "state_code": "TX",
            }
        )
        == 'address: "123 Main St"\ncity: "Dallas"\nstate_code: "TX"'
    )

    # closings_search without line -> fallback heuristic extracts street line before first comma
    assert (
        c_scraper._decompose_location_for_endpoint(
            {
                "area_type": "address",
                "text": "123 Main St, Dallas, TX 75201",
                "postal_code": "75201",
            }
        )
        == 'address: "123 Main St"\npostal_code: "75201"'
    )

    # Missing usable street line or missing both postal_code and city+state_code -> ValueError
    for bad_info in (
        {"area_type": "address", "text": "123 Main St, Dallas, TX"},
        {"area_type": "address", "text": "123 Main St, Dallas", "city": "Dallas"},
        {"area_type": "address", "text": "", "postal_code": "75201"},
        {"area_type": "address", "line": "   ", "text": "   ", "postal_code": "75201"},
    ):
        with pytest.raises(ValueError):
            c_scraper._decompose_location_for_endpoint(bad_info)
        with pytest.raises(ValueError):
            p_scraper._decompose_location_for_endpoint(bad_info)
