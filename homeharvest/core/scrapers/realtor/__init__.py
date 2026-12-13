"""
homeharvest.realtor.__init__
~~~~~~~~~~~~

This module implements the scraper for realtor.com
"""

from __future__ import annotations

import copy
import json
import logging
import random
import re
import threading
import warnings
from concurrent.futures import Future, as_completed
from json import JSONDecodeError
from typing import Dict, Union

from tenacity import (
    retry,
    retry_if_exception_type,
    retry_if_not_exception_type,
    wait_exponential,
    stop_after_attempt,
)

from .. import Scraper, DEFAULT_HEADERS
from ..http import HttpResponse
from .. import runtime
from ....exceptions import AuthenticationError, RateLimitError, HomeHarvestWarning, NetworkError
from ....utils import (
    _pandas,
    _validate_finite_number,
    _validate_positive_finite,
    SERVER_SORT_FIELDS as _SERVER_SORT_FIELDS,
    validate_aggregate_args,
    validate_market_trends_args,
    validate_search_endpoint,
)
from ..models import (
    MarketTrends,
    Property,
    ListingType,
    ReturnType,
)
from .queries import (
    GENERAL_RESULTS_QUERY,
    HOMES_DATA,
    SEARCH_SUGGESTIONS_QUERY,
    EXTRA_PROPERTY_FRAGMENT,
    build_market_trends_query,
)
from .parsers import _parse_datetime, _to_float, _to_int
from .processors import (
    process_property,
    process_extra_property_details,
    get_key
)

logger = logging.getLogger("homeharvest")

#: Errors that mean "this request failed, but results fetched so far are still good".
RECOVERABLE_ERRORS = (AuthenticationError, RateLimitError, NetworkError, JSONDecodeError)

#: Listing types searched when listing_type=None and a date filter is used.
#: OFF_MARKET has no list/sold date to filter on, so it is left out in that case.
DATED_LISTING_TYPES = [
    ListingType.FOR_SALE,
    ListingType.FOR_RENT,
    ListingType.SOLD,
    ListingType.PENDING,
]


class RealtorScraper(Scraper):
    SEARCH_GQL_URL = "https://www.realtor.com/frontdoor/graphql"
    NUM_PROPERTY_WORKERS = 20  #: CPU-only parsing threads (no network)
    DEFAULT_PAGE_SIZE = 200

    #: Politeness / resilience settings
    MAX_PAGE_WORKERS = 4  #: max concurrent page requests when parallel=True
    DETAIL_BATCH_SIZE = 20  #: properties per extra-details request (the API rejects large queries)
    DETAIL_WORKERS = 4  #: max concurrent extra-details requests when parallel=True (HttpClient caps the total at 4)
    MAX_RETRIES = 5  #: retries for 429 / 5xx responses
    NETWORK_RETRIES = 2  #: retries for connection / timeout / protocol errors
    BACKOFF_BASE = 1.0  #: seconds; doubles every retry
    BACKOFF_CAP = 30.0  #: max seconds to wait between retries
    RETRY_STATUS_CODES = {429, 500, 502, 503, 504}

    #: sort fields the search API accepts (pending_date is sorted client-side only)
    SERVER_SORT_FIELDS = frozenset(_SERVER_SORT_FIELDS)

    _DATE_SORT_FIELD_ATTRS = {
        "list_date": "list_date",
        "sold_date": "last_sold_date",
        "pending_date": "pending_date",
        "last_update_date": "last_update_date",
        "price_reduced_date": "price_reduced_date",
        "when_indexed": "when_indexed",
    }
    _DESCRIPTION_SORT_FIELDS = frozenset({"sqft", "lot_sqft", "beds", "year_built"})

    #: Declarative table of search filter criteria -> (graphql_field, kind, attr_spec)
    _FILTER_SPECS = (
        ("beds", "range", ("beds_min", "beds_max")),
        ("baths", "range", ("baths_min", "baths_max")),
        ("sqft", "range", ("sqft_min", "sqft_max")),
        ("list_price", "range", ("price_min", "price_max")),
        ("lot_sqft", "range", ("lot_sqft_min", "lot_sqft_max")),
        ("year_built", "range", ("year_built_min", "year_built_max")),
        ("sold_price", "range", ("sold_price_min", "sold_price_max")),
        ("garage", "range", ("garage_min", "garage_max")),
        ("hoa_fee", "range", ("hoa_fee_min", "hoa_fee_max")),
        ("foreclosure", "bool", "foreclosure"),
        ("no_hoa_fee", "bool", "no_hoa_fee"),
        ("new_construction", "bool", "new_construction"),
        ("short_sale", "bool", "short_sale"),
        ("source_id", "str_list", "source_id"),
        ("source_listing_id", "str_scalar", "source_listing_id"),
        ("exclude_property_ids", "str_list", "exclude_property_ids"),
        ("tags", "str_list", "tags"),
        ("exclude_tags", "str_list", "exclude_tags"),
        ("keywords", "str_list", "keywords"),
        ("boundary", "geojson_var", "boundary"),
    )

    def __init__(self, scraper_input):
        validate_search_endpoint(scraper_input.search_endpoint, scraper_input)
        super().__init__(scraper_input)

    @staticmethod
    def _minify_query(query: str) -> str:
        """Minify GraphQL query by collapsing whitespace to single spaces."""
        # Split on whitespace, filter empty strings, join with single space
        return ' '.join(query.split())

    @staticmethod
    def _sleep(seconds: float) -> None:
        runtime.sleep(seconds)  #: time.sleep, or a JS timer under Pyodide

    def _backoff_seconds(self, attempt: int, response: HttpResponse | None = None) -> float:
        """Exponential backoff with full jitter, honoring Retry-After when the server sends it."""
        if response is not None:
            retry_after = response.headers.get("Retry-After") if response.headers else None
            if retry_after:
                try:
                    return min(self.BACKOFF_CAP, max(0.0, float(retry_after))) + random.uniform(0, 1)
                except ValueError:
                    pass
        delay = min(self.BACKOFF_CAP, self.BACKOFF_BASE * (2 ** attempt))
        return delay / 2 + random.uniform(0, delay / 2)

    def _graphql_post(self, query: str, variables: dict, operation_name: str) -> dict:
        """
        Execute a GraphQL query.

        Retries 429 / 5xx responses with exponential backoff and jitter. Raises
        RateLimitError if the server is still rate limiting after MAX_RETRIES, and
        AuthenticationError on 403 Forbidden.

        Args:
            query: GraphQL query string (must include operationName matching operation_name param)
            variables: Query variables dictionary
            operation_name: Name of the GraphQL operation

        Returns:
            Response JSON dictionary
        """
        payload = {
            "operationName": operation_name,
            "query": self._minify_query(query),
            "variables": variables,
        }
        body = json.dumps(payload, separators=(',', ':'))

        #: with a rotating proxy a 403 can clear up on the next request, so retry it a little,
        #: on a new connection (the pooled one would keep the same proxy exit IP)
        max_forbidden_retries = 2 if self.proxy else 0
        forbidden_retries = 0
        network_retries = 0
        attempt = 0

        #: another thread was told to slow down (429): wait with it instead of piling on
        wait = self.http.pause_remaining()
        if wait > 0:
            self._sleep(wait)

        while True:
            try:
                response = self.http.post(
                    self.SEARCH_GQL_URL, headers=DEFAULT_HEADERS, data=body, fresh_connection=forbidden_retries > 0
                )
            except NetworkError as exc:
                if network_retries >= self.NETWORK_RETRIES:
                    raise
                delay = self._backoff_seconds(network_retries)
                logger.info("%s on %s, retrying in %.1fs", exc, operation_name, delay)
                self._sleep(delay)
                network_retries += 1
                continue

            if response.status_code in self.RETRY_STATUS_CODES:
                if attempt >= self.MAX_RETRIES:
                    if response.status_code == 429:
                        raise RateLimitError(
                            f"Rate limited (429 Too Many Requests) after {self.MAX_RETRIES} retries. "
                            "Wait a few minutes, use a proxy, or use parallel=False.",
                            response=response,
                        )
                    response.raise_for_status()
                delay = self._backoff_seconds(attempt, response)
                logger.info("HTTP %s from %s, retrying in %.1fs", response.status_code, operation_name, delay)
                if response.status_code == 429:
                    self.http.pause(delay)
                self._sleep(delay)
                attempt += 1
                continue

            if response.status_code == 403:
                if forbidden_retries < max_forbidden_retries:
                    forbidden_retries += 1
                    self._sleep(self._backoff_seconds(forbidden_retries))
                    continue
                raise AuthenticationError(
                    "Received 403 Forbidden from the property data API. "
                    "You may be blocked for sending too many requests; wait a bit, use a proxy, or use parallel=False.",
                    response=response,
                )

            return response.json()

    @retry(
        retry=retry_if_not_exception_type((AuthenticationError, RateLimitError)),
        wait=wait_exponential(multiplier=1, min=1, max=4),
        stop=stop_after_attempt(3),
        reraise=True,
        sleep=lambda seconds: runtime.sleep(seconds),  #: looked up per call, so tests can patch runtime.sleep
    )
    def handle_location(self):
        variables = {
            "searchInput": {
                "search_term": self.location
            }
        }

        response_json = self._graphql_post(SEARCH_SUGGESTIONS_QUERY, variables, "Search_suggestions")

        if (
            response_json is None
            or "data" not in response_json
            or response_json["data"] is None
            or "search_suggestions" not in response_json["data"]
            or response_json["data"]["search_suggestions"] is None
            or "geo_results" not in response_json["data"]["search_suggestions"]
            or not response_json["data"]["search_suggestions"]["geo_results"]
        ):
            # If we got a 400 error with "Required parameter is missing", raise to trigger retry
            if response_json and "errors" in response_json:
                error_msgs = [e.get("message", "") for e in response_json.get("errors", [])]
                if any("Required parameter is missing" in msg for msg in error_msgs):
                    raise Exception(f"Transient API error: {error_msgs}")
            return None

        geo_result = response_json["data"]["search_suggestions"]["geo_results"][0]
        geo = geo_result.get("geo", {})

        result = {
            "text": geo_result.get("text"),
            "area_type": geo.get("area_type"),
            "city": geo.get("city"),
            "state_code": geo.get("state_code"),
            "postal_code": geo.get("postal_code"),
            "county": geo.get("county"),
            "centroid": geo.get("centroid"),
            "neighborhood": geo.get("neighborhood"),
            "slug_id": geo.get("slug_id"),
            "line": geo.get("line"),
        }

        if geo.get("area_type") == "address":
            # Try to get mpr_id directly from API response first
            if geo.get("mpr_id"):
                result["mpr_id"] = geo.get("mpr_id")
            else:
                # Fallback: extract from _id field if it has addr: prefix
                geo_id = geo.get("_id", "")
                if geo_id.startswith("addr:"):
                    result["mpr_id"] = geo_id.replace("addr:", "")

        return result

    def get_latest_listing_id(self, property_id: str) -> str | None:
        query = """
                fragment ListingFragment on Listing {
                    listing_id
                    primary
                }
                query GetPropertyListingId($property_id: ID!) {
                    property(id: $property_id) {
                        listings {
                            ...ListingFragment
                        }
                    }
                }
                """

        variables = {"property_id": property_id}
        response_json = self._graphql_post(query, variables, "GetPropertyListingId")

        property_info = response_json["data"]["property"]
        if property_info["listings"] is None:
            return None

        primary_listing = next(
            (listing for listing in property_info["listings"] if listing["primary"]),
            None,
        )
        if primary_listing:
            return primary_listing["listing_id"]
        else:
            return property_info["listings"][0]["listing_id"]

    def handle_home(self, property_id: str) -> list[Property]:
        """Fetch single home with proper error handling."""
        query = (
            """query GetHomeDetails($property_id: ID!) {
                    home(property_id: $property_id) %s
                }"""
            % HOMES_DATA
        )

        variables = {"property_id": property_id}

        try:
            data = self._graphql_post(query, variables, "GetHomeDetails")

            # Check for errors or missing data
            if "errors" in data or "data" not in data:
                return []

            if data["data"] is None or "home" not in data["data"]:
                return []

            property_info = data["data"]["home"]
            if property_info is None:
                return []

            # Process based on return type
            if self.return_type != ReturnType.raw:
                return [process_property(property_info, self.mls_only, self.extra_property_data,
                                       self.exclude_pending, self.listing_type, get_key,
                                       process_extra_property_details)]
            else:
                return [property_info]

        except Exception:
            return []

    def _build_property_filters(self) -> tuple[str, list[str], dict]:
        """Build GraphQL property filter lines, variable declarations, and extra variables."""
        filters: list[str] = []
        var_decls: list[str] = []
        extra_variables: dict = {}

        for gql_field, kind, attr_spec in self._FILTER_SPECS:
            if kind == "range":
                min_attr, max_attr = attr_spec
                min_val = getattr(self, min_attr, None)
                max_val = getattr(self, max_attr, None)
                parts = []
                if min_val is not None:
                    _validate_finite_number(min_val, min_attr)
                    parts.append(f"min: {min_val}")
                if max_val is not None:
                    _validate_finite_number(max_val, max_attr)
                    parts.append(f"max: {max_val}")
                if parts:
                    filters.append(f"{gql_field}: {{ {' '.join(parts)} }}")
            elif kind == "bool":
                val = getattr(self, attr_spec, None)
                if val is not None:
                    filters.append(f"{gql_field}: {'true' if val else 'false'}")
            elif kind == "str_list":
                val = getattr(self, attr_spec, None)
                if val is None:
                    continue
                if isinstance(val, str):
                    items = [val] if val else []
                else:
                    items = [str(item) for item in val if item is not None and str(item) != ""]
                if items:
                    filters.append(f"{gql_field}: {json.dumps(items)}")
            elif kind == "str_scalar":
                val = getattr(self, attr_spec, None)
                if val is not None and str(val).strip() != "":
                    filters.append(f"{gql_field}: {json.dumps(str(val))}")
            elif kind == "geojson_var":
                val = getattr(self, attr_spec, None)
                if val is not None:
                    filters.append(f"{gql_field}: ${gql_field}")
                    var_decls.append(f"${gql_field}: GeoJSON")
                    extra_variables[gql_field] = val

        return "\n".join(filters), var_decls, extra_variables

    #: Supported resolved area_types per non-default GraphQL search endpoint
    _ENDPOINT_AREA_TYPES: dict[str, tuple[str, ...]] = {
        "closings_search": ("postal_code", "city", "address"),
        "property_search": ("postal_code", "city", "neighborhood", "address"),
    }

    #: Scope templates `(var_decls, criteria)` for `home_search` search types
    _HOME_SEARCH_SCOPES: dict[str, tuple[tuple[str, ...], str]] = {
        "comps": (
            ("$coordinates: [Float]!", "$radius: String!"),
            "nearby: {\n                    coordinates: $coordinates\n                    radius: $radius\n                }",
        ),
        "area": (
            ("$search_location: SearchLocation",),
            "search_location: $search_location",
        ),
        "filter": (
            (),
            "",
        ),
    }

    @staticmethod
    def _extract_centroid_coords(location_info: dict | None) -> list[float] | None:
        """Extract validated `[lon, lat]` centroid coordinates from a resolved location dict."""
        if not isinstance(location_info, dict):
            return None
        centroid = location_info.get("centroid")
        if not isinstance(centroid, dict) or centroid.get("lon") is None or centroid.get("lat") is None:
            return None
        lon, lat = centroid["lon"], centroid["lat"]
        _validate_finite_number(lon, "centroid.lon")
        _validate_finite_number(lat, "centroid.lat")
        return [lon, lat]

    def _build_home_search_scope(
        self, location_info: dict | None, *, require_radius_for_address: bool = False
    ) -> tuple[str, list[str], str, dict] | None:
        """Build `(search_type, scope_var_decls, scope_criteria, scope_variables)` for `home_search`.

        Returns None when an address search has no valid centroid coordinates.
        """
        if location_info is None:
            search_type = "filter"
            scope_variables: dict = {}
        elif location_info.get("area_type") == "address":
            if require_radius_for_address and self.radius is None:
                raise ValueError("aggregating a single street address requires radius")
            coords = self._extract_centroid_coords(location_info)
            if coords is None:
                return None
            search_type = "comps"
            scope_variables = {
                "coordinates": coords,  # GeoJSON order: [lon, lat]
                "radius": f"{self.radius}mi",
            }
        else:
            search_type = "area"
            scope_variables = {
                "search_location": {"location": location_info.get("text")},
            }

        scope_var_decls, scope_criteria = self._HOME_SEARCH_SCOPES[search_type]
        return search_type, list(scope_var_decls), scope_criteria, scope_variables

    def _decompose_location_for_endpoint(self, location_info: dict | None) -> str:
        """Decompose a handle_location() dict into discrete GraphQL criteria for property_search / closings_search."""
        if location_info is None:
            return ""

        allowed_area_types = self._ENDPOINT_AREA_TYPES.get(self.search_endpoint)
        if allowed_area_types is None:
            raise ValueError(f"Unsupported search_endpoint: {self.search_endpoint!r}.")

        if self.search_endpoint == "closings_search" and self.radius is not None:
            raise ValueError("radius is not supported with search_endpoint='closings_search'.")

        area_type = location_info.get("area_type")
        if area_type not in allowed_area_types:
            raise ValueError(
                f"Unsupported location area_type {area_type!r} for search_endpoint={self.search_endpoint!r}. "
                f"Supported area types: {', '.join(allowed_area_types)}."
            )

        if self.radius is not None:  #: property_search + radius -> SearchAPINearby
            _validate_positive_finite(self.radius, "radius")
            coords = self._extract_centroid_coords(location_info)
            if coords is None:
                raise ValueError("radius with search_endpoint='property_search' requires a resolved location centroid.")
            lon, lat = coords
            return f"nearby: {{ coordinates: [{lon}, {lat}], radius: {json.dumps(f'{self.radius}mi')} }}"

        if area_type == "postal_code":
            postal_code = location_info.get("postal_code")
            if not postal_code:
                raise ValueError("Resolved postal_code location is missing 'postal_code'.")
            return f"postal_code: {json.dumps(str(postal_code))}"

        if area_type == "city":
            city = location_info.get("city")
            state_code = location_info.get("state_code")
            if not city or not state_code:
                raise ValueError("Resolved city location is missing 'city' or 'state_code'.")
            return f"city: {json.dumps(str(city))}\nstate_code: {json.dumps(str(state_code))}"

        if area_type == "neighborhood":
            neighborhood = location_info.get("neighborhood")
            if not neighborhood:
                raise ValueError("Resolved neighborhood location is missing 'neighborhood'.")
            parts = [f"name: {json.dumps(str(neighborhood))}"]
            if location_info.get("city"):
                parts.append(f"city: {json.dumps(str(location_info['city']))}")
            if location_info.get("state_code"):
                parts.append(f"state_code: {json.dumps(str(location_info['state_code']))}")
            return f"neighborhoods: [{{ {', '.join(parts)} }}]"

        if self.search_endpoint == "property_search":
            raw_mpr_id = location_info.get("mpr_id")
            mpr_id = str(raw_mpr_id).strip() if raw_mpr_id is not None else ""
            if mpr_id:
                return f"property_id: [{json.dumps(mpr_id)}]"

        raw_line = location_info.get("line")
        line = str(raw_line).strip() if raw_line is not None else ""
        if not line:
            # Fallback heuristic when a response or test mock omits geo.line
            raw_text = location_info.get("text")
            line = str(raw_text).split(",")[0].strip() if raw_text is not None else ""
        if not line:
            raise ValueError("Resolved address location is missing street 'line' or 'text'.")

        postal_code = location_info.get("postal_code")
        postal_str = str(postal_code).strip() if postal_code is not None else ""
        if postal_str:
            return f"address: {json.dumps(line)}\npostal_code: {json.dumps(postal_str)}"

        city = location_info.get("city")
        state_code = location_info.get("state_code")
        city_str = str(city).strip() if city is not None else ""
        state_str = str(state_code).strip() if state_code is not None else ""
        if city_str and state_str:
            return (
                f"address: {json.dumps(line)}\n"
                f"city: {json.dumps(city_str)}\n"
                f"state_code: {json.dumps(state_str)}"
            )

        raise ValueError(
            "Resolved address location requires 'postal_code' or both 'city' and 'state_code' "
            f"for search_endpoint={self.search_endpoint!r}."
        )

    def _normalize_listing_types(self) -> list[ListingType]:
        """Return deduplicated list of ListingType values for query criteria construction."""
        if self.listing_type is None:
            # When None, return all common listing types as documented
            # Note: NEW_COMMUNITY, OTHER, and READY_TO_BUILD are excluded as they typically return no results
            return [
                ListingType.FOR_SALE,
                ListingType.FOR_RENT,
                ListingType.SOLD,
                ListingType.PENDING,
                ListingType.OFF_MARKET,
            ]
        if isinstance(self.listing_type, list):
            return list(dict.fromkeys(self.listing_type))
        return [self.listing_type]

    def _build_search_criteria(self) -> tuple[str, list[str], dict]:
        """Build shared GraphQL query criteria (status, date, property_type, filters, pending, open_house).

        Shared by `general_search()` and `aggregate_properties()` so criteria serialization
        never drifts between them.
        """
        date_param = ""
        listing_types = self._normalize_listing_types()

        if self.search_endpoint == "closings_search":
            date_field = "sold_date"
        elif len(listing_types) == 1 and listing_types[0] == ListingType.SOLD:
            date_field = "sold_date"
        elif (
            self.search_endpoint == "home_search"
            and len(listing_types) == 1
            and listing_types[0] in (ListingType.FOR_SALE, ListingType.FOR_RENT)
        ):
            date_field = "list_date"
        else:
            # Skip server-side date filtering for mixed types, PENDING (pending_date/contract_date
            # filters are broken in the API; client-side filtering applies), or non-sold endpoints.
            date_field = None

        # Build date parameter (expand to full days if hour-based filtering is used)
        if date_field:
            has_hour_precision = (self.date_from_precision == "hour" or self.date_to_precision == "hour")

            if has_hour_precision and (self.date_from or self.date_to):
                from datetime import datetime

                min_date = None
                max_date = None

                if self.date_from:
                    try:
                        dt_from = datetime.fromisoformat(self.date_from.replace('Z', '+00:00'))
                        min_date = dt_from.strftime("%Y-%m-%d")
                    except (ValueError, AttributeError):
                        pass

                if self.date_to:
                    try:
                        dt_to = datetime.fromisoformat(self.date_to.replace('Z', '+00:00'))
                        max_date = dt_to.strftime("%Y-%m-%d")
                    except (ValueError, AttributeError):
                        pass

                if min_date and max_date:
                    date_param = f'{date_field}: {{ min: "{min_date}", max: "{max_date}" }}'
                elif min_date:
                    date_param = f'{date_field}: {{ min: "{min_date}" }}'
                elif max_date:
                    date_param = f'{date_field}: {{ max: "{max_date}" }}'

            elif self.past_hours:
                days = max(1, int(self.past_hours / 24) + 1)
                date_param = f'{date_field}: {{ min: "$today-{days}D" }}'

            elif self.date_from and self.date_to:
                date_param = (
                    f"{date_field}: {{ min: {json.dumps(str(self.date_from))}, "
                    f"max: {json.dumps(str(self.date_to))} }}"
                )
            elif self.date_from:
                date_param = f"{date_field}: {{ min: {json.dumps(str(self.date_from))} }}"
            elif self.date_to:
                date_param = f"{date_field}: {{ max: {json.dumps(str(self.date_to))} }}"
            elif self.last_x_days:
                date_param = f'{date_field}: {{ min: "$today-{self.last_x_days}D" }}'

        property_type_param = ""
        if self.property_type:
            property_types = [pt.value for pt in self.property_type]
            property_type_param = f"type: {json.dumps(property_types)}"

        property_filters_param, var_decls, extra_variables = self._build_property_filters()

        # Handle PENDING with or_filters
        # Only use or_filters on home_search when PENDING is the only type or mixed only with FOR_SALE
        # Using or_filters with other types (SOLD, FOR_RENT, etc.) will exclude those types
        has_pending = ListingType.PENDING in listing_types
        other_types = [lt for lt in listing_types if lt not in [ListingType.PENDING, ListingType.FOR_SALE]]
        use_or_filters = self.search_endpoint == "home_search" and has_pending and len(other_types) == 0
        pending_or_contingent_param = (
            "or_filters: { contingent: true, pending: true }" if use_or_filters else ""
        )

        # Build status parameter (omitted on closings_search, which has no status field)
        # For PENDING, we need to query as FOR_SALE with or_filters for pending/contingent
        if self.search_endpoint == "closings_search":
            status_param = ""
        else:
            status_types = []
            for lt in listing_types:
                if lt == ListingType.PENDING:
                    if ListingType.FOR_SALE not in status_types:
                        status_types.append(ListingType.FOR_SALE)
                else:
                    if lt not in status_types:
                        status_types.append(lt)

            if status_types:
                status_values = [st.value.lower() for st in status_types]
                if len(status_values) == 1:
                    status_param = f"status: {status_values[0]}"
                else:
                    status_param = f"status: [{', '.join(status_values)}]"
            else:
                status_param = ""  # No status parameter means return all types

        open_house_param = self._open_house_param() if self.search_endpoint == "home_search" else ""

        common_criteria = "\n".join(
            part
            for part in (
                status_param,
                date_param,
                property_type_param,
                property_filters_param,
                pending_or_contingent_param,
                open_house_param,
            )
            if part
        )
        return common_criteria, var_decls, extra_variables

    def general_search(
        self,
        variables: dict,
        search_type: str,
        finish: bool = True,
        scope: tuple[list[str], str] | None = None,
    ) -> Dict[str, Union[int, Union[list[Property], list[dict]]]]:
        """
        Handles a location area & returns a list of properties.

        finish=False returns the raw results (no extra details, not processed); pass them
        to _finish_page later.
        """
        common_criteria, var_decls, extra_variables = self._build_search_criteria()
        if extra_variables:
            variables = {**extra_variables, **variables}

        # Build sort parameter (fields the API rejects, like pending_date, are sorted client-side only)
        server_sort_by = self.sort_by if self.sort_by in self.SERVER_SORT_FIELDS else None
        if server_sort_by:
            sort_param = f"sort: [{{ field: {server_sort_by}, direction: {self.sort_direction} }}]"
        elif isinstance(self.listing_type, ListingType) and self.listing_type == ListingType.SOLD:
            sort_param = "sort: [{ field: sold_date, direction: desc }]"
        else:
            sort_param = ""  #: prioritize normal fractal sort from realtor

        # Build bucket parameter (only home_search accepts bucket; omit on property_search / closings_search)
        bucket_param = ""
        if self.search_endpoint == "home_search" and not server_sort_by:
            bucket_param = 'bucket: { sort: "fractal_v1.1.3_fr" }'

        if scope is not None or search_type in self._HOME_SEARCH_SCOPES:
            if scope is not None:
                scope_var_decls, scope_criteria = scope
            else:
                scope_var_decls, scope_criteria = self._HOME_SEARCH_SCOPES[search_type]

            if search_type == "comps":  #: comps search, came from an address
                query_var_decls = [*scope_var_decls, "$offset: Int!", *var_decls]
                search_args = sort_param
            elif search_type == "area":  #: general search, came from a general location
                query_var_decls = [*scope_var_decls, "$offset: Int", *var_decls]
                search_args = "\n".join(part for part in (bucket_param, sort_param) if part)
            else:  #: filter-scoped search (boundary / source_listing_id / decomposed endpoint criteria)
                query_var_decls = [*scope_var_decls, *var_decls, "$offset: Int"]
                search_args = "\n".join(part for part in (bucket_param, sort_param) if part)

            var_decl_str = ",\n".join(query_var_decls)
            query = f"""query GetHomeSearch(
                    {var_decl_str}
                ) {{
                    homeSearch: {self.search_endpoint}(
                        query: {{
                            {scope_criteria}
                            {common_criteria}
                        }}
                        {search_args}
                        limit: 200
                        offset: $offset
                    ) {GENERAL_RESULTS_QUERY}
                }}"""
        else:  #: general search, came from an address
            query = (
                """query GetHomeSearch(
                        $property_id: [ID]!
                        $offset: Int!,
                    ) {
                        homeSearch: home_search(
                            query: {
                                property_id: $property_id
                            }
                            limit: 1
                            offset: $offset
                        ) %s
                    }"""
                % GENERAL_RESULTS_QUERY
            )

        response_json = self._graphql_post(query, variables, "GetHomeSearch")
        search_key = "homeSearch"

        properties: list[Union[Property, dict]] = []

        if (
            response_json is None
            or "data" not in response_json
            or response_json["data"] is None
            or search_key not in response_json["data"]
            or response_json["data"][search_key] is None
            or "results" not in response_json["data"][search_key]
        ):
            return {"total": 0, "properties": []}

        properties_list = response_json["data"][search_key]["results"]
        total_properties = response_json["data"][search_key]["total"]
        offset = variables.get("offset", 0)

        #: limit the number of properties to be processed
        #: example: offset=0, limit=250 -> the page at offset 200 keeps 50;
        #: offset=200, limit=200 -> the page at offset 200 keeps all 200
        properties_list: list[dict] = properties_list[: self.offset + self.limit - offset]

        return {
            "total": total_properties,
            "properties": self._finish_page(properties_list) if finish else properties_list,
        }

    def _finish_page(self, properties_list: list[dict]) -> list:
        """Add extra details (if asked for) to one page of raw results and process it."""
        if self.extra_property_data and not self._defer_extra_property_data:
            self._merge_extra_details(properties_list)
        return self._process_results(properties_list)

    #: set on the inner search of _search_pending_with_dates: fetch raw, enrich later
    _defer_extra_property_data = False

    def _merge_extra_details(self, properties_list: list[dict]) -> None:
        """Fetch extra details for raw search results and merge them in place."""
        if not properties_list:
            return
        property_ids = [data["property_id"] for data in properties_list]
        extra_property_details = self.get_bulk_prop_details(property_ids) or {}

        for result in properties_list:
            specific_details_for_property = dict(extra_property_details.get(result["property_id"], {}))

            #: address is retrieved on both homes and search homes, so when merged, homes overrides,
            # this gets the internal data we want and only updates that (migrate to a func if more fields)
            if "location" in specific_details_for_property:
                result["location"].update(specific_details_for_property["location"])
                del specific_details_for_property["location"]

            result.update(specific_details_for_property)

    def _process_results(self, properties_list: list[dict]) -> list:
        """Turn raw results into Property models (unless return_type is raw), keeping API order."""
        if self.return_type == ReturnType.raw or self._defer_extra_property_data:
            return properties_list

        with runtime.new_executor(self.NUM_PROPERTY_WORKERS) as executor:
            futures = [
                executor.submit(process_property, result, self.mls_only, self.extra_property_data,
                                self.exclude_pending, self.listing_type, get_key, process_extra_property_details)
                for result in properties_list
            ]
            return [prop for prop in (future.result() for future in futures) if prop]

    def _search_pending_with_dates(self, location_info: dict | None):
        """PENDING + date filter: the API can't filter or sort on pending_date, so fetch the pending
        listings raw, filter them client-side, and only then fetch extra details for the survivors."""
        inner = copy.copy(self)
        inner._defer_extra_property_data = True
        homes = inner._search_location(location_info)  #: raw dicts, already date-filtered

        if self.extra_property_data:
            self._merge_extra_details(homes)

        homes = self._process_results(homes)
        if self.sort_by:
            homes = self._apply_sort(homes)
        return homes

    def _open_house_param(self) -> str:
        """Server-side open house filter (only listings with an open house in the window)."""
        if self.open_house_from or self.open_house_to:
            min_date = self.open_house_from or "$today"
            if self.open_house_to:
                #: the API's max is exclusive (midnight at the start of that day), so ask for the
                #: day after: open_house_to="2026-11-29" keeps Sunday's open houses
                from datetime import date, timedelta
                max_date = (date.fromisoformat(self.open_house_to) + timedelta(days=1)).isoformat()
                return f'open_house: {{ min: "{min_date}", max: "{max_date}" }}'
            return f'open_house: {{ min: "{min_date}" }}'
        if self.open_house:
            return 'open_house: { min: "$today" }'
        return ""

    def _has_date_filter(self) -> bool:
        return any(v is not None for v in (self.last_x_days, self.past_hours, self.date_from, self.date_to))

    def _split_listing_types(self) -> list[ListingType] | None:
        """Listing types to search one at a time, or None for a single combined search.

        Each listing type filters on a different date (sold_date for sold, list_date for
        for_sale / for_rent, pending_date client-side for pending), so a date filter with
        several listing types needs one search per type (issue #143).
        """
        if self.search_endpoint != "home_search":
            return None
        if not self._has_date_filter():
            return None
        if self.listing_type is None:
            return list(DATED_LISTING_TYPES)
        if isinstance(self.listing_type, list) and len(self.listing_type) > 1:
            return list(dict.fromkeys(self.listing_type))  #: dedupe, keep order
        return None

    def search(self):
        try:
            return self._search()
        finally:
            self.http.close()  #: drop the pooled connection (it reopens if this scraper is reused)

    def _search(self):
        has_location = isinstance(self.location, str) and bool(self.location.strip())
        if has_location:
            location_info = self.handle_location()
            if not location_info:
                return []
        else:
            location_info = None

        if (
            self.search_endpoint == "home_search"
            and location_info is not None
            and location_info.get("area_type") == "address"
            and not self.radius
        ):  #: single address search, non comps
            return self.handle_home(location_info["mpr_id"])

        #: a one-item list behaves exactly like a single listing type
        if isinstance(self.listing_type, list) and len(self.listing_type) == 1:
            self.listing_type = self.listing_type[0]

        split_types = self._split_listing_types()
        if split_types:
            return self._search_each_listing_type(location_info, split_types)

        return self._search_location(location_info)

    def _search_each_listing_type(self, location_info: dict | None, listing_types: list[ListingType]):
        """Run one search per listing type (each with its own date field), merge, dedupe on property_id."""
        merged = []
        seen = set()

        for listing_type in listing_types:
            child = copy.copy(self)
            child.listing_type = listing_type
            child.sort_by = self.sort_by
            child.sort_direction = self.sort_direction

            #: same auto-sort scrape_property applies for a lone PENDING search
            if (
                listing_type == ListingType.PENDING
                and not self.sort_by
                and not (self.updated_since or self.updated_in_past_hours)
            ):
                child.sort_by = "pending_date"
                child.sort_direction = "desc"

            try:
                child_homes = child._search_location(location_info)
            except RECOVERABLE_ERRORS as exc:
                if not merged:
                    raise
                done = listing_types.index(listing_type)
                warnings.warn(
                    f"HomeHarvest stopped early: the {listing_type.value.lower()} search failed "
                    f"({type(exc).__name__}: {exc}). Returning the {len(merged)} properties from "
                    f"{', '.join(lt.value.lower() for lt in listing_types[:done])}; skipped "
                    f"{', '.join(lt.value.lower() for lt in listing_types[done:])}.",
                    HomeHarvestWarning,
                    stacklevel=3,
                )
                break

            for home in child_homes:
                property_id = home.get("property_id") if isinstance(home, dict) else getattr(home, "property_id", None)
                if property_id in seen:
                    continue
                seen.add(property_id)
                merged.append(home)

        if self.sort_by:
            merged = self._apply_sort(merged)

        return merged[: self.limit]

    def _fetch_remaining_pages(
        self,
        homes: list | Future,
        search_variables: dict,
        search_type: str,
        total: int,
        scope: tuple[list[str], str] | None = None,
    ) -> list:
        """Fetch pages after the first. If a page fails (403, 429, network), keep what was
        already fetched, warn, and stop instead of losing the whole search.

        `homes` is the first page, or a Future of it while its extra details are still
        being fetched (so they overlap with the later pages)."""
        offsets = list(range(
            self.offset + self.DEFAULT_PAGE_SIZE,
            min(total, self.offset + self.limit),
            self.DEFAULT_PAGE_SIZE,
        ))
        if not offsets:
            return homes.result() if isinstance(homes, Future) else homes

        failures: list[tuple[int, Exception]] = []
        scope_kwargs = {"scope": scope} if scope is not None else {}

        def fetch(page_offset: int):
            return self.general_search(
                variables=search_variables | {"offset": page_offset},
                search_type=search_type,
                **scope_kwargs,
            )

        if self.parallel:
            pages: dict[int, list] = {}
            with runtime.new_executor(self.MAX_PAGE_WORKERS) as executor:
                futures = {executor.submit(fetch, page_offset): page_offset for page_offset in offsets}
                for future in as_completed(futures):
                    page_offset = futures[future]
                    if future.cancelled():
                        continue
                    try:
                        pages[page_offset] = future.result()["properties"]
                    except RECOVERABLE_ERRORS as exc:
                        failures.append((page_offset, exc))
                        #: stop hammering the API: drop pages that haven't started yet
                        for other in futures:
                            other.cancel()

            if isinstance(homes, Future):
                homes = homes.result()
            for page_offset in sorted(pages):  #: preserve API sort order
                homes.extend(pages[page_offset])
            skipped = len(offsets) - len(pages) - len(failures)
        else:
            skipped = 0
            for index, page_offset in enumerate(offsets):
                # Check if we should continue based on time-based filters
                if not self._should_fetch_more_pages(homes):
                    break
                try:
                    homes.extend(fetch(page_offset)["properties"])
                except RECOVERABLE_ERRORS as exc:
                    failures.append((page_offset, exc))
                    skipped = len(offsets) - index - 1
                    break

        if failures:
            first_error = failures[0][1]
            missing_pages = len(failures) + skipped
            warnings.warn(
                f"HomeHarvest stopped early: {missing_pages} of {len(offsets) + 1} result pages could not be "
                f"fetched ({type(first_error).__name__}: {first_error}). Returning the {len(homes)} properties "
                f"fetched so far. Try again later, use a proxy, or use parallel=False.",
                HomeHarvestWarning,
                stacklevel=4,
            )
        return homes

    def _search_location(self, location_info: dict | None):
        if (
            self.listing_type == ListingType.PENDING
            and self._has_date_filter()
            and not self._defer_extra_property_data
        ):
            return self._search_pending_with_dates(location_info)

        search_variables: dict = {
            "offset": self.offset,
        }
        scope: tuple[list[str], str] | None = None

        if self.search_endpoint != "home_search":
            scope = ([], self._decompose_location_for_endpoint(location_info))
            search_type = "filter"
        else:
            home_scope = self._build_home_search_scope(location_info)
            if home_scope is None:
                return []
            search_type, _, _, scope_variables = home_scope
            search_variables |= scope_variables

        #: with extra details, fetch the first page's details while the later pages download
        overlap = self.parallel and self.extra_property_data and not self._defer_extra_property_data

        scope_kwargs = {"scope": scope} if scope is not None else {}
        result = self.general_search(search_variables, search_type=search_type, finish=not overlap, **scope_kwargs)
        total = result["total"]
        homes = result["properties"]
        more_pages = self.offset + self.DEFAULT_PAGE_SIZE < min(total, self.offset + self.limit)

        # Fetch remaining pages (parallel or sequential), keeping partial results on errors
        if overlap and more_pages:
            with runtime.new_executor(1) as first_page_pool:
                first_page = first_page_pool.submit(self._finish_page, homes)
                homes = self._fetch_remaining_pages(first_page, search_variables, search_type, total, scope=scope)
        elif overlap:
            homes = self._finish_page(homes)
        elif more_pages:
            homes = self._fetch_remaining_pages(homes, search_variables, search_type, total, scope=scope)

        # Apply client-side hour-based filtering if needed
        # (API only supports day-level filtering, so we post-filter for hour precision)
        has_hour_precision = (self.date_from_precision == "hour" or self.date_to_precision == "hour")
        if self.past_hours or has_hour_precision:
            homes = self._apply_hour_based_date_filter(homes)
        # Apply client-side date filtering for PENDING properties
        # (server-side filters are broken in the API)
        elif self.listing_type == ListingType.PENDING and (self.last_x_days or self.date_from):
            homes = self._apply_pending_date_filter(homes)

        # Apply client-side filtering by last_update_date if specified
        if self.updated_since or self.updated_in_past_hours:
            homes = self._apply_last_update_date_filter(homes)

        # Apply client-side sort to ensure results are properly ordered
        # This is necessary after filtering and to guarantee sort order across page boundaries
        if self.sort_by:
            homes = self._apply_sort(homes)

        # Apply raw data filters (exclude_pending and mls_only) for raw return type
        # These filters are normally applied in process_property() but are bypassed for raw data
        if self.return_type == ReturnType.raw or self._defer_extra_property_data:
            homes = self._apply_raw_data_filters(homes)

        return homes

    def _apply_hour_based_date_filter(self, homes):
        """Apply client-side hour-based date filtering for all listing types.

        This is used when past_hours or date_from/date_to have hour precision,
        since the API only supports day-level filtering.
        """
        if not homes:
            return homes

        from datetime import datetime, timedelta

        # Determine date range with hour precision
        date_range = None

        if self.past_hours:
            cutoff_datetime = datetime.now() - timedelta(hours=self.past_hours)
            date_range = {'type': 'since', 'date': cutoff_datetime}
        elif self.date_from or self.date_to:
            try:
                from_datetime = None
                to_datetime = None

                if self.date_from:
                    from_datetime_str = self.date_from.replace('Z', '+00:00') if self.date_from.endswith('Z') else self.date_from
                    from_datetime = datetime.fromisoformat(from_datetime_str).replace(tzinfo=None)

                if self.date_to:
                    to_datetime_str = self.date_to.replace('Z', '+00:00') if self.date_to.endswith('Z') else self.date_to
                    to_datetime = datetime.fromisoformat(to_datetime_str).replace(tzinfo=None)

                if from_datetime and to_datetime:
                    date_range = {'type': 'range', 'from_date': from_datetime, 'to_date': to_datetime}
                elif from_datetime:
                    date_range = {'type': 'since', 'date': from_datetime}
                elif to_datetime:
                    date_range = {'type': 'until', 'date': to_datetime}
            except (ValueError, AttributeError):
                return homes  # If parsing fails, return unfiltered

        if not date_range:
            return homes

        # Determine which date field to use based on listing type
        date_field_name = self._get_date_field_for_listing_type()

        filtered_homes = []

        for home in homes:
            # Extract the appropriate date for this property
            property_date = self._extract_date_from_home(home, date_field_name)

            # Handle properties without dates
            if property_date is None:
                # For PENDING, include contingent properties without pending_date
                if self.listing_type == ListingType.PENDING and self._is_contingent(home):
                    filtered_homes.append(home)
                continue

            # Check if property date falls within the specified range
            if self._is_datetime_in_range(property_date, date_range):
                filtered_homes.append(home)

        return filtered_homes

    def _get_date_field_for_listing_type(self):
        """Get the appropriate date field name for the current listing type."""
        if self.search_endpoint == "closings_search" or self.listing_type == ListingType.SOLD:
            return 'last_sold_date'
        elif self.listing_type == ListingType.PENDING:
            return 'pending_date'
        else:  # FOR_SALE or FOR_RENT
            return 'list_date'

    def _extract_date_from_home(self, home, date_field_name):
        """Extract a date field from a home (handles both dict and Property object).

        Falls back to last_status_change_date if the primary date field is not available,
        providing more precise filtering for PENDING/SOLD properties.
        """
        if isinstance(home, dict):
            date_value = home.get(date_field_name)
        else:
            date_value = getattr(home, date_field_name, None)

        if date_value:
            return self._parse_date_value(date_value)

        # Fallback to last_status_change_date if primary date field is missing
        # This is useful for PENDING/SOLD properties where the specific date might be unavailable
        if isinstance(home, dict):
            fallback_date = home.get('last_status_change_date')
        else:
            fallback_date = getattr(home, 'last_status_change_date', None)

        if fallback_date:
            return self._parse_date_value(fallback_date)

        return None

    def _is_datetime_in_range(self, date_obj, date_range):
        """Check if a datetime object falls within the specified date range (with hour precision)."""
        if date_range['type'] == 'since':
            return date_obj >= date_range['date']
        elif date_range['type'] == 'until':
            return date_obj <= date_range['date']
        elif date_range['type'] == 'range':
            return date_range['from_date'] <= date_obj <= date_range['to_date']
        return False

    def _apply_pending_date_filter(self, homes):
        """Apply client-side date filtering for PENDING properties based on pending_date field.
        For contingent properties without pending_date, tries fallback date fields."""
        if not homes:
            return homes

        from datetime import datetime, timedelta

        # Determine date range for filtering
        date_range = self._get_date_range()
        if not date_range:
            return homes

        filtered_homes = []

        for home in homes:
            # pending_date, falling back to last_status_change_date (when a contingent
            # listing without a pending_date went contingent)
            property_date = self._extract_date_from_home(home, 'pending_date')

            # Handle properties without any date (include contingent properties)
            if property_date is None:
                if self._is_contingent(home):
                    filtered_homes.append(home)  # Include contingent without date filter
                continue

            # Check if property date falls within the specified range
            if self._is_date_in_range(property_date, date_range):
                filtered_homes.append(home)

        return filtered_homes

    def _get_pending_date(self, home):
        """Extract pending_date from a home property (handles both dict and Property object)."""
        if isinstance(home, dict):
            return home.get('pending_date')
        else:
            # Assume it's a Property object
            return getattr(home, 'pending_date', None)

    def _is_contingent(self, home):
        """Check if a property is contingent."""
        if isinstance(home, dict):
            flags = home.get('flags', {})
            return flags.get('is_contingent', False)
        else:
            # Property object - check flags attribute
            if hasattr(home, 'flags') and home.flags:
                return getattr(home.flags, 'is_contingent', False)
            return False

    def _apply_last_update_date_filter(self, homes):
        """Apply client-side filtering by last_update_date.

        This is used when updated_since or updated_in_past_hours are specified.
        Filters properties based on when they were last updated.
        """
        if not homes:
            return homes

        from datetime import datetime, timedelta, timezone

        # Determine date range for last_update_date filtering
        date_range = None

        if self.updated_in_past_hours:
            # Use UTC now, strip timezone to match naive property dates
            cutoff_datetime = (datetime.now(timezone.utc) - timedelta(hours=self.updated_in_past_hours)).replace(tzinfo=None)
            date_range = {'type': 'since', 'date': cutoff_datetime}
        elif self.updated_since:
            try:
                since_datetime_str = self.updated_since.replace('Z', '+00:00') if self.updated_since.endswith('Z') else self.updated_since
                since_datetime = datetime.fromisoformat(since_datetime_str).replace(tzinfo=None)
                date_range = {'type': 'since', 'date': since_datetime}
            except (ValueError, AttributeError):
                return homes  # If parsing fails, return unfiltered

        if not date_range:
            return homes

        filtered_homes = []

        for home in homes:
            # Extract last_update_date from the property
            property_date = self._extract_date_from_home(home, 'last_update_date')

            # Skip properties without last_update_date
            if property_date is None:
                continue

            # Check if property date falls within the specified range
            if self._is_datetime_in_range(property_date, date_range):
                filtered_homes.append(home)

        return filtered_homes

    def _get_date_range(self):
        """Get the date range for filtering based on instance parameters."""
        from datetime import datetime, timedelta, timezone

        if self.last_x_days:
            # Use UTC now, strip timezone to match naive property dates
            cutoff_date = (datetime.now(timezone.utc) - timedelta(days=self.last_x_days)).replace(tzinfo=None)
            return {'type': 'since', 'date': cutoff_date}
        elif self.date_from and self.date_to:
            try:
                # Parse and strip timezone to match naive property dates
                from_date_str = self.date_from.replace('Z', '+00:00') if self.date_from.endswith('Z') else self.date_from
                to_date_str = self.date_to.replace('Z', '+00:00') if self.date_to.endswith('Z') else self.date_to
                from_date = datetime.fromisoformat(from_date_str).replace(tzinfo=None)
                to_date = datetime.fromisoformat(to_date_str).replace(tzinfo=None)
                return {'type': 'range', 'from_date': from_date, 'to_date': to_date}
            except ValueError:
                return None
        return None

    def _extract_property_date_for_filtering(self, home):
        """Extract pending_date from a property for filtering.
        
        Returns parsed datetime object or None.
        """
        date_value = self._get_pending_date(home)
        if date_value:
            return self._parse_date_value(date_value)
        return None

    def _parse_date_value(self, date_value):
        """Parse a date value (string or datetime) into a timezone-naive datetime object."""
        from datetime import datetime

        if isinstance(date_value, datetime):
            return date_value.replace(tzinfo=None)

        if not isinstance(date_value, str):
            return None

        try:
            # Handle timezone indicators
            if date_value.endswith('Z'):
                date_value = date_value[:-1] + '+00:00'
            elif '.' in date_value and date_value.endswith('Z'):
                date_value = date_value.replace('Z', '+00:00')

            # Try ISO format first
            try:
                parsed_date = datetime.fromisoformat(date_value)
                return parsed_date.replace(tzinfo=None)
            except ValueError:
                # Try simple datetime format: '2025-08-29 00:00:00'
                return datetime.strptime(date_value, '%Y-%m-%d %H:%M:%S')

        except (ValueError, AttributeError):
            return None

    def _is_date_in_range(self, date_obj, date_range):
        """Check if a datetime object falls within the specified date range."""
        if date_range['type'] == 'since':
            return date_obj >= date_range['date']
        elif date_range['type'] == 'range':
            return date_range['from_date'] <= date_obj <= date_range['to_date']
        return False

    def _should_fetch_more_pages(self, first_page):
        """Determine if we should continue pagination based on first page results.

        This optimization prevents unnecessary API calls when using time-based filters
        with date sorting. If the last property on page 1 is already outside the time
        window, all future pages will also be outside (due to sort order).

        Args:
            first_page: List of properties from the first page

        Returns:
            bool: True if we should continue pagination, False to stop early
        """
        from datetime import datetime, timedelta, timezone

        # Check for last_update_date filters
        if (self.updated_since or self.updated_in_past_hours) and self.sort_by == "last_update_date":
            if not first_page:
                return False

            last_property = first_page[-1]
            last_date = self._extract_date_from_home(last_property, 'last_update_date')

            if not last_date:
                return True

            # Build date range for last_update_date filter
            if self.updated_since:
                try:
                    cutoff_datetime = datetime.fromisoformat(self.updated_since.replace('Z', '+00:00') if self.updated_since.endswith('Z') else self.updated_since)
                    # Strip timezone to match naive datetimes from _parse_date_value
                    cutoff_datetime = cutoff_datetime.replace(tzinfo=None)
                    date_range = {'type': 'since', 'date': cutoff_datetime}
                except ValueError:
                    return True
            elif self.updated_in_past_hours:
                # Use UTC now, strip timezone to match naive property dates
                cutoff_datetime = (datetime.now(timezone.utc) - timedelta(hours=self.updated_in_past_hours)).replace(tzinfo=None)
                date_range = {'type': 'since', 'date': cutoff_datetime}
            else:
                return True

            return self._is_datetime_in_range(last_date, date_range)

        # No optimization applicable, continue pagination
        return True

    @staticmethod
    def _get_field(obj, name: str):
        """Read a key from a dict or an attribute from a model object."""
        if obj is None:
            return None
        return obj.get(name) if isinstance(obj, dict) else getattr(obj, name, None)

    @classmethod
    def _extract_sort_value(cls, home, sort_by: str):
        """Extract and normalize a sort key from either a raw dict or a Property model."""
        if sort_by in cls._DATE_SORT_FIELD_ATTRS:
            return _parse_datetime(cls._get_field(home, cls._DATE_SORT_FIELD_ATTRS[sort_by]))

        if sort_by == "open_house_date":
            open_houses = cls._get_field(home, "open_houses") or ()
            valid_dates = [
                parsed
                for oh in open_houses
                if (parsed := _parse_datetime(cls._get_field(oh, "start_date"))) is not None
            ]
            return min(valid_dates) if valid_dates else None

        if sort_by == "sold_price":
            desc = cls._get_field(home, "description")
            desc_sold = cls._get_field(desc, "sold_price")
            return desc_sold if desc_sold is not None else cls._get_field(home, "last_sold_price")

        if sort_by in cls._DESCRIPTION_SORT_FIELDS:
            return cls._get_field(cls._get_field(home, "description"), sort_by)

        if sort_by == "baths":
            desc = cls._get_field(home, "description")
            if desc is None:
                return None
            full = _to_int(cls._get_field(desc, "baths_full"))
            half = _to_int(cls._get_field(desc, "baths_half"))
            qtr = _to_int(cls._get_field(desc, "baths_3qtr"))
            if any(v is not None for v in (full, half, qtr)):
                return (full or 0) + (qtr or 0) * 0.75 + (half or 0) * 0.5
            raw_baths = cls._get_field(desc, "baths")
            if raw_baths is None:
                raw_baths = cls._get_field(desc, "baths_consolidated")
            return _to_float(raw_baths)

        if sort_by == "photo_count":
            explicit = cls._get_field(home, "photo_count")
            if explicit is not None:
                return _to_int(explicit)
            desc = cls._get_field(home, "description")
            primary_photo = cls._get_field(desc, "primary_photo")
            if primary_photo is None:
                primary_photo = cls._get_field(home, "primary_photo")
            has_primary = (
                bool(primary_photo.get("href")) if isinstance(primary_photo, dict) else primary_photo is not None
            )
            photo_list = next(
                (
                    seq
                    for seq in (cls._get_field(home, "photos"), cls._get_field(desc, "alt_photos"))
                    if isinstance(seq, list)
                ),
                None,
            )
            if photo_list is not None:
                return len(photo_list) if photo_list else (1 if has_primary else 0)
            return 1 if has_primary else None

        return cls._get_field(home, sort_by)

    def _apply_sort(self, homes):
        """Apply client-side sorting across Property models and raw dicts, keeping None last.

        This is necessary because:
        1. Multi-page results need to be re-sorted after concatenation
        2. Filtering operations may disrupt the original sort order

        Args:
            homes: List of properties (either dicts or Property objects)

        Returns:
            Sorted list of properties
        """
        if not homes or not self.sort_by:
            return homes

        present = []
        missing = []
        for home in homes:
            key = self._extract_sort_value(home, self.sort_by)
            if key is None:
                missing.append(home)
            else:
                present.append((key, home))

        present.sort(key=lambda pair: pair[0], reverse=(self.sort_direction == "desc"))
        return [home for _, home in present] + missing

    def _apply_raw_data_filters(self, homes):
        """Apply exclude_pending and mls_only filters for raw data returns.

        These filters are normally applied in process_property(), but that function
        is bypassed when return_type="raw", so we need to apply them here instead.

        Args:
            homes: List of properties (either dicts or Property objects)

        Returns:
            Filtered list of properties
        """
        if not homes:
            return homes

        # Only filter raw data (dict objects)
        # Property objects have already been filtered in process_property()
        if homes and not isinstance(homes[0], dict):
            return homes

        filtered_homes = []

        for home in homes:
            # Apply exclude_pending filter
            if self.exclude_pending and self.listing_type != ListingType.PENDING:
                flags = home.get('flags', {})
                is_pending = flags.get('is_pending', False)
                is_contingent = flags.get('is_contingent', False)

                if is_pending or is_contingent:
                    continue  # Skip this property

            # Apply mls_only filter
            if self.mls_only:
                source = home.get('source', {})
                if not source or not source.get('id'):
                    continue  # Skip this property

            filtered_homes.append(home)

        return filtered_homes

    def _fetch_detail_batch(self, property_ids: list[str]) -> dict:
        """One request for up to DETAIL_BATCH_SIZE homes, using a shared fragment to keep the query small."""
        aliases = " ".join(
            f"home_{property_id}: home(property_id: {property_id}) {{ ...HomeExtraData }}"
            for property_id in property_ids
        )
        query = f"query GetHomeDetails {{ {aliases} }} {EXTRA_PROPERTY_FRAGMENT}"

        data = self._graphql_post(query, {}, "GetHomeDetails")

        #: transient "Required parameter is missing" errors: try once more
        if not data.get("data") and any(
            "Required parameter is missing" in (error.get("message") or "") for error in data.get("errors") or []
        ):
            self._sleep(self._backoff_seconds(0))
            data = self._graphql_post(query, {}, "GetHomeDetails")

        return data

    @staticmethod
    def _errored_property_id(error: dict) -> str | None:
        """property_id of the home a GraphQL error is about (path starts with its home_<id> alias)."""
        path = error.get("path") or []
        if path and isinstance(path[0], str) and path[0].startswith("home_"):
            return path[0][len("home_"):]
        return None

    def _refetch_partial_details(self, property_ids: list[str]) -> dict:
        """Fetch homes again whose details came back with field errors; keep the copies without errors."""
        fixed = {}
        for start in range(0, len(property_ids), self.DETAIL_BATCH_SIZE):
            batch = property_ids[start:start + self.DETAIL_BATCH_SIZE]
            try:
                data = self._fetch_detail_batch(batch)
            except RECOVERABLE_ERRORS:
                break  #: keep what we have
            still_bad = {self._errored_property_id(error) for error in data.get("errors") or []}
            for key, home in (data.get("data") or {}).items():
                property_id = key[len("home_"):]
                if home and property_id not in still_bad:
                    fixed[property_id] = home
        if fixed:
            logger.info("Fetched details again for %d of %d homes with field errors", len(fixed), len(property_ids))
        return fixed

    def get_bulk_prop_details(self, property_ids: list[str]) -> dict:
        """
        Fetch extra property details (schools, tax history, buyer's agent, price history, ...)
        in batches of DETAIL_BATCH_SIZE, up to DETAIL_WORKERS at a time when parallel=True
        (one at a time otherwise). Returns a map of property_id to its details.

        Problems are reported with a HomeHarvestWarning instead of silently returning nothing.
        """
        if not self.extra_property_data or not property_ids:
            return {}

        property_ids = list(dict.fromkeys(property_ids))  #: dedupe, keep order
        batches = [
            property_ids[start:start + self.DETAIL_BATCH_SIZE]
            for start in range(0, len(property_ids), self.DETAIL_BATCH_SIZE)
        ]
        blocked = threading.Event()

        def fetch(batch: list[str]):
            if blocked.is_set():
                return "skipped", None
            try:
                return "ok", self._fetch_detail_batch(batch)
            except (AuthenticationError, RateLimitError) as exc:
                blocked.set()  #: blocked: stop asking for more details, keep the search results
                return "blocked", exc
            except RECOVERABLE_ERRORS as exc:
                return "error", exc

        #: the first batch goes alone, so a 403 / 429 costs one request, not a burst
        outcomes = [fetch(batches[0])]
        rest = batches[1:]
        if rest and not blocked.is_set():
            if self.parallel and len(rest) > 1:
                with runtime.new_executor(min(self.DETAIL_WORKERS, len(rest))) as executor:
                    outcomes.extend(executor.map(fetch, rest))
            else:
                for batch in rest:
                    outcomes.append(fetch(batch))
                    if blocked.is_set():
                        break

        details: dict[str, dict] = {}
        error_messages: list[str] = []
        missing = 0
        for index, batch in enumerate(batches):
            status, value = outcomes[index] if index < len(outcomes) else ("skipped", None)
            if status != "ok":
                missing += len(batch)
                if value is not None:
                    error_messages.append(f"{type(value).__name__}: {value}")
                continue

            homes = value.get("data") or {}
            for error in value.get("errors") or []:
                error_messages.append(error.get("message") or str(error))

            found = {key[len("home_"):]: home for key, home in homes.items() if home}
            if not found:
                missing += len(batch)
            details.update(found)

        #: the API sometimes gives up on a field for some homes ("The user aborted a request.")
        #: and returns it empty: ask once more for just those homes
        partial = [
            pid for pid in dict.fromkeys(
                self._errored_property_id(error)
                for status, value in outcomes if status == "ok"
                for error in value.get("errors") or []
            )
            if pid in details
        ]
        if partial and not blocked.is_set():
            details.update(self._refetch_partial_details(partial))

        if error_messages and not missing:
            #: errors on individual fields, but every home came back: not worth a warning
            logger.info("Extra property details returned partial errors: %s", error_messages[:3])
        elif error_messages:
            unique = list(dict.fromkeys(error_messages))
            message = (
                f"Extra property details (schools, tax history, buyer's agent, ...) are missing for {missing} of "
                f"{len(property_ids)} properties. API error: {'; '.join(unique[:3])}"
            )
            logger.warning(message)
            warnings.warn(message, HomeHarvestWarning, stacklevel=2)

        return details

    _MARKET_TRENDS_GEO_TYPES: frozenset[str] = frozenset(
        {
            "city",
            "county",
            "neighborhood",
            "postal_code",
            "state",
        }
    )

    @classmethod
    def _parse_market_trends(cls, geo: dict, *, include_boundary: bool = False) -> MarketTrends:
        """Convert a raw GraphQL `Geo` dict into a `MarketTrends` model."""
        centroid = geo.get("centroid") if isinstance(geo.get("centroid"), dict) else {}
        stats = geo.get("geo_statistics") if isinstance(geo.get("geo_statistics"), dict) else {}
        market = stats.get("housing_market") if isinstance(stats.get("housing_market"), dict) else {}
        yoy = market.get("year_to_year") if isinstance(market.get("year_to_year"), dict) else {}
        geo_stat = stats.get("geo_stat") if isinstance(stats.get("geo_stat"), dict) else {}
        boundary = geo.get("boundary") if include_boundary and isinstance(geo.get("boundary"), dict) else None

        return MarketTrends(
            slug_id=geo.get("slug_id"),
            geo_type=geo.get("geo_type"),
            state_code=geo.get("state_code"),
            latitude=_to_float(centroid.get("lat")),
            longitude=_to_float(centroid.get("lon")),
            median_listing_price=_to_float(market.get("median_listing_price")),
            median_sold_price=_to_float(market.get("median_sold_price")),
            median_price_per_sqft=_to_float(market.get("median_price_per_sqft")),
            median_days_on_market=_to_float(market.get("median_days_on_market")),
            median_rent_price=_to_float(market.get("median_rent_price")),
            listing_count=_to_int(market.get("listing_count")),
            rental_listing_count=_to_int(market.get("rental_listing_count")),
            median_listing_price_yoy_pct=_to_float(yoy.get("median_listing_price_percent_change")),
            median_days_on_market_yoy_pct=_to_float(yoy.get("median_days_on_market_percent_change")),
            elementary_school_rating_avg=_to_float(geo_stat.get("elementary_school_rating_average")),
            middle_school_rating_avg=_to_float(geo_stat.get("middle_school_rating_average")),
            high_school_rating_avg=_to_float(geo_stat.get("high_school_rating_average")),
            boundary=boundary,
        )

    def _resolve_market_trends_location(self, location: str) -> tuple[str, str] | None:
        """Resolve a location string to `(geo_type, slug_id)` without mutating `self`."""
        cleaned = location.strip()
        if re.fullmatch(r"[0-9]{5}", cleaned):
            return ("postal_code", cleaned)

        child = copy.copy(self)
        child.location = cleaned
        info = child.handle_location()
        if not isinstance(info, dict):
            return None

        area_type = info.get("area_type")
        slug_id = info.get("slug_id")
        if area_type not in self._MARKET_TRENDS_GEO_TYPES or not slug_id:
            return None
        return (area_type, slug_id)

    def get_market_trends(
        self,
        location: str | list[str] | None = None,
        include_boundary: bool = False,
        return_type: str | None = None,
    ):
        """Fetch housing market trends for a single location or a batch of locations."""
        target_location = self.location if location is None else location
        target_return_type = self.return_type.value if return_type is None else return_type
        normalized_return_type = validate_market_trends_args(target_location, target_return_type)

        if isinstance(target_location, list) and not target_location:
            return _pandas().DataFrame() if normalized_return_type == "pandas" else []

        try:
            if isinstance(target_location, str):
                resolved = self._resolve_market_trends_location(target_location)
                if resolved is None:
                    warnings.warn(
                        f"Could not resolve market trends for location {target_location!r}: "
                        "unsupported or unrecognized geography.",
                        HomeHarvestWarning,
                        stacklevel=3,
                    )
                    return _pandas().DataFrame() if normalized_return_type == "pandas" else None

                geo_type, slug_id = resolved
                query = build_market_trends_query(batch=False, include_boundary=include_boundary)
                response = self._graphql_post(
                    query,
                    {"slug_id": slug_id, "geo_type": geo_type},
                    "GetGeoMarketTrends",
                )
                geo = (response.get("data") or {}).get("geo") if isinstance(response, dict) else None
                if not isinstance(geo, dict):
                    warnings.warn(
                        f"No market trends data returned for location {target_location!r} (slug_id={slug_id!r}).",
                        HomeHarvestWarning,
                        stacklevel=3,
                    )
                    return _pandas().DataFrame() if normalized_return_type == "pandas" else None

                if normalized_return_type == "raw":
                    return geo
                model = self._parse_market_trends(geo, include_boundary=include_boundary)
                if normalized_return_type == "pandas":
                    return _pandas().DataFrame([model.model_dump()])
                return model

            # Batch mode: deduplicate inputs & resolved slug_ids sequentially (Pyodide-safe)
            unique_locations: list[str] = []
            seen_inputs: set[str] = set()
            for loc in target_location:
                cleaned = loc.strip()
                if cleaned not in seen_inputs:
                    seen_inputs.add(cleaned)
                    unique_locations.append(cleaned)

            resolved_slug_ids: list[str] = []
            seen_slug_ids: set[str] = set()
            unresolved: list[str] = []
            for loc in unique_locations:
                resolved = self._resolve_market_trends_location(loc)
                if resolved is None:
                    unresolved.append(loc)
                    continue
                _, slug_id = resolved
                if slug_id not in seen_slug_ids:
                    seen_slug_ids.add(slug_id)
                    resolved_slug_ids.append(slug_id)

            if unresolved:
                skipped = ", ".join(repr(loc) for loc in unresolved)
                warnings.warn(
                    f"Skipped unsupported or unresolved location(s) for market trends: {skipped}.",
                    HomeHarvestWarning,
                    stacklevel=3,
                )

            if not resolved_slug_ids:
                return _pandas().DataFrame() if normalized_return_type == "pandas" else []

            query = build_market_trends_query(batch=True, include_boundary=include_boundary)
            response = self._graphql_post(
                query,
                {"slug_ids": resolved_slug_ids},
                "GetMarketTrendsBatch",
            )
            raw_items = (
                (response.get("data") or {}).get("get_market_trends_by_slug_ids")
                if isinstance(response, dict)
                else None
            )
            if not isinstance(raw_items, list):
                raw_items = []

            by_slug = {item["slug_id"]: item for item in raw_items if isinstance(item, dict) and item.get("slug_id")}
            matched_raw = [by_slug[sid] for sid in resolved_slug_ids if sid in by_slug]

            if normalized_return_type == "raw":
                return matched_raw
            models = [self._parse_market_trends(item, include_boundary=include_boundary) for item in matched_raw]
            if normalized_return_type == "pandas":
                return _pandas().DataFrame([m.model_dump() for m in models])
            return models
        finally:
            self.http.close()

    @staticmethod
    def _empty_aggregate_result(field: str, return_type: str) -> dict:
        if return_type == "raw":
            return {"total": 0, "field": field, "aggregation": {}}
        return {"total": 0, "field": field, "buckets": {}}

    def aggregate_properties(
        self,
        field: str = "prop_type",
        size: int = 20,
        return_type: str = "summary",
    ) -> dict:
        """Execute a server-side faceted count aggregation (`limit: 0`) against `home_search`."""
        if self.search_endpoint != "home_search":
            raise ValueError("aggregate_properties() only supports search_endpoint='home_search'.")

        normalized_return_type = validate_aggregate_args(
            field=field,
            size=size,
            return_type=return_type,
            listing_type=self.listing_type,
            has_date_filter=self._has_date_filter(),
            radius=self.radius,
        )

        try:
            has_location = isinstance(self.location, str) and bool(self.location.strip())
            if has_location:
                location_info = self.handle_location()
                if not location_info:
                    return self._empty_aggregate_result(field, normalized_return_type)
            else:
                location_info = None

            scope = self._build_home_search_scope(location_info, require_radius_for_address=True)
            if scope is None:
                return self._empty_aggregate_result(field, normalized_return_type)
            _, query_var_decls, scope_criteria, variables = scope

            common_criteria, var_decls, extra_variables = self._build_search_criteria()
            query_var_decls.extend(var_decls)
            if extra_variables:
                variables.update(extra_variables)

            if query_var_decls:
                var_decl_str = ",\n                    ".join(query_var_decls)
                header = f"query GetHomeAggregation(\n                    {var_decl_str}\n                )"
            else:
                header = "query GetHomeAggregation"
            query = f"""{header} {{
                    homeSearch: home_search(
                        query: {{
                            {scope_criteria}
                            {common_criteria}
                        }}
                        limit: 0
                        aggregate: {{ field: {field}, size: {size} }}
                    ) {{
                        total
                        aggregation
                    }}
                }}"""

            response_json = self._graphql_post(query, variables, "GetHomeAggregation")
            home_search = (
                (response_json.get("data") or {}).get("homeSearch") if isinstance(response_json, dict) else None
            )
            if not isinstance(home_search, dict):
                return self._empty_aggregate_result(field, normalized_return_type)

            total = _to_int(home_search.get("total"))
            if total is None:
                total = 0

            raw_agg = home_search.get("aggregation")
            if not isinstance(raw_agg, dict):
                raw_agg = {}

            if normalized_return_type == "raw":
                return {"total": total, "field": field, "aggregation": raw_agg}

            buckets: dict[str, int] = {}
            for bucket_list in raw_agg.values():
                if not isinstance(bucket_list, list):
                    continue
                for entry in bucket_list:
                    if not isinstance(entry, dict):
                        continue
                    if "key" in entry and "doc_count" in entry:
                        count = _to_int(entry["doc_count"])
                        if count is not None:
                            buckets[str(entry["key"])] = count

            return {"total": total, "field": field, "buckets": buckets}
        finally:
            self.http.close()
