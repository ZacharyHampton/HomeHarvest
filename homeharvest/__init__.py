from __future__ import annotations

import warnings
from typing import TYPE_CHECKING
from datetime import datetime, timedelta, date
from .core.scrapers import ScraperInput
from .utils import (
    process_result,
    properties_to_dataframe,
    ordered_properties,
    validate_input,
    validate_dates,
    validate_limit,
    validate_offset,
    validate_datetime,
    validate_filters,
    validate_sort,
    validate_last_update_filters,
    validate_boundary,
    validate_location_scoping,
    validate_search_endpoint,
    validate_property_types,
    validate_market_trends_args,
    validate_aggregate_args,
    convert_to_datetime_string,
    extract_timedelta_hours,
    extract_timedelta_days,
    detect_precision_and_convert,
    _pandas,
)
from .core.scrapers.realtor import RealtorScraper
from .core.scrapers.models import (
    ListingType,
    SearchPropertyType,
    ReturnType,
    Property,
    ParsedDetails,
    MarketTrends,
)
from .exceptions import (
    InvalidListingType, InvalidDate, AuthenticationError, RateLimitError, HomeHarvestWarning,
    NetworkError, HTTPStatusError,
)
from typing import Union, Optional, List

if TYPE_CHECKING:
    import pandas as pd

__version__ = "2.1.0"  #: keep in sync with pyproject.toml


def _to_date_string(value, name: str) -> str | None:
    """Accept date / datetime / 'YYYY-MM-DD' string and return 'YYYY-MM-DD'."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).date().isoformat()
        except ValueError:
            pass
    raise InvalidDate(f"Invalid {name}: {value!r}. Expected a date, datetime, or 'YYYY-MM-DD' string.")


def _convert_listing_type(listing_type: str | list[str] | None) -> ListingType | list[ListingType] | None:
    """Validate and convert listing_type input to ListingType enum(s) or None."""
    validate_input(listing_type)
    if listing_type is None:
        return None
    if isinstance(listing_type, list):
        return [ListingType(lt.upper()) for lt in listing_type]
    return ListingType(listing_type.upper())


def _build_common_scraper_input(
    *,
    location: str | None = None,
    listing_type: str | list[str] | None = None,
    property_type: list[str] | None = None,
    boundary: dict | None = None,
    radius: float | None = None,
    source_id: str | list[str] | None = None,
    source_listing_id: str | None = None,
    beds_min: int | None = None,
    beds_max: int | None = None,
    baths_min: float | None = None,
    baths_max: float | None = None,
    sqft_min: int | None = None,
    sqft_max: int | None = None,
    price_min: int | None = None,
    price_max: int | None = None,
    sold_price_min: int | None = None,
    sold_price_max: int | None = None,
    lot_sqft_min: int | None = None,
    lot_sqft_max: int | None = None,
    year_built_min: int | None = None,
    year_built_max: int | None = None,
    garage_min: int | None = None,
    garage_max: int | None = None,
    hoa_fee_min: int | None = None,
    hoa_fee_max: int | None = None,
    no_hoa_fee: bool | None = None,
    new_construction: bool | None = None,
    foreclosure: bool | None = None,
    short_sale: bool | None = None,
    tags: list[str] | None = None,
    exclude_tags: list[str] | None = None,
    keywords: str | list[str] | None = None,
    past_days: int | timedelta | None = None,
    date_from: datetime | date | str | None = None,
    date_to: datetime | date | str | None = None,
    proxy: str | None = None,
    **extra_fields,
) -> ScraperInput:
    """Validate shared geo/type/range/date parameters and construct a ScraperInput."""
    validated_boundary = validate_boundary(boundary)
    validate_location_scoping(location, validated_boundary, source_listing_id)
    normalized_location = location if (isinstance(location, str) and location.strip()) else None

    converted_listing_type = _convert_listing_type(listing_type)
    converted_property_type = validate_property_types(property_type)
    validate_filters(
        beds_min,
        beds_max,
        baths_min,
        baths_max,
        sqft_min,
        sqft_max,
        price_min,
        price_max,
        lot_sqft_min,
        lot_sqft_max,
        year_built_min,
        year_built_max,
        sold_price_min,
        sold_price_max,
        garage_min,
        garage_max,
        hoa_fee_min,
        hoa_fee_max,
    )

    converted_date_from, date_from_precision = detect_precision_and_convert(date_from)
    converted_date_to, date_to_precision = detect_precision_and_convert(date_to)
    validate_dates(converted_date_from, converted_date_to)
    converted_past_days = extract_timedelta_days(past_days)

    return ScraperInput(
        location=normalized_location,
        listing_type=converted_listing_type,
        property_type=converted_property_type,
        boundary=validated_boundary,
        radius=radius,
        source_id=source_id,
        source_listing_id=source_listing_id,
        beds_min=beds_min,
        beds_max=beds_max,
        baths_min=baths_min,
        baths_max=baths_max,
        sqft_min=sqft_min,
        sqft_max=sqft_max,
        price_min=price_min,
        price_max=price_max,
        sold_price_min=sold_price_min,
        sold_price_max=sold_price_max,
        lot_sqft_min=lot_sqft_min,
        lot_sqft_max=lot_sqft_max,
        year_built_min=year_built_min,
        year_built_max=year_built_max,
        garage_min=garage_min,
        garage_max=garage_max,
        hoa_fee_min=hoa_fee_min,
        hoa_fee_max=hoa_fee_max,
        no_hoa_fee=no_hoa_fee,
        new_construction=new_construction,
        foreclosure=foreclosure,
        short_sale=short_sale,
        tags=tags,
        exclude_tags=exclude_tags,
        keywords=keywords,
        last_x_days=converted_past_days,
        date_from=converted_date_from,
        date_to=converted_date_to,
        date_from_precision=date_from_precision,
        date_to_precision=date_to_precision,
        proxy=proxy,
        **extra_fields,
    )


def scrape_property(
    location: str | None = None,
    listing_type: str | list[str] | None = None,
    return_type: str = "pandas",
    property_type: Optional[List[str]] = None,
    radius: float = None,
    mls_only: bool = False,
    past_days: int | timedelta = None,
    proxy: str = None,
    date_from: datetime | date | str = None,
    date_to: datetime | date | str = None,
    foreclosure: bool = None,
    extra_property_data: bool = False,
    exclude_pending: bool = False,
    limit: int = 10000,
    offset: int = 0,
    # New date/time filtering parameters
    past_hours: int | timedelta = None,
    # New last_update_date filtering parameters
    updated_since: datetime | str = None,
    updated_in_past_hours: int | timedelta = None,
    # New property filtering parameters
    beds_min: int = None,
    beds_max: int = None,
    baths_min: float = None,
    baths_max: float = None,
    sqft_min: int = None,
    sqft_max: int = None,
    price_min: int = None,
    price_max: int = None,
    lot_sqft_min: int = None,
    lot_sqft_max: int = None,
    year_built_min: int = None,
    year_built_max: int = None,
    # New sorting parameters
    sort_by: str = None,
    sort_direction: str = "desc",
    # Pagination control
    parallel: bool = True,
    # Open houses
    open_house: bool = None,
    open_house_from: datetime | date | str = None,
    open_house_to: datetime | date | str = None,
    # Geo / identity & expanded HomeSearchCriteria filters
    boundary: dict | None = None,
    source_id: str | list[str] | None = None,
    source_listing_id: str | None = None,
    exclude_property_ids: list[str] | None = None,
    sold_price_min: int | None = None,
    sold_price_max: int | None = None,
    garage_min: int | None = None,
    garage_max: int | None = None,
    hoa_fee_min: int | None = None,
    hoa_fee_max: int | None = None,
    no_hoa_fee: bool | None = None,
    new_construction: bool | None = None,
    short_sale: bool | None = None,
    tags: list[str] | None = None,
    exclude_tags: list[str] | None = None,
    keywords: str | list[str] | None = None,
    search_endpoint: str = "home_search",
) -> Union[pd.DataFrame, list[dict], list[Property]]:
    """
    Get US property data (for sale, sold, pending, rentals, open houses, agent contacts)
    for a location, GeoJSON boundary, or MLS listing ID.

    :param location: Location to search (e.g. "Dallas, TX", "85281", "2530 Al Lipscomb Way").
        Optional when `boundary` or `source_listing_id` is provided; mutually exclusive with `boundary`.
    :param listing_type: Listing Type - can be a string, list of strings, or None.
        Options: for_sale, for_rent, sold, pending, off_market, new_community, other, ready_to_build
        Examples: "for_sale", ["for_sale", "pending"], None (returns all types)
    :param return_type: Return type (pandas, pydantic, raw)
    :param property_type: Property Type (single_family, multi_family, condos, condo_townhome_rowhome_coop, condo_townhome, townhomes, duplex_triplex, farm, land, mobile)
    :param radius: Get properties within _ (e.g. 1.0) miles. Only applicable for individual addresses.
    :param mls_only: If set, fetches only listings with MLS IDs.
    :param proxy: Proxy to use for scraping
    :param past_days: Get properties sold or listed (dependent on your listing_type) in the last _ days.
        - PENDING: Filters by pending_date (contingent listings without one: last_status_change_date), client-side.
        - SOLD: Filters by sold_date (when property was sold)
        - FOR_SALE/FOR_RENT: Filters by list_date (when property was listed)
        - None or a list: each type is searched with its own date field and the results are merged
          (deduped on property_id). With listing_type=None this covers for_sale, for_rent, sold and pending
          (off_market has no date to filter on, so it is left out).
    :param date_from, date_to: Get properties sold or listed (dependent on your listing_type) between these dates.
        Accepts multiple formats for flexible precision:
        - Date strings: "2025-01-20" (day-level precision)
        - Datetime strings: "2025-01-20T14:30:00" (hour-level precision)
        - date objects: date(2025, 1, 20) (day-level precision)
        - datetime objects: datetime(2025, 1, 20, 14, 30) (hour-level precision)
        The precision is automatically detected based on the input format.
        Timezone handling: Naive datetimes are treated as local time and automatically converted to UTC.
        Timezone-aware datetimes are converted to UTC. For best results, use timezone-aware datetimes.
    :param foreclosure: If True, fetch only foreclosure listings; if False, exclude foreclosure listings;
        if None (default), do not filter on foreclosure status.
    :param extra_property_data: Default False. Set True to add schools, tax history, assessed value,
        price history, original list price, buyer's agent (sold homes), median rent (neighborhood / zip),
        and insurance / property tax rates. Costs one extra request per 20 properties (slower).
    :param exclude_pending: If true, this excludes pending or contingent properties from the results, unless listing type is pending.
    :param limit: Limit the number of results returned. Maximum is 10,000.
    :param offset: Starting position for pagination within the 10k limit (offset + limit cannot exceed 10,000). Use with limit to fetch results in chunks (e.g., offset=200, limit=200 fetches results 200-399). Should be a multiple of 200 (page size) for optimal performance. Default is 0. Note: Cannot be used to bypass the 10k API limit - use date ranges (date_from/date_to) to narrow searches and fetch more data.

    New parameters:
    :param past_hours: Get properties in the last _ hours (requires client-side filtering). Accepts int or timedelta.
    :param updated_since: Filter by last_update_date (when property was last updated). Accepts datetime object or ISO 8601 string (client-side filtering).
        Timezone handling: Naive datetimes (like datetime.now()) are treated as local time and automatically converted to UTC.
        Timezone-aware datetimes are converted to UTC. Examples:
        - datetime.now() - uses your local timezone
        - datetime.now(timezone.utc) - uses UTC explicitly
    :param updated_in_past_hours: Filter by properties updated in the last _ hours. Accepts int or timedelta (client-side filtering)
    :param beds_min, beds_max: Filter by number of bedrooms
    :param baths_min, baths_max: Filter by number of bathrooms
    :param sqft_min, sqft_max: Filter by square footage
    :param price_min, price_max: Filter by listing price
    :param lot_sqft_min, lot_sqft_max: Filter by lot size
    :param year_built_min, year_built_max: Filter by year built
    :param sort_by: Sort results by field (list_date, sold_date, list_price, sold_price, sqft, lot_sqft, beds, baths, year_built, last_update_date, open_house_date, price_reduced_date, photo_count, when_indexed, pending_date)
    :param sort_direction: Sort direction (asc, desc)
    :param open_house: If True, only return listings with an upcoming open house (from today on).
    :param open_house_from, open_house_to: Only return listings with an open house in this date window
        (dates, datetimes, or 'YYYY-MM-DD'). Either one implies open_house=True.
    :param parallel: Controls pagination strategy. True (default) = fetch pages concurrently (up to 4 at a time).
        False = fetch pages sequentially with early termination checks (useful for rate limiting or narrow time windows).
        Sequential mode will stop paginating as soon as time-based filters indicate no more matches are possible.
    :param boundary: Optional GeoJSON Polygon, MultiPolygon, or Feature dict (mutually exclusive with `location`).
    :param source_id: Optional MLS board ID or list of MLS board IDs (e.g. `"MLS1"` or `["MLS1", "MLS2"]`).
    :param source_listing_id: Optional MLS listing number to look up directly (can be used without `location`).
    :param exclude_property_ids: Optional list of Realtor.com property IDs to exclude from results.
    :param sold_price_min, sold_price_max: Filter by sold price range.
    :param garage_min, garage_max: Filter by garage capacity range.
    :param hoa_fee_min, hoa_fee_max: Filter by monthly HOA fee range.
    :param no_hoa_fee: If True, only listings with no HOA fee; if False, only listings with an HOA fee.
    :param new_construction: If True, only new construction listings; if False, exclude new construction.
    :param short_sale: If True, only short sale listings; if False, exclude short sales.
    :param tags: Optional list of tag slugs to require (e.g. `["pool", "garage_2_or_more"]`).
    :param exclude_tags: Optional list of tag slugs to exclude.
    :param keywords: Optional keyword string or list of keyword strings to match.
    :param search_endpoint: GraphQL search endpoint to query ("home_search", "property_search", or "closings_search").
        Defaults to "home_search".

    Note: past_days and past_hours also accept timedelta objects for more Pythonic usage.
    """
    validate_limit(limit)
    validate_offset(offset, limit)
    validate_sort(sort_by, sort_direction)
    validate_search_endpoint(search_endpoint)
    if return_type.lower() == ReturnType.pandas.value:
        _pandas()  #: fail before searching if pandas isn't installed (it's optional under Pyodide)

    converted_updated_since = convert_to_datetime_string(updated_since)
    converted_updated_in_past_hours = extract_timedelta_hours(updated_in_past_hours)
    validate_last_update_filters(converted_updated_since, converted_updated_in_past_hours)

    converted_open_house_from = _to_date_string(open_house_from, "open_house_from")
    converted_open_house_to = _to_date_string(open_house_to, "open_house_to")
    if converted_open_house_from and converted_open_house_to and converted_open_house_to < converted_open_house_from:
        raise InvalidDate(f"open_house_to ('{open_house_to}') must be after open_house_from ('{open_house_from}').")

    converted_past_hours = extract_timedelta_hours(past_hours)

    scraper_input = _build_common_scraper_input(
        location=location,
        listing_type=listing_type,
        property_type=property_type,
        boundary=boundary,
        radius=radius,
        source_id=source_id,
        source_listing_id=source_listing_id,
        beds_min=beds_min,
        beds_max=beds_max,
        baths_min=baths_min,
        baths_max=baths_max,
        sqft_min=sqft_min,
        sqft_max=sqft_max,
        price_min=price_min,
        price_max=price_max,
        sold_price_min=sold_price_min,
        sold_price_max=sold_price_max,
        lot_sqft_min=lot_sqft_min,
        lot_sqft_max=lot_sqft_max,
        year_built_min=year_built_min,
        year_built_max=year_built_max,
        garage_min=garage_min,
        garage_max=garage_max,
        hoa_fee_min=hoa_fee_min,
        hoa_fee_max=hoa_fee_max,
        no_hoa_fee=no_hoa_fee,
        new_construction=new_construction,
        foreclosure=foreclosure,
        short_sale=short_sale,
        tags=tags,
        exclude_tags=exclude_tags,
        keywords=keywords,
        past_days=past_days,
        date_from=date_from,
        date_to=date_to,
        proxy=proxy,
        return_type=ReturnType(return_type.lower()),
        mls_only=mls_only,
        extra_property_data=extra_property_data,
        exclude_pending=exclude_pending,
        limit=limit,
        offset=offset,
        past_hours=converted_past_hours,
        updated_since=converted_updated_since,
        updated_in_past_hours=converted_updated_in_past_hours,
        sort_by=sort_by,
        sort_direction=sort_direction,
        parallel=parallel,
        open_house=open_house,
        open_house_from=converted_open_house_from,
        open_house_to=converted_open_house_to,
        exclude_property_ids=exclude_property_ids,
        search_endpoint=search_endpoint,
    )

    # Auto-apply optimal sort for time-based filters (unless user specified different sort)
    if (converted_updated_since or converted_updated_in_past_hours) and not sort_by:
        scraper_input.sort_by = "last_update_date"
        if not sort_direction:
            scraper_input.sort_direction = "desc"  # Most recent first

    # PENDING listings with date filters: the API can't filter or sort on pending_date,
    # so results are filtered and sorted (most recent first) client-side
    elif (
        scraper_input.listing_type == ListingType.PENDING
        and (scraper_input.last_x_days or converted_past_hours or scraper_input.date_from)
        and not sort_by
    ):
        scraper_input.sort_by = "pending_date"
        if not sort_direction:
            scraper_input.sort_direction = "desc"  # Most recent first

    validate_search_endpoint(search_endpoint, scraper_input)

    site = RealtorScraper(scraper_input)
    results = site.search()

    if scraper_input.return_type != ReturnType.pandas:
        return results

    properties_df = properties_to_dataframe(results)
    if properties_df.empty:
        return properties_df

    import pandas as pd  #: already imported by properties_to_dataframe

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", category=FutureWarning)

        return properties_df.replace({"None": pd.NA, None: pd.NA, "": pd.NA})


def get_market_trends(
    location: str | list[str],
    include_boundary: bool = False,
    proxy: str | None = None,
    return_type: str = "pydantic",
) -> MarketTrends | None | list[MarketTrends] | dict | list[dict] | pd.DataFrame:
    """
    Get housing market trends (median prices, days on market, YoY changes, school ratings,
    and optional GeoJSON boundary) for a single geography or a batch of geographies.

    :param location: Single location string (e.g. "75214", "Dallas, TX") or list of location strings.
    :param include_boundary: If True, also fetch GeoJSON boundary polygons (omitted by default).
    :param proxy: Optional proxy URL for requests.
    :param return_type: Return type ("pydantic", "raw", or "pandas").
    """
    normalized_return_type = validate_market_trends_args(location, return_type)
    if isinstance(location, list) and not location:
        return _pandas().DataFrame() if normalized_return_type == "pandas" else []

    scraper = RealtorScraper(
        ScraperInput(
            location=location if isinstance(location, str) else None,
            proxy=proxy,
            return_type=ReturnType(normalized_return_type),
        )
    )
    try:
        return scraper.get_market_trends(
            location=location,
            include_boundary=include_boundary,
            return_type=normalized_return_type,
        )
    finally:
        scraper.http.close()


def aggregate_properties(
    location: str | None = None,
    field: str = "prop_type",
    size: int = 20,
    listing_type: str | list[str] | None = "for_sale",
    property_type: list[str] | None = None,
    boundary: dict | None = None,
    radius: float | None = None,
    beds_min: int | None = None,
    beds_max: int | None = None,
    baths_min: float | None = None,
    baths_max: float | None = None,
    sqft_min: int | None = None,
    sqft_max: int | None = None,
    price_min: int | None = None,
    price_max: int | None = None,
    sold_price_min: int | None = None,
    sold_price_max: int | None = None,
    lot_sqft_min: int | None = None,
    lot_sqft_max: int | None = None,
    year_built_min: int | None = None,
    year_built_max: int | None = None,
    garage_min: int | None = None,
    garage_max: int | None = None,
    hoa_fee_min: int | None = None,
    hoa_fee_max: int | None = None,
    no_hoa_fee: bool | None = None,
    new_construction: bool | None = None,
    foreclosure: bool | None = None,
    short_sale: bool | None = None,
    tags: list[str] | None = None,
    exclude_tags: list[str] | None = None,
    keywords: str | list[str] | None = None,
    source_id: str | list[str] | None = None,
    past_days: int | timedelta | None = None,
    date_from: datetime | date | str | None = None,
    date_to: datetime | date | str | None = None,
    proxy: str | None = None,
    return_type: str = "summary",
) -> dict:
    """
    Get server-side faceted property counts (`limit: 0`) without fetching individual listings.

    :param location: Location to aggregate (e.g. "Dallas, TX", "75214", or address with radius).
        Omit when `boundary` is provided.
    :param field: GraphQL `SearchAPIAggregateField` enum name (default `"prop_type"`).
    :param size: Maximum number of facet buckets to return (>= 1, default 20).
    :param listing_type: Listing type string, list of strings, or None (default `"for_sale"`).
    :param property_type: Optional list of property type strings.
    :param boundary: Optional GeoJSON Polygon, MultiPolygon, or Feature dict (mutually exclusive with `location`).
    :param radius: Search radius in miles (required when aggregating a single street address).
    :param past_days: Optional lookback window in days (or timedelta); requires a single non-pending
        date-capable `listing_type` (`"for_sale"`, `"for_rent"`, or `"sold"`).
    :param date_from, date_to: Optional ISO date/datetime bounds (server-side aggregation applies
        day-level granularity only, without client-side hour post-filtering).
    :param return_type: `"summary"` (returns `{"total", "field", "buckets"}`) or `"raw"`
        (returns `{"total", "field", "aggregation"}`).
    """
    scraper_input = _build_common_scraper_input(
        location=location,
        listing_type=listing_type,
        property_type=property_type,
        boundary=boundary,
        radius=radius,
        source_id=source_id,
        beds_min=beds_min,
        beds_max=beds_max,
        baths_min=baths_min,
        baths_max=baths_max,
        sqft_min=sqft_min,
        sqft_max=sqft_max,
        price_min=price_min,
        price_max=price_max,
        sold_price_min=sold_price_min,
        sold_price_max=sold_price_max,
        lot_sqft_min=lot_sqft_min,
        lot_sqft_max=lot_sqft_max,
        year_built_min=year_built_min,
        year_built_max=year_built_max,
        garage_min=garage_min,
        garage_max=garage_max,
        hoa_fee_min=hoa_fee_min,
        hoa_fee_max=hoa_fee_max,
        no_hoa_fee=no_hoa_fee,
        new_construction=new_construction,
        foreclosure=foreclosure,
        short_sale=short_sale,
        tags=tags,
        exclude_tags=exclude_tags,
        keywords=keywords,
        past_days=past_days,
        date_from=date_from,
        date_to=date_to,
        proxy=proxy,
        extra_property_data=False,
        return_type=ReturnType.raw,
    )

    has_date_filter = any(
        v is not None for v in (scraper_input.last_x_days, scraper_input.date_from, scraper_input.date_to)
    )
    normalized_return_type = validate_aggregate_args(
        field=field,
        size=size,
        return_type=return_type,
        listing_type=scraper_input.listing_type,
        has_date_filter=has_date_filter,
        radius=radius,
    )

    scraper = RealtorScraper(scraper_input)
    try:
        return scraper.aggregate_properties(
            field=field,
            size=size,
            return_type=normalized_return_type,
        )
    finally:
        scraper.http.close()
