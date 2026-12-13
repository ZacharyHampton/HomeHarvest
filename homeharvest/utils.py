from __future__ import annotations
import math
import numbers
import warnings
from typing import TYPE_CHECKING
from datetime import datetime
from .core.scrapers.models import Property, ListingType, ReturnType, SearchPropertyType, Advertisers
from .exceptions import InvalidListingType, InvalidDate

if TYPE_CHECKING:
    import pandas as pd


def _pandas():
    """pandas, imported on first use: only return_type="pandas" needs it (it's optional under Pyodide)."""
    try:
        import pandas
    except ImportError as exc:  # pragma: no cover - pandas is a dependency on CPython
        raise ImportError(
            'return_type="pandas" needs pandas: pip install pandas, or use return_type="pydantic" or "raw".'
        ) from exc
    return pandas

ordered_properties = [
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


_PARSED_DETAILS_COLUMNS: tuple[str, ...] = (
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
)


def process_result(result: Property) -> pd.DataFrame:
    """One property as a one-row DataFrame with the ordered_properties columns."""
    pd = _pandas()
    properties_df = pd.DataFrame([process_result_row(result)])
    properties_df = properties_df.reindex(columns=ordered_properties)

    return properties_df[ordered_properties]


def properties_to_dataframe(results: list[Property]) -> pd.DataFrame:
    """All properties as one DataFrame: the same values and dtypes as concatenating one
    process_result() frame per property (what HomeHarvest did up to 0.9.0), much faster.

    pandas picks a concatenated column's dtype from the dtype each one-row frame inferred
    (e.g. ints with a None become object, floats with a None stay float64). That depends
    only on the kinds of values, so each column is built from one small frame per value kind.
    """
    pd = _pandas()
    if not results:
        return pd.DataFrame()

    rows = [process_result_row(result) for result in results]
    columns = {}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", category=FutureWarning)
        for column in ordered_properties:
            groups: dict = {}
            for index, row in enumerate(rows):
                value = row.get(column)
                kind = "nan" if isinstance(value, float) and value != value else type(value)
                groups.setdefault(kind, []).append(index)
            parts = [
                pd.DataFrame({column: [rows[i].get(column) for i in indexes]}, index=indexes)
                for indexes in groups.values()
            ]
            columns[column] = (pd.concat(parts) if len(parts) > 1 else parts[0]).sort_index()[column]

    return pd.DataFrame(columns, columns=ordered_properties).reset_index(drop=True)


def process_result_row(result: Property) -> dict:
    """One property as a dict of output column -> value (before the DataFrame is built)."""
    prop_data = {prop: None for prop in ordered_properties}
    prop_data.update(result.model_dump())

    if "address" in prop_data and prop_data["address"]:
        address_data = prop_data["address"]
        prop_data["full_street_line"] = address_data.get("full_line")
        prop_data["street"] = address_data.get("street")
        prop_data["unit"] = address_data.get("unit")
        prop_data["city"] = address_data.get("city")
        prop_data["state"] = address_data.get("state")
        prop_data["zip_code"] = address_data.get("zip")
        prop_data["formatted_address"] = address_data.get("formatted_address")

    if "advertisers" in prop_data and prop_data.get("advertisers"):
        advertiser_data = prop_data["advertisers"]
        if advertiser_data.get("agent"):
            agent_data = advertiser_data["agent"]
            prop_data["agent_id"] = agent_data.get("uuid")
            prop_data["agent_name"] = agent_data.get("name")
            prop_data["agent_email"] = agent_data.get("email")
            prop_data["agent_phones"] = agent_data.get("phones")
            prop_data["agent_mls_set"] = agent_data.get("mls_set")
            prop_data["agent_nrds_id"] = agent_data.get("nrds_id")

        if advertiser_data.get("broker"):
            broker_data = advertiser_data["broker"]
            prop_data["broker_id"] = broker_data.get("uuid")
            prop_data["broker_name"] = broker_data.get("name")

        if advertiser_data.get("builder"):
            builder_data = advertiser_data["builder"]
            prop_data["builder_id"] = builder_data.get("uuid")
            prop_data["builder_name"] = builder_data.get("name")

        if advertiser_data.get("office"):
            office_data = advertiser_data["office"]
            prop_data["office_id"] = office_data.get("uuid")
            prop_data["office_name"] = office_data.get("name")
            prop_data["office_email"] = office_data.get("email")
            prop_data["office_phones"] = office_data.get("phones")
            prop_data["office_mls_set"] = office_data.get("mls_set")

        if advertiser_data.get("buyer_agent"):
            buyer_data = advertiser_data["buyer_agent"]
            prop_data["buyer_agent_id"] = buyer_data.get("uuid")
            prop_data["buyer_agent_name"] = buyer_data.get("name")
            prop_data["buyer_agent_email"] = buyer_data.get("email")
            prop_data["buyer_agent_phones"] = buyer_data.get("phones")
            prop_data["buyer_agent_mls_set"] = buyer_data.get("mls_set")
            prop_data["buyer_agent_nrds_id"] = buyer_data.get("nrds_id")

        if advertiser_data.get("buyer_broker"):
            prop_data["buyer_broker_name"] = advertiser_data["buyer_broker"].get("name")

        if advertiser_data.get("buyer_office"):
            prop_data["buyer_office_name"] = advertiser_data["buyer_office"].get("name")

    prop_data["price_per_sqft"] = prop_data["prc_sqft"]
    prop_data["nearby_schools"] = filter(None, prop_data["nearby_schools"]) if prop_data["nearby_schools"] else None
    prop_data["nearby_schools"] = ", ".join(set(prop_data["nearby_schools"])) if prop_data["nearby_schools"] else None

    # Convert datetime objects to strings for CSV (preserve full datetime including time)
    for date_field in [
        "list_date",
        "pending_date",
        "last_sold_date",
        "last_status_change_date",
        "last_price_change_date",
        "contract_date",
    ]:
        if prop_data.get(date_field):
            prop_data[date_field] = prop_data[date_field].strftime("%Y-%m-%d %H:%M:%S") if hasattr(prop_data[date_field], 'strftime') else prop_data[date_field]

    # Open houses: the next one as two columns, and all of them as one readable string
    open_houses = sorted(
        (o for o in (getattr(result, "open_houses", None) or []) if getattr(o, "start_date", None)),
        key=lambda o: o.start_date,
    )
    if open_houses:
        first = open_houses[0]
        prop_data["next_open_house_start"] = first.start_date.strftime("%Y-%m-%d %H:%M:%S")
        prop_data["next_open_house_end"] = first.end_date.strftime("%Y-%m-%d %H:%M:%S") if first.end_date else None
        prop_data["open_houses"] = "; ".join(
            f"{o.start_date:%Y-%m-%d %H:%M}"
            + (f"-{o.end_date:%H:%M}" if o.end_date else "")
            + (f" {o.time_zone}" if o.time_zone else "")
            for o in open_houses
        )
    else:
        prop_data["next_open_house_start"] = prop_data["next_open_house_end"] = prop_data["open_houses"] = None

    # Convert HttpUrl objects to strings for CSV
    if prop_data.get("property_url"):
        prop_data["property_url"] = str(prop_data["property_url"])

    description = result.description
    if description:
        prop_data["primary_photo"] = str(description.primary_photo) if description.primary_photo else None
        prop_data["alt_photos"] = ", ".join(str(url) for url in description.alt_photos) if description.alt_photos else None
        prop_data["style"] = (
            description.style
            if isinstance(description.style, str)
            else description.style.value if description.style else None
        )
        prop_data["beds"] = description.beds
        prop_data["full_baths"] = description.baths_full
        prop_data["half_baths"] = description.baths_half
        prop_data["sqft"] = description.sqft
        prop_data["lot_sqft"] = description.lot_sqft
        prop_data["sold_price"] = description.sold_price
        prop_data["year_built"] = description.year_built
        prop_data["parking_garage"] = description.garage
        prop_data["stories"] = description.stories
        prop_data["text"] = description.text

    parsed_details = result.parsed_details
    if parsed_details is not None:
        for col in _PARSED_DETAILS_COLUMNS:
            prop_data[col] = getattr(parsed_details, col)

    flags = result.flags
    if flags is not None:
        prop_data["is_foreclosure"] = flags.is_foreclosure
        prop_data["is_short_sale"] = flags.is_short_sale

    return {column: prop_data.get(column) for column in ordered_properties}


def validate_input(listing_type: str | list[str] | None) -> None:
    if listing_type is None:
        return  # None is valid - returns all types

    if isinstance(listing_type, list):
        for lt in listing_type:
            if not isinstance(lt, str) or lt.upper() not in ListingType.__members__:
                raise InvalidListingType(f"Provided listing type, '{lt}', does not exist.")
    else:
        if not isinstance(listing_type, str) or listing_type.upper() not in ListingType.__members__:
            raise InvalidListingType(f"Provided listing type, '{listing_type}', does not exist.")


def validate_property_types(property_type: list[str] | None) -> list[SearchPropertyType] | None:
    """Validate and convert property_type strings to SearchPropertyType enum values."""
    if property_type is None:
        return None
    if not isinstance(property_type, (list, tuple)):
        raise ValueError(f"property_type must be a list of strings, got {type(property_type).__name__}.")
    if not property_type:
        return None
    converted: list[SearchPropertyType] = []
    for prop in property_type:
        if not isinstance(prop, str) or prop.upper() not in SearchPropertyType.__members__:
            valid = ", ".join(pt.value for pt in SearchPropertyType)
            raise ValueError(f"Invalid property_type: {prop!r}. Valid options: {valid}")
        converted.append(SearchPropertyType[prop.upper()])
    return converted


def validate_dates(date_from: str | None, date_to: str | None) -> None:
    # Allow either date_from or date_to individually, or both together
    try:
        # Validate and parse date_from if provided
        date_from_obj = None
        if date_from:
            date_from_str = date_from.replace('Z', '+00:00') if date_from.endswith('Z') else date_from
            date_from_obj = datetime.fromisoformat(date_from_str)

        # Validate and parse date_to if provided
        date_to_obj = None
        if date_to:
            date_to_str = date_to.replace('Z', '+00:00') if date_to.endswith('Z') else date_to
            date_to_obj = datetime.fromisoformat(date_to_str)

        # If both provided, ensure date_to is after date_from
        if date_from_obj and date_to_obj and date_to_obj < date_from_obj:
            raise InvalidDate(f"date_to ('{date_to}') must be after date_from ('{date_from}').")

    except ValueError as e:
        # Provide specific guidance on the expected format
        raise InvalidDate(
            f"Invalid date format. Expected ISO 8601 format. "
            f"Examples: '2025-01-20' (date only) or '2025-01-20T14:30:00' (with time). "
            f"Got: date_from='{date_from}', date_to='{date_to}'. Error: {e}"
        )


def validate_limit(limit: int) -> None:
    #: 1 -> 10000 limit

    if limit is not None and (limit < 1 or limit > 10000):
        raise ValueError("Property limit must be between 1 and 10,000.")


def validate_offset(offset: int, limit: int = 10000) -> None:
    """Validate offset parameter for pagination.

    Args:
        offset: Starting position for results pagination
        limit: Maximum number of results to fetch

    Raises:
        ValueError: If offset is invalid or if offset + limit exceeds API limit
    """
    if offset is not None and offset < 0:
        raise ValueError("Offset must be non-negative (>= 0).")

    # Check if offset + limit exceeds API's hard limit of 10,000
    if offset is not None and limit is not None and (offset + limit) > 10000:
        raise ValueError(
            f"offset ({offset}) + limit ({limit}) = {offset + limit} exceeds API maximum of 10,000. "
            f"The API cannot return results beyond position 10,000. "
            f"To fetch more results, narrow your search."
        )

    # Warn if offset is not a multiple of 200 (API page size)
    if offset is not None and offset > 0 and offset % 200 != 0:
        warnings.warn(
            f"Offset should be a multiple of 200 (page size) for optimal performance. "
            f"Using offset {offset} may result in less efficient pagination.",
            UserWarning
        )


def validate_datetime(datetime_value) -> None:
    """Validate datetime value (accepts datetime objects or ISO 8601 strings)."""
    if datetime_value is None:
        return

    # Already a datetime object - valid
    from datetime import datetime as dt, date
    if isinstance(datetime_value, (dt, date)):
        return

    # Must be a string - validate ISO 8601 format
    if not isinstance(datetime_value, str):
        raise InvalidDate(
            f"Invalid datetime value. Expected datetime object, date object, or ISO 8601 string. "
            f"Got: {type(datetime_value).__name__}"
        )

    try:
        # Try parsing as ISO 8601 datetime
        datetime.fromisoformat(datetime_value.replace('Z', '+00:00'))
    except (ValueError, AttributeError):
        raise InvalidDate(
            f"Invalid datetime format: '{datetime_value}'. "
            f"Expected ISO 8601 format (e.g., '2025-01-20T14:30:00' or '2025-01-20')."
        )


def validate_last_update_filters(updated_since: str | None, updated_in_past_hours: int | None) -> None:
    """Validate last_update_date filtering parameters."""
    if updated_since and updated_in_past_hours:
        raise ValueError(
            "Cannot use both 'updated_since' and 'updated_in_past_hours' parameters together. "
            "Please use only one method to filter by last_update_date."
        )

    # Validate updated_since format if provided
    if updated_since:
        validate_datetime(updated_since)

    # Validate updated_in_past_hours range if provided
    if updated_in_past_hours is not None:
        if updated_in_past_hours < 1:
            raise ValueError(
                f"updated_in_past_hours must be at least 1. Got: {updated_in_past_hours}"
            )


def validate_boundary(boundary: dict | None) -> dict | None:
    """Validate and normalize a GeoJSON Polygon, MultiPolygon, or Feature boundary."""
    if boundary is None:
        return None
    if not isinstance(boundary, dict):
        raise ValueError("boundary must be a GeoJSON Polygon, MultiPolygon, or Feature dict.")

    geometry = boundary.get("geometry") if boundary.get("type") == "Feature" else boundary
    if not isinstance(geometry, dict):
        raise ValueError("GeoJSON Feature boundary must contain a geometry dict.")

    geom_type = geometry.get("type")
    if geom_type not in ("Polygon", "MultiPolygon"):
        raise ValueError(f"Unsupported boundary geometry type: {geom_type!r}. Expected 'Polygon' or 'MultiPolygon'.")

    coordinates = geometry.get("coordinates")
    if not isinstance(coordinates, list) or len(coordinates) == 0:
        raise ValueError("boundary geometry must include a non-empty 'coordinates' list.")

    return geometry


def validate_location_scoping(
    location: str | None,
    boundary: dict | None,
    source_listing_id: str | None,
) -> None:
    """Validate location vs boundary/source_listing_id scoping rules."""
    if location is not None and not isinstance(location, str):
        raise ValueError("location must be a string or None.")

    has_location = bool(location and location.strip())
    has_boundary = boundary is not None
    has_source_listing_id = bool(source_listing_id.strip() if isinstance(source_listing_id, str) else source_listing_id)

    if not has_location and not has_boundary and not has_source_listing_id:
        raise ValueError("location is required unless boundary or source_listing_id is provided.")

    if has_location and has_boundary:
        raise ValueError("location and boundary cannot both be provided.")


def _validate_finite_number(val, name: str) -> None:
    """Reject booleans, non-numeric types, and non-finite floats (NaN/Inf)."""
    if isinstance(val, bool) or not isinstance(val, numbers.Real):
        raise ValueError(f"{name} must be a finite number, got {val!r}.")
    try:
        finite = math.isfinite(val)
    except OverflowError:
        finite = False
    if not finite:
        raise ValueError(f"{name} must be a finite number, got {val!r}.")


def _validate_positive_finite(val, name: str) -> None:
    """Reject booleans, non-numeric types, non-finite floats, and non-positive values (<= 0)."""
    _validate_finite_number(val, name)
    if val <= 0:
        raise ValueError(f"{name} must be positive, got {val!r}.")


def validate_filters(
    beds_min: int | None = None,
    beds_max: int | None = None,
    baths_min: float | None = None,
    baths_max: float | None = None,
    sqft_min: int | None = None,
    sqft_max: int | None = None,
    price_min: int | None = None,
    price_max: int | None = None,
    lot_sqft_min: int | None = None,
    lot_sqft_max: int | None = None,
    year_built_min: int | None = None,
    year_built_max: int | None = None,
    sold_price_min: int | None = None,
    sold_price_max: int | None = None,
    garage_min: int | None = None,
    garage_max: int | None = None,
    hoa_fee_min: int | None = None,
    hoa_fee_max: int | None = None,
) -> None:
    """Validate that range filter bounds are finite, non-negative, and min <= max."""
    ranges = [
        ("beds", beds_min, beds_max),
        ("baths", baths_min, baths_max),
        ("sqft", sqft_min, sqft_max),
        ("price", price_min, price_max),
        ("lot_sqft", lot_sqft_min, lot_sqft_max),
        ("year_built", year_built_min, year_built_max),
        ("sold_price", sold_price_min, sold_price_max),
        ("garage", garage_min, garage_max),
        ("hoa_fee", hoa_fee_min, hoa_fee_max),
    ]

    for name, min_val, max_val in ranges:
        if min_val is not None:
            _validate_finite_number(min_val, f"{name}_min")
            if min_val < 0:
                raise ValueError(f"{name}_min ({min_val}) cannot be negative.")
        if max_val is not None:
            _validate_finite_number(max_val, f"{name}_max")
            if max_val < 0:
                raise ValueError(f"{name}_max ({max_val}) cannot be negative.")
        if min_val is not None and max_val is not None and min_val > max_val:
            raise ValueError(f"{name}_min ({min_val}) cannot be greater than {name}_max ({max_val}).")


SERVER_SORT_FIELDS: tuple[str, ...] = (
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
)

VALID_SORT_FIELDS: tuple[str, ...] = (*SERVER_SORT_FIELDS, "pending_date")


VALID_SEARCH_ENDPOINTS: tuple[str, ...] = ("home_search", "property_search", "closings_search")

VALID_AGGREGATE_FIELDS: tuple[str, ...] = (
    "city",
    "county",
    "postal_code",
    "prop_type",
    "source_id",
    "tags",
    "exclude_tags",
    "features_aggregation",
    "pets",
    "street_first_letter",
    "street_full_name",
)


def validate_aggregate_field(field: str, size: int = 20) -> None:
    """Validate GraphQL SearchAPIAggregateField enum value and positive integer bucket size."""
    if not isinstance(field, str) or field not in VALID_AGGREGATE_FIELDS:
        raise ValueError(f"Invalid aggregate field: {field!r}. Valid options: {', '.join(VALID_AGGREGATE_FIELDS)}")
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
        raise ValueError(f"size must be a positive integer (>= 1), got {size!r}.")


def validate_market_trends_args(location, return_type: str) -> str:
    """Validate get_market_trends inputs and return normalized return_type."""
    valid_return_types = tuple(rt.value for rt in ReturnType)
    if not isinstance(return_type, str) or return_type.lower() not in valid_return_types:
        valid_display = ", ".join(repr(rt) for rt in valid_return_types)
        raise ValueError(f"Invalid return_type: {return_type!r}. Valid options: {valid_display}.")
    normalized_return_type = return_type.lower()

    if isinstance(location, str):
        if not location.strip():
            raise ValueError("location must be a non-empty string or list of strings.")
    elif isinstance(location, list):
        for item in location:
            if not isinstance(item, str) or not item.strip():
                raise ValueError("Each location in location list must be a non-empty string.")
    else:
        raise ValueError("location must be a non-empty string or list of strings.")

    if normalized_return_type == ReturnType.pandas.value:
        _pandas()

    return normalized_return_type


def validate_aggregate_args(
    field: str,
    size: int,
    return_type: str,
    listing_type: ListingType | list[ListingType] | None,
    has_date_filter: bool,
    radius: float | None = None,
) -> str:
    """Validate aggregate_properties arguments and return normalized return_type."""
    validate_aggregate_field(field, size)
    if not isinstance(return_type, str) or return_type.lower() not in ("summary", "raw"):
        raise ValueError(f"Invalid return_type: {return_type!r}. Valid options: 'summary', 'raw'.")
    if radius is not None:
        _validate_positive_finite(radius, "radius")

    if has_date_filter:
        if listing_type is None:
            raise ValueError(
                "Date filters (past_days/date_from/date_to) cannot be combined with listing_type=None "
                "in aggregate_properties(); specify a single listing_type ('for_sale', 'for_rent', or 'sold')."
            )
        unique_types = list(dict.fromkeys(listing_type)) if isinstance(listing_type, list) else [listing_type]
        if ListingType.PENDING in unique_types:
            raise ValueError(
                "Date filters (past_days/date_from/date_to) are not supported with "
                "listing_type='pending' in aggregate_properties()."
            )
        if len(unique_types) != 1:
            raise ValueError(
                "Date filters (past_days/date_from/date_to) cannot be combined with multiple "
                "listing types in aggregate_properties()."
            )
        if unique_types[0] not in (ListingType.FOR_SALE, ListingType.FOR_RENT, ListingType.SOLD):
            raise ValueError(
                f"Date filters in aggregate_properties() are not supported for "
                f"listing_type={unique_types[0].value.lower()!r}."
            )

    return return_type.lower()


#: ScraperInput fields that control execution, pagination, output, or client-side post-filtering
#: (not server-side GraphQL query criteria).
_ENDPOINT_CONTROL_FIELDS: frozenset[str] = frozenset(
    {
        "search_endpoint",
        "proxy",
        "return_type",
        "extra_property_data",
        "limit",
        "offset",
        "parallel",
        "mls_only",
        "exclude_pending",
        "sort_by",
        "sort_direction",
        "updated_since",
        "updated_in_past_hours",
        "date_from_precision",
        "date_to_precision",
    }
)

#: Server-side search/filter ScraperInput fields explicitly allowlisted per non-default endpoint.
#: Any future ScraperInput filter is rejected by default on these endpoints unless allowlisted here.
_ENDPOINT_ALLOWED_FILTER_FIELDS: dict[str, frozenset[str]] = {
    "closings_search": frozenset(
        {
            "location",
            "listing_type",
            "boundary",
            "last_x_days",
            "date_from",
            "date_to",
            "past_hours",
            "source_id",
            "source_listing_id",
        }
    ),
    "property_search": frozenset(
        {
            "location",
            "listing_type",
            "radius",
            "boundary",
            "property_type",
            "last_x_days",
            "date_from",
            "date_to",
            "past_hours",
            "beds_min",
            "beds_max",
            "baths_min",
            "baths_max",
            "sqft_min",
            "sqft_max",
            "lot_sqft_min",
            "lot_sqft_max",
            "price_min",
            "price_max",
            "year_built_min",
            "year_built_max",
            "new_construction",
        }
    ),
}


def validate_search_endpoint(search_endpoint: str, scraper_input=None) -> None:
    """Validate search_endpoint and enforce per-endpoint filter allowlists before any network call."""
    if not isinstance(search_endpoint, str) or search_endpoint not in VALID_SEARCH_ENDPOINTS:
        raise ValueError(
            f"Invalid search_endpoint: {search_endpoint!r}. " f"Valid options: {', '.join(VALID_SEARCH_ENDPOINTS)}"
        )

    if search_endpoint == "home_search" or scraper_input is None:
        return

    allowed = _ENDPOINT_CONTROL_FIELDS | _ENDPOINT_ALLOWED_FILTER_FIELDS[search_endpoint]
    unsupported = [
        field_name
        for field_name in type(scraper_input).model_fields
        if field_name not in allowed and getattr(scraper_input, field_name) is not None
    ]
    if unsupported:
        raise ValueError(f"Unsupported filter(s) for search_endpoint={search_endpoint!r}: {', '.join(unsupported)}.")

    lt = scraper_input.listing_type
    if lt is None:
        listing_types: list[ListingType] = []
    elif isinstance(lt, list):
        listing_types = lt
    else:
        listing_types = [lt]

    if search_endpoint == "closings_search":
        if lt is not None and (len(listing_types) != 1 or listing_types[0] != ListingType.SOLD):
            raise ValueError(
                "search_endpoint='closings_search' only supports listing_type=None or listing_type='sold'."
            )
    elif search_endpoint == "property_search":
        if ListingType.PENDING in listing_types:
            raise ValueError("search_endpoint='property_search' does not support listing_type='pending'.")
        has_date_filter = any(
            getattr(scraper_input, field_name) is not None
            for field_name in ("last_x_days", "date_from", "date_to", "past_hours")
        )
        is_exclusively_sold = len(listing_types) == 1 and listing_types[0] == ListingType.SOLD
        if has_date_filter and not is_exclusively_sold:
            raise ValueError(
                "Date filters (past_days/date_from/date_to/past_hours) with "
                "search_endpoint='property_search' require listing_type='sold'."
            )
        if scraper_input.radius is not None:
            _validate_positive_finite(scraper_input.radius, "radius")
            if not (scraper_input.location and scraper_input.location.strip()):
                raise ValueError("radius with search_endpoint='property_search' requires a location.")


def validate_sort(sort_by: str | None, sort_direction: str | None = "desc") -> None:
    """Validate sort parameters."""
    valid_directions = ("asc", "desc")

    if sort_by and sort_by not in VALID_SORT_FIELDS:
        raise ValueError(f"Invalid sort_by value: '{sort_by}'. " f"Valid options: {', '.join(VALID_SORT_FIELDS)}")

    if sort_direction and sort_direction not in valid_directions:
        raise ValueError(
            f"Invalid sort_direction value: '{sort_direction}'. "
            f"Valid options: {', '.join(valid_directions)}"
        )


def convert_to_datetime_string(value) -> str | None:
    """
    Convert datetime object or string to ISO 8601 string format with UTC timezone.

    Accepts:
    - datetime.datetime objects (naive or timezone-aware)
      - Naive datetimes are treated as local time and converted to UTC
      - Timezone-aware datetimes are converted to UTC
    - datetime.date objects (treated as midnight UTC)
    - ISO 8601 strings (returned as-is)
    - None (returns None)

    Returns ISO 8601 formatted string with UTC timezone or None.

    Examples:
        >>> # Naive datetime (treated as local time)
        >>> convert_to_datetime_string(datetime(2025, 1, 20, 14, 30))
        '2025-01-20T22:30:00+00:00'  # Assuming PST (UTC-8)

        >>> # Timezone-aware datetime
        >>> convert_to_datetime_string(datetime(2025, 1, 20, 14, 30, tzinfo=timezone.utc))
        '2025-01-20T14:30:00+00:00'
    """
    if value is None:
        return None

    # Already a string - return as-is
    if isinstance(value, str):
        return value

    # datetime.datetime object
    from datetime import datetime, date, timezone
    if isinstance(value, datetime):
        # Handle naive datetime - treat as local time and convert to UTC
        if value.tzinfo is None:
            # Convert naive datetime to aware local time, then to UTC
            local_aware = value.astimezone()
            utc_aware = local_aware.astimezone(timezone.utc)
            return utc_aware.isoformat()
        else:
            # Already timezone-aware, convert to UTC
            utc_aware = value.astimezone(timezone.utc)
            return utc_aware.isoformat()

    # datetime.date object (convert to datetime at midnight UTC)
    if isinstance(value, date):
        utc_datetime = datetime.combine(value, datetime.min.time()).replace(tzinfo=timezone.utc)
        return utc_datetime.isoformat()

    raise ValueError(
        f"Invalid datetime value. Expected datetime object, date object, or ISO 8601 string. "
        f"Got: {type(value).__name__}"
    )


def extract_timedelta_hours(value) -> int | None:
    """
    Extract hours from int or timedelta object.

    Accepts:
    - int (returned as-is)
    - timedelta objects (converted to total hours)
    - None (returns None)

    Returns integer hours or None.
    """
    if value is None:
        return None

    # Already an int (reject booleans) - return as-is
    if isinstance(value, int) and not isinstance(value, bool):
        return value

    # timedelta object - convert to hours
    from datetime import timedelta
    if isinstance(value, timedelta):
        return int(value.total_seconds() / 3600)

    raise ValueError(
        f"Invalid past_hours value. Expected int or timedelta object. "
        f"Got: {type(value).__name__}"
    )


def extract_timedelta_days(value) -> int | None:
    """
    Extract days from int or timedelta object.

    Accepts:
    - int (returned as-is)
    - timedelta objects (converted to total days)
    - None (returns None)

    Returns integer days or None.
    """
    if value is None:
        return None

    # Already an int (reject booleans) - return as-is
    if isinstance(value, int) and not isinstance(value, bool):
        return value

    # timedelta object - convert to days
    from datetime import timedelta
    if isinstance(value, timedelta):
        return int(value.total_seconds() / 86400)  # 86400 seconds in a day

    raise ValueError(
        f"Invalid past_days value. Expected int or timedelta object. "
        f"Got: {type(value).__name__}"
    )


def detect_precision_and_convert(value):
    """
    Detect if input has time precision and convert to ISO string.

    Accepts:
    - datetime.datetime objects → (ISO string, "hour")
    - datetime.date objects → (ISO string at midnight, "day")
    - ISO 8601 datetime strings with time → (string as-is, "hour")
    - Date-only strings "YYYY-MM-DD" → (string as-is, "day")
    - None → (None, None)

    Returns:
        tuple: (iso_string, precision) where precision is "day" or "hour"
    """
    if value is None:
        return (None, None)

    from datetime import datetime as dt, date

    # datetime.datetime object - has time precision
    if isinstance(value, dt):
        return (value.isoformat(), "hour")

    # datetime.date object - day precision only
    if isinstance(value, date):
        # Convert to datetime at midnight
        return (dt.combine(value, dt.min.time()).isoformat(), "day")

    # String - detect if it has time component
    if isinstance(value, str):
        # ISO 8601 datetime with time component (has 'T' and time)
        if 'T' in value:
            return (value, "hour")
        # Date-only string
        else:
            return (value, "day")

    raise ValueError(
        f"Invalid date value. Expected datetime object, date object, or ISO 8601 string. "
        f"Got: {type(value).__name__}"
    )
