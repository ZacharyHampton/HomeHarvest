<img src="https://github.com/ZacharyHampton/HomeHarvest/assets/78247585/d1a2bf8b-09f5-4c57-b33a-0ada8a34f12d" width="400">

**HomeHarvest** is a real estate data library that extracts and formats US property data in the style of MLS listings.

- 🤖 [HomeHarvest MCP](https://homeharvestdata.com/mcp) - Property data inside your AI agent.
- 🏡 [Modern Realty](https://www.modernrealty.io/?utm_source=github&utm_medium=readme&utm_campaign=homeharvest) - Real estate agent? Modern Realty writes your lead texts.

## HomeHarvest Features

- **Listing Types**: Homes for sale, sold, pending, for rent, or several at once
- **Open Houses**: Upcoming open houses, or open houses in a date window
- **Agent Contacts**: Listing agent and office (and the buyer's agent on sold homes), with phone and email
- **Data Format**: Structures data to resemble MLS listings
- **Export Options**: Save as CSV, Excel, or return as Pandas/Pydantic/Raw
- **Flexible Filtering**: Filter by beds, baths, price, sold price, garage, HOA fee, sqft, lot size, year built, tags, keywords, GeoJSON boundary
- **Time-Based Queries**: Search by hours, days, or specific date ranges
- **Sorting**: Sort results by price, date, size, beds/baths, photo count, or last update
- **Market Trends & Aggregations**: Fetch area market statistics (`get_market_trends()`) and server-side faceted counts (`aggregate_properties()`)
- **Runs on Cloudflare Workers**: The same `scrape_property()` call works in a Cloudflare Python Worker (Pyodide), no server needed

![homeharvest](https://github.com/ZacharyHampton/HomeHarvest/assets/78247585/b3d5d727-e67b-4a9f-85d8-1e65fd18620a)

## Installation

```bash
pip install -U homeharvest
```
  _Python version >= [3.11](https://www.python.org/downloads/) required. Upgrading from 0.9? See the [2.0.0 release notes](https://github.com/ZacharyHampton/HomeHarvest/releases/tag/v2.0.0)._

## Usage

### Python

```py
from homeharvest import scrape_property

properties = scrape_property(
    location="San Diego, CA",
    listing_type="sold",  # for_sale, for_rent, pending
    past_days=30
)

properties.to_csv("results.csv", index=False)
print(f"Found {len(properties)} properties")
```

### Flexible Location Formats
```py
# Accepts: zip code, city, "city, state", full address, neighborhood, county, state
properties = scrape_property(
    location="San Diego, CA",  # or "92104", "San Diego", "1234 Main St, San Diego, CA 92104"
    radius=5.0  # Optional: search within radius (miles) of an address
)
```

### Advanced Filtering Examples

#### Time-Based Filtering
```py
from datetime import datetime, timedelta

# Filter by hours or use datetime/timedelta objects
properties = scrape_property(
    location="Austin, TX",
    listing_type="for_sale",
    past_hours=24,  # or timedelta(hours=24) for Pythonic approach
    # date_from=datetime.now() - timedelta(days=7),  # Alternative: datetime objects
    # date_to=datetime.now(),  # Automatic hour precision detection
)

# Date filters also work across several listing types (each on its own date)
properties = scrape_property(location="Warren, MI", past_days=1)  # listed, sold, or pending yesterday
```

#### Property Filters
```py
# Combine any filters: beds, baths, sqft, price, lot_sqft, year_built
properties = scrape_property(
    location="San Francisco, CA",
    listing_type="for_sale",
    beds_min=3, beds_max=5,
    baths_min=2.0,
    sqft_min=1500, sqft_max=3000,
    price_min=300000, price_max=800000,
    year_built_min=2000,
    lot_sqft_min=5000
)
```

#### Open Houses
```py
# Listings with an open house this weekend (or open_house=True for any upcoming one)
properties = scrape_property(
    location="Austin, TX",
    listing_type="for_sale",
    open_house_from="2026-11-28",
    open_house_to="2026-11-29"
)
print(properties[["formatted_address", "next_open_house_start", "agent_name", "agent_phones"]])
```

#### Sorting & Listing Types
```py
# Sort options: list_date, sold_date, list_price, sold_price, sqft, lot_sqft, beds, baths,
#   year_built, last_update_date, open_house_date, price_reduced_date, photo_count, when_indexed, pending_date
# Listing types: "for_sale", "for_rent", "sold", "pending", "off_market", list, or None (common types)
properties = scrape_property(
    location="Miami, FL",
    listing_type=["for_sale", "pending"],  # Single string, list, or None
    sort_by="list_price",  # Sort field
    sort_direction="asc",  # "asc" or "desc"
    limit=100
)
```

#### GeoJSON Boundary & Search Endpoints
```py
# Search inside a custom GeoJSON Polygon/MultiPolygon/Feature (omit location)
boundary = {
    "type": "Polygon",
    "coordinates": [[
        [-112.10, 33.40], [-111.90, 33.40], [-111.90, 33.55], [-112.10, 33.55], [-112.10, 33.40]
    ]]
}
sold_in_box = scrape_property(
    boundary=boundary,
    listing_type="sold",
    sold_price_min=250000,
    sold_price_max=600000,
)

# Query alternative GraphQL search endpoints ("home_search", "property_search", or "closings_search")
closings = scrape_property(location="75214", search_endpoint="closings_search", limit=50)
```

#### Extra Property Data
```py
# Price history, tax history, schools, buyer's agent, median rent, insurance (one extra request per 20 homes)
properties = scrape_property(
    location="Dallas, TX",
    listing_type="sold",
    past_days=30,
    extra_property_data=True
)
```

#### Pagination Control
```py
# Sequential mode with early termination (more efficient for narrow filters)
properties = scrape_property(
    location="Los Angeles, CA",
    listing_type="for_sale",
    updated_in_past_hours=2,  # Narrow time window
    parallel=False  # Fetch pages sequentially, stop when filters no longer match
)

# Offset for chunks: rows 200-399
properties = scrape_property(location="Los Angeles, CA", listing_type="for_sale", offset=200, limit=200)
```

### Market Trends (`get_market_trends`)
Fetch median prices, days on market, YoY changes, inventory counts, school rating averages, and optional GeoJSON boundaries for one or more locations.

```py
from homeharvest import get_market_trends

# Single geography as a MarketTrends Pydantic model (with GeoJSON boundary)
trends = get_market_trends("75214", include_boundary=True, return_type="pydantic")
print(trends.median_listing_price, trends.median_days_on_market, trends.boundary["type"])

# Batch lookup across multiple geographies (return_type: "pydantic", "raw", or "pandas")
batch = get_market_trends(["75214", "Dallas, TX"], return_type="pandas")
```

`MarketTrends` fields: `slug_id`, `geo_type`, `state_code`, `latitude`, `longitude`, `median_listing_price`, `median_sold_price`, `median_price_per_sqft`, `median_days_on_market`, `median_rent_price`, `listing_count`, `rental_listing_count`, `median_listing_price_yoy_pct`, `median_days_on_market_yoy_pct`, `elementary_school_rating_avg`, `middle_school_rating_avg`, `high_school_rating_avg`, `boundary`.

### Property Aggregations (`aggregate_properties`)
Fetch server-side faceted property counts (`limit: 0`) without downloading individual listings.

```py
from homeharvest import aggregate_properties

summary = aggregate_properties(
    location="75214",
    field="prop_type",
    listing_type="for_sale",
    return_type="summary",  # "summary" -> {"total", "field", "buckets"} or "raw" -> {"total", "field", "aggregation"}
)
print(summary["total"], summary["buckets"])
```

- Valid `field` choices: `city`, `county`, `postal_code`, `prop_type`, `source_id`, `tags`, `exclude_tags`, `features_aggregation`, `pets`, `street_first_letter`, `street_full_name`.
- Defaults: `field="prop_type"`, `size=20` (maximum number of facet buckets to return), `listing_type="for_sale"`, `return_type="summary"`.
- Supported filter and scoping options: `listing_type`, `property_type`, `boundary`, `radius`, `beds_min`/`max`, `baths_min`/`max`, `sqft_min`/`max`, `price_min`/`max`, `sold_price_min`/`max`, `lot_sqft_min`/`max`, `year_built_min`/`max`, `garage_min`/`max`, `hoa_fee_min`/`max`, `no_hoa_fee`, `new_construction`, `foreclosure`, `short_sale`, `tags`, `exclude_tags`, `keywords`, `source_id`, `past_days`, `date_from`/`date_to` (day-level server-side granularity), and `proxy`. Unlike `scrape_property()`, `aggregate_properties()` does not accept `source_listing_id`, `exclude_property_ids`, `open_house`, or `past_hours`.

### Cloudflare Python Workers
HomeHarvest runs in a [Cloudflare Python Worker](https://developers.cloudflare.com/workers/languages/python/) (Pyodide) with no code changes. Requests go through the Workers `fetch` API, and pages are fetched one at a time (there are no threads). Use `return_type="pydantic"` or `"raw"`: pandas and httpx2 are not installed there. The free [open house list](https://homeharvestdata.com/free-tools/open-house-list) runs this way.

```py
# src/entry.py (pyproject.toml: dependencies = ["homeharvest"]; wrangler: compatibility_flags = ["python_workers"])
from workers import WorkerEntrypoint, Response
from homeharvest import scrape_property

class Default(WorkerEntrypoint):
    async def fetch(self, request):
        homes = scrape_property("Austin, TX", listing_type="for_sale", open_house=True, return_type="raw", limit=50)
        return Response.from_json(homes)
```

Call it inside the request handler (it waits on fetch with JSPI), not at import time. Proxies aren't supported there.

## Output
```plaintext
>>> properties.head()
    MLS       MLS # Status          Style  ...     COEDate LotSFApx PrcSqft Stories
0  SDCA   230018348   SOLD         CONDOS  ...  2023-10-03   290110     803       2
1  SDCA   230016614   SOLD      TOWNHOMES  ...  2023-10-03     None     838       3
2  SDCA   230016367   SOLD         CONDOS  ...  2023-10-03    30056     649       1
3  MRCA  NDP2306335   SOLD  SINGLE_FAMILY  ...  2023-10-03     7519     661       2
4  SDCA   230014532   SOLD         CONDOS  ...  2023-10-03     None     752       1
[5 rows x 22 columns]
```

### Using Pydantic Models
```py
from homeharvest import scrape_property

# Get properties as Pydantic models for type safety and data validation
properties = scrape_property(
    location="San Diego, CA",
    listing_type="for_sale",
    return_type="pydantic"  # Returns list of Property models
)

# Access model fields with full type hints and validation
for prop in properties[:5]:
    print(f"Address: {prop.address.formatted_address}")
    print(f"Price: ${prop.list_price:,}")
    if prop.description:
        print(f"Beds: {prop.description.beds}, Baths: {prop.description.baths_full}")
```

### Parameters for `scrape_property()`
```
Location / Scoping (provide location, boundary, or source_listing_id)
├── location (str | None): Flexible location search - optional when `boundary` or `source_listing_id` is provided
│    (cannot be combined with `boundary`). Accepts any of these formats:
│    - ZIP code: "92104"
│    - City: "San Diego" or "San Francisco"
│    - City, State (abbreviated or full): "San Diego, CA" or "San Diego, California"
│    - Full address: "1234 Main St, San Diego, CA 92104"
│    - Neighborhood: "Downtown San Diego"
│    - County: "San Diego County"
│    - State (no support for abbreviated): "California"
│
├── boundary (dict | None): GeoJSON Polygon, MultiPolygon, or Feature dict (cannot be combined with `location`)
│
├── source_id (str | list[str] | None): Filter by MLS source ID(s)
│
├── source_listing_id (str | None): Filter by a specific MLS listing ID (can be used without `location`)
│
├── exclude_property_ids (list[str] | None): Exclude specific Realtor.com property IDs from results
│
├── listing_type (str | list[str] | None): Choose the type of listing.
│    - 'for_sale'
│    - 'for_rent'
│    - 'sold'
│    - 'pending'
│    - 'off_market'
│    - 'new_community'
│    - 'other'
│    - 'ready_to_build'
│    - List of strings returns properties matching ANY status: ['for_sale', 'pending']
│    - None returns common listing types (for_sale, for_rent, sold, pending, off_market)
│
Optional
├── property_type (list): Choose the type of properties.
│    - 'single_family'
│    - 'multi_family'
│    - 'condos'
│    - 'condo_townhome_rowhome_coop'
│    - 'condo_townhome'
│    - 'townhomes'
│    - 'duplex_triplex'
│    - 'farm'
│    - 'land'
│    - 'mobile'
│
├── return_type (option): Choose the return type.
│    - 'pandas' (default)
│    - 'pydantic'
│    - 'raw' (json)
│
├── radius (decimal): Radius in miles to find comparable properties based on individual addresses.
│    Example: 5.5 (fetches properties within a 5.5-mile radius if location is set to a specific address; otherwise, ignored)
│
├── past_days (integer | timedelta): Number of past days to filter properties. Uses the sold date for 'sold',
│    the list date for 'for_sale' / 'for_rent', and the pending date for 'pending'.
│    Works with a list of listing types or None: each type is searched with its own date and results are merged.
│    Example: 30 (fetches properties listed/sold in the last 30 days)
│
├── past_hours (integer | timedelta): Number of past hours to filter properties (more precise than past_days). Uses client-side filtering.
│    Example: 24 or timedelta(hours=24) (fetches properties from the last 24 hours)
│    Note: Cannot be used together with past_days or date_from/date_to
│
├── date_from, date_to (string): Start and end dates to filter properties listed or sold, both dates are required.
│    (use this to get properties in chunks as there's a 10k result limit)
│    Accepts multiple formats with automatic precision detection:
│    - Date strings: "YYYY-MM-DD" (day precision)
│    - Datetime strings: "YYYY-MM-DDTHH:MM:SS" (hour precision, uses client-side filtering)
│    - date objects: date(2025, 1, 20) (day precision)
│    - datetime objects: datetime(2025, 1, 20, 9, 0) (hour precision)
│    Examples:
│      Day precision: "2023-05-01", "2023-05-15"
│      Hour precision: "2025-01-20T09:00:00", "2025-01-20T17:00:00"
│
├── updated_since (datetime | str): Filter properties updated since a specific date/time (based on last_update_date field)
│    Accepts datetime objects or ISO 8601 strings
│    Example: updated_since=datetime(2025, 11, 10, 9, 0) or "2025-11-10T09:00:00"
│
├── updated_in_past_hours (integer | timedelta): Filter properties updated in the past X hours (based on last_update_date field)
│    Accepts integer (hours) or timedelta object
│    Example: updated_in_past_hours=24 or timedelta(hours=24)
│
├── beds_min, beds_max (integer): Filter by number of bedrooms
│    Example: beds_min=2, beds_max=4 (2-4 bedrooms)
│
├── baths_min, baths_max (float): Filter by number of bathrooms
│    Example: baths_min=2.0, baths_max=3.5 (2-3.5 bathrooms)
│
├── sqft_min, sqft_max (integer): Filter by square footage
│    Example: sqft_min=1000, sqft_max=2500 (1,000-2,500 sq ft)
│
├── price_min, price_max (integer): Filter by listing price
│    Example: price_min=200000, price_max=500000 ($200k-$500k)
│
├── sold_price_min, sold_price_max (integer): Filter by sold price
│    Example: sold_price_min=200000, sold_price_max=350000
│
├── garage_min, garage_max (integer): Filter by number of garage spaces
│    Example: garage_min=2, garage_max=3
│
├── hoa_fee_min, hoa_fee_max (integer): Filter by monthly HOA fee
│    Example: hoa_fee_min=0, hoa_fee_max=300
│
├── no_hoa_fee (True/False): If True, filter to properties without an HOA fee (or False to exclude them)
│
├── new_construction (True/False): Filter by new construction status (True = only new construction, False = exclude)
│
├── short_sale (True/False): Filter by short sale status (True = only short sales, False = exclude)
│
├── tags (list[str]): Require properties matching these Realtor.com feature tags (e.g. ["pool", "waterfront"])
│
├── exclude_tags (list[str]): Exclude properties matching these Realtor.com feature tags
│
├── keywords (str | list[str]): Filter by keyword(s) in listing text/features
│
├── lot_sqft_min, lot_sqft_max (integer): Filter by lot size in square feet
│    Example: lot_sqft_min=5000, lot_sqft_max=10000 (5,000-10,000 sq ft lot)
│
├── year_built_min, year_built_max (integer): Filter by year built
│    Example: year_built_min=2000, year_built_max=2024 (built between 2000-2024)
│
├── sort_by (string): Sort results by field
│    Server-side options: 'list_date', 'sold_date', 'list_price', 'sold_price', 'sqft', 'lot_sqft', 'beds', 'baths',
│      'year_built', 'last_update_date', 'open_house_date', 'price_reduced_date', 'photo_count', 'when_indexed'
│    Client-side option: 'pending_date'
│    Example: sort_by='list_price'
│
├── sort_direction (string): Sort direction, default is 'desc'
│    Options: 'asc' (ascending), 'desc' (descending)
│    Example: sort_direction='asc' (cheapest first)
│
├── search_endpoint (string): GraphQL search endpoint to query (default 'home_search')
│    Options: 'home_search', 'property_search', 'closings_search'
│
├── mls_only (True/False): If set, fetches only MLS listings (mainly applicable to 'sold' listings)
│
├── foreclosure (True/False): Default None. True fetches only foreclosures; False excludes foreclosures.
│
├── proxy (string): In format 'http://user:pass@host:port'
│
├── extra_property_data (True/False): Default False. One extra request per 20 homes. Adds schools, tax history,
│    assessed value, price history, original list price, buyer's agent (sold), median rent, insurance / tax rates.
│    Set to False for faster, larger pulls.
│
├── exclude_pending (True/False): If set, excludes 'pending' properties from the 'for_sale' results unless listing_type is 'pending'
│
├── limit (integer): Limit the number of properties to fetch. Max & default is 10000.
│
├── offset (integer): Starting position for pagination within the 10k limit. Use with limit to fetch results in chunks.
│
├── open_house (True/False): Only return listings with an upcoming open house
│
├── open_house_from, open_house_to (date | datetime | "YYYY-MM-DD"): Only return listings with an open house in this window
│    Example: open_house_from="2026-11-28", open_house_to="2026-11-29"
│
└── parallel (True/False): Controls pagination strategy. Default is True (up to 4 pages at a time). Set to False for sequential fetching with early termination (gentler on rate limits, good for narrow time windows).
```

### Property Schema
```plaintext
Property
├── Basic Information:
│ ├── property_url
│ ├── property_id
│ ├── listing_id
│ ├── mls
│ ├── mls_id
│ ├── mls_name
│ ├── mls_status
│ ├── status
│ ├── contract_date  # ParsedDetails purchase contract date fallback to source.contract_date
│ └── permalink

├── Address Details (Pydantic/Raw):
│ ├── street
│ ├── unit
│ ├── city
│ ├── state
│ ├── zip_code
│ └── formatted_address*  # Computed field

├── Property Description:
│ ├── style
│ ├── beds
│ ├── full_baths
│ ├── half_baths
│ ├── sqft
│ ├── year_built
│ ├── stories
│ ├── garage
│ ├── lot_sqft
│ ├── text  # Full description text
│ └── type

├── Property Listing Details:
│ ├── days_on_mls
│ ├── list_price
│ ├── list_price_min
│ ├── list_price_max
│ ├── list_date  # datetime (full timestamp: YYYY-MM-DD HH:MM:SS)
│ ├── pending_date  # datetime (full timestamp: YYYY-MM-DD HH:MM:SS)
│ ├── sold_price
│ ├── last_sold_date  # datetime (full timestamp: YYYY-MM-DD HH:MM:SS)
│ ├── last_status_change_date  # datetime (full timestamp: YYYY-MM-DD HH:MM:SS)
│ ├── last_update_date  # datetime (full timestamp: YYYY-MM-DD HH:MM:SS)
│ ├── last_sold_price
│ ├── price_per_sqft
│ ├── new_construction
│ ├── hoa_fee
│ ├── monthly_fees  # List of fees
│ ├── one_time_fees  # List of fees
│ └── estimated_value

├── Price Changes:
│ ├── previous_list_price  # list price before the last change
│ ├── original_list_price  # price the current listing started at (extra_property_data)
│ ├── last_price_change_amount  # negative = price cut
│ ├── last_price_change_date
│ ├── price_reduced_amount
│ └── property_history  # listed / price changed / sold events (extra_property_data)

├── Costs and Area Stats (extra_property_data):
│ ├── insurance_rate  # yearly, share of price (0.0099 = 0.99%)
│ ├── monthly_home_insurance
│ ├── property_tax_rate
│ ├── neighborhood_median_rent
│ └── zip_median_rent

├── Tax Information:
│ ├── tax_assessed_value
│ └── tax_history  # List with years, amounts, assessments

├── Location Details:
│ ├── latitude
│ ├── longitude
│ ├── neighborhoods
│ ├── county
│ ├── fips_code
│ ├── parcel_number
│ └── nearby_schools

├── Agent/Broker/Office Info (Pydantic/Raw):
│ ├── agent_uuid
│ ├── agent_name  
│ ├── agent_email
│ ├── agent_phone
│ ├── agent_state_license
│ ├── broker_uuid
│ ├── broker_name
│ ├── office_uuid
│ ├── office_name
│ ├── office_email
│ ├── office_phones
│ ├── buyer_agent_id / buyer_agent_name / buyer_agent_email / buyer_agent_phones  # sold homes (extra_property_data)
│ ├── buyer_agent_mls_set / buyer_agent_nrds_id
│ ├── buyer_broker_name
│ └── buyer_office_name

├── Additional Fields (Pydantic/Raw only):
│ ├── estimated_monthly_rental
│ ├── tags  # Property tags/features
│ ├── flags  # Status flags (foreclosure, etc)
│ ├── photos  # All property photos
│ ├── primary_photo
│ ├── alt_photos
│ ├── open_houses  # List of open house events
│ ├── units  # For multi-family properties
│ ├── pet_policy
│ ├── parking
│ ├── terms  # Listing terms
│ ├── current_estimates  # Platform estimates with sources
│ ├── estimates  # Historical estimates
│ └── parsed_details*  # Structured ParsedDetails extracted from MLS details entries
│
├── Appended DataFrame Columns (24 columns appended after the base 88 columns):
│ ├── mls_name, contract_date, parcel_number, tax_year, subdivision, property_subtype,
│ ├── architectural_style, construction_materials, roof, foundation, heating, cooling,
│ ├── water_source, sewer, view, building_area_source, lot_size_source, land_lease,
│ ├── elementary_school, middle_school, high_school, street_view_url, is_foreclosure, is_short_sale
│
* Only available when using return_type='pydantic'
  `ParsedDetails` fallbacks: when primary fields are absent, `tax` falls back to `annual_tax_amount`,
  `original_list_price` falls back to `parsed_details.original_list_price`, `days_on_mls` falls back
  to `mls_days_on_market` when date-based DOM is unavailable, `parcel_number` falls back after
  `tax_record.apn`/`tax_parcel_id`/`parcel_id` to `parsed_details.parcel_number`, and `contract_date`
  prefers `purchase_contract_date`.
```

### Exceptions and warnings
The following may be raised when using HomeHarvest:

- `InvalidListingType`: valid options are `for_sale`, `for_rent`, `sold`, `pending`, `off_market`, `new_community`, `other`, `ready_to_build`.
- `InvalidDate`: a date is not in ISO format (e.g. `2025-01-20` or `2025-01-20T14:30:00`), or the end is before the start.
- `AuthenticationError`: the data source answered 403 Forbidden on the first request (you may be blocked; wait, or use a proxy).
- `RateLimitError`: still rate limited (429) after retries.
- `NetworkError`: a request could not be completed (connection, timeout or proxy error) after retries. `HTTPStatusError` (a kind of `NetworkError`) means the data source kept answering with a server error (5xx). Both are `OSError`s.

`HomeHarvestWarning` (a `UserWarning`) is shown when results are incomplete, for example when a later page or some extra property details could not be fetched. You still get everything that was fetched. To turn warnings into errors:

```py
import warnings
from homeharvest import HomeHarvestWarning
warnings.simplefilter("error", HomeHarvestWarning)
```
