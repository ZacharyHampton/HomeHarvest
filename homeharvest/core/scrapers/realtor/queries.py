_SEARCH_HOMES_DATA_BASE = """{
    pending_date
    listing_id
    property_id
    href
    permalink
    list_date
    status
    mls_status
    last_sold_price
    last_sold_date
    last_status_change_date
    last_update_date
    list_price
    list_price_max
    list_price_min
    price_per_sqft
    last_price_change_amount
    last_price_change_date
    tags
    open_houses {
        start_date
        end_date
        description
        time_zone
        dst
        href
        methods
    }
    details {
        category
        text
        parent_category
    }
    pet_policy {
        cats
        dogs
        dogs_small
        dogs_large
    }
    units {
        availability {
          date
        }
        description {
          baths_consolidated
          baths
          beds
          sqft
        }
        photos(https: true) {
            title
            href
            tags {
                label
            }
        }
        list_price
    }
    listing_key
    other_listings {
        rdc {
            listing_id
            status
        }
    }
    flags {
        is_contingent
        is_pending
        is_new_construction
        is_foreclosure
        is_short_sale
        is_coming_soon
        is_garage_present
        is_price_reduced
        is_usda_eligible
    }
    description {
        type
        sub_type
        styles
        sqft
        beds
        baths_full
        baths_half
        baths_3qtr
        lot_sqft
        year_built
        garage
        name
        stories
        text
        {extra_description_fields}
    }
    source {
        id
        listing_id
        name
        type
        contract_date
    }
    hoa {
        fee
        historic_fee
    }
    location {
        address {
            street_direction
            street_number
            street_name
            street_suffix
            street_post_direction
            line
            unit
            city
            state_code
            postal_code
            coordinate {
                lon
                lat
            }
        }
        street_view_url
        county {
            name
            fips_code
        }
        neighborhoods {
            name
        }
    }
    tax_record {
        cl_id
        public_record_id
        last_update_date
        apn
        tax_parcel_id
    }
    primary_photo(https: true) {
        href
    }
    photos(https: true) {
        title
        href
        tags {
            label
        }
    }
    advertisers {
        email
        broker {
            name
            fulfillment_id
        }
        type
        name
        fulfillment_id
        builder {
            name
            fulfillment_id
        }
        phones {
            ext
            primary
            type
            number
        }
        office {
            name
            email
            fulfillment_id
            href
            phones {
                number
                type
                primary
                ext
            }
            mls_set
        }
        mls_set
        nrds_id
        state_license
    }
    """


# Fields that only exist on the Home (detail) type. Fetched for extra_property_data
# (in batches, see RealtorScraper.get_bulk_prop_details) and for single-address lookups.
EXTRA_PROPERTY_FIELDS = """
    property_id
    nearbySchools: nearby_schools(radius: 5.0, limit_per_level: 3) {
        schools { district { name } }
    }
    monthly_fees {
        description
        display_amount
    }
    one_time_fees {
        description
        display_amount
    }
    popularity {
        periods {
            clicks_total
            views_total
            dwell_time_mean
            dwell_time_median
            leads_total
            shares_total
            saves_total
            last_n_days
        }
    }
    location {
        parcel {
            parcel_id
        }
        neighborhoods {
            name
            geo_statistics(group_by: property_type) {
                housing_market {
                    median_rent_price
                }
            }
        }
        postal_code {
            postal_code
            geo_statistics(group_by: property_type) {
                housing_market {
                    median_rent_price
                }
            }
        }
    }
    parking {
        unassigned_space_rent
        assigned_spaces_available
        description
        assigned_space_rent
    }
    terms {
        text
        category
    }
    taxHistory: tax_history { tax year assessment { building land total } }
    estimates {
        currentValues: current_values {
            source { type name }
            estimate
            estimateHigh: estimate_high
            estimateLow: estimate_low
            date
            isBestHomeValue: isbest_homevalue
        }
    }
    property_history {
        date
        event_name
        price
        price_change
        source_name
        source_listing_id
    }
    buyers {
        name
        email
        nrds_id
        fulfillment_id
        state_license
        mls_set
        type
        phones {
            number
            type
            primary
            ext
        }
        office {
            name
            fulfillment_id
        }
        broker {
            name
            fulfillment_id
        }
    }
    mortgage {
        insurance_rate
        property_tax_rate
        estimate {
            monthly_payment_details {
                type
                amount
            }
        }
    }
"""

#: Named fragment used by the batched detail query (keeps each request small).
EXTRA_PROPERTY_FRAGMENT = "fragment HomeExtraData on Home {%s}" % EXTRA_PROPERTY_FIELDS

HOMES_DATA = """%s
%s
}""" % (
    _SEARCH_HOMES_DATA_BASE.replace("{extra_description_fields}", ""),
    EXTRA_PROPERTY_FIELDS,
)

SEARCH_HOMES_DATA = """%s
when_indexed
matterport
price_reduced_date
price_reduced_amount
current_estimates {
    source {
        type
        name
    }
    estimate
    estimateHigh: estimate_high
    estimateLow: estimate_low
    date
    isBestHomeValue: isbest_homevalue
}
}""" % _SEARCH_HOMES_DATA_BASE.replace(
    "{extra_description_fields}", "sold_price"
)

GENERAL_RESULTS_QUERY = """{
                            count
                            total
                            results %s
                        }""" % SEARCH_HOMES_DATA

SEARCH_SUGGESTIONS_QUERY = """query Search_suggestions($searchInput: SearchSuggestionsInput!) {
  search_suggestions(search_input: $searchInput) {
    geo_results {
      type
      text
      geo {
        _id
        _score
        mpr_id
        area_type
        city
        state_code
        state
        postal_code
        country
        lat
        lon
        county
        counties {
          name
          fips
          state_code
        }
        slug_id
        geo_id
        score
        name
        city_slug_id
        centroid {
          lat
          lon
        }
        county_needed_for_uniq
        street
        line
        school
        school_id
        school_district
        has_catchment
        university
        university_id
        neighborhood
        park
      }
    }
    no_matches
    has_results
    original_string
  }
}"""


_MARKET_TRENDS_FIELDS = """
    geo_type
    slug_id
    state_code
    centroid {
      lat
      lon
    }
    {boundary_field}
    geo_statistics {
      housing_market {
        median_listing_price
        median_sold_price
        median_days_on_market
        median_price_per_sqft
        median_rent_price
        listing_count
        rental_listing_count
        year_to_year {
          median_listing_price_percent_change
          median_days_on_market_percent_change
        }
      }
      geo_stat {
        elementary_school_rating_average
        middle_school_rating_average
        high_school_rating_average
      }
    }
"""


def build_market_trends_query(*, batch: bool = False, include_boundary: bool = False) -> str:
    """Build single (`geo`) or batch (`get_market_trends_by_slug_ids`) market-trends GraphQL query."""
    fields = _MARKET_TRENDS_FIELDS.replace("{boundary_field}", "boundary" if include_boundary else "")
    if batch:
        return f"""query GetMarketTrendsBatch($slug_ids: [String!]!) {{
  get_market_trends_by_slug_ids(slug_ids: $slug_ids) {{{fields}  }}
}}"""
    return f"""query GetGeoMarketTrends($slug_id: String!, $geo_type: String!) {{
  geo(slug_id: $slug_id, geo_type: $geo_type) {{{fields}  }}
}}"""
