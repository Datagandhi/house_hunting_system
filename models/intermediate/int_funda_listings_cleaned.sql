{{ config(materialized='view') }}

-- v2 cleaning intermediate: a faithful SQL port of pyfunda's preprocess.py
-- (funda_scraper/preprocess.py) applied to our own raw extraction. Produces the
-- analytical schema pyfunda exposes via config.keep_cols.selling_data, so the
-- output is "analysis ready" the same way the original library's output is.
-- v1 (int_funda_listings_deduped) is left untouched.
--
-- Cleaning rules ported (function -> SQL):
--   clean_price        -> already numeric in NumericSellingPrice; drop price = 0
--   clean_living_area  -> strip ' m²' / thousands, cast int; drop living_area = 0
--   find_n_room        -> regex (\d{1,2})\s+kamers
--   find_n_bedroom     -> regex (\d{1,2})\s+slaapkamers
--   find_n_bathroom    -> regex (\d{1,2})\s+badkamers
--   clean_year         -> 4-digit as-is; 'YYYY-YYYY' first year; 'before YYYY' year; else 0
--   clean_energy_label -> first token; 'A+...' -> '>A+'
--   price_m2           -> round(price / living_area, 1)
--   house_age          -> current year - year_built

with staged as (

    select * from {{ ref('stg_funda_listings') }}

)

, deduped as (
    -- Append-only landing zone: keep the latest scrape per listing.
    select
        *
        , row_number() over (
            partition by listing_id
            order by scraped_at desc
        ) as scrape_recency
    from staged
)

, cleaned as (

    select
        -- identifiers / location (passthrough)
        listing_id as house_id
        , city
        , neighborhood_name
        , house_type
        , building_type
        -- zip: pyfunda keeps the 4-digit prefix (zip_code[:4])
        , substr(post_code, 1, 4) as zip
        , address

        -- price: NumericSellingPrice is already an int; clean_price's only real
        -- effect downstream is dropping price = 0 (done in the filter below).
        , try_cast(numeric_selling_price as integer) as price

        -- living_area: clean_living_area -> strip thousands + ' m²'.
        , try_cast(replace(replace(living_area_raw, ' m²', ''), '.', '') as integer) as living_area

        -- room / bedroom / bathroom: regex the Dutch count strings, mirroring
        -- find_n_room / find_n_bedroom / find_n_bathroom. pyfunda makes the
        -- trailing plural 's' optional (badkamers{0,1}), so '1 badkamer' matches
        -- too -> 's?' here. No match -> 0.
        , coalesce(try_cast(regexp_extract(number_of_rooms_raw, '(\d{1,2})\s+kamers?', 1) as integer), 0) as room
        , coalesce(try_cast(regexp_extract(number_of_rooms_raw, '(\d{1,2})\s+slaapkamers?', 1) as integer), 0) as bedroom
        , coalesce(try_cast(regexp_extract(number_of_bathrooms_raw, '(\d{1,2})\s+badkamers?', 1) as integer), 0) as bathroom

        -- energy_label: clean_energy_label -> first token, 'A+' family -> '>A+'.
        , case
            when energy_label_raw like 'A+%' then '>A+'
            else split_part(nullif(energy_label_raw, ''), ' ', 1)
        end as energy_label

        -- year_built: clean_year -> 4 digits as-is; 'YYYY-YYYY' -> first year;
        -- 'before YYYY' -> that year; anything else -> 0.
        , case
            when regexp_full_match(year_of_construction_raw, '\d{4}') then cast(year_of_construction_raw as integer)
            when year_of_construction_raw like '%-%' then try_cast(split_part(year_of_construction_raw, '-', 1) as integer)
            when year_of_construction_raw like '%before%' then try_cast(regexp_extract(year_of_construction_raw, '(\d{4})', 1) as integer)
            else 0
        end as year_built

        -- description (passthrough)
        , description
        , url

    from deduped
    where scrape_recency = 1

)

, derived as (

    select
        house_id
        , city
        , neighborhood_name
        , house_type
        , building_type
        , price
        -- price_m2: round(price / living_area, 1)
        , round(price::double / living_area, 1) as price_m2
        , room
        , bedroom
        , bathroom
        , living_area
        , energy_label
        , zip
        , address
        , year_built
        -- house_age: current year - year_built (0 when year unknown)
        , case when year_built = 0 then null
               else cast(extract(year from current_date) as integer) - year_built
          end as house_age
        , description
        , url
    from cleaned
    -- pyfunda drops rows with price = 0 or living_area = 0 before deriving price_m2.
    where price > 0 and living_area > 0

)

select * from derived
where house_id = 44460136 
