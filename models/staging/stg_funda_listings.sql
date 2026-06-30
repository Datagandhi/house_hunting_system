{% set seed_result = run_query( "select field_type, section, source_key, output_alias from " ~ ref('funda_field_mappings') )%}


with source as (

    select
        listing_id
        , url
        , cast(scraped_at as timestamp) as scraped_at
        , raw_payload
    from read_parquet('C:/Users/Violent Gandhi/source/repos/dbt-playgroud/data/raw/funda_*.parquet')

),

kenmerken_flattened as (
    select 
        listing_id
        , scraped_at
        {% for val in seed_result.rows if val['field_type'] == 'kenmerk' %}
            , max(case when kenmerken_list_id = '{{ val['source_key'] }}' then kenmerken_list_value end) as {{ val['output_alias'] }}
        {% endfor %}
    from
    (
    select 
        s.listing_id
        , s.scraped_at
        , KenmerkSections.value ->> 'Id' as kenmerk_id
        , KenmerkSections.value ->> 'Index' as kenmerk_index
        , kenmerkenlist.value ->> 'Id' as kenmerken_list_id
        , kenmerkenlist.value ->> 'Value' as kenmerken_list_value
    from source s
        , unnest(from_json(s.raw_payload->'KenmerkSections', '["json"]')) as KenmerkSections(value)
        , unnest(from_json(KenmerkSections.value->'KenmerkenList','["json"]')) as KenmerkenList(value)
    where json_type(kenmerkenlist.value->'Value') = 'VARCHAR' 
    --     and listing_id = '44478820'
    -- qualify row_number() over (partition by s.listing_id, kenmerkenList.value ->> 'Id' order by s.scraped_at desc) = 1
    -- order by try_cast(kenmerksections.value ->> 'Index' as int) asc
    )
    group by listing_id, scraped_at
),

source_flattened as (
    select 
        s.listing_id
        , s.url
        , s.scraped_at
        {% for val in seed_result.rows %}
            {% if val['field_type'] == 'top_level' %}
                ,json_extract_string(s.raw_payload, '$.{{ val['source_key'] }}') as {{ val['output_alias'] }}
            {% elif val['field_type'] != 'kenmerk' %}
                ,json_extract_string(s.raw_payload, '$.{{ val['section']}}.{{ val['source_key'] }}') as {{ val['output_alias'] }}
            {% endif %}
        {% endfor %}
        {% for val in seed_result.rows if val['field_type'] == 'kenmerk' %}
            ,k.{{ val['output_alias'] }}
        {% endfor %}
    from source s
    join kenmerken_flattened k on k.listing_id = s.listing_id and k.scraped_at = s.scraped_at
    )

select * from source_flattened