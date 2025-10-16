{% macro clean_text(col) -%}
    nullif(regexp_replace(trim({{ col }}), '\\s+', ' '), '')
{%- endmacro %}

{% macro safe_upper(col) -%}
    case when {{ col }} is null or trim({{ col }}) = '' then null
         else upper({{ col }}) end
{%- endmacro %}

{% macro extract_zip5(col) -%}
    -- keep only 5-digit ZIP when present
    regexp_extract({{ col }}, '(\\d{5})', 1)
{%- endmacro %}


