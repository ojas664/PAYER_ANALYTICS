
{% macro normalize_gender(col) -%}
  CASE
    WHEN {{ col }} ILIKE 'M%' THEN 'Male'
    WHEN {{ col }} ILIKE 'F%' THEN 'Female'
    WHEN {{ col }} ILIKE 'U%' OR {{ col }} IS NULL OR {{ col }} = '' THEN 'Unknown'
    WHEN {{ col }} ILIKE 'MALE' THEN 'Male'
    WHEN {{ col }} ILIKE 'FEMALE' THEN 'Female'
    ELSE 'Unknown'
  END
{%- endmacro %}

{% macro canonical_unit(unit_col) -%}
  -- Map raw -> canonical via seed table (if not found, keep as-is)
  COALESCE(
    (SELECT unit_std FROM {{ ref('seed_unit_map') }} m WHERE LOWER(m.unit_raw)=LOWER({{ unit_col }}) LIMIT 1),
    {{ unit_col }}
  )
{%- endmacro %}

{% macro clean_text_basic(col) -%}
  /* strip control chars + trim + collapse whitespace */
  NULLIF(
    REGEXP_REPLACE(
      TRIM(REGEXP_REPLACE(COALESCE({{ col }}, ''), '\\s+', ' ')),
      '[[:cntrl:]]', ''
    ),
    ''
  )
{%- endmacro %}

{% macro norm_name(expr) -%}
  upper(
    regexp_replace(
      trim({{ expr }}),
      '\\s+', ' '
    )
  )
{%- endmacro %}
