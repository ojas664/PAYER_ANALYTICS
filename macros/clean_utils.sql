-- macros/clean_utils.sql

{% macro nullif_trim(col) -%}
NULLIF(TRIM({{ col }}), '')
{%- endmacro %}

{% macro collapse_ws(col) -%}
REGEXP_REPLACE({{ col }}, '\\s+', ' ')
{%- endmacro %}

{% macro to_ts_ntz(col) -%}
TRY_TO_TIMESTAMP_NTZ({{ col }})
{%- endmacro %}


{% macro normalize_enum(col) -%}
UPPER({{ nullif_trim(col) }})
{%- endmacro %}

{% macro split_sys_val(col) -%}
SPLIT_PART({{ col }}, '|', 1) AS system, SPLIT_PART({{ col }}, '|', 2) AS value
{%- endmacro %}

{% macro backfill_snomed(code_col, system_col) -%}
CASE
  WHEN {{ system_col }} IS NULL AND TRY_TO_NUMBER({{ code_col }}) IS NOT NULL
    THEN 'http://snomed.info/sct'
  ELSE {{ system_col }}
END
{%- endmacro %}

{% macro backfill_cvx(code_col, system_col) -%}
CASE
  WHEN {{ system_col }} IS NULL AND TRY_TO_NUMBER({{ code_col }}) IS NOT NULL
    THEN 'http://hl7.org/fhir/sid/cvx'
  ELSE {{ system_col }}
END
{%- endmacro %}

-- macros/clean_utils.sql
{% macro clean_org_name(col) -%}
-- Snowflake-safe org name cleaner:
--  - trim & collapse spaces
--  - strip control chars
--  - remove digit runs glued to ends of words (e.g., "Hospital123" -> "Hospital")
--    but keep stand-alone numeric tokens like "24/7", "3M"
--  - normalize casing to Title Case
initcap(
  regexp_replace(                                         -- title case after clean
    regexp_replace(                                       -- drop trailing digits stuck to words
      regexp_replace(                                     -- drop leading digits stuck to words
        regexp_replace(                                   -- strip control chars
          trim(regexp_replace(coalesce({{ col }}, ''), '\\s+', ' ')),  -- collapse spaces
          '[[:cntrl:]]', ''
        ),
        '\\b\\d+([A-Za-z])', '\\1'
      ),
      '([A-Za-z])\\d+\\b', '\\1'
    ),
    '\\s+', ' '
  )
)
{%- endmacro %}

{% macro clean_last_name_lower(expr) -%}
LOWER(
  REGEXP_REPLACE(
    REGEXP_REPLACE(
      TRIM(REGEXP_REPLACE({{ expr }}, '\\s+', ' ')),
      '(?<=\\p{L})\\d+(?=\\p{L})', ''   -- remove digits inside names
    ),
    '(?<=\\p{L})\\d+\\b', ''            -- remove trailing digit runs
  )
)
{%- endmacro %}

-- macros/clean_utils.sql

{% macro clean_name(col) -%}
-- Snowflake-safe: strip control chars & digits, collapse spaces, normalize "Dr.", title-case
initcap(
  regexp_replace(
    regexp_replace(
      regexp_replace(
        regexp_replace(
          trim(regexp_replace(coalesce({{ col }}, ''), '\\s+', ' ')),  -- collapse spaces
          '[[:cntrl:]]', ''                                            -- remove control chars
        ),
        '[0-9]+', ''                                                   -- remove digits anywhere
      ),
      '\\s+', ' '                                                      -- collapse again
    ),
    '\\bDR\\.?\\b', 'Dr.'                                              -- DR./Dr. -> Dr.
  )
)
{%- endmacro %}
