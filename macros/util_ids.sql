{% macro id_system(x) -%}
  /* Extract system from strings like 'us-npi|123' or '...identifier=http://sys|123' */
  CASE
    WHEN {{ x }} ILIKE '%?identifier=%'
      THEN REGEXP_SUBSTR({{ x }}, 'identifier=([^|]+)\\|', 1, 1, 'e', 1)
    WHEN POSITION('|' IN {{ x }}) > 0
      THEN SPLIT_PART({{ x }}, '|', 1)
    ELSE NULL
  END
{%- endmacro %}

{% macro id_value(x) -%}
  /* Extract value from strings like 'us-npi|123' or '...identifier=http://sys|123' */
  CASE
    WHEN {{ x }} ILIKE '%?identifier=%'
      THEN REGEXP_SUBSTR({{ x }}, '\\|(.+)$', 1, 1, 'e', 1)
    WHEN POSITION('|' IN {{ x }}) > 0
      THEN SPLIT_PART({{ x }}, '|', 2)
    ELSE {{ x }}
  END
{%- endmacro %}
