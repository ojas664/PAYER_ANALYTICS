{% macro tz(expr) -%}
  try_to_timestamp_tz({{ expr }})
{%- endmacro %}

{% macro f(expr) -%}
  try_to_double({{ expr }})
{%- endmacro %}
