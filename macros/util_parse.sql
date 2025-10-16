{% macro strip_urn_uuid(s) %}
  regexp_replace({{ s }}, '^urn:uuid:', '')
{% endmacro %}

{% macro fhir_ref_to_id(ref) %}
  -- Handles "Patient/123", "Encounter/abc", "urn:uuid:..."
  regexp_substr(regexp_replace({{ ref }}, '^urn:uuid:', ''), '[^/]+$')
{% endmacro %}

{% macro try_ts(expr) -%}
case
  when {{ expr }} is null or {{ expr }} = '' then null
  when regexp_like({{ expr }}, '(Z|[+-][0-9]{2}:[0-9]{2})$')
    then try_to_timestamp_tz({{ expr }})
  else try_to_timestamp_ntz({{ expr }})
end
{%- endmacro %}

{% macro try_to_timestamp(s) %} try_to_timestamp_ntz({{ s }}) {% endmacro %}
{% macro try_to_date(s) %} try_to_date({{ s }}) {% endmacro %}
