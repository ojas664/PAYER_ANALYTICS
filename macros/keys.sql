{% macro person_key(mrn, fhir_patient_id, csv_patient_id, dob, last_name) -%}
  /* Stable hex string key */
  HEX_ENCODE(MD5(
    COALESCE({{ mrn }}, {{ fhir_patient_id }}, {{ csv_patient_id }}, 'UNK')
    || '|' || COALESCE({{ dob }}, '0001-01-01')
    || '|' || UPPER(COALESCE({{ last_name }}, 'U'))
  ))
{%- endmacro %}

{% macro encounter_key(enc_id, enc_start_ts, person_sk) -%}
  HEX_ENCODE(MD5(
    COALESCE({{ enc_id }}, 'UNK')
    || '|' || COALESCE({{ enc_start_ts }}, '0001-01-01 00:00')
    || '|' || COALESCE({{ person_sk }}, 'UNK')
  ))
{%- endmacro %}

{% macro mkhash(vals) -%}
  HEX_ENCODE(MD5(
    ARRAY_TO_STRING(ARRAY_CONSTRUCT({{ vals|join(', ') }}), '|')
  ))
{%- endmacro %}
