{% macro is_incremental_newer_ts(ts_col_text) -%}
  {%- if is_incremental() -%}
    WHERE CAST({{ ts_col_text }} AS TIMESTAMP_NTZ) >
      ( SELECT COALESCE(
                 MAX(CAST({{ ts_col_text }} AS TIMESTAMP_NTZ)),
                 '0001-01-01'::TIMESTAMP_NTZ
               )
        FROM {{ this }} )
  {%- endif -%}
{%- endmacro %}
