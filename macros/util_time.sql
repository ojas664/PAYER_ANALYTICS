{% macro to_ts_safe(expr_text) -%}
  /*
    Safe timestamp parser → TIMESTAMP_NTZ.
    Avoids CAST/TRY_CAST (which can error on TIMESTAMP_LTZ↔NTZ).
    Strategy:
      - Treat everything as text first (TO_VARCHAR), parse with TRY_*.
      - Handle ISO/TZ, common patterns, compact forms.
      - Handle numeric epoch (10/13) and Excel serials.
      - Null out obvious garbage tokens.
  */
  COALESCE(
    /* 0) sanitize bad tokens */
    CASE
      WHEN REGEXP_LIKE(UPPER(TRIM(TO_VARCHAR({{ expr_text }}))),
           '^(|NULL|N/A|NA|-|0000-00-00|0000-00-00 00:00:00)$')
      THEN NULL ELSE NULL END,

    /* 1) generic tolerant parses (with/without TZ) */
    TRY_TO_TIMESTAMP_TZ(TRIM(TO_VARCHAR({{ expr_text }})))::TIMESTAMP_NTZ,
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }}))),

    /* 2) explicit patterns */
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD"T"HH24:MI:SS.FF TZH:TZM'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD"T"HH24:MI:SS.FF3"Z"'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD HH24:MI:SS.FF'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD HH24:MI:SS'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY/MM/DD HH24:MI:SS'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY/MM/DD'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'DD-MM-YYYY HH24:MI:SS'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'DD-MM-YYYY'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'DD/MM/YYYY'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'MM/DD/YYYY'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYYMMDDHH24MISS'),
    TRY_TO_TIMESTAMP_NTZ(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYYMMDD'),

    /* 3) numeric epochs & Excel serials */
    CASE
      WHEN TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }}))) IS NOT NULL THEN
        CASE
          WHEN LENGTH(TRIM(TO_VARCHAR({{ expr_text }}))) >= 13
            THEN TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }})))/1000)
          WHEN LENGTH(TRIM(TO_VARCHAR({{ expr_text }}))) = 10
            THEN TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }}))))
          WHEN TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }}))) >= 25569
            THEN DATEADD(day,
                         TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }}))) - 25569,
                         TO_TIMESTAMP_NTZ('1970-01-01'))
          ELSE NULL
        END
      ELSE NULL
    END
  )
{%- endmacro %}

{% macro to_date_safe(expr_text) -%}
  /*
    Safe date parser → DATE.
    Uses tolerant TRY_* only; no CAST/TRY_CAST.
  */
  COALESCE(
    CASE
      WHEN REGEXP_LIKE(UPPER(TRIM(TO_VARCHAR({{ expr_text }}))),
           '^(|NULL|N/A|NA|-|0000-00-00|0000-00-00 00:00:00)$')
      THEN NULL ELSE NULL END,

    /* generic then explicit patterns */
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }}))),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD"T"HH24:MI:SS.FF TZH:TZM'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD HH24:MI:SS.FF'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD HH24:MI:SS'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY-MM-DD'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYY/MM/DD'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'DD-MM-YYYY'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'DD/MM/YYYY'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'MM/DD/YYYY'),
    TRY_TO_DATE(TRIM(TO_VARCHAR({{ expr_text }})), 'YYYYMMDD'),

    /* numeric epochs & Excel serials → DATE */
    CASE
      WHEN TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }}))) IS NOT NULL THEN
        CASE
          WHEN LENGTH(TRIM(TO_VARCHAR({{ expr_text }}))) >= 13
            THEN TO_DATE(TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }})))/1000))
          WHEN LENGTH(TRIM(TO_VARCHAR({{ expr_text }}))) = 10
            THEN TO_DATE(TO_TIMESTAMP_NTZ(TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }})))))
          WHEN TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }}))) >= 25569
            THEN DATEADD(day,
                         TRY_TO_NUMBER(TRIM(TO_VARCHAR({{ expr_text }}))) - 25569,
                         DATE('1970-01-01'))
          ELSE NULL
        END
      ELSE NULL
    END
  )
{%- endmacro %}
