{% macro date_any(expr) -%}
  {# Normalize once to a hyphen-separated trimmed string #}
  {% set S = "regexp_replace(trim(to_varchar(" ~ expr ~ ")), '[./]', '-')" %}

  /* Returns a DATE from messy inputs (DATE/STRING/VARIANT). */
  coalesce(
    /* If already parsable (DATE, TIMESTAMP, or nice string) */
    try_to_date({{ expr }}),

    /* Canonical ISO */
    try_to_date({{ S }}, 'YYYY-MM-DD'),

    /* Handle 2-2-4 with disambiguation by numeric ranges */
    case
      when regexp_like({{ S }}, '^\\d{2}-\\d{2}-\\d{4}$') then
        case
          when try_to_number(split_part({{ S }}, '-', 1)) > 12 then
            /* DD-MM-YYYY */
            date_from_parts(
              try_to_number(split_part({{ S }}, '-', 3)),
              try_to_number(split_part({{ S }}, '-', 2)),
              try_to_number(split_part({{ S }}, '-', 1))
            )
          when try_to_number(split_part({{ S }}, '-', 2)) > 12 then
            /* MM-DD-YYYY */
            date_from_parts(
              try_to_number(split_part({{ S }}, '-', 3)),
              try_to_number(split_part({{ S }}, '-', 1)),
              try_to_number(split_part({{ S }}, '-', 2))
            )
          else
            /* Ambiguous → assume DD-MM-YYYY */
            date_from_parts(
              try_to_number(split_part({{ S }}, '-', 3)),
              try_to_number(split_part({{ S }}, '-', 2)),
              try_to_number(split_part({{ S }}, '-', 1))
            )
        end
      else null
    end,

    /* Last resort: let Snowflake try common patterns */
    try_to_date({{ S }})
  )
{%- endmacro %}


{% macro ts_any(expr) -%}
  /* Returns TIMESTAMP_NTZ, handling TIMESTAMP/DATE/STRING/VARIANT safely. */
  coalesce(
    /* already a timestamp or a string with time → parse as TS */
    try_to_timestamp_ntz({{ expr }}),

    /* if it's something stringy but weird, stringify explicitly */
    try_to_timestamp_ntz(to_varchar({{ expr }})),

    /* date-only (or still unparsed) → normalize to DATE first, then TS at 00:00:00 */
    to_timestamp_ntz({{ date_any(expr) }})
  )
{%- endmacro %}
