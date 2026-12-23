{% macro normalize_hebrew_text(column_expr) %}
    nullif(
        trim(
            regexp_replace(
                regexp_replace(
                    regexp_replace(
                        regexp_replace(
                            regexp_replace(
                                cast({{ column_expr }} as string),
                                '[\\u200e\\u200f\\u202a-\\u202e]',
                                ''
                            ),
                            '[״”“]',
                            '"'
                        ),
                        '[׳’‘`]',
                        "'"
                    ),
                    '\\s*-\\s*',
                    '-'
                ),
                '\\s+',
                ' '
            )
        ),
        ''
    )
{% endmacro %}


{% macro parse_hebrew_floor(column_expr) %}
    case
        when {{ column_expr }} is null or trim(cast({{ column_expr }} as string)) = '' then null
        when try_cast(trim(regexp_replace(cast({{ column_expr }} as string), '[\\u200e\\u200f]', '')) as int) is not null
            then try_cast(trim(regexp_replace(cast({{ column_expr }} as string), '[\\u200e\\u200f]', '')) as int)
        when cast({{ column_expr }} as string) like '%קרקע%' or cast({{ column_expr }} as string) like '%כניסה%' then 0
        when cast({{ column_expr }} as string) like '%מרתף%' then -1
        when regexp_extract(cast({{ column_expr }} as string), '(-?[0-9]+)', 1) != ''
            then try_cast(regexp_extract(cast({{ column_expr }} as string), '(-?[0-9]+)', 1) as int)
        when cast({{ column_expr }} as string) like '%עשרים%' then 20
        when cast({{ column_expr }} as string) like '%תשע עשרה%' then 19
        when cast({{ column_expr }} as string) like '%שמונה עשרה%' then 18
        when cast({{ column_expr }} as string) like '%שבע עשרה%' then 17
        when cast({{ column_expr }} as string) like '%שש עשרה%' then 16
        when cast({{ column_expr }} as string) like '%חמש עשרה%' then 15
        when cast({{ column_expr }} as string) like '%ארבע עשרה%' then 14
        when cast({{ column_expr }} as string) like '%שלוש עשרה%' then 13
        when cast({{ column_expr }} as string) like '%שתים עשרה%' or cast({{ column_expr }} as string) like '%שתיים עשרה%' then 12
        when cast({{ column_expr }} as string) like '%אחת עשרה%' then 11
        when cast({{ column_expr }} as string) like '%עשירית%' then 10
        when cast({{ column_expr }} as string) like '%תשיעית%' then 9
        when cast({{ column_expr }} as string) like '%שמינית%' then 8
        when cast({{ column_expr }} as string) like '%שביעית%' then 7
        when cast({{ column_expr }} as string) like '%שישית%' then 6
        when cast({{ column_expr }} as string) like '%חמישית%' then 5
        when cast({{ column_expr }} as string) like '%רביעית%' then 4
        when cast({{ column_expr }} as string) like '%שלישית%' then 3
        when cast({{ column_expr }} as string) like '%שניה%' or cast({{ column_expr }} as string) like '%שנייה%' then 2
        when cast({{ column_expr }} as string) like '%ראשונה%' then 1
        when trim(cast({{ column_expr }} as string)) in ('א', "א'") then 1
        when trim(cast({{ column_expr }} as string)) in ('ב', "ב'") then 2
        when trim(cast({{ column_expr }} as string)) in ('ג', "ג'") then 3
        when trim(cast({{ column_expr }} as string)) in ('ד', "ד'") then 4
        when trim(cast({{ column_expr }} as string)) in ('ה', "ה'") then 5
        else null
    end
{% endmacro %}
