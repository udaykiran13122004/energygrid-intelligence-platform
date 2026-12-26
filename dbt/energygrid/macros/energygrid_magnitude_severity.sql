{% macro energygrid_magnitude_severity(
    eligible,
    magnitude,
    reference_value,
    significant_mw,
    significant_pct,
    extreme_mw,
    extreme_pct
) %}

    CASE

        WHEN NOT COALESCE({{ eligible }}, FALSE)
            OR {{ magnitude }} IS NULL
            OR {{ reference_value }} IS NULL
            OR {{ reference_value }} <= 0

            THEN NULL

        WHEN ABS({{ magnitude }}) >= {{ extreme_mw }}

            AND ABS({{ magnitude }}) * 100 >=
                {{ reference_value }} * {{ extreme_pct }}

            THEN 2

        WHEN ABS({{ magnitude }}) >= {{ significant_mw }}

            AND ABS({{ magnitude }}) * 100 >=
                {{ reference_value }} * {{ significant_pct }}

            THEN 1

        ELSE 0

    END

{% endmacro %}
