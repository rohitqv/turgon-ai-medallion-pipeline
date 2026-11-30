{# Stable surrogate key: sha2 of the natural value, with an explicit member for NULLs. #}
{% macro dim_key(expr, unknown='Unknown') -%}
    sha2(cast(coalesce({{ expr }}, '{{ unknown }}') as string), 256)
{%- endmacro %}
