{# Stable surrogate key: sha256 of the natural value, with an explicit member for NULLs. #}
{% macro dim_key(expr, unknown='Unknown') -%}
    encode(sha256(convert_to(cast(coalesce({{ expr }}, '{{ unknown }}') as text), 'UTF8')), 'hex')
{%- endmacro %}
