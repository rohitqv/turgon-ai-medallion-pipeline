{# Names of every column ending in `_flag` on a relation, so new flags flow through automatically. #}
{% macro flag_columns(relation) -%}
    {%- set names = [] -%}
    {%- if execute -%}
        {%- for col in adapter.get_columns_in_relation(relation) -%}
            {%- if col.name.lower().endswith('_flag') -%}{%- do names.append(col.name) -%}{%- endif -%}
        {%- endfor -%}
    {%- endif -%}
    {{ return(names) }}
{%- endmacro %}
