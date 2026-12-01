{# dbt roles have no CREATE on the database: schemas are pre-created by `make db-init`. #}
{% macro postgres__create_schema(relation) -%}
    {%- if not adapter.check_schema_exists(relation.database, relation.schema) -%}
        {{ exceptions.raise_compiler_error("schema " ~ relation.schema ~ " missing: run make db-init") }}
    {%- endif -%}
{%- endmacro %}
