{#
  By default dbt glues the profile's dataset onto a folder's schema, so models
  configured with +schema: stg_shelftruth would land in "core_stg_shelftruth".
  We want the four datasets we created on Day 1, so a custom schema is used as-is.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
