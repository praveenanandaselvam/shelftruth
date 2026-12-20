{#
  Generic test: no combination of these columns may appear more than once.
  dbt fails the test if this query returns any rows.
#}
{% test unique_combination(model, combination) %}
select {{ combination | join(', ') }}, count(*) as copies
from {{ model }}
group by {{ combination | join(', ') }}
having count(*) > 1
{% endtest %}
