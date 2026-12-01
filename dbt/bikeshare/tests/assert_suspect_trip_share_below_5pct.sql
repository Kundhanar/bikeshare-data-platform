-- Data quality guardrail: fail if more than 5% of trips have implausible durations
-- (under 1 minute or over 24 hours). A spike usually means an upstream problem.
{{ config(severity='warn') }}

select
    count(*) filter (where is_suspect_duration)::numeric / nullif(count(*), 0) as suspect_share
from {{ ref('fct_trips') }}
having count(*) filter (where is_suspect_duration)::numeric / nullif(count(*), 0) > 0.05
