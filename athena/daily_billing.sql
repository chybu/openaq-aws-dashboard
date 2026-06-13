create or replace view aq_metrics.billing_data_daily as
with ranked as (
    select
        *,
        row_number() over (
            partition by
                billing_period_start,
                billing_period_end,
                cost_scope,
                service_name
            order by
                from_iso8601_timestamp(collected_at) desc,
                request_id desc
        ) as row_number
    from aq_metrics.billing_data
    where granularity = 'DAILY'
)

select
    metric_service,
    billing_source,
    cost_scope,
    service_name,
    unblended_cost,
    amortized_cost,
    net_unblended_cost,
    currency,
    billing_period_start,
    billing_period_end,
    granularity,
    estimated,
    collected_at,
    request_id,
    report_date
from ranked
where row_number = 1;