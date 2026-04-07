{{ config(
    materialized='table',
    partition_by={'field': 'feature_date', 'data_type': 'date'},
    cluster_by=['profile_id'],
    tags=['credit_risk', 'features']
) }}

with payment_history as (
    select
        profile_id,
        count(account_id)                                                           as total_accounts,
        countif(payment_status = 'CURRENT')                                        as accounts_current,
        countif(days_past_due between 30 and 59)                                   as lates_30d,
        countif(days_past_due between 60 and 89)                                   as lates_60d,
        countif(days_past_due >= 90)                                                as lates_90d,
        safe_divide(countif(payment_status = 'CURRENT'), count(account_id))        as on_time_rate,
        avg(payment_amount)                                                         as avg_payment_amount
    from {{ ref('stg_accounts') }}
    group by 1
),

utilization as (
    select
        profile_id,
        sum(current_balance)                                                        as total_revolving_balance,
        sum(credit_limit)                                                           as total_credit_limit,
        safe_divide(sum(current_balance), nullif(sum(credit_limit), 0))            as utilization_ratio,
        countdistinct(account_id)                                                   as num_revolving_accounts
    from {{ ref('stg_accounts') }}
    where account_type = 'REVOLVING'
    group by 1
),

derogatory as (
    select
        profile_id,
        countif(derog_type = 'COLLECTION')                                          as num_collections,
        countif(derog_type = 'BANKRUPTCY')                                          as num_bankruptcies,
        countif(derog_type = 'CHARGE_OFF')                                          as num_charge_offs,
        max(derog_amount)                                                           as max_derog_amount,
        (countif(derog_type = 'BANKRUPTCY') > 0
            or countif(derog_type = 'COLLECTION') > 2)                             as has_serious_derog
    from {{ ref('stg_derogatory') }}
    group by 1
),

inquiries as (
    select
        profile_id,
        countif(date_diff(current_date(), inquiry_date, day) <= 180)               as inquiries_6m,
        countif(date_diff(current_date(), inquiry_date, day) <= 365)               as inquiries_12m,
        countif(date_diff(current_date(), inquiry_date, day) <= 730)               as inquiries_24m
    from {{ ref('stg_inquiries') }}
    group by 1
)

select
    p.profile_id,
    current_date()                                                                  as feature_date,
    coalesce(ph.total_accounts, 0)                                                  as total_accounts,
    coalesce(ph.on_time_rate, 0)                                                    as on_time_rate,
    coalesce(ph.lates_30d, 0)                                                       as lates_30d,
    coalesce(ph.lates_60d, 0)                                                       as lates_60d,
    coalesce(ph.lates_90d, 0)                                                       as lates_90d,
    coalesce(u.utilization_ratio, 0)                                                as utilization_ratio,
    coalesce(u.num_revolving_accounts, 0)                                           as num_revolving_accounts,
    coalesce(d.num_collections, 0)                                                  as num_collections,
    coalesce(d.num_bankruptcies, 0)                                                 as num_bankruptcies,
    coalesce(d.has_serious_derog, false)                                            as has_serious_derog,
    coalesce(i.inquiries_6m, 0)                                                     as inquiries_6m,
    coalesce(i.inquiries_12m, 0)                                                    as inquiries_12m
from {{ ref('stg_profiles') }} p
left join payment_history ph using (profile_id)
left join utilization      u  using (profile_id)
left join derogatory       d  using (profile_id)
left join inquiries        i  using (profile_id)
