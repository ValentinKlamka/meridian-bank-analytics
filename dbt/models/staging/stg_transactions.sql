{{ config(materialized='view') }}

with source as (

    select * from {{ source('bronze', 'transactions') }}

),

corrections as (

    select
        transaction_id,
        amount as amount_correction
    from {{ source('bronze', 'transactions_corrections') }}

),

deduped as (

    select
        *,
        row_number() over (
            partition by transaction_id
            order by _ingest_ts desc, _source_file desc
        ) as row_num
    from source

)

select
    t.transaction_id,
    t.account_id,
    t.card_id,
    t.merchant_id,
    cast(t.transaction_ts as datetime2(6))        as transaction_ts,
    cast(t.transaction_ts as date)                as transaction_date,
    coalesce(c.amount_correction, t.amount)       as amount,
    t.currency,
    t.direction,
    upper(trim(t.channel))                        as channel,
    t.auth_result,
    t.decline_reason,
    t.device_type,
    case when t.auth_result = 'Approved' then 1 else 0 end as is_approved
from deduped t
left join corrections c
       on c.transaction_id = t.transaction_id
where t.row_num = 1
  and coalesce(c.amount_correction, t.amount) > 0
  and t.account_id is not null
  and t.transaction_ts is not null
