{{ config(materialized='table') }}

with disputes as (

    select
        dispute_id,
        transaction_id,
        cast(opened_date as date)                as opened_date,
        cast(resolved_date as date)              as resolved_date,
        reason_code,
        status,
        cast(disputed_amount as decimal(18,2))   as disputed_amount,
        cast(chargeback_amount as decimal(18,2)) as chargeback_amount
    from {{ source('bronze', 'disputes') }}

),

transactions as (

    select
        transaction_id,
        account_id,
        merchant_id
    from {{ ref('stg_transactions') }}

),

accounts as (

    select distinct
        account_id,
        customer_id
    from {{ source('bronze', 'accounts') }}

),

transaction_customer as (

    select
        t.transaction_id,
        t.account_id,
        t.merchant_id,
        a.customer_id
    from transactions t
    left join accounts a
           on a.account_id = t.account_id

),

customers as (

    select
        customer_sk,
        customer_id,
        valid_from,
        valid_to
    from {{ ref('dim_customer') }}

)

select
    d.dispute_id,
    d.transaction_id,
    d.opened_date,
    d.resolved_date,
    d.reason_code,
    d.status,
    d.disputed_amount,
    d.chargeback_amount,
    tc.account_id,
    tc.merchant_id,
    c.customer_sk,
    case when d.status = 'Won' then 1 else 0 end            as is_won,
    datediff(day, d.opened_date, d.resolved_date)            as days_to_resolve
from disputes d
left join transaction_customer tc
       on tc.transaction_id = d.transaction_id
-- as-of join: attribute the dispute to the customer version valid on the open date
left join customers c
       on c.customer_id = tc.customer_id
      and d.opened_date between c.valid_from
                            and coalesce(c.valid_to, cast('9999-12-31' as date))
