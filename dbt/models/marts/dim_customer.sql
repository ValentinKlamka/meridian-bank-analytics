{{ config(materialized='table') }}

with snapshots as (

    select
        customer_id,
        cast(extract_date as date)              as snapshot_date,
        customer_display_name,
        region,
        country,
        city,
        segment,
        risk_rating,
        kyc_status,
        cast(annual_income as decimal(18,2))    as annual_income,
        branch_code,
        cast(onboarding_date as date)           as onboarding_date
    from {{ source('bronze', 'customers') }}

),

change_flags as (

    select
        *,
        case
            when row_number() over (partition by customer_id order by snapshot_date) = 1 then 1
            when lag(segment)     over (partition by customer_id order by snapshot_date) <> segment     then 1
            when lag(risk_rating) over (partition by customer_id order by snapshot_date) <> risk_rating then 1
            when lag(country)     over (partition by customer_id order by snapshot_date) <> country     then 1
            when lag(city)        over (partition by customer_id order by snapshot_date) <> city        then 1
            when lag(region)      over (partition by customer_id order by snapshot_date) <> region      then 1
            when lag(kyc_status)  over (partition by customer_id order by snapshot_date) <> kyc_status  then 1
            else 0
        end as is_new_version
    from snapshots

),

versioned as (

    select
        *,
        sum(is_new_version) over (
            partition by customer_id
            order by snapshot_date
            rows between unbounded preceding and current row
        ) as version
    from change_flags

),

cut as (

    select
        *,
        row_number() over (partition by customer_id, version order by snapshot_date) as row_num
    from versioned

)

select
    row_number() over (order by customer_id, version)                                        as customer_sk,
    customer_id,
    customer_display_name,
    region,
    country,
    city,
    segment,
    risk_rating,
    kyc_status,
    annual_income,
    branch_code,
    onboarding_date,
    case when version = 1 then cast('1900-01-01' as date) else snapshot_date end            as valid_from,
    dateadd(day, -1, lead(snapshot_date) over (partition by customer_id order by version))   as valid_to,
    version,
    case when lead(snapshot_date) over (partition by customer_id order by version) is null
         then 1 else 0 end                                                                   as is_current
from cut
where row_num = 1
