-- Fails the build if any customer has two versions whose validity windows overlap.
-- This is the assertion that catches SCD2 rot; without it a duplicate version looks
-- perfectly healthy in every column-level test.
with ordered as (

    select
        customer_id,
        valid_from,
        valid_to,
        lag(valid_to) over (partition by customer_id order by valid_from) as previous_valid_to
    from {{ ref('dim_customer') }}

)

select *
from ordered
where previous_valid_to is not null
  and valid_from <= previous_valid_to
