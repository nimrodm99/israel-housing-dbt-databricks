-- Singular test: transaction contract date must not be in the future or pre-1998 dummy range.
select
    transaction_id,
    deal_date
from {{ ref('fct_property_transactions') }}
where deal_date is null
    or deal_date > current_date()
    or deal_date < date '1998-01-01'
