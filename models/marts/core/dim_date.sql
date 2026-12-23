with spine as (
    select explode(
        sequence(
            date '1998-01-01',
            date '2027-12-31',
            interval 1 day
        )
    ) as date_day
)

select
    cast(date_format(date_day, 'yyyyMMdd') as int) as date_key,
    date_day,
    year(date_day) as deal_year,
    quarter(date_day) as deal_quarter,
    concat(cast(year(date_day) as string), '-Q', cast(quarter(date_day) as string)) as year_quarter,
    month(date_day) as deal_month,
    cast(trunc(date_day, 'MM') as date) as year_month,
    date_format(date_day, 'yyyy-MM') as year_month_label,
    dayofmonth(date_day) as day_of_month,
    dayofweek(date_day) as day_of_week_num,
    date_format(date_day, 'EEEE') as day_of_week_name,
    (dayofweek(date_day) in (6, 7)) as is_israeli_weekend
from spine
