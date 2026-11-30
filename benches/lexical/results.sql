-- Run from the repository root. Case identifiers are local to each sample.
with results as (
    select 'initial' as sample, * from read_csv_auto('benches/reports/lexical-confirmation.csv')
    union all
    select 'replication' as sample, * from read_csv_auto('benches/reports/lexical-replication.csv')
), native as (
    select sample, "case", first_useful, page_useful
    from results
    where method = 'served'
)
select r.sample, if(r.views > 1, 'MCP with alternates', 'single-query CLI') as cohort,
       r.method, count(r.first_useful) as judged_calls,
       sum(r.first_useful) as useful_first, sum(r.page_useful) as useful_within_five,
       countif(r.first_useful > n.first_useful) as first_gains,
       countif(r.first_useful < n.first_useful) as first_losses
from results r
join native n using (sample, "case")
group by all
order by sample, cohort, useful_first desc, useful_within_five desc, method;
