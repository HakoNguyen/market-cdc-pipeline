{% docs __overview__ %}
# Market CDC Pipeline: dbt docs

Change-data-capture pipeline for Vietnamese equities (VN30):

`VNDirect API → PostgreSQL → Debezium → Kafka → StarRocks → dbt → analytics marts`, orchestrated by Airflow.

Raw prices and corporate actions stay immutable in Postgres. dbt recomputes **corporate-action-adjusted**
prices in the warehouse, so ex-dates (cash dividends, stock dividends, bonus shares, rights issues)
do not show fake crashes. Example: FPT on 2025-07-21 (15% bonus shares) has a raw return of −12.48%
and an adjusted return of +0.65%.

**Where to start**
- `fct_daily_bars`: the main fact table (raw + adjusted prices, SMA, returns)
- `int_adjustment_factor`: the exchange's combined reference-price formula
- Click the blue graph icon (bottom right) for the full lineage, from Debezium sources to marts.

Source code: [github.com/HakoNguyen/market-cdc-pipeline](https://github.com/HakoNguyen/market-cdc-pipeline)
{% enddocs %}
