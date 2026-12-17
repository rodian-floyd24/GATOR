# GATOR | Municipal bond trading dashboard

**Where is trading concentrated, and which bonds have changed credit ratings?** This Streamlit dashboard runs five SQL queries in Snowflake across **8,002 trades, 2,000 bonds and 51 issuers**. Analysts can filter by state, inspect the SQL behind a chart and download its rows as CSV.

[View the charts (PDF)](analysis/Muni_Trading_Analysis_with_Plots.pdf) · [Explore the results](analysis/analysis_week11.md) · [Read the SQL](analysis/queries_week11.sql) · [Open the app code](streamlit_app/streamlit_app.py)

## What the dashboard shows

Education bonds in New York and California led the sample by traded quantity. Both states had 76 distinct education bonds traded, and just four units separated their volumes. The state comparison shows **how many different bonds traded** alongside **how much traded**.

| Issuer state | Purpose | Distinct bonds | Units traded | Average trade price |
|---|---|---:|---:|---:|
| New York | Education | 76 | 8,930 | 98.45 |
| California | Education | 76 | 8,926 | 99.88 |
| Texas | Public safety | 76 | 8,879 | 100.29 |

*Sample from [query 2](analysis/analysis_week11.md). The saved analysis requires 500 units per group. The interactive view lowers that minimum to 100.*

## Five views, from trades to credit risk

| View | How it works |
|---|---|
| Most active bonds | Join trades with issuers and project purposes, then rank by quantity. |
| State and purpose | Compare volume across sectors in a heatmap. |
| Rating changes | Use `ROW_NUMBER()` to find bonds whose first and latest credit ratings differ. |
| Monthly activity | Track trade counts, quantities and average prices over time. |
| Treasury comparison | Match bond coupons with the 10-year Treasury indicator by state and month. This measures a coupon difference, which can differ from a market yield spread. |

## Run in Snowflake

The linked reports work without a Snowflake account. The app uses an active Snowpark session and queries the warehouse directly.

1. Set the active database and schema to `GATOR_DB.MUNI` or an equivalent schema with read access to `TRADES`, `BONDS`, `ISSUERS`, `BOND_PURPOSES`, `CREDIT_RATINGS` and `ECONOMIC_INDICATORS`.
2. In Snowsight, create a Streamlit app from the `main` branch of this repository. Select the [streamlit_app](streamlit_app) folder and `streamlit_app.py` as the entry point.
3. Add the [Python dependencies](streamlit_app/requirements.txt) and run the app. Set a state filter and row limit. The date range applies to the four trade views, while the rating view uses the full rating history.
