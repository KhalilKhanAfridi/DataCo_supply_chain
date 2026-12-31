# Power BI Dashboard

`DataCo_Supply_Chain_Analytics.pbix` in this folder is the final dashboard. It uses the embedded `dataco_cleaned_master` table from the original DataCo dataset.

## Report pages

1. Page 1 Executive Overview
2. Regional & Map Analysis
3. Category & Profitability
4. Shipping & Customer Analysis
5. Risk & Fraud Analysis

## Key figures

- Net Order Total (Order Item Total): $33.05M. This is not the Sales column total, which is $36,784,735.01.
- Total profit: $3,966,902.97
- Late-delivery rate: 54.82%
- Suspected fraud rate: 2.26%

`dax_measures.dax` lists the DAX measures, `dataco_theme.json` is the report theme, and `power_query_notes.md` notes the data preparation.

A live Google Sheet refresh was not set up for this dashboard.
