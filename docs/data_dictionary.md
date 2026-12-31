# Data Dictionary

| Column | Type | Unit / allowed values | Source | Meaning |
|---|---|---|---|---|
| Order Id | integer | ID | Original | Order identifier |
| Order Item Id | integer | ID | Original | Order-line identifier |
| order date (DateOrders) | datetime | date/time | Original | When the order was placed |
| shipping date (DateOrders) | datetime | date/time | Original | When the order was shipped |
| Market | string | Africa, Europe, LATAM, Pacific Asia, USCA | Original | Market |
| Order Region | string | region names | Original | Delivery region |
| Product Name | string | product names | Original | Product |
| Category Name | string | category names | Original | Product category |
| Department Name | string | department names | Original | Department |
| Customer Segment | string | Consumer, Corporate, Home Office | Original | Customer segment |
| Shipping Mode | string | shipping classes | Original | Shipping method |
| Order Item Quantity | integer | items | Original | Quantity ordered |
| Order Item Product Price | float | currency | Original | Unit price |
| derived_unit_cost | float | currency | Derived | (Order Item Total - Order Profit Per Order) / quantity |
| Days for shipping (real) | integer | days | Original | Regression target |
| Late_delivery_risk | integer | 0/1 | Original | Classification target |
| simulated_review_rating | integer | 1-5 | Simulated, seed 7 | Practice review rating |
| simulated_review_comment | string | text | Simulated, seed 7 | Practice review comment |
