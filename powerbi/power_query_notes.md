# Power Query Notes

- Promote headers and set types: dates as Date/DateTime, sales/profit/price as Decimal Number, quantity/IDs as Whole Number, categories/regions as Text.
- Check **View → Column quality**, **Column distribution**, and **Column profile**.
- Replace blank category/region values with `Unknown` only after recording the count.
- Split combined fields only in a copy of the query so the original columns remain available.
- Add conditional columns for profit band and late-risk band; add an index column for row traceability.
- Remove personal columns before loading: customer name, email, password, and street.
