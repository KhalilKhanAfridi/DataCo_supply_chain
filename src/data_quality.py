"""Ten example data-quality rules. Run after creating outputs/orders_clean.parquet."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("DataCoQuality").master("local[*]").getOrCreate()
df = spark.read.parquet("outputs/orders_clean.parquet")
rules = {
    "missing_order_id": F.col("Order Id").isNull(),
    "missing_region": F.col("Order Region").isNull(),
    "invalid_quantity": F.col("Order Item Quantity") <= 0,
    "invalid_unit_price": F.col("Order Item Product Price") <= 0,
    "discount_out_of_range": (F.col("Order Item Discount Rate") < 0) | (F.col("Order Item Discount Rate") > 1),
    "negative_sales": F.col("Sales") < 0,
    "invalid_late_flag": ~F.col("Late_delivery_risk").isin(0, 1),
    "missing_category": F.col("Category Name").isNull(),
    "shipping_before_order": F.col("shipping date (DateOrders)") < F.col("order date (DateOrders)"),
    "extreme_profit": F.abs(F.col("Order Profit Per Order")) > 10000,
}
for name, condition in rules.items():
    print(name, df.filter(condition).count())
print("duplicate_order_item_ids", df.count() - df.dropDuplicates(["Order Item Id"]).count())
