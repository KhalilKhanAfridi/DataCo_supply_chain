"""Spark Structured Streaming example: arriving CSV files -> windowed Parquet.

Prepare at least 20 dated CSV files in data/stream_input before running.
Use a new checkpoint folder for a fresh run.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType

spark = SparkSession.builder.appName("DataCoStreaming").master("local[*]").config("spark.sql.session.timeZone", "UTC").getOrCreate()
schema = StructType([
    StructField("Order Id", IntegerType(), True),
    StructField("order date (DateOrders)", TimestampType(), True),
    StructField("Order Region", StringType(), True),
    StructField("Category Name", StringType(), True),
    StructField("Order Item Quantity", IntegerType(), True),
    StructField("Sales", DoubleType(), True),
    StructField("Late_delivery_risk", IntegerType(), True),
])
stream = (spark.readStream.schema(schema).option("header", True)
          .csv("data/stream_input")
          .withWatermark("order date (DateOrders)", "7 days"))
result = (stream.groupBy(F.window("order date (DateOrders)", "30 days"), "Order Region")
          .agg(F.sum("Order Item Quantity").alias("total_quantity"),
               F.sum("Sales").alias("total_sales"),
               F.avg("Late_delivery_risk").alias("late_rate")))
query = (result.writeStream.format("parquet")
         .outputMode("append")
         .option("path", "outputs/stream_windows")
         .option("checkpointLocation", "outputs/stream_checkpoint")
         .start())
query.awaitTermination()
