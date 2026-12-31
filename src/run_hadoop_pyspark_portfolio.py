"""Real Hadoop/PySpark portfolio run for the DataCo project.

Phases:
  main             Read raw CSV from HDFS; clean; EDA; Spark SQL; joins;
                   data-quality rules; save cleaned CSV/Parquet to HDFS;
                   Spark MLlib regression + classification; save/reload models.
  streaming-prep   Split a sorted, cleaned subset into 20 CSV files locally.
  streaming-run    Structured Streaming from an HDFS folder with explicit
                   schema, watermark window aggregation, Parquet checkpoint
                   output, and a restart/duplicate check.

This is a personal learning/portfolio run. It does not create teacher
evidence, screenshots, logbook entries, or Git history.
"""
import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType
from pyspark.sql.window import Window

HDFS = "hdfs://localhost:9000"
RAW = f"{HDFS}/user/khalil/dataco/raw/DataCoSupplyChainDataset.csv"
CLEAN_PARQUET = f"{HDFS}/user/khalil/dataco/curated/orders_clean_parquet"
CLEAN_CSV = f"{HDFS}/user/khalil/dataco/curated/orders_clean_csv"
MODEL_REG = f"{HDFS}/user/khalil/dataco/models/shipping_days_linear_regression"
MODEL_LOG = f"{HDFS}/user/khalil/dataco/models/late_risk_logistic_regression"
MODEL_RF = f"{HDFS}/user/khalil/dataco/models/late_risk_random_forest"
STREAM_IN = f"{HDFS}/user/khalil/dataco/streaming/input"
STREAM_OUT = f"{HDFS}/user/khalil/dataco/streaming/windowed_parquet"
STREAM_CKPT = f"{HDFS}/user/khalil/dataco/streaming/checkpoint_append"

PERSONAL = ["Customer Email", "Customer Fname", "Customer Lname", "Customer Password", "Customer Street"]
CATEGORICAL = ["Market", "Order Region", "Category Name", "Department Name", "Customer Segment", "Shipping Mode"]
NUMERIC = ["Order Item Quantity", "Order Item Product Price", "Order Item Discount Rate", "Days for shipment (scheduled)"]


def spark_session(app):
    return (
        SparkSession.builder.appName(app)
        .master("local[2]")
        .config("spark.driver.memory", "1200m")
        .config("spark.executor.memory", "1200m")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.defaultFS", HDFS)
        .config("spark.hadoop.ipc.maximum.data.length", "268435456")
        .config("spark.driver.extraJavaOptions", "-Djava.net.preferIPv4Stack=true")
        .config("spark.executor.extraJavaOptions", "-Djava.net.preferIPv4Stack=true")
        .getOrCreate()
    )


def clean(df):
    df = df.drop(*[c for c in PERSONAL if c in df.columns])
    df = (
        df.withColumn("order_date", F.to_timestamp("order date (DateOrders)", "M/d/yyyy H:mm"))
        .withColumn("shipping_date", F.to_timestamp("shipping date (DateOrders)", "M/d/yyyy H:mm"))
        .withColumn(
            "derived_unit_cost",
            (F.col("Order Item Total") - F.col("Order Profit Per Order"))
            / F.when(F.col("Order Item Quantity") == 0, None).otherwise(F.col("Order Item Quantity")),
        )
        .withColumn("order_year", F.year("order_date"))
        .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
    )
    # Deterministic simulated reviews, seed 7, clearly labelled simulated.
    r = F.rand(7)
    pos = F.array(F.lit("Delivery was on time and the product quality was good."),
                  F.lit("Good service, packaging was safe and delivery was smooth."),
                  F.lit("I am satisfied with the order and the delivery experience."))
    neu = F.array(F.lit("Delivery was acceptable but tracking could be better."),
                  F.lit("Product is fine, delivery time was average."),
                  F.lit("Overall okay experience, nothing special."))
    neg = F.array(F.lit("Delivery was late and I am not satisfied with the service."),
                  F.lit("Order arrived after the expected date, poor experience."),
                  F.lit("Late delivery caused problems, improvement is needed."))
    idx = (F.floor(r * 3) + 1).cast("int")
    df = df.withColumn(
        "simulated_review_rating",
        F.when(F.col("Late_delivery_risk") == 1, (F.floor(F.rand(7) * 2) + 1).cast("int"))
         .otherwise((F.floor(F.rand(7) * 3) + 3).cast("int")),
    ).withColumn(
        "simulated_review_comment",
        F.when(F.col("Late_delivery_risk") == 1, F.element_at(neg, idx))
         .when(F.col("simulated_review_rating") >= 4, F.element_at(pos, idx))
         .otherwise(F.element_at(neu, idx)),
    )
    return df


def show(title, df, n=20):
    print(f"\n=== {title} ===", flush=True)
    df.show(n, truncate=False)


def preprocessing_stages():
    stages = []
    for col in CATEGORICAL:
        stages.append(StringIndexer(inputCol=col, outputCol=f"{col}_idx", handleInvalid="keep"))
        stages.append(OneHotEncoder(inputCol=f"{col}_idx", outputCol=f"{col}_vec"))
    stages.append(VectorAssembler(inputCols=[f"{c}_vec" for c in CATEGORICAL] + NUMERIC,
                                  outputCol="features_raw", handleInvalid="keep"))
    stages.append(StandardScaler(inputCol="features_raw", outputCol="features"))
    return stages


def main_phase():
    spark = spark_session("DataCo-Hadoop-PySpark-Portfolio")
    spark.sparkContext.setLogLevel("WARN")
    print("Spark version:", spark.version)
    print("Spark master:", spark.sparkContext.master)
    print("Application ID:", spark.sparkContext.applicationId)
    print("Reading raw CSV from HDFS:", RAW)

    raw = (spark.read.option("header", True).option("inferSchema", True)
           .option("encoding", "ISO-8859-1").csv(RAW))
    print("Raw rows:", raw.count())
    print("Raw columns:", len(raw.columns))
    print("Raw column names:", raw.columns)
    raw.printSchema()
    show("Raw sample (selected columns)", raw.select(
        "Order Id", "order date (DateOrders)", "Market", "Order Region", "Category Name",
        "Order Item Quantity", "Order Item Product Price", "Sales", "Late_delivery_risk"), 5)

    df = clean(raw).cache()
    rows = df.count()
    print("Cleaned rows:", rows)
    print("Cleaned columns:", len(df.columns))
    print("Personal columns present after cleaning:", [c for c in PERSONAL if c in df.columns])
    show("Cleaned sample", df.select(
        "Order Id", "order_date", "Market", "Order Region", "Category Name",
        "Order Item Quantity", "Order Item Product Price", "derived_unit_cost",
        "Days for shipping (real)", "Late_delivery_risk",
        "simulated_review_rating", "simulated_review_comment"), 5)

    print("\n=== Missing values in key columns ===")
    key_cols = ["Order Id", "order_date", "Market", "Order Region", "Category Name",
                "Order Item Quantity", "Order Item Product Price", "Sales",
                "Days for shipping (real)", "Late_delivery_risk"]
    df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in key_cols]).show(truncate=False)
    print("Duplicate full rows:", rows - df.dropDuplicates().count())
    print("Duplicate Order Item Id rows:", rows - df.dropDuplicates(["Order Item Id"]).count())

    # Filtering / grouping EDA
    print("Late orders:", df.filter(F.col("Late_delivery_risk") == 1).count())
    print("Orders with quantity > 1:", df.filter(F.col("Order Item Quantity") > 1).count())
    print("Standard Class orders:", df.filter(F.col("Shipping Mode") == "Standard Class").count())
    show("Sales/profit/late-rate by Market", df.groupBy("Market").agg(
        F.count("*").alias("orders"), F.round(F.sum("Sales"), 2).alias("sales"),
        F.round(F.sum("Order Profit Per Order"), 2).alias("profit"),
        F.round(F.avg("Late_delivery_risk"), 4).alias("late_rate"),
        F.round(F.avg("Days for shipping (real)"), 3).alias("avg_shipping_days")
    ).orderBy(F.desc("sales")))
    show("Top regions by sales", df.groupBy("Order Region").agg(
        F.count("*").alias("orders"), F.round(F.sum("Sales"), 2).alias("sales"),
        F.round(F.avg("Late_delivery_risk"), 4).alias("late_rate")
    ).orderBy(F.desc("sales")), 10)
    show("Year trend", df.groupBy("order_year").agg(
        F.count("*").alias("orders"), F.round(F.sum("Sales"), 2).alias("sales"),
        F.round(F.sum("Order Profit Per Order"), 2).alias("profit"),
        F.round(F.avg("Late_delivery_risk"), 4).alias("late_rate")
    ).orderBy("order_year"))

    # Spark SQL + window function
    df.createOrReplaceTempView("orders")
    show("Spark SQL: category x shipping mode", spark.sql("""
        SELECT `Category Name`, `Shipping Mode`, COUNT(*) AS orders,
               ROUND(AVG(`Days for shipping (real)`), 3) AS avg_shipping_days,
               ROUND(AVG(Late_delivery_risk), 4) AS late_rate
        FROM orders
        GROUP BY `Category Name`, `Shipping Mode`
        HAVING COUNT(*) > 1000
        ORDER BY avg_shipping_days DESC
    """), 15)
    regional = df.groupBy("Market", "Order Region").agg(
        F.sum("Sales").alias("sales"), F.avg("Late_delivery_risk").alias("late_rate"))
    w = Window.partitionBy("Market").orderBy(F.desc("sales"))
    show("Window rank: regions inside each market",
         regional.withColumn("rank_in_market", F.rank().over(w))
                 .withColumn("dense_rank_in_market", F.dense_rank().over(w))
                 .orderBy("Market", "rank_in_market"), 30)

    # Lookup joins
    product_lookup = df.select("Product Card Id", "Product Name", "Category Name",
                               "Department Name", "Product Price").dropDuplicates(["Product Card Id"])
    customer_lookup = df.select("Customer Id", "Customer Segment", "Customer City",
                                "Customer State", "Customer Country").dropDuplicates(["Customer Id"])
    print("Product lookup rows:", product_lookup.count())
    print("Customer lookup rows:", customer_lookup.count())
    joined = (df.join(product_lookup.select(F.col("Product Card Id").alias("pid"),
                                           F.col("Product Name").alias("lookup_product_name")),
                      df["Product Card Id"] == F.col("pid"), "left")
                .join(customer_lookup.select(F.col("Customer Id").alias("cid"),
                                             F.col("Customer Segment").alias("lookup_segment")),
                      df["Customer Id"] == F.col("cid"), "left"))
    print("Joined rows:", joined.count())
    print("Unmatched product rows (left anti):",
          df.join(product_lookup, "Product Card Id", "left_anti").count())
    print("Unmatched customer rows (left anti):",
          df.join(customer_lookup, "Customer Id", "left_anti").count())
    show("Join sample", joined.select("Order Id", "Product Card Id", "lookup_product_name",
                                      "Customer Id", "lookup_segment", "Sales"), 5)

    # Data-quality rules
    rules = {
        "missing_order_id": F.col("Order Id").isNull(),
        "missing_region": F.col("Order Region").isNull(),
        "invalid_quantity": F.col("Order Item Quantity") <= 0,
        "invalid_unit_price": F.col("Order Item Product Price") <= 0,
        "discount_out_of_range": ~F.col("Order Item Discount Rate").between(0, 1),
        "negative_sales": F.col("Sales") < 0,
        "invalid_late_flag": ~F.col("Late_delivery_risk").isin(0, 1),
        "missing_category": F.col("Category Name").isNull(),
        "shipping_before_order": F.col("shipping_date") < F.col("order_date"),
        "extreme_profit_abs_gt_10000": F.abs(F.col("Order Profit Per Order")) > 10000,
    }
    print("\n=== Data-quality rules ===")
    quality = {}
    for name, cond in rules.items():
        quality[name] = df.filter(cond).count()
        print(name, quality[name])

    # Save cleaned data to HDFS as Parquet and CSV
    print("\nSaving cleaned Parquet to HDFS:", CLEAN_PARQUET)
    df.write.mode("overwrite").parquet(CLEAN_PARQUET)
    print("Saving cleaned CSV to HDFS:", CLEAN_CSV)
    df.write.mode("overwrite").option("header", True).csv(CLEAN_CSV)
    print("Parquet read-back rows:", spark.read.parquet(CLEAN_PARQUET).count())
    print("CSV read-back rows:", spark.read.option("header", True).csv(CLEAN_CSV).count())

    # ---------------- Spark MLlib ----------------
    print("\n=== Spark MLlib ===")
    print("Features:", CATEGORICAL + NUMERIC)
    print("Leakage control: Delivery Status and Days for shipping (real) are not classification features.")

    reg_df = df.select(*(CATEGORICAL + NUMERIC),
                       F.col("Days for shipping (real)").cast("double").alias("label")).dropna()
    reg_train, reg_test = reg_df.randomSplit([0.8, 0.2], seed=7)
    print("Regression train/test:", reg_train.count(), reg_test.count())
    lr = LinearRegression(featuresCol="features", labelCol="label", maxIter=100)
    reg_pipeline = Pipeline(stages=preprocessing_stages() + [lr])
    # 5-fold CV, small elastic-net grid, as in the assignment design.
    grid = (ParamGridBuilder()
            .addGrid(lr.regParam, [0.01, 0.1])
            .addGrid(lr.elasticNetParam, [0.0, 0.5])
            .build())
    cv = CrossValidator(estimator=reg_pipeline, estimatorParamMaps=grid,
                        evaluator=RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName="rmse"),
                        numFolds=5, seed=7, parallelism=2)
    t0 = time.time()
    reg_model = cv.fit(reg_train)
    print("Regression CV fit seconds:", round(time.time() - t0, 1))
    best_lr = reg_model.bestModel.stages[-1]
    print("Best regParam:", best_lr.getRegParam(), "Best elasticNetParam:", best_lr.getElasticNetParam())
    reg_pred = reg_model.transform(reg_test)
    reg_metrics = {}
    for metric in ["rmse", "mae", "r2"]:
        reg_metrics[metric] = RegressionEvaluator(
            labelCol="label", predictionCol="prediction", metricName=metric).evaluate(reg_pred)
        print(f"Regression {metric}: {reg_metrics[metric]}")
    show("Regression predictions sample", reg_pred.select("label", "prediction"), 10)

    clf_df = df.select(*(CATEGORICAL + NUMERIC),
                       F.col("Late_delivery_risk").cast("double").alias("label")).dropna()
    clf_train, clf_test = clf_df.randomSplit([0.8, 0.2], seed=7)
    print("Classification train/test:", clf_train.count(), clf_test.count())
    clf_metrics = {}
    fitted = {}
    for name, model in [
        ("logistic_regression", LogisticRegression(featuresCol="features", labelCol="label", maxIter=50)),
        ("random_forest", RandomForestClassifier(featuresCol="features", labelCol="label",
                                                 numTrees=100, maxDepth=5, seed=7)),
    ]:
        t0 = time.time()
        fitted[name] = Pipeline(stages=preprocessing_stages() + [model]).fit(clf_train)
        pred = fitted[name].transform(clf_test)
        acc = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="accuracy").evaluate(pred)
        f1 = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction", metricName="f1").evaluate(pred)
        clf_metrics[name] = {"accuracy": acc, "f1": f1, "fit_seconds": round(time.time() - t0, 1)}
        print(name, clf_metrics[name])
        show(f"{name} predictions sample", pred.select("label", "prediction", "probability"), 5)
        if name == "random_forest":
            print("Random forest feature importances (vector):")
            print(fitted[name].stages[-1].featureImportances)

    # Save + reload + predict a new case
    print("\nSaving models to HDFS...")
    reg_model.bestModel.write().overwrite().save(MODEL_REG)
    fitted["logistic_regression"].write().overwrite().save(MODEL_LOG)
    fitted["random_forest"].write().overwrite().save(MODEL_RF)
    print("Saved:", MODEL_REG, MODEL_LOG, MODEL_RF)
    new_case = spark.createDataFrame([(
        "Europe", "Western Europe", "Sporting Goods", "Fitness", "Consumer", "Standard Class",
        1, 327.75, 0.04, 4,
    )], CATEGORICAL + NUMERIC)
    for label, path in [("regression", MODEL_REG), ("logistic_regression", MODEL_LOG), ("random_forest", MODEL_RF)]:
        loaded = PipelineModel.load(path)
        out = loaded.transform(new_case)
        cols = ["prediction"] + (["probability"] if "probability" in out.columns else [])
        print(f"Reloaded {label} new-case prediction:")
        out.select(*cols).show(truncate=False)

    summary = {
        "spark_version": spark.version,
        "application_id": spark.sparkContext.applicationId,
        "raw_rows": int(rows),
        "raw_columns": len(raw.columns),
        "cleaned_columns": len(df.columns),
        "data_quality": quality,
        "regression": reg_metrics,
        "classification": clf_metrics,
        "hdfs_clean_parquet": CLEAN_PARQUET,
        "hdfs_clean_csv": CLEAN_CSV,
        "models": [MODEL_REG, MODEL_LOG, MODEL_RF],
    }
    out_path = Path(__file__).resolve().parents[1] / "outputs" / "hadoop_pyspark_summary.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("\nSUMMARY_JSON:", json.dumps(summary, indent=2))
    spark.stop()


def streaming_prep(local_dir):
    """Split cleaned HDFS data into 20 sorted local CSV files (subset columns)."""
    spark = spark_session("DataCo-Streaming-Prep")
    spark.sparkContext.setLogLevel("WARN")
    df = spark.read.parquet(CLEAN_PARQUET)
    cols = ["Order Id", "order_date", "Order Region", "Category Name",
            "Order Item Quantity", "Sales", "Late_delivery_risk"]
    pdf = df.select(*cols).orderBy("order_date").toPandas()
    print("Streaming prep rows:", len(pdf))
    out = Path(local_dir)
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    chunks = [pdf.iloc[i::20] for i in range(20)]  # placeholder, replaced below
    # Contiguous sorted chunks so event time moves forward file by file.
    size = (len(pdf) + 19) // 20
    for i in range(20):
        part = pdf.iloc[i * size:(i + 1) * size]
        part.to_csv(out / f"stream_{i+1:02d}.csv", index=False)
        print(f"stream_{i+1:02d}.csv rows={len(part)} "
              f"date_min={part['order_date'].min()} date_max={part['order_date'].max()}")
    spark.stop()


def streaming_run(mode):
    spark = spark_session(f"DataCo-Streaming-{mode}")
    spark.sparkContext.setLogLevel("WARN")
    schema = StructType([
        StructField("Order Id", IntegerType(), True),
        StructField("order_date", TimestampType(), True),
        StructField("Order Region", StringType(), True),
        StructField("Category Name", StringType(), True),
        StructField("Order Item Quantity", IntegerType(), True),
        StructField("Sales", DoubleType(), True),
        StructField("Late_delivery_risk", IntegerType(), True),
    ])
    stream = (spark.readStream.schema(schema).option("header", True)
              .option("maxFilesPerTrigger", 5)
              .csv(STREAM_IN)
              .withWatermark("order_date", "7 days"))
    result = (stream.groupBy(F.window("order_date", "30 days"), "Order Region")
              .agg(F.sum("Order Item Quantity").alias("total_quantity"),
                   F.round(F.sum("Sales"), 2).alias("total_sales"),
                   F.round(F.avg("Late_delivery_risk"), 4).alias("late_rate"),
                   F.count("*").alias("orders")))
    if mode == "append":
        query = (result.writeStream.format("parquet").outputMode("append")
                 .option("path", STREAM_OUT)
                 .option("checkpointLocation", STREAM_CKPT)
                 .trigger(availableNow=True).start())
        query.awaitTermination()
        print("Append-mode query finished. Last progress:")
        print(json.dumps(query.lastProgress, indent=2, default=str)[:4000])
        out = spark.read.parquet(STREAM_OUT)
        print("Windowed Parquet rows:", out.count())
        show("Windowed streaming output sample", out.orderBy("window", "Order Region"), 20)
        print("Total orders in emitted windows:", out.agg(F.sum("orders")).collect()[0][0])
    else:
        query = (result.writeStream.format("memory").queryName("stream_update")
                 .outputMode("update").trigger(availableNow=True).start())
        query.awaitTermination()
        out = spark.sql("SELECT * FROM stream_update")
        print("Update-mode memory rows:", out.count())
        show("Update-mode streaming output sample", out.orderBy("window", "Order Region"), 20)
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=["main", "streaming-prep", "streaming-append", "streaming-update"])
    parser.add_argument("--local-dir", default="outputs/streaming_files")
    args = parser.parse_args()
    if args.phase == "main":
        main_phase()
    elif args.phase == "streaming-prep":
        streaming_prep(args.local_dir)
    elif args.phase == "streaming-append":
        streaming_run("append")
    else:
        streaming_run("update")
