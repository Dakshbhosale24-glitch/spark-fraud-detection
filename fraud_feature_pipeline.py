from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, when, unix_timestamp
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("FraudFeaturePipeline").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv("transactions.csv", header=True, inferSchema=True)

df = df.withColumn("timestamp", col("timestamp").cast("timestamp"))
df = df.withColumn("ts_seconds", unix_timestamp(col("timestamp")))

windowSpec = Window.partitionBy("user_id") \
                   .orderBy("ts_seconds") \
                   .rangeBetween(-3600, 0)

df = df.withColumn(
    "txn_last_1hr",
    count("transaction_id").over(windowSpec)
)

df = df.withColumn(
    "velocity_risk",
    when(col("txn_last_1hr") > 5, 1).otherwise(0)
)

user_txn_count = df.groupBy("user_id").agg(count("*").alias("txn_count"))

user_avg_amount = df.groupBy("user_id").agg(avg("amount").alias("avg_amount"))

high_value_txn = df.filter(col("amount") > 10000) \
                   .groupBy("user_id") \
                   .agg(count("*").alias("high_value_count"))

location_count = df.groupBy("user_id") \
                   .agg(count("location").alias("location_count"))

merchant_fraud = df.groupBy("merchant").agg(
    count("*").alias("merchant_txn"),
    count(when(col("is_fraud") == 1, True)).alias("merchant_fraud_txn")
)

merchant_fraud = merchant_fraud.withColumn(
    "merchant_fraud_rate",
    col("merchant_fraud_txn") / col("merchant_txn")
)

merchant_fraud = merchant_fraud.withColumn(
    "merchant_risk_flag",
    when(col("merchant_fraud_rate") > 0.05, 1).otherwise(0)
)

features = df.join(user_txn_count, "user_id") \
             .join(user_avg_amount, "user_id") \
             .join(high_value_txn, "user_id", "left") \
             .join(location_count, "user_id") \
             .join(merchant_fraud.select(
                 "merchant",
                 "merchant_fraud_rate",
                 "merchant_risk_flag"
             ), "merchant")

features = features.fillna(0)

features.select(
    "user_id",
    "amount",
    "txn_count",
    "avg_amount",
    "high_value_count",
    "location_count",
    "txn_last_1hr",
    "velocity_risk",
    "merchant_fraud_rate",
    "merchant_risk_flag",
    "is_fraud"
).show(50, False)

features.write.mode("overwrite").parquet("fraud_features.parquet")

spark.stop()