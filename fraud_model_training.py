from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml import Pipeline

spark = SparkSession.builder.appName("FraudModelTraining").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("fraud_features.parquet")

df = df.withColumn("label", col("is_fraud").cast("integer"))

feature_cols = [
    "amount",
    "txn_count",
    "avg_amount",
    "high_value_count",
    "location_count",
    "txn_last_1hr",
    "velocity_risk",
    "merchant_fraud_rate",
    "merchant_risk_flag"
]

assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

lr = LogisticRegression(featuresCol="features", labelCol="label")

pipeline = Pipeline(stages=[assembler, lr])

model = pipeline.fit(train_df)

predictions = model.transform(test_df)

predictions.select("features", "label", "prediction", "probability").show(20, False)

evaluator = BinaryClassificationEvaluator(labelCol="label")

auc = evaluator.evaluate(predictions)

print("AUC Score:", auc)
model.write().overwrite().save("fraud_detection_model")
spark.stop()