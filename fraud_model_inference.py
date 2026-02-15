from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel

spark = SparkSession.builder.appName("FraudModelInference").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

model = PipelineModel.load("fraud_detection_model")

df = spark.read.parquet("fraud_features.parquet")

predictions = model.transform(df)

predictions.select("user_id", "amount", "prediction", "probability").show(20, False)

spark.stop()