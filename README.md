Fraud Detection Pipeline using Apache Spark

Project Overview-

This project implements an end-to-end fraud detection pipeline using Apache Spark. It processes transaction data at scale, performs distributed feature engineering, stores features in Parquet format, and trains a machine learning model using Spark MLlib to identify fraudulent transactions.
The workflow simulates a production-grade big data architecture:
Raw Data → Feature Engineering → Feature Store (Parquet) → Model Training → Model Persistence → Batch Inference

Architecture-

transactions.csv
        ↓
Spark Feature Engineering Pipeline
        ↓
fraud_features.parquet
        ↓
Spark ML Training (Logistic Regression)
        ↓
Saved PipelineModel
        ↓
Batch Fraud Prediction

Feature Engineering-

User Behaviour Features-
   Transaction count per user
   Average transaction amount
   High-value transaction count
   Location diversity per user

Time-Based Velocity Features-
   Transactions in the last one hour (sliding window)
   Velocity risk flag

Merchant Risk Features-
   Merchant fraud rate
   Merchant risk flag
These features represent common fraud signals used in real-world payment systems.

Machine Learning Model-
Algorithm: Logistic Regression (Spark MLlib)
Feature Vector: Created using VectorAssembler
Train/Test Split: 80/20
Evaluation Metric: AUC (Area Under ROC Curve)
Model Persistence: Saved and loaded using PipelineModel

Tech Stack-
Apache Spark (PySpark)
Spark SQL
Spark MLlib
Parquet (Feature Store)
Python
VS Code
macOS

How to Run
1. Generate Synthetic Transaction Data
python3 generate_transactions.py

2. Run Feature Engineering Pipeline
spark-submit fraud_feature_pipeline.py

3. Train the Fraud Detection Model
spark-submit fraud_model_training.py

4. Run Batch Inference
spark-submit fraud_model_inference.py

Output:
The pipeline produces:
Fraud prediction column
Probability scores
AUC evaluation metric

Model Persistence-
The trained Spark ML pipeline is saved to disk and reloaded for batch inference, simulating a real-world deployment workflow.

Key Learnings-
Distributed feature engineering with Spark DataFrames
Time-window analytics using Spark Window functions
Building ML pipelines with Spark MLlib
Feature store creation using Parquet
Model persistence and batch scoring

Future Improvements-
Integration with real-world credit card fraud datasets
Real-time fraud detection using Kafka and Spark Structured Streaming
Model monitoring and drift detection
Dashboard visualization for fraud metrics

Author
Daksh Bhosale
Apache Spark | Big Data | Data Science