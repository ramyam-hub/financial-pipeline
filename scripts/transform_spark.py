# ================================================
# transform_spark.py - PySpark Big Data Transform
# Project: Financial Big Data Pipeline
# Author: Ramya | Senior Data Engineer
# ================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, round, avg, count, sum

import os
os.makedirs('output', exist_ok=True)

def create_spark_session():
    print("🔥 Starting PySpark Session...")
    spark = SparkSession.builder \
        .appName("Financial_Fraud_Detection") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    print("✅ PySpark Session Started!")
    return spark

def transform_data(spark):
    print("\n📥 Loading 100,000 transactions with PySpark...")
    df = spark.read.csv(
        'data/transactions.csv',
        header=True,
        inferSchema=True
    )
    print(f"✅ Loaded {df.count():,} records")
    print(f"📋 Columns: {df.columns}")

    # Add risk score column
    print("\n⚙️ Calculating fraud risk scores...")
    df = df.withColumn("risk_score",
        when(col("amount") > 10000, 90)
        .when(col("amount") > 5000, 70)
        .when(col("amount") > 1000, 40)
        .otherwise(10)
    )

    # Add risk category
    df = df.withColumn("risk_category",
        when(col("risk_score") >= 90, "HIGH")
        .when(col("risk_score") >= 70, "MEDIUM")
        .otherwise("LOW")
    )

    # Filter fraud transactions
    fraud_df = df.filter(col("is_fraud") == 1)
    print(f"🚨 Fraud transactions: {fraud_df.count():,}")

    # Analysis 1 - Fraud by bank
    print("\n📊 Fraud by Bank:")
    df.groupBy("bank") \
      .agg(
          count("*").alias("total_transactions"),
          sum("is_fraud").alias("fraud_count"),
          round(avg("amount"), 2).alias("avg_amount")
      ) \
      .orderBy("fraud_count", ascending=False) \
      .show()

    # Analysis 2 - Fraud by category
    print("📊 Fraud by Category:")
    df.groupBy("category") \
      .agg(
          sum("is_fraud").alias("fraud_count"),
          round(avg("amount"), 2).alias("avg_amount")
      ) \
      .orderBy("fraud_count", ascending=False) \
      .show()

    # Save results
    print("💾 Saving results...")
    fraud_df.toPandas().to_csv(
        'output/fraud_transactions.csv', index=False)
    df.toPandas().to_csv(
        'output/all_transactions_scored.csv', index=False)

    print(f"✅ Fraud data → output/fraud_transactions.csv")
    print(f"✅ Scored data → output/all_transactions_scored.csv")
    return df

if __name__ == "__main__":
    spark = create_spark_session()
    df = transform_data(spark)
    spark.stop()
    print("\n✅ Big Data Pipeline Complete!")
    print("Generate ✅ → Transform ✅ → Fraud Detected ✅")