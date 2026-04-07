"""
FICO Feature Pipeline
----------------------
Computes ML-ready credit features from raw bureau data.
Features are written to the downstream feature store for use in
credit risk scoring, fraud detection, and underwriting models.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
import logging

logger = logging.getLogger(__name__)


class FeaturePipeline:
    """
    Transforms raw bureau records into structured credit features.
    Covers payment history, utilization, derogatory marks, and
    inquiry velocity — the primary dimensions of creditworthiness.
    """

    def __init__(self, spark: SparkSession, bq_prefix: str):
        self.spark = spark
        self.bq_prefix = bq_prefix

    def compute_payment_features(self, accounts: DataFrame) -> DataFrame:
        """Payment history ratios: on-time rate, 30/60/90 day lates."""
        return accounts.groupBy("profile_id").agg(
            F.count("account_id").alias("total_accounts"),
            F.sum(F.when(F.col("payment_status") == "CURRENT", 1).otherwise(0)).alias("accounts_current"),
            F.sum(F.when(F.col("days_past_due").between(30, 59), 1).otherwise(0)).alias("lates_30"),
            F.sum(F.when(F.col("days_past_due").between(60, 89), 1).otherwise(0)).alias("lates_60"),
            F.sum(F.when(F.col("days_past_due") >= 90, 1).otherwise(0)).alias("lates_90"),
            F.avg("payment_amount").alias("avg_payment_amount"),
        ).withColumn(
            "on_time_rate",
            F.col("accounts_current") / F.col("total_accounts"),
        )

    def compute_utilization_features(self, accounts: DataFrame) -> DataFrame:
        """Credit utilization: revolving balance vs. limit ratios."""
        revolving = accounts.filter(F.col("account_type") == "REVOLVING")
        return revolving.groupBy("profile_id").agg(
            F.sum("current_balance").alias("total_revolving_balance"),
            F.sum("credit_limit").alias("total_credit_limit"),
            F.max("current_balance").alias("max_single_balance"),
            F.countDistinct("account_id").alias("num_revolving_accounts"),
        ).withColumn(
            "utilization_ratio",
            F.when(
                F.col("total_credit_limit") > 0,
                F.col("total_revolving_balance") / F.col("total_credit_limit"),
            ).otherwise(F.lit(None)),
        )

    def compute_derogatory_features(self, derog: DataFrame) -> DataFrame:
        """Derogatory marks: collections, bankruptcies, charge-offs."""
        return derog.groupBy("profile_id").agg(
            F.sum(F.when(F.col("derog_type") == "COLLECTION", 1).otherwise(0)).alias("num_collections"),
            F.sum(F.when(F.col("derog_type") == "BANKRUPTCY", 1).otherwise(0)).alias("num_bankruptcies"),
            F.sum(F.when(F.col("derog_type") == "CHARGE_OFF", 1).otherwise(0)).alias("num_charge_offs"),
            F.max("derog_amount").alias("max_derog_amount"),
            F.min("derog_date").alias("oldest_derog_date"),
        ).withColumn(
            "has_serious_derog",
            (F.col("num_bankruptcies") > 0) | (F.col("num_collections") > 2),
        )

    def compute_inquiry_features(self, inquiries: DataFrame) -> DataFrame:
        """Inquiry velocity in 6/12/24 month windows."""
        today = F.current_date()
        return inquiries.groupBy("profile_id").agg(
            F.sum(F.when(F.datediff(today, F.col("inquiry_date")) <= 180, 1).otherwise(0)).alias("inquiries_6m"),
            F.sum(F.when(F.datediff(today, F.col("inquiry_date")) <= 365, 1).otherwise(0)).alias("inquiries_12m"),
            F.sum(F.when(F.datediff(today, F.col("inquiry_date")) <= 730, 1).otherwise(0)).alias("inquiries_24m"),
        )

    def assemble_feature_vector(self, profile_ids: DataFrame, *feature_dfs) -> DataFrame:
        """Join all feature sets into a single wide feature table."""
        result = profile_ids
        for fdf in feature_dfs:
            result = result.join(fdf, on="profile_id", how="left")
        return result.fillna(0)

    def write_feature_store(self, features: DataFrame, partition: str) -> None:
        features.write.format("bigquery").option(
            "table", f"{self.bq_prefix}.credit_feature_store"
        ).option("partitionField", "feature_date").mode("overwrite").save()
        logger.info(f"Feature store updated for partition {partition}")
