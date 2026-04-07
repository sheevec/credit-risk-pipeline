"""
Credit Profile Seeding Pipeline
--------------------------------
Search-and-match algorithm for seeding credit profiles from bureau data.
Connects raw inquiry records to existing credit profiles using deterministic
and probabilistic matching strategies.
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from typing import Optional
import logging

logger = logging.getLogger(__name__)


class CreditSeedingPipeline:
    """
    Orchestrates the search-and-match seeding process for credit profiles.
    Matches incoming inquiry records to bureau profiles using a tiered
    matching strategy: exact SSN → name+DOB fuzzy → address fallback.
    """

    MATCH_TIERS = ["exact_ssn", "name_dob", "address_fallback"]

    def __init__(self, spark: SparkSession, project: str, dataset: str):
        self.spark = spark
        self.project = project
        self.dataset = dataset
        self.bq_prefix = f"{project}.{dataset}"

    def load_inquiries(self, date_partition: str) -> DataFrame:
        """Load raw inquiry records for a given processing date."""
        return self.spark.read.format("bigquery").option(
            "table", f"{self.bq_prefix}.raw_inquiries"
        ).option("filter", f"processing_date = '{date_partition}'").load()

    def load_bureau_profiles(self) -> DataFrame:
        """Load the current bureau profile master."""
        return self.spark.read.format("bigquery").option(
            "table", f"{self.bq_prefix}.bureau_profiles_master"
        ).load()

    def exact_ssn_match(self, inquiries: DataFrame, profiles: DataFrame) -> DataFrame:
        """Tier 1: Match on exact SSN (highest confidence)."""
        return inquiries.join(
            profiles.select("profile_id", "ssn_hash", "fico_score"),
            on="ssn_hash",
            how="left",
        ).withColumn("match_tier", F.lit("exact_ssn")).withColumn(
            "match_confidence", F.lit(1.0)
        )

    def name_dob_match(self, unmatched: DataFrame, profiles: DataFrame) -> DataFrame:
        """Tier 2: Match on normalized name + date of birth (high confidence)."""
        normalized = unmatched.withColumn(
            "name_key",
            F.concat_ws("_", F.lower(F.trim(F.col("last_name"))), F.col("dob")),
        )
        profile_keys = profiles.withColumn(
            "name_key",
            F.concat_ws("_", F.lower(F.trim(F.col("last_name"))), F.col("dob")),
        )
        return normalized.join(
            profile_keys.select("profile_id", "name_key", "fico_score"),
            on="name_key",
            how="left",
        ).withColumn("match_tier", F.lit("name_dob")).withColumn(
            "match_confidence", F.lit(0.92)
        )

    def deduplicate_matches(self, matched: DataFrame) -> DataFrame:
        """Keep highest-confidence match per inquiry when multiple tiers fire."""
        window = Window.partitionBy("inquiry_id").orderBy(
            F.col("match_confidence").desc()
        )
        return (
            matched.withColumn("rank", F.row_number().over(window))
            .filter(F.col("rank") == 1)
            .drop("rank")
        )

    def write_seeded_profiles(self, seeded: DataFrame, date_partition: str) -> None:
        """Write seeded results to BigQuery output table."""
        seeded.write.format("bigquery").option(
            "table", f"{self.bq_prefix}.seeded_profiles"
        ).option("partitionField", "processing_date").option(
            "writeDisposition", "WRITE_APPEND"
        ).save()
        logger.info(f"Wrote {seeded.count()} seeded records for {date_partition}")

    def run(self, date_partition: str) -> dict:
        """Execute the full seeding pipeline for a date partition."""
        inquiries = self.load_inquiries(date_partition)
        profiles = self.load_bureau_profiles()

        matched_tier1 = self.exact_ssn_match(inquiries, profiles)
        unmatched = matched_tier1.filter(F.col("profile_id").isNull()).drop("profile_id")
        matched_tier2 = self.name_dob_match(unmatched, profiles)

        all_matched = matched_tier1.filter(F.col("profile_id").isNotNull()).union(
            matched_tier2.filter(F.col("profile_id").isNotNull())
        )
        final = self.deduplicate_matches(all_matched)
        self.write_seeded_profiles(final, date_partition)

        total = inquiries.count()
        seeded = final.count()
        return {"total": total, "seeded": seeded, "match_rate": seeded / total}
