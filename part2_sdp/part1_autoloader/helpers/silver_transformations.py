"""
Silver Layer Transformations
============================

This module contains the Silver layer transformation logic that is used in BOTH:
1. Part 1 local testing (orders_pipeline.ipynb)
2. Part 2 DLT production pipeline (orders_sdp_pipeline.py)

🎯 Pattern: Write once, test locally, deploy to DLT with confidence!

Key transformations:
- Data quality filtering (drop invalid rows)
- Add processing metadata (processed_at, date)
- Add business flags (is_high_value, order_value_category)
- Add analytics attributes (order_month, order_day_of_week)
"""

from pyspark.sql import DataFrame, functions as F


def apply_silver_transformations(df: DataFrame) -> DataFrame:
    """
    Apply Silver layer transformations to Bronze data.
    
    This function contains the SAME logic as the DLT @dlt.expect_or_drop decorators
    and transformations in orders_sdp_pipeline.py.
    
    Data Quality Rules (filters out invalid rows):
    - order_id must be NOT NULL and >= 100000
    - customer_id must be NOT NULL and > 0
    - quantity must be > 0 and <= 100
    - order_timestamp must be NOT NULL
    
    Enrichments:
    - processed_at: Current timestamp (for debugging)
    - date: Date extracted from order_timestamp
    - is_high_value: Boolean flag (quantity >= 5)
    - order_value_category: Tiered categorization (premium/standard/low)
    - order_month: Month in yyyy-MM format
    - order_day_of_week: Day of week (1=Sunday, 7=Saturday)
    
    Args:
        df: Bronze DataFrame with raw order data
        
    Returns:
        Silver DataFrame with quality filters and enrichments applied
        
    Example:
        >>> df_bronze = spark.table("main.my_schema.orders_bronze")
        >>> df_silver = apply_silver_transformations(df_bronze)
        >>> df_silver.write.saveAsTable("main.my_schema.orders_silver")
    """
    return (
        df
        
        # ============================================================================
        # DATA QUALITY FILTERS (Same as @dlt.expect_or_drop in DLT)
        # ============================================================================
        # In DLT these become:
        # @dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL AND order_id >= 100000")
        # @dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL AND customer_id > 0")
        # @dlt.expect_or_drop("valid_quantity", "quantity > 0 AND quantity <= 100")
        # @dlt.expect_or_drop("valid_timestamp", "order_timestamp IS NOT NULL")
        
        .filter("order_id IS NOT NULL AND order_id >= 100000")
        .filter("customer_id IS NOT NULL AND customer_id > 0")
        .filter("quantity > 0 AND quantity <= 100")
        .filter("order_timestamp IS NOT NULL")
        
        # ============================================================================
        # ENRICHMENT: Add processing metadata
        # ============================================================================
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("date", F.to_date("order_timestamp"))
        
        # ============================================================================
        # BUSINESS LOGIC: Add flags and categories
        # ============================================================================
        .withColumn(
            "is_high_value",
            F.when(F.col("quantity") >= 5, True).otherwise(False)
        )
        .withColumn(
            "order_value_category",
            F.when(F.col("quantity") >= 8, "premium")
             .when(F.col("quantity") >= 5, "standard")
             .otherwise("low")
        )
        
        # ============================================================================
        # ANALYTICS: Add derived attributes
        # ============================================================================
        .withColumn("order_month", F.date_format("order_timestamp", "yyyy-MM"))
        .withColumn("order_day_of_week", F.dayofweek("order_timestamp"))
    )


def validate_silver_quality(df: DataFrame) -> dict:
    """
    Validate Silver data quality and return metrics.
    
    Use this in Part 1 to verify your quality rules are working correctly
    before deploying to DLT.
    
    Args:
        df: Silver DataFrame to validate
        
    Returns:
        Dictionary with quality metrics:
        - total_rows: Total number of rows
        - invalid_rows: Number of rows that violate quality rules
        - quality_score: Percentage of valid rows (0-100)
        
    Example:
        >>> df_silver = apply_silver_transformations(df_bronze)
        >>> metrics = validate_silver_quality(df_silver)
        >>> print(f"Quality score: {metrics['quality_score']:.2f}%")
    """
    total_rows = df.count()
    
    # Check for any rows that violate quality rules
    # (Should be 0 if apply_silver_transformations worked correctly)
    invalid_rows = df.filter(
        "(order_id IS NULL OR order_id < 100000) OR " +
        "(customer_id IS NULL OR customer_id <= 0) OR " +
        "(quantity <= 0 OR quantity > 100) OR " +
        "(order_timestamp IS NULL)"
    ).count()
    
    quality_score = 100.0 if total_rows == 0 else ((total_rows - invalid_rows) / total_rows * 100)
    
    return {
        "total_rows": total_rows,
        "invalid_rows": invalid_rows,
        "quality_score": quality_score
    }
