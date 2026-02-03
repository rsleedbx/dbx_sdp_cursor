"""
Gold Layer Aggregations
=======================

This module contains the Gold layer aggregation logic that is used in BOTH:
1. Part 1 local testing (orders_pipeline.ipynb)
2. Part 2 DLT production pipeline (orders_sdp_pipeline.py)

🎯 Pattern: Write once, test locally, deploy to DLT with confidence!

Gold layer tables:
- orders_gold_summary: Daily order summaries by product/status
- orders_gold_customer_summary: Customer-level aggregations
"""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window


def create_daily_summary(df_silver: DataFrame) -> DataFrame:
    """
    Create daily order summary aggregations.
    
    This function contains the SAME logic as orders_gold_summary in DLT.
    
    Aggregations:
    - Total orders per day/product/status/category
    - Total quantity ordered
    - Average quantity per order
    - Count of high-value orders
    - Unique customer count
    - Order time windows (first/last order)
    
    Args:
        df_silver: Silver DataFrame with cleaned order data
        
    Returns:
        Gold DataFrame with daily aggregations
        
    Example:
        >>> df_silver = spark.table("main.my_schema.orders_silver")
        >>> df_gold = create_daily_summary(df_silver)
        >>> df_gold.write.saveAsTable("main.my_schema.orders_gold_summary")
    """
    return (
        df_silver
        .groupBy("date", "product", "status", "order_value_category")
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("quantity").alias("total_quantity"),
            F.avg("quantity").alias("avg_quantity"),
            F.sum(F.when(F.col("is_high_value"), 1).otherwise(0)).alias("high_value_orders"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.min("order_timestamp").alias("first_order_time"),
            F.max("order_timestamp").alias("last_order_time")
        )
        .orderBy("date", "product", "status")
    )


def create_customer_summary(df_silver: DataFrame) -> DataFrame:
    """
    Create customer-level order summary aggregations.
    
    This function contains the SAME logic as orders_gold_customer_summary in DLT.
    
    Aggregations:
    - Total orders per customer
    - Total quantity ordered
    - Favorite product (most frequently ordered)
    - Order date range (first/last order)
    
    Args:
        df_silver: Silver DataFrame with cleaned order data
        
    Returns:
        Gold DataFrame with customer-level aggregations
        
    Example:
        >>> df_silver = spark.table("main.my_schema.orders_silver")
        >>> df_gold = create_customer_summary(df_silver)
        >>> df_gold.write.saveAsTable("main.my_schema.orders_gold_customer_summary")
    """
    # Find favorite product per customer (product ordered most frequently)
    df_customer_product = (
        df_silver
        .groupBy("customer_id", "product")
        .agg(F.count("order_id").alias("order_count"))
    )
    
    df_favorite = (
        df_customer_product
        .withColumn(
            "rank", 
            F.row_number().over(
                Window.partitionBy("customer_id").orderBy(F.desc("order_count"))
            )
        )
        .filter(F.col("rank") == 1)
        .select(
            F.col("customer_id"),
            F.col("product").alias("favorite_product")
        )
    )
    
    # Customer-level aggregations
    df_customer_agg = (
        df_silver
        .groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_quantity"),
            F.max("date").alias("last_order_date"),
            F.min("date").alias("first_order_date")
        )
    )
    
    # Join with favorite product
    return df_customer_agg.join(df_favorite, "customer_id", "left")


def create_pipeline_metrics(df_silver: DataFrame, window_duration: str = "1 hour") -> DataFrame:
    """
    Create pipeline processing metrics for monitoring and alerting.
    
    This function contains the SAME logic as orders_pipeline_metrics in DLT.
    
    Aggregations (by time window and status):
    - Orders processed count
    - Total quantity ordered
    - Unique customers
    - Unique products
    
    Args:
        df_silver: Silver DataFrame with cleaned order data
        window_duration: Time window for aggregation (default: "1 hour")
        
    Returns:
        DataFrame with hourly processing metrics
        
    Use for:
    - Monitoring pipeline health
    - Detecting data quality issues
    - Alerting on anomalies (e.g., sudden drop in order volume)
    - SLA tracking
    
    Example:
        >>> df_silver = spark.table("main.my_schema.orders_silver")
        >>> df_metrics = create_pipeline_metrics(df_silver, window_duration="1 hour")
        >>> df_metrics.write.saveAsTable("main.my_schema.orders_pipeline_metrics")
    """
    return (
        df_silver
        .groupBy(
            F.window("processed_at", window_duration),
            "status"
        )
        .agg(
            F.count("order_id").alias("orders_processed"),
            F.sum("quantity").alias("total_quantity"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.countDistinct("product").alias("unique_products")
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "status",
            "orders_processed",
            "total_quantity",
            "unique_customers",
            "unique_products"
        )
        .orderBy("window_start", "status")
    )
