"""
Orders SDP Pipeline - Part 2

This pipeline demonstrates the seamless transition from Part 1 (local Autoloader development)
to Part 2 (production SDP deployment).

KEY INSIGHT: The Autoloader logic from Part 1 is reused here with minimal changes!

Architecture (Medallion):
- Bronze: Raw ingestion (SAME as Part 1!)
- Silver: Data quality and validation
- Gold: Business aggregations

Deploy with:
    databricks bundle deploy --target dev
    databricks bundle run orders_dlt
"""

import dlt
from pyspark.sql import functions as F

# ============================================================================
# BRONZE LAYER: Raw Ingestion (Reuses Part 1 Logic!)
# ============================================================================

@dlt.table(
    name="orders_bronze",
    comment="Raw orders from landing zone ingested with Autoloader",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true"
    }
)
def orders_bronze():
    """
    Bronze: Raw data ingestion using Autoloader (cloudFiles).
    
    This is THE SAME LOGIC you debugged in Part 1!
    - Autoloader automatically discovers new files
    - Schema evolution enabled (new columns added automatically)
    - Exactly-once processing semantics
    
    The only difference: wrapped in @dlt.table() decorator instead of
    being called from a notebook.
    """
    # Get landing path from pipeline configuration
    landing_path = spark.conf.get(
        "landing_path",
        "/Volumes/main/default/landing/orders"
    )
    
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(landing_path)
    )


# ============================================================================
# SILVER LAYER: Data Quality and Validation (NEW in Part 2!)
# ============================================================================

@dlt.table(
    name="orders_silver",
    comment="Cleaned and validated orders with data quality checks",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true"
    }
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL AND order_id >= 100000")
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL AND customer_id > 0")
@dlt.expect_or_drop("valid_quantity", "quantity > 0")
@dlt.expect_or_drop("valid_timestamp", "order_timestamp IS NOT NULL")
@dlt.expect("valid_product", "product IS NOT NULL")  # Warn but don't drop
def orders_silver():
    """
    Silver: Clean and validate orders.
    
    Data Quality Checks:
    - Drop rows with invalid order_id (< 100000 or NULL)
    - Drop rows with invalid customer_id (<= 0 or NULL)
    - Drop rows with invalid quantity (<= 0)
    - Drop rows with missing timestamp
    - Warn on missing product (but keep row)
    
    Additional Columns:
    - processed_at: When the row was processed
    - date: Date extracted from order_timestamp (for partitioning)
    - is_high_value: Flag for orders with quantity >= 5
    """
    return (
        dlt.read_stream("orders_bronze")
        # Add processing metadata
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("date", F.to_date("order_timestamp"))
        
        # Add business logic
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
    )


# ============================================================================
# GOLD LAYER: Business Aggregations (NEW in Part 2!)
# ============================================================================

@dlt.table(
    name="orders_gold_summary",
    comment="Daily order summary by product and status",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true"
    }
)
def orders_gold_summary():
    """
    Gold: Daily order summary for dashboards and reporting.
    
    Aggregations:
    - Total orders per day/product/status
    - Total quantity per day/product/status
    - Average quantity per order
    - High-value order count
    
    This table is perfect for:
    - Dashboards (Lakeview)
    - Reporting
    - Business intelligence
    """
    return (
        dlt.read("orders_silver")
        .groupBy("date", "product", "status")
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("quantity").alias("total_quantity"),
            F.avg("quantity").alias("avg_quantity"),
            F.sum(F.when(F.col("is_high_value"), 1).otherwise(0)).alias("high_value_orders"),
            F.min("order_timestamp").alias("first_order_time"),
            F.max("order_timestamp").alias("last_order_time")
        )
        .orderBy("date", "product", "status")
    )


@dlt.table(
    name="orders_gold_customer_summary",
    comment="Customer-level order summary",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true"
    }
)
def orders_gold_customer_summary():
    """
    Gold: Customer-level aggregations.
    
    Aggregations:
    - Total orders per customer
    - Total quantity ordered
    - Favorite product (most frequently ordered)
    - Last order date
    
    Use for:
    - Customer segmentation
    - Churn analysis
    - Marketing campaigns
    """
    from pyspark.sql.window import Window
    
    df_silver = dlt.read("orders_silver")
    
    # Find favorite product per customer
    window_spec = Window.partitionBy("customer_id", "product").orderBy(F.desc("order_count"))
    
    df_customer_product = (
        df_silver
        .groupBy("customer_id", "product")
        .agg(F.count("order_id").alias("order_count"))
    )
    
    df_favorite = (
        df_customer_product
        .withColumn("rank", F.row_number().over(Window.partitionBy("customer_id").orderBy(F.desc("order_count"))))
        .filter(F.col("rank") == 1)
        .select(
            F.col("customer_id"),
            F.col("product").alias("favorite_product")
        )
    )
    
    # Aggregate by customer
    df_customer_summary = (
        df_silver
        .groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_quantity"),
            F.max("order_timestamp").alias("last_order_date"),
            F.min("order_timestamp").alias("first_order_date"),
            F.sum(F.when(F.col("is_high_value"), 1).otherwise(0)).alias("high_value_orders")
        )
    )
    
    # Join favorite product
    return (
        df_customer_summary
        .join(df_favorite, "customer_id", "left")
        .orderBy(F.desc("total_orders"))
    )


# ============================================================================
# OPTIONAL: Streaming Monitoring Table
# ============================================================================

@dlt.table(
    name="orders_pipeline_metrics",
    comment="Pipeline processing metrics and monitoring"
)
def orders_pipeline_metrics():
    """
    Track pipeline processing metrics over time.
    
    Useful for:
    - Monitoring pipeline health
    - Detecting data quality issues
    - Alerting on anomalies
    """
    return (
        dlt.read("orders_silver")
        .groupBy(
            F.window("processed_at", "1 hour"),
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


# ============================================================================
# NOTES FOR BLOG POST
# ============================================================================

"""
KEY TAKEAWAYS for readers:

1. **Bronze Layer** = Exact same Autoloader logic from Part 1
   - Only change: @dlt.table() decorator wrapper
   - Configuration via spark.conf instead of function parameters
   
2. **Silver Layer** = Add data quality with @dlt.expect decorators
   - No try/catch needed - DLT handles it
   - Automatic metrics in UI
   - Can drop bad data or just warn
   
3. **Gold Layer** = Business logic (aggregations, summaries)
   - Use dlt.read() for batch tables
   - Use dlt.read_stream() for streaming tables
   
4. **Development Workflow**:
   a. Debug logic in Part 1 (local notebook) with AI assistance
   b. When it works, copy to Part 2 (this file) with minimal changes
   c. Deploy with: databricks bundle deploy
   d. Monitor in DLT UI
   
5. **When Something Breaks**:
   a. Go back to Part 1
   b. Reproduce the issue locally
   c. Fix with AI assistance (fast feedback!)
   d. Redeploy to Part 2
   
This is why the two-part approach is so powerful:
- Part 1 = Fast iteration (AI can help)
- Part 2 = Production deployment (same code)
"""
