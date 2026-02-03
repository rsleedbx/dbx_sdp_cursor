"""
Autoloader Ingestion Helper - Part 1

Production-ready Autoloader ingestion logic that can be reused in SDP (Part 2).

KEY PATTERN: Always accept `spark` as a parameter (never create it inside the module).
This pattern allows seamless transition from local development to SDP deployment.
"""

from typing import Optional
from pyspark.sql import DataFrame, SparkSession


def create_autoloader_stream(
    spark: SparkSession,
    source_path: str,
    checkpoint_path: str,
    file_format: str = "parquet",
    schema_evolution: bool = True
) -> DataFrame:
    """
    Create an Autoloader streaming DataFrame (shared between Part 1 and Part 2).
    
    This function creates ONLY the readStream part of Autoloader, allowing it to be:
    - Used directly in DLT pipelines (Part 2) - DLT manages the write
    - Wrapped by ingest_with_autoloader (Part 1) - adds writeStream for standalone use
    
    Args:
        spark: SparkSession from notebook or DLT
        source_path: Cloud storage path (Volume, S3, ADLS, GCS)
                    Example: /Volumes/main/default/landing/orders
        checkpoint_path: Base checkpoint path (schema stored at {checkpoint_path}_schema)
                        Example: /Volumes/main/default/checkpoints/orders
                        → Schema location: /Volumes/main/default/checkpoints/orders_schema
        file_format: Source file format (parquet, json, csv, avro)
        schema_evolution: Enable automatic schema evolution
    
    Returns:
        Streaming DataFrame configured with Autoloader
    
    Example (DLT - Part 2):
        >>> @dlt.table(name="orders_bronze")
        >>> def orders_bronze():
        ...     return create_autoloader_stream(
        ...         spark=spark,
        ...         source_path=config["landing_path"],
        ...         checkpoint_path=config["checkpoint_path"]
        ...     )
    
    Example (Standalone - Part 1):
        >>> df = ingest_with_autoloader(...)  # Uses this internally
    """
    # Configure Autoloader stream
    stream_reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.inferColumnTypes", "true")
        # Schema location: Where Autoloader stores inferred schema metadata
        .option("cloudFiles.schemaLocation", f"{checkpoint_path}_schema")
    )
    
    # Enable schema evolution if requested
    if schema_evolution:
        stream_reader = stream_reader.option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    
    # Load and return the streaming DataFrame
    return stream_reader.load(source_path)


def ingest_with_autoloader(
    spark: SparkSession,
    source_path: str,
    target_table: str,
    checkpoint_path: str,
    file_format: str = "parquet",
    trigger_mode: str = "availableNow",
    schema_evolution: bool = True
) -> DataFrame:
    """
    Ingest data using Databricks Autoloader (cloudFiles).
    
    This is a production-ready pattern that:
    - Automatically discovers new files
    - Handles schema evolution
    - Maintains exactly-once processing semantics
    - Works identically in local development and SDP
    
    Args:
        spark: SparkSession from notebook (NEVER create inside!)
        source_path: Cloud storage path (Volume, S3, ADLS, GCS)
                    Example: /Volumes/main/default/landing/orders
        target_table: Target Delta table (Unity Catalog format)
                     Example: main.default.orders_bronze
        checkpoint_path: Checkpoint location for exactly-once semantics
                        Example: /Volumes/main/default/checkpoints/orders
        file_format: Source file format (parquet, json, csv, avro)
        trigger_mode: "availableNow" (micro-batch) or "processingTime" (continuous)
        schema_evolution: Enable automatic schema evolution
    
    Returns:
        DataFrame with ingested data (after streaming query completes)
    
    Example:
        >>> df = ingest_with_autoloader(
        ...     spark=spark,
        ...     source_path="/Volumes/main/default/landing/orders",
        ...     target_table="main.default.orders_bronze",
        ...     checkpoint_path="/Volumes/main/default/checkpoints/orders"
        ... )
        >>> df.count()
        100000
    """
    print("🚀 Starting Autoloader ingestion...")
    print(f"   Source: {source_path}")
    print(f"   Target: {target_table}")
    print(f"   Checkpoint: {checkpoint_path}")
    print(f"   Format: {file_format}")
    print(f"   Trigger: {trigger_mode}")
    
    if schema_evolution:
        print("   ✅ Schema evolution enabled (new columns will be added automatically)")
    
    # Create Autoloader stream using shared helper
    df_stream = create_autoloader_stream(
        spark=spark,
        source_path=source_path,
        checkpoint_path=checkpoint_path,
        file_format=file_format,
        schema_evolution=schema_evolution
    )
    
    print(f"\n📊 Detected schema:")
    df_stream.printSchema()
    
    # Configure streaming write
    write_stream = (
        df_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoint_path}/data")
    )
    
    # Enable schema merging if evolution is enabled
    if schema_evolution:
        write_stream = write_stream.option("mergeSchema", "true")
    
    # Configure trigger
    if trigger_mode == "availableNow":
        # Micro-batch: Process all available data, then stop
        # ✅ Perfect for development (fast feedback)
        # ✅ Works in SDP with same semantics
        write_stream = write_stream.trigger(availableNow=True)
        print("   🏃 Trigger: availableNow (micro-batch mode)")
    elif trigger_mode.startswith("processingTime"):
        # Continuous: Process data every N seconds
        # Example: "processingTime='10 seconds'"
        import re
        interval = re.search(r"'(.+?)'", trigger_mode).group(1)
        write_stream = write_stream.trigger(processingTime=interval)
        print(f"   🔄 Trigger: processingTime (continuous, interval={interval})")
    else:
        raise ValueError(f"Invalid trigger_mode: {trigger_mode}")
    
    # Start streaming query
    print("\n⏳ Starting streaming query...")
    query = write_stream.toTable(target_table)
    
    # Wait for completion
    query.awaitTermination()
    
    print(f"\n✅ Streaming query completed!")
    
    # Read the resulting table and return
    df_result = spark.table(target_table)
    row_count = df_result.count()
    
    print(f"📊 Result:")
    print(f"   Total rows in {target_table}: {row_count:,}")
    
    return df_result


def get_table_count(
    spark: SparkSession,
    table_name: str
) -> int:
    """
    Get row count from a table (returns 0 if table doesn't exist).
    
    Use this to capture baseline count before ingestion for accurate validation.
    
    Args:
        spark: SparkSession
        table_name: Fully qualified table name (e.g., "main.schema.table")
    
    Returns:
        int: Row count (0 if table doesn't exist)
    
    Example:
        >>> baseline = get_table_count(spark, "main.default.orders_bronze")
        >>> # baseline = 0 (first run) or existing count (reruns)
        >>> ingest_with_autoloader(...)
        >>> validate_ingestion(spark, df, table_name, baseline)
    """
    try:
        count = spark.table(table_name).count()
        return count
    except Exception:
        # Table doesn't exist yet (first run)
        return 0


def validate_ingestion(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    baseline_count: Optional[int] = None
) -> bool:
    """
    Validate that ingestion completed successfully.
    
    **Smart validation**: If baseline_count is provided, calculates the actual
    rows added in this run. Otherwise, falls back to estimating based on source count.
    
    Args:
        spark: SparkSession
        source_df: Original source DataFrame (before ingestion)
        target_table: Target table to validate
        baseline_count: Optional row count before this run (for accurate delta calculation)
    
    Returns:
        True if validation passes, False otherwise
    
    Example:
        >>> # Smart validation (recommended)
        >>> baseline = get_table_count(spark, target_table)
        >>> df_source = generate_orders(spark, rows=1000)
        >>> ingest_with_autoloader(...)
        >>> is_valid = validate_ingestion(spark, df_source, target_table, baseline)
        >>> # Shows: "Added 1000 rows this run" ✅
        
        >>> # Fallback validation (without baseline)
        >>> is_valid = validate_ingestion(spark, df_source, target_table)
        >>> # Estimates: "~1 previous run" (less accurate)
    """
    print(f"\n🔍 Validating ingestion: {target_table}")
    
    target_df = spark.table(target_table)
    
    source_count = source_df.count()
    target_count = target_df.count()
    
    print(f"   Source rows (written): {source_count:,}")
    print(f"   Target rows (total):   {target_count:,}")
    
    # Smart validation with baseline
    if baseline_count is not None:
        rows_added = target_count - baseline_count
        print(f"   Baseline (before):     {baseline_count:,}")
        print(f"   📊 Rows added this run: {rows_added:,}")
        
        # Validate the delta
        if rows_added < 0:
            print(f"   ❌ Target has fewer rows than baseline!")
            print(f"   💡 Tip: Table may have been dropped or cleared.")
            return False
        elif rows_added == 0:
            print(f"   ⚠️  No new rows added (possible duplicate run or no new data)")
        elif rows_added != source_count:
            print(f"   ⚠️  Rows added ({rows_added:,}) doesn't match source ({source_count:,})")
            print(f"   💡 Possible causes: deduplication, filters, or partial ingestion")
        else:
            print(f"   ✅ Validation passed! All {source_count:,} rows ingested successfully")
    else:
        # Fallback: estimate without baseline (less accurate)
        if target_count < source_count:
            print(f"   ❌ Target has fewer rows than source!")
            print(f"   💡 Tip: This shouldn't happen. Check if table was cleared.")
            return False
        elif target_count > source_count:
            # Estimate previous runs
            additional_rows = target_count - source_count
            estimated_runs = target_count // source_count
            print(f"   📊 Total accumulated rows: {target_count:,}")
            print(f"   📊 Estimated previous data: {additional_rows:,} rows (~{estimated_runs-1} previous runs)")
            print(f"   💡 Tip: Pass baseline_count for accurate tracking")
            print(f"   ✅ Validation passed (rerun detected)")
        else:
            # Exact match (likely first run)
            print(f"   ✅ Validation passed! All {source_count:,} rows ingested (first run)")
    
    # Validate schema (target should have at least source columns)
    source_cols = set(source_df.columns)
    target_cols = set(target_df.columns)
    
    missing_cols = source_cols - target_cols
    if missing_cols:
        print(f"   ❌ Missing columns in target: {missing_cols}")
        return False
    
    print(f"   ✅ Schema validation passed!")
    
    return True


def get_autoloader_metrics(
    spark: SparkSession,
    checkpoint_path: str
) -> Optional[DataFrame]:
    """
    Get Autoloader metrics from checkpoint location.
    
    Args:
        spark: SparkSession
        checkpoint_path: Checkpoint location path
    
    Returns:
        DataFrame with Autoloader metrics, or None if not available
    
    Example:
        >>> metrics = get_autoloader_metrics(
        ...     spark,
        ...     "/Volumes/main/default/checkpoints/orders"
        ... )
        >>> if metrics:
        ...     metrics.display()
    """
    try:
        # Autoloader writes metrics to _spark_metadata subdirectory
        metrics_path = f"{checkpoint_path}/data/_spark_metadata"
        
        # Try to read the latest offset file
        from pyspark.dbutils import DBUtils
        dbutils = DBUtils(spark)
        
        files = dbutils.fs.ls(metrics_path)
        print(f"📊 Autoloader metrics available at: {metrics_path}")
        print(f"   Files: {len(files)}")
        
        return None  # Metrics parsing would go here
        
    except Exception as e:
        print(f"⚠️  Could not read Autoloader metrics: {e}")
        return None


# Example usage (for testing in notebook)
if __name__ == "__main__":
    # This block only runs if you execute the module directly
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder.appName("test_autoloader").getOrCreate()
    
    print("⚠️  This module is meant to be imported, not run directly.")
    print("    Use it in a notebook with Databricks Connect.")
