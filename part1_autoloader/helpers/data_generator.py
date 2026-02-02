"""
Data Generator Helper - Part 1

Generates synthetic order data using dbldatagen.

KEY PATTERN: Always accept `spark` as a parameter (never create it inside the module).
This allows:
- Use in notebooks (where spark is already created)
- Use in SDP/DLT (where spark is provided by the platform)
- Easy testing and mocking
"""

from typing import Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import IntegerType, StringType, TimestampType


def generate_orders(
    spark: SparkSession,
    rows: int = 100_000,
    partitions: int = 8,
    seed: Optional[int] = 42
) -> DataFrame:
    """
    Generate synthetic order data using dbldatagen.
    
    Args:
        spark: SparkSession from notebook (NEVER create inside!)
        rows: Number of rows to generate
        partitions: Number of partitions for parallelism
        seed: Random seed for reproducibility (None = random each time)
    
    Returns:
        DataFrame with synthetic order data
    
    Schema:
        - id: BIGINT (auto-incrementing)
        - order_id: INT (6-digit order ID, e.g., 123456)
        - customer_id: INT (customer ID 1-10000)
        - product: STRING (Widget-A, Widget-B, Gadget-X, Gadget-Y)
        - quantity: INT (1-10)
        - status: STRING (pending, shipped, delivered)
        - order_timestamp: TIMESTAMP (2024-01-01 to 2024-12-31)
    
    Example:
        >>> df = generate_orders(spark, rows=1000)
        >>> df.count()
        1000
        >>> df.show(5)
    """
    # Import here to avoid issues if dbldatagen not installed
    try:
        import dbldatagen as dg
    except ImportError:
        raise ImportError(
            "dbldatagen not installed. Run: %pip install dbldatagen"
        )
    
    print(f"🎲 Generating {rows:,} synthetic orders...")
    
    # Build data generator specification
    spec = (
        dg.DataGenerator(
            spark,
            name="synthetic_orders",
            rows=rows,
            partitions=partitions,
            seedColumnName="id"  # Use id column as seed base
        )
        .withIdOutput()  # Auto-incrementing id column
        
        # Order ID: 6-digit number (100000-999999)
        .withColumn(
            "order_id",
            IntegerType(),
            minValue=100000,
            maxValue=999999,
            random=True,
            uniqueValues=rows  # Ensure uniqueness
        )
        
        # Customer ID: 1-10000 (simulates 10K customers)
        .withColumn(
            "customer_id",
            IntegerType(),
            minValue=1,
            maxValue=10000,
            random=True
        )
        
        # Product: 4 products with different weights
        # Widget-A (50%), Widget-B (30%), Gadget-X (15%), Gadget-Y (5%)
        .withColumn(
            "product",
            StringType(),
            values=["Widget-A", "Widget-B", "Gadget-X", "Gadget-Y"],
            weights=[50, 30, 15, 5],
            random=True
        )
        
        # Quantity: 1-10 items per order
        .withColumn(
            "quantity",
            IntegerType(),
            minValue=1,
            maxValue=10,
            random=True
        )
        
        # Status: pending (20%), shipped (50%), delivered (30%)
        .withColumn(
            "status",
            StringType(),
            values=["pending", "shipped", "delivered"],
            weights=[2, 5, 3],
            random=True
        )
        
        # Order timestamp: Random timestamp in 2024
        .withColumn(
            "order_timestamp",
            TimestampType(),
            begin="2024-01-01 00:00:00",
            end="2024-12-31 23:59:59",
            random=True
        )
    )
    
    # Optional: Set seed for reproducibility
    if seed is not None:
        spec = spec.withSeed(seed)
    
    # Build and return DataFrame
    df = spec.build()
    
    row_count = df.count()
    print(f"✅ Generated {row_count:,} orders")
    
    # Show sample
    print("\n📊 Sample data:")
    df.show(5, truncate=False)
    
    return df


def write_orders_to_landing(
    df: DataFrame,
    landing_path: str,
    mode: str = "overwrite"
) -> None:
    """
    Write generated orders to landing zone (Volume or cloud storage).
    
    Args:
        df: DataFrame with order data
        landing_path: Path to landing zone (e.g., /Volumes/main/default/landing/orders)
        mode: Write mode ("overwrite", "append", "error", "ignore")
    
    Example:
        >>> df = generate_orders(spark, rows=1000)
        >>> write_orders_to_landing(df, "/Volumes/main/default/landing/orders")
    """
    print(f"💾 Writing {df.count():,} orders to: {landing_path}")
    print(f"   Mode: {mode}")
    
    df.write.mode(mode).format("parquet").save(landing_path)
    
    print(f"✅ Successfully written to {landing_path}")


# Example usage (for testing in notebook)
if __name__ == "__main__":
    # This block only runs if you execute the module directly
    # Not when imported from notebook
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder.appName("test_data_generator").getOrCreate()
    
    df = generate_orders(spark, rows=1000)
    print(f"\nGenerated {df.count()} rows")
    print("\nSchema:")
    df.printSchema()
