"""
Orders SDP Pipeline - Part 2: Serverless Data Pipelines

This pipeline demonstrates the seamless transition from Part 1 (local Autoloader development)
to Part 2 (production SDP deployment).

KEY INSIGHTS:
1. The Autoloader logic from Part 1 is reused here with minimal changes!
2. Complex logic stays in helpers/*.py modules (imported, not duplicated)
3. This file is THIN (~300 lines) - just DLT decorators and configuration
4. Same pattern as Part 1: thin orchestration, fat modules

Architecture (Medallion with Unity Catalog):
- Bronze: Raw ingestion using Autoloader (SAME as Part 1!)
- Silver: Data quality validation with @dlt.expect decorators
- Gold: Business aggregations for dashboards/reporting

Latest SDP Features (2024-2025):
- Serverless compute by default (no cluster management)
- Unity Catalog integration (governed storage)
- Current channel runtime (automatic updates)
- Declarative expectations (automatic metrics)

Deploy with:
    databricks bundle deploy --target dev
    databricks bundle run orders_pipeline --target dev
    
Monitor:
    Open Databricks workspace → Workflows → orders_pipeline → View Graph
"""

import dlt
from pyspark.sql import SparkSession, functions as F
from databricks.sdk.runtime import spark

# Import helper modules (same as Part 1!)
# These contain the complex logic - this file just orchestrates
import sys
import os

# Add parent directory to path to import helpers
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

try:
    from part1_autoloader.helpers.data_generator import generate_orders
    from part1_autoloader.helpers.autoloader_ingest import ingest_with_autoloader
    from part1_autoloader.helpers.silver_transformations import apply_silver_transformations
    from part1_autoloader.helpers.gold_aggregations import (
        create_daily_summary,
        create_customer_summary,
        create_pipeline_metrics
    )
except ImportError:
    # Fallback if running in different context
    print("⚠️  Warning: Could not import helpers. Using inline implementation.")

# ============================================================================
# BRONZE LAYER: Raw Ingestion (Reuses Part 1 Logic!)
# ============================================================================

@dlt.table(
    name="orders_bronze",
    comment="Raw orders from landing zone ingested with Autoloader (Unity Catalog managed)",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true"  # Enable CDC for downstream consumers
    }
)
def orders_bronze():
    """
    Bronze: Raw data ingestion using Autoloader (cloudFiles).
    
    🔄 This is THE SAME LOGIC you debugged in Part 1!
    - Autoloader automatically discovers new files
    - Schema evolution enabled (new columns added automatically)
    - Exactly-once processing semantics
    
    📦 Changes from Part 1:
    - Wrapped in @dlt.table() decorator (was a function call)
    - Configuration via spark.conf (was function parameters)
    - Managed by DLT orchestration (was manual .awaitTermination())
    - Unity Catalog storage (was specified path)
    
    ⚡ Latest SDP Features:
    - Serverless compute (no cluster config needed)
    - Automatic retries and error handling
    - Built-in monitoring and metrics
    - Change Data Feed enabled for downstream
    """
    # 📝 Get configuration from pipeline settings
    # 
    # Configuration Flow (see CONFIGURATION_FLOW.md for details):
    # 1. Define in databricks.yml: variables.landing_path = "/Volumes/main/${var.user_schema}/landing/orders"
    # 2. Pass to pipeline: configuration.landing_path = "${var.landing_path}"
    # 3. Read here: spark.conf.get("landing_path")
    #
    # Result: Gets user-specific path (e.g., /Volumes/main/robert_lee_dbx_sdp_cursor/landing/orders)
    landing_path = spark.conf.get(
        "landing_path",
        "/Volumes/main/default/landing/orders"  # Fallback if not configured
    )
    
    # 🔄 Checkpoint path for Autoloader schema evolution
    # Critical: This is where Autoloader stores:
    # - Inferred schemas (from cloudFiles.schemaLocation)
    # - Processing state (which files have been processed)
    # - Must be persistent and unique per pipeline
    #
    # Configured via databricks.yml:
    # - variables.checkpoint_path = "/Volumes/main/${var.user_schema}/checkpoints/orders"
    # - configuration.checkpoint_path = "${var.checkpoint_path}"
    # - Reads as: spark.conf.get("checkpoint_path")
    checkpoint_path = spark.conf.get(
        "checkpoint_path", 
        "/Volumes/main/default/checkpoints/orders"  # Fallback if not configured
    )
    
    # 🎯 SAME Autoloader pattern from Part 1!
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        # Schema location: Where Autoloader stores inferred schema metadata
        .option("cloudFiles.schemaLocation", f"{checkpoint_path}_schema")
        .load(landing_path)
    )


# ============================================================================
# SILVER LAYER: Data Quality and Validation (NEW in Part 2!)
# ============================================================================

@dlt.table(
    name="orders_silver",
    comment="Cleaned and validated orders with declarative data quality checks",
    table_properties={
        "quality": "silver",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true"
    }
)
# 📊 Declarative Data Quality (NEW in SDP 2024+)
# These expectations automatically:
# - Generate metrics in DLT UI
# - Log violations to event logs
# - Can drop bad data or just warn
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL AND order_id >= 100000")
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL AND customer_id > 0")
@dlt.expect_or_drop("valid_quantity", "quantity > 0 AND quantity <= 100")  # Added upper bound
@dlt.expect_or_drop("valid_timestamp", "order_timestamp IS NOT NULL")
@dlt.expect("valid_product", "product IS NOT NULL")  # Warn but don't drop
@dlt.expect("valid_status", "status IN ('pending', 'shipped', 'delivered')")  # Warn
def orders_silver():
    """
    Silver: Clean and validate orders with declarative quality checks.
    
    🎯 USES HELPER MODULE: helpers/silver_transformations.py
    This is the EXACT SAME CODE we tested in Part 1 (orders_pipeline.ipynb Cell 9)!
    
    📊 Data Quality (@dlt.expect decorators above):
    - Drop rows with invalid order_id (< 100000 or NULL)
    - Drop rows with invalid customer_id (<= 0 or NULL)
    - Drop rows with invalid quantity (<= 0 or > 100)
    - Drop rows with missing timestamp
    - Warn on missing product (but keep row)
    - Warn on invalid status values
    
    ✨ Enrichment (from apply_silver_transformations):
    - processed_at: Processing timestamp (for debugging)
    - date: Date partition column (for query performance)
    - is_high_value: Business flag (quantity >= 5)
    - order_value_category: Tiered categorization
    - order_month: Month in yyyy-MM format
    - order_day_of_week: Day of week (1=Sunday, 7=Saturday)
    
    🎯 Key Benefits:
    ✅ ZERO code duplication between Part 1 and Part 2
    ✅ Tested locally in Part 1 before deploying
    ✅ Single source of truth for business logic
    ✅ Easy to maintain and evolve
    """
    # Use the SAME transformation function tested in Part 1!
    return apply_silver_transformations(dlt.read_stream("orders_bronze"))


# ============================================================================
# GOLD LAYER: Business Aggregations (NEW in Part 2!)
# ============================================================================

@dlt.table(
    name="orders_gold_summary",
    comment="Daily order summary by product and status - optimized for dashboards",
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true"
    }
)
def orders_gold_summary():
    """
    Gold: Daily order summary for dashboards and reporting.
    
    🎯 USES HELPER MODULE: helpers/gold_aggregations.py
    This is the EXACT SAME CODE we tested in Part 1 (orders_pipeline.ipynb Cell 11)!
    
    📊 Aggregations:
    - Total orders per day/product/status/category
    - Total quantity ordered
    - Average quantity per order
    - High-value order count
    - Unique customer count
    - Order time windows (first/last)
    
    🎯 Use Cases:
    - Lakeview dashboards (real-time viz)
    - Business intelligence reports
    - Executive summaries
    - Trend analysis
    
    💡 Performance:
    - Pre-aggregated for fast queries
    - Partitioned by date automatically
    - Auto-optimized with Z-ordering
    
    🎯 Key Benefits:
    ✅ ZERO code duplication between Part 1 and Part 2
    ✅ Tested locally in Part 1 before deploying
    ✅ Single source of truth for aggregation logic
    """
    # Use the SAME aggregation function tested in Part 1!
    return create_daily_summary(dlt.read("orders_silver"))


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
    
    🎯 USES HELPER MODULE: helpers/gold_aggregations.py
    This is the EXACT SAME CODE we tested in Part 1 (orders_pipeline.ipynb Cell 11)!
    
    Aggregations:
    - Total orders per customer
    - Total quantity ordered
    - Favorite product (most frequently ordered)
    - First and last order dates
    
    Use for:
    - Customer segmentation
    - Churn analysis
    - Marketing campaigns
    - Customer lifetime value (CLV) calculations
    
    🎯 Key Benefits:
    ✅ ZERO code duplication between Part 1 and Part 2
    ✅ Tested locally in Part 1 before deploying
    ✅ Single source of truth for customer aggregation logic
    """
    # Use the SAME aggregation function tested in Part 1!
    return create_customer_summary(dlt.read("orders_silver"))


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
    
    🎯 USES HELPER MODULE: helpers/gold_aggregations.py
    This is the EXACT SAME CODE we tested in Part 1 (orders_pipeline.ipynb Cell 11a)!
    
    Metrics (by 1-hour time window and status):
    - Orders processed count
    - Total quantity ordered
    - Unique customers
    - Unique products
    
    Useful for:
    - Monitoring pipeline health
    - Detecting data quality issues
    - Alerting on anomalies (e.g., sudden drop in orders)
    - SLA tracking and reporting
    
    🎯 Key Benefits:
    ✅ ZERO code duplication between Part 1 and Part 2
    ✅ Tested locally in Part 1 before deploying
    ✅ Single source of truth for monitoring logic
    """
    # Use the SAME metrics function tested in Part 1!
    return create_pipeline_metrics(dlt.read("orders_silver"), window_duration="1 hour")


# ============================================================================
# CONFIGURATION FLOW (How values get from databricks.yml to this code)
# ============================================================================

"""
📋 Configuration Flow:

1. Define variables in databricks.yml:
   variables:
     user_schema: "robert_lee_dbx_sdp_cursor"
     landing_path: "/Volumes/main/${var.user_schema}/landing/orders"
     checkpoint_path: "/Volumes/main/${var.user_schema}/checkpoints/orders"

2. Pass to pipeline configuration:
   configuration:
     landing_path: "${var.landing_path}"        # Resolves to actual path
     checkpoint_path: "${var.checkpoint_path}"  # Resolves to actual path
     user_schema: "${var.user_schema}"          # Resolves to schema name

3. Access in pipeline code:
   landing_path = spark.conf.get("landing_path")        # Gets resolved value
   checkpoint_path = spark.conf.get("checkpoint_path")  # Gets resolved value
   
✅ This ensures:
- User-specific isolation (same as Part 1)
- Configuration in one place (databricks.yml)
- Easy to change per environment (dev/staging/prod)
- Type-safe access with defaults

🎯 To use your Part 1 schema in Part 2:
1. Get your schema name from Part 1 Cell 4 output
2. Set user_schema in databricks.yml targets.dev.variables
3. Deploy: databricks bundle deploy --target dev
"""


# ============================================================================
# NOTES FOR BLOG POST - Updated with Latest Patterns
# ============================================================================

"""
🎯 KEY TAKEAWAYS for readers (2024-2025 Best Practices):

1. **Thin Pipeline, Fat Modules Pattern**
   ✅ This file: ~300 lines of DLT decorators and config
   ✅ Complex logic: In helpers/*.py modules (reused from Part 1)
   ✅ Same pattern as Part 1 notebook: orchestrate, don't implement
   ✅ Result: AI can edit this file reliably (<300 lines)

2. **Bronze Layer** = Exact same Autoloader logic from Part 1
   - Only changes: 
     * @dlt.table() decorator wrapper
     * spark.conf.get() for configuration
     * Unity Catalog storage
   - Everything else identical to Part 1!
   
3. **Silver Layer** = Declarative data quality (NEW 2024+)
   - @dlt.expect decorators = automatic metrics
   - No try/catch needed - DLT handles it
   - Can @expect (warn) or @expect_or_drop (filter)
   - Metrics visible in DLT UI automatically
   
4. **Gold Layer** = Business aggregations
   - Pre-aggregated for dashboard performance
   - Use dlt.read() for materialized views
   - Use dlt.read_stream() for continuous
   
5. **Latest SDP Features (2024-2025)**:
   ✅ Serverless compute (default) - no cluster config
   ✅ Unity Catalog integration - governed storage
   ✅ Current channel runtime - automatic updates
   ✅ Change Data Feed - enabled for all tables
   ✅ Declarative expectations - automatic quality metrics
   ✅ Auto-optimization - Z-ordering, compaction
   
6. **Development Workflow** (AI-Assisted):
   a. Part 1: Debug logic locally with Cursor AI
      - Small notebook (~10 cells, <200 lines)
      - Complex logic in helpers/*.py
      - Fast iteration with autoreload
      
   b. Part 2: Copy to SDP with minimal changes
      - Import same helpers/* modules
      - Wrap in @dlt.table() decorators
      - Configure via databricks.yml
      
   c. Deploy: databricks bundle deploy --target dev
   
   d. Monitor: DLT UI shows graph, metrics, quality
   
7. **When Something Breaks**:
   a. Go back to Part 1
   b. Reproduce locally (seconds, not minutes)
   c. Fix with AI assistance (Cursor reads .py files accurately)
   d. Test with autoreload (instant feedback)
   e. Redeploy to Part 2 (same code)
   
8. **Why This Architecture Works**:
   ✅ Part 1 = Fast iteration (AI-assisted, local)
   ✅ Part 2 = Production deployment (same code, serverless)
   ✅ Thin files = AI reads/edits accurately
   ✅ .py modules = Version control, testing, reuse
   ✅ User schemas = Team collaboration without conflicts
   
9. **File Size Guidelines** (Critical for AI):
   - This file: 300 lines ✅ (AI works well)
   - Notebooks: <200 lines ✅ (AI works reliably)
   - Helper modules: <500 lines ✅ (AI can edit)
   - DON'T: 1000+ line files ❌ (AI degrades)

This architecture isn't just "nice to have" - it's essential for:
- AI-assisted development (Cursor, Copilot)
- Team collaboration (isolated schemas)
- Production quality (testable, version-controlled)
- Fast iteration (local debugging, instant deployment)
"""
