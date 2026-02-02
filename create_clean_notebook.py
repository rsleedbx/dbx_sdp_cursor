#!/usr/bin/env python3
"""
Create a clean, properly sequenced orders_pipeline.ipynb
"""
import json

# Define all cells in the correct order
cells = [
    # Cell 0: Title
    {"type": "markdown", "source": """# Part 1: Local Autoloader Development

> **Fast iteration, AI-assisted debugging, instant feedback**

This notebook demonstrates:
1. ✅ Connecting to Databricks Serverless from local Cursor IDE
2. ✅ Generating synthetic data with `dbldatagen`
3. ✅ Ingesting with Autoloader into Delta tables
4. ✅ Testing Silver/Gold transformations locally
5. ✅ Production patterns: passing `spark`/`dbutils` to modules
6. ✅ Fast debugging loop with AI assistance

**Key Insight**: Debug here locally, deploy to SDP (Part 2) with minimal changes!"""},
    
    # Cell 1: Verify Connection (markdown)
    {"type": "markdown", "source": """## 🔌 Cell 1: Verify Databricks Connection

With the Databricks extension in Cursor, `spark` and `dbutils` are automatically available - no manual setup required!

**Pattern**: Just like in Databricks workspace notebooks, these objects are already available. Pass them to helper modules as needed."""},
    
    # Cell 1: Verify Connection (code)
    {"type": "code", "source": """# Verify spark and dbutils are available (automatically provided by Databricks extension)
print(f"spark: {spark}")
print(f"dbutils: {dbutils}")

# Verify connection
print("\\n✅ Connected to Databricks!")
print(f"   Spark Version: {spark.version}")
print(f"   Catalog: {spark.sql('SELECT current_catalog()').collect()[0][0]}")
print(f"   Schema: {spark.sql('SELECT current_schema()').collect()[0][0]}")"""},
    
    # Cell 2: Install Dependencies (markdown)
    {"type": "markdown", "source": """## 📦 Cell 2: Install Dependencies

Install `dbldatagen` for synthetic data generation and enable autoreload.

**Autoreload**: Automatically reloads helper modules when you make changes - no kernel restart needed!"""},
    
    # Cell 2: Install Dependencies (code)
    {"type": "code", "source": """%pip install dbldatagen jmespath pyparsing

# Enable autoreload for helper modules
%load_ext autoreload
%autoreload 2"""},
    
    # Cell 3: Generate Data (markdown)
    {"type": "markdown", "source": """## 🎲 Cell 3: Generate Synthetic Data

Use `dbldatagen` to create 100K synthetic orders.

**Pattern**: Import helper module, pass `spark` as parameter."""},
    
    # Cell 3: Generate Data (code)
    {"type": "code", "source": """from helpers.data_generator import generate_orders, write_orders_to_landing

# Generate 100K synthetic orders
# ✅ Pass spark from notebook (don't create in module!)
df_orders = generate_orders(
    spark=spark,
    rows=100_000,
    partitions=8,
    seed=42  # Reproducible data
)

print(f"\\n📊 Generated DataFrame:")
print(f"   Rows: {df_orders.count():,}")
# Note: .rdd.getNumPartitions() not available in Spark Connect

# Show sample
df_orders.show(10, truncate=False)"""},
    
    # Cell 4: Create Schema (markdown)
    {"type": "markdown", "source": """## 📁 Cell 4: Create User Schema & Volumes (Setup)

Create a user-specific schema and volumes to avoid conflicts in shared workspaces.

**Pattern**: Use your email to create an isolated namespace (e.g., `robert_lee_dbx_sdp_cursor`)."""},
    
    # Cell 4: Create Schema (code)
    {"type": "code", "source": """from databricks.sdk import WorkspaceClient

# Get current user and create schema name
w = WorkspaceClient()
my_email = w.current_user.me().user_name

# Create schema name: strip after @, replace . with _, add suffix
username = my_email.split('@')[0].replace('.', '_')
schema_name = f"{username}_dbx_sdp_cursor"

print(f"📧 User email: {my_email}")
print(f"📁 Schema name: {schema_name}")

# Create schema if it doesn't exist
spark.sql(f\"\"\"
    CREATE SCHEMA IF NOT EXISTS main.{schema_name}
    COMMENT 'Personal schema for {my_email}'
\"\"\")

# Create volume for landing zone (managed storage)
spark.sql(f\"\"\"
    CREATE VOLUME IF NOT EXISTS main.{schema_name}.landing
    COMMENT 'Landing zone for raw data ingestion'
\"\"\")

# Create volume for checkpoints
spark.sql(f\"\"\"
    CREATE VOLUME IF NOT EXISTS main.{schema_name}.checkpoints
    COMMENT 'Streaming checkpoints'
\"\"\")

print(f"\\n✅ Schema and volumes created successfully!")
spark.sql(f"SHOW VOLUMES IN main.{schema_name}").show(truncate=False)"""},
    
    # Cell 5: Landing Zone (markdown)
    {"type": "markdown", "source": """## 💾 Cell 5: Write to Landing Zone

Write synthetic orders to a Volume (simulating CDC source)."""},
    
    # Cell 5: Landing Zone (code)
    {"type": "code", "source": """# Configuration
# Use dynamic schema name from Cell 4
LANDING_PATH = f"/Volumes/main/{schema_name}/landing/orders"

# Write to landing zone
write_orders_to_landing(
    df=df_orders,
    landing_path=LANDING_PATH,
    mode="overwrite"  # Change to "append" for incremental writes
)

# Verify files written
files = dbutils.fs.ls(LANDING_PATH)
print(f"\\n📁 Files in landing zone:")
for file in files[:5]:  # Show first 5 files
    print(f"   {file.name} ({file.size:,} bytes)")"""},
    
    # Cell 6: Autoloader (markdown)
    {"type": "markdown", "source": """## 🚀 Cell 6: Ingest with Autoloader

This is the **core ingestion logic** that will be reused in SDP (Part 2).

**Pattern**: Same function works locally and in SDP!"""},
    
    # Cell 6: Autoloader (code)
    {"type": "code", "source": """from helpers.autoloader_ingest import ingest_with_autoloader

# Configuration - use dynamic schema name from Cell 4
TARGET_TABLE = f"main.{schema_name}.orders_bronze"
CHECKPOINT_PATH = f"/Volumes/main/{schema_name}/checkpoints/orders"

# Ingest with Autoloader
# ✅ Pass spark from notebook (don't create in module!)
df_bronze = ingest_with_autoloader(
    spark=spark,
    source_path=LANDING_PATH,
    target_table=TARGET_TABLE,
    checkpoint_path=CHECKPOINT_PATH,
    file_format="parquet",
    trigger_mode="availableNow",  # Micro-batch for fast iteration
    schema_evolution=True
)

print(f"\\n✅ Ingestion complete!")
print(f"   Target table: {TARGET_TABLE}")
print(f"   Total rows: {df_bronze.count():,}")"""},
    
    # Cell 7: Validate (markdown)
    {"type": "markdown", "source": """## 🔍 Cell 7: Validate Ingestion

Compare source and target to ensure data integrity."""},
    
    # Cell 7: Validate (code)
    {"type": "code", "source": """from helpers.autoloader_ingest import validate_ingestion

# Validate ingestion
is_valid = validate_ingestion(
    spark=spark,
    source_df=df_orders,
    target_table=TARGET_TABLE
)

if is_valid:
    print("\\n✅ Validation passed! Data ingestion successful.")
else:
    print("\\n❌ Validation failed! Check logs above.")"""},
    
    # Cell 8: Query (markdown)
    {"type": "markdown", "source": """## 📊 Cell 8: Query Results

Explore the ingested data."""},
    
    # Cell 8: Query (code)
    {"type": "code", "source": """# Query the bronze table
df_result = spark.table(TARGET_TABLE)

print("📊 Bronze Table Statistics:")
print(f"   Total rows: {df_result.count():,}")
print(f"\\nSchema:")
df_result.printSchema()

print("\\nSample data:")
df_result.show(10, truncate=False)

# Aggregate by product
print("\\n📈 Orders by Product:")
df_result.groupBy("product", "status").count().orderBy("product", "status").show()"""},
    
    # Cell 9: Silver (markdown)
    {"type": "markdown", "source": """## 🥈 Cell 9: Silver Transformations (Test DLT Logic!)

**⚠️ PREREQUISITES**: Run Cells 1-8 first to create data and Bronze table!

**🎯 CRITICAL**: Test the SAME transformations that will be used in DLT!

This cell implements:
- Data quality filtering (same rules as `@dlt.expect_or_drop`)
- Enrichment columns (processed_at, date, business flags)
- Derived attributes (order_month, order_day_of_week)

✅ If this works here, it will work in DLT!
❌ If this fails here, fix it BEFORE deploying to DLT!"""},
    
    # Cell 9: Silver (code)
    {"type": "code", "source": """from helpers.silver_transformations import apply_silver_transformations, validate_silver_quality
from pyspark.sql import functions as F

# ============================================================================
# SILVER TRANSFORMATIONS (Using helper module - SAME code as DLT!)
# ============================================================================
# 🎯 KEY INSIGHT: This is the EXACT code that runs in orders_sdp_pipeline.py!
#    We're testing the actual production logic locally!

df_silver = apply_silver_transformations(df_bronze)

print(f"\\n🥈 Silver transformations applied!")
print(f"   Input (Bronze): {df_bronze.count():,} rows")
print(f"   Output (Silver): {df_silver.count():,} rows")
print(f"   Columns added: processed_at, date, is_high_value, order_value_category, order_month, order_day_of_week")

# Show sample with new columns
print(f"\\n📊 Sample Silver data:")
df_silver.select(
    "order_id", "customer_id", "product", "quantity", "status",
    "date", "is_high_value", "order_value_category", "order_month"
).show(10)

# Data quality validation using helper function
metrics = validate_silver_quality(df_silver)
print(f"\\n✅ Data quality validation:")
print(f"   Total rows: {metrics['total_rows']:,}")
print(f"   Invalid rows: {metrics['invalid_rows']} (should be 0)")
print(f"   Quality score: {metrics['quality_score']:.2f}%")

# Save Silver table for Gold aggregations
SILVER_TABLE = f"main.{schema_name}.orders_silver"
df_silver.write.mode("overwrite").saveAsTable(SILVER_TABLE)
print(f"💾 Silver table saved: {SILVER_TABLE}")"""},
    
    # Cell 10: Gold (markdown)
    {"type": "markdown", "source": """## 🥇 Cell 10: Gold Aggregations (Test DLT Logic!)

**⚠️ PREREQUISITES**: Run Cell 9 (Silver transformations) first!

**🎯 CRITICAL**: Test the SAME aggregations that will be used in DLT Gold layer!

This cell implements:
- Daily order summaries (same as `orders_gold_summary` in DLT)
- Customer summaries (same as `orders_gold_customer_summary` in DLT)

✅ If aggregations work here, they'll work in DLT!
✅ You can verify the business logic output before deploying!"""},
    
    # Cell 10: Gold (code)
    {"type": "code", "source": """from helpers.gold_aggregations import create_daily_summary, create_customer_summary

# ============================================================================
# GOLD LAYER: Using helper modules (SAME code as DLT!)
# ============================================================================
# 🎯 KEY INSIGHT: These are the EXACT functions that run in orders_sdp_pipeline.py!
#    We're testing the actual production aggregation logic locally!

df_gold_summary = create_daily_summary(df_silver)

print(f"\\n🥇 Gold Summary aggregations:")
print(f"   Total summary rows: {df_gold_summary.count():,}")
df_gold_summary.show(20, truncate=False)

# Save Gold Summary table
GOLD_SUMMARY_TABLE = f"main.{schema_name}.orders_gold_summary"
df_gold_summary.write.mode("overwrite").saveAsTable(GOLD_SUMMARY_TABLE)
print(f"💾 Gold summary saved: {GOLD_SUMMARY_TABLE}")

# ============================================================================
# GOLD LAYER: Customer Summary
# ============================================================================

df_gold_customer = create_customer_summary(df_silver)

print(f"\\n🥇 Gold Customer aggregations:")
print(f"   Total customers: {df_gold_customer.count():,}")
df_gold_customer.orderBy(F.desc("total_orders")).show(20, truncate=False)

# Save Gold Customer table
GOLD_CUSTOMER_TABLE = f"main.{schema_name}.orders_gold_customer_summary"
df_gold_customer.write.mode("overwrite").saveAsTable(GOLD_CUSTOMER_TABLE)
print(f"💾 Gold customer summary saved: {GOLD_CUSTOMER_TABLE}")

# ============================================================================
# Summary of all layers
# ============================================================================
print(f"\\n📊 Medallion Architecture Complete!")
print(f"   🥉 Bronze: {df_bronze.count():,} rows → {TARGET_TABLE}")
print(f"   🥈 Silver: {df_silver.count():,} rows → {SILVER_TABLE}")
print(f"   🥇 Gold Summary: {df_gold_summary.count():,} rows → {GOLD_SUMMARY_TABLE}")
print(f"   🥇 Gold Customer: {df_gold_customer.count():,} rows → {GOLD_CUSTOMER_TABLE}")
print(f"\\n✅ All transformations tested locally using ACTUAL production code!")
print(f"✅ Ready to deploy to DLT with 100% confidence!")"""},
    
    # Cell 11: Metrics (markdown)
    {"type": "markdown", "source": """## 📊 Cell 11: Pipeline Metrics (Optional Monitoring)

**⚠️ PREREQUISITES**: Run Cell 9 (Silver transformations) first!

**🎯 Test pipeline monitoring metrics** - same as `orders_pipeline_metrics` in DLT!

This creates time-windowed metrics for monitoring pipeline health."""},
    
    # Cell 11: Metrics (code)
    {"type": "code", "source": """from helpers.gold_aggregations import create_pipeline_metrics

# ============================================================================
# MONITORING: Pipeline metrics (optional but recommended)
# ============================================================================
# 🎯 Test monitoring metrics - same code as orders_pipeline_metrics in DLT!

df_metrics = create_pipeline_metrics(df_silver, window_duration="1 hour")

print(f"\\n📊 Pipeline Metrics:")
print(f"   Total metric windows: {df_metrics.count():,}")
df_metrics.show(20, truncate=False)

# Save metrics table (optional)
METRICS_TABLE = f"main.{schema_name}.orders_pipeline_metrics"
df_metrics.write.mode("overwrite").saveAsTable(METRICS_TABLE)
print(f"💾 Pipeline metrics saved: {METRICS_TABLE}")

print(f"\\n✅ Monitoring metrics tested!")
print(f"   Use this for: alerting, anomaly detection, SLA tracking")"""},
    
    # Cell 12: Incremental (markdown)
    {"type": "markdown", "source": """## 🔄 Cell 12: Test Incremental Ingestion (Optional)

Simulate CDC by adding new data and re-ingesting."""},
    
    # Cell 12: Incremental (code)
    {"type": "code", "source": """# Generate NEW orders (different seed for different data)
df_new_orders = generate_orders(
    spark=spark,
    rows=10_000,  # Smaller batch
    seed=99  # Different seed = different data
)

# Append to landing zone
write_orders_to_landing(
    df=df_new_orders,
    landing_path=LANDING_PATH,
    mode="append"  # ← Append mode for incremental
)

# Re-run Autoloader (it will only process new files!)
df_bronze_updated = ingest_with_autoloader(
    spark=spark,
    source_path=LANDING_PATH,
    target_table=TARGET_TABLE,
    checkpoint_path=CHECKPOINT_PATH
)

print(f"\\n✅ Incremental ingestion complete!")
print(f"   New total rows: {df_bronze_updated.count():,}")
print(f"   Expected: {100_000 + 10_000:,}")"""},
    
    # Cell 13: Summary (markdown)
    {"type": "markdown", "source": """## 🎯 Cell 13: Summary

What we accomplished in Part 1 - **Full medallion architecture tested locally!**"""},
    
    # Cell 13: Summary (code)
    {"type": "code", "source": """print("🎉 Part 1 Complete - Full Medallion Architecture Tested!\\n")
print("What we achieved:")
print("  ✅ Connected to Databricks Serverless from local Cursor IDE")
print("  ✅ Generated 100K+ synthetic orders with dbldatagen")
print("  ✅ Wrote data to Volume landing zone")
print("  🥉 Bronze: Ingested with Autoloader into Delta table")
print("  🥈 Silver: Applied data quality filters & enrichment")
print("  🥇 Gold: Created business aggregations (daily & customer summaries)")
print("  📊 Metrics: Created pipeline monitoring metrics")
print("  ✅ Validated data integrity at every layer")
print("  ✅ Tested incremental ingestion")
print("\\n🚀 Next: Part 2 - Wrap this EXACT logic in @dlt.table decorators!")
print("   🎯 KEY INSIGHT: We tested ALL DLT logic locally first.")
print("   ✅ If it works here, it will work in DLT!")
print("   ✅ AI could see and fix errors here (not possible in DLT!)")"""},
]

# Create notebook structure
notebook = {
    "cells": [],
    "metadata": {
        "kernelspec": {
            "display_name": ".venv_3.11 (3.11.13)",
            "language": "python",
            "name": "python3"
        },
        "language_info": {
            "codemirror_mode": {
                "name": "ipython",
                "version": 3
            },
            "file_extension": ".py",
            "mimetype": "text/x-python",
            "name": "python",
            "nbconvert_exporter": "python",
            "pygments_lexer": "ipython3",
            "version": "3.11.13"
        }
    },
    "nbformat": 4,
    "nbformat_minor": 2
}

# Add cells
for cell in cells:
    cell_type = cell["type"]
    source_lines = [line + "\n" for line in cell["source"].split("\n")]
    # Remove trailing newline from last line
    if source_lines:
        source_lines[-1] = source_lines[-1].rstrip("\n")
    
    if cell_type == "markdown":
        notebook["cells"].append({
            "cell_type": "markdown",
            "metadata": {},
            "source": source_lines
        })
    else:  # code
        notebook["cells"].append({
            "cell_type": "code",
            "execution_count": None,
            "metadata": {},
            "outputs": [],
            "source": source_lines
        })

# Write notebook
output_path = "/Users/robert.lee/github/dbx_sdp_cursor/part1_autoloader/orders_pipeline.ipynb"
with open(output_path, "w") as f:
    json.dump(notebook, f, indent=2)

print(f"✅ Created clean notebook: {output_path}")
print(f"   Total cells: {len(notebook['cells'])}")
print(f"   Markdown cells: {sum(1 for c in notebook['cells'] if c['cell_type'] == 'markdown')}")
print(f"   Code cells: {sum(1 for c in notebook['cells'] if c['cell_type'] == 'code')}")
