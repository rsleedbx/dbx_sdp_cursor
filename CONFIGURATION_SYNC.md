# Configuration Sync Guide

> **Seamless configuration between Part 1 (local) and Part 2 (production)**

## 🎯 The Problem

**Before**: Manual configuration sync between Part 1 and Part 2:

```python
# Part 1: Manually derive schema
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
my_email = w.current_user.me().user_name
username = my_email.split("@")[0].replace(".", "_")
schema_name = f"{username}_dbx_sdp_cursor"  # robert_lee_dbx_sdp_cursor
```

```yaml
# Part 2: Manually set in databricks.yml
variables:
  user_schema:
    default: "robert_lee_dbx_sdp_cursor"  # ❌ Must match Part 1!
```

**Issue**: No automatic sync! If user email changes or you work on different machine, configuration breaks.

---

## ✅ The Solution: Shared Configuration Module

**New**: `helpers/config.py` - Single source of truth for BOTH parts!

**🎉 Fully Automated Setup!**

The configuration is now **100% automatic**! When you run Part 1 notebook:

1. **Cell 4**: Creates your schema and volumes
2. **Cell 4.5** (NEW!): Automatically updates `part2_sdp/databricks.yml`

No manual copying! No manual configuration! Just run the notebook! ✅

```yaml
targets:
  dev:
    variables:
      user_schema: "robert_lee_dbx_sdp_cursor"  # ← Auto-updated by Cell 4.5!
```

**How it works**:
1. Run Part 1, Cell 4 → `get_config()` derives: `robert_lee_dbx_sdp_cursor`
2. Run Cell 4.5 → Automatically writes schema to `part2_sdp/databricks.yml`
3. Everything else (15+ paths, tables) auto-derives! ✅

**Result**: **100% automated configuration** - no manual steps!

```python
# helpers/config.py
from helpers.config import get_config

config = get_config(spark)
# Returns:
# {
#   "user_email": "robert.lee@databricks.com",
#   "catalog": "main",
#   "schema_name": "robert_lee_dbx_sdp_cursor",
#   "landing_path": "/Volumes/main/robert_lee_dbx_sdp_cursor/landing/orders",
#   "bronze_table": "main.robert_lee_dbx_sdp_cursor.orders_bronze",
#   ... (all configuration)
# }
```

---

## 📝 Migration: Part 1 Notebook

### **Cell 4: Setup (BEFORE)**

```python
from databricks.sdk import WorkspaceClient

# Get current user and create schema name
w = WorkspaceClient()
my_email = w.current_user.me().user_name

# Create schema name: strip after @, replace . with _, add suffix
username = my_email.split("@")[0].replace(".", "_")
schema_name = f"{username}_dbx_sdp_cursor"

print(f"📧 User email: {my_email}")
print(f"📁 Schema name: {schema_name}")

# Create schema if it doesn't exist
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS main.{schema_name}
    COMMENT 'Personal schema for {my_email}'
""")

# Create volumes...
```

### **Cell 4: Setup (AFTER - Clean & Simple!) ✨**

```python
from helpers.config import get_config, create_schema_and_volumes, print_config

# Get unified configuration (used in Part 1 AND Part 2!)
config = get_config(spark)

# Show configuration
print_config(config)

# Create schema and volumes (Part 1 only)
create_schema_and_volumes(spark, config)

# Extract commonly used values
schema_name = config["schema_name"]  # For backward compatibility
```

**Benefits**:
- ✅ Less code (3 lines vs 20+)
- ✅ Automatic user detection
- ✅ Same configuration as Part 2
- ✅ Easy to test and override

---

### **Cell 4.5: Auto-Configure Part 2 (NEW!) ✨**

```python
from helpers.config import update_bundle_config

# Auto-configure Part 2's databricks.yml
schema_name = config["schema_name"]
update_bundle_config(schema_name, target="dev")
```

**What it does**:
- ✅ Reads your schema name from Cell 4's config
- ✅ Automatically updates `part2_sdp/databricks.yml`
- ✅ Ensures Part 1 and Part 2 use the same schema
- ✅ No manual copying or editing required!

**Before** (Manual):
1. Run Cell 4 → See schema in output
2. Copy "robert_lee_dbx_sdp_cursor"
3. Open `part2_sdp/databricks.yml`
4. Find `user_schema:` line
5. Paste value
6. Save file

**After** (Automated):
1. Run Cell 4 → Creates schema
2. Run Cell 4.5 → ✅ Auto-updates databricks.yml
3. Done!

**The `update_bundle_config()` function** (from `helpers/config.py`):
- Safely updates only the `user_schema` value
- Preserves all comments and formatting
- Validates file exists before writing
- Shows helpful error messages if something goes wrong
- Can target different environments: `update_bundle_config(schema, target="staging")`

---

### **Other Cells: Use Config Values**

**BEFORE**:
```python
# Cell 5: Generate data
LANDING_PATH = f"/Volumes/main/{schema_name}/landing/orders"

# Cell 6: Ingest
TARGET_TABLE = f"main.{schema_name}.orders_bronze"
CHECKPOINT_PATH = f"/Volumes/main/{schema_name}/checkpoints/orders"

# Cell 9: Silver
SILVER_TABLE = f"main.{schema_name}.orders_silver"
```

**AFTER** ✨:
```python
# Cell 5: Generate data
LANDING_PATH = config["landing_path"]

# Cell 6: Ingest
TARGET_TABLE = config["bronze_table"]
CHECKPOINT_PATH = config["checkpoint_path"]

# Cell 9: Silver
SILVER_TABLE = config["silver_table"]
```

**Even better - Use config directly**:
```python
# No need for intermediate variables!
df_silver.write.saveAsTable(config["silver_table"])
```

---

## 📝 Migration: Part 2 DLT Pipeline

### **orders_sdp_pipeline.py (BEFORE)**

```python
# Read configuration from spark.conf (set by databricks.yml)
landing_path = spark.conf.get(
    "landing_path",
    "/Volumes/main/default/landing/orders"  # Fallback
)

checkpoint_path = spark.conf.get(
    "checkpoint_path", 
    "/Volumes/main/default/checkpoints/orders"
)

@dlt.table(name="orders_bronze")
def orders_bronze():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(landing_path)  # Uses spark.conf value
        .option("cloudFiles.schemaLocation", checkpoint_path)
    )
```

### **orders_sdp_pipeline.py (AFTER) ✨**

```python
from part1_autoloader.helpers.config import get_config

# Get SAME configuration as Part 1!
config = get_config(spark)

@dlt.table(name="orders_bronze")
def orders_bronze():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load(config["landing_path"])  # Auto-derived from user!
        .option("cloudFiles.schemaLocation", config["checkpoint_path"])
    )
```

**Benefits**:
- ✅ Same code as Part 1 (truly shared logic!)
- ✅ No spark.conf.get() fallbacks needed
- ✅ Automatic user detection in DLT
- ✅ No manual databricks.yml sync

---

## 📝 Migration: databricks.yml

### **BEFORE (Manual Variables)**

```yaml
variables:
  user_schema:
    description: "User-specific schema (e.g., robert_lee_dbx_sdp_cursor)"
    default: "default"  # ❌ Must manually set!
  
  landing_path:
    description: "Path to landing zone with source data"
    default: "/Volumes/main/${var.user_schema}/landing/orders"
  
  checkpoint_path:
    description: "Path for Autoloader checkpoints"
    default: "/Volumes/main/${var.user_schema}/checkpoints/orders"

resources:
  pipelines:
    orders_pipeline:
      target: "${var.catalog}.${var.user_schema}"
      configuration:
        landing_path: "${var.landing_path}"
        checkpoint_path: "${var.checkpoint_path}"
        user_schema: "${var.user_schema}"
```

### **AFTER (Simplified) ✨**

```yaml
variables:
  catalog:
    description: "Unity Catalog name"
    default: "main"

resources:
  pipelines:
    orders_pipeline:
      catalog: "${var.catalog}"
      target: "${var.catalog}.${var.user_schema}"  # Auto-derived in code!
      
      # Configuration is now auto-derived by config.py!
      # No need to pass landing_path, checkpoint_path, etc.
```

**OR keep for override flexibility**:
```yaml
variables:
  catalog:
    default: "main"
  
  # Optional: Override schema (defaults to auto-derived)
  user_schema:
    default: ""  # Empty = auto-derive from user

resources:
  pipelines:
    orders_pipeline:
      catalog: "${var.catalog}"
      target: "${var.catalog}.${var.user_schema}"
      
      # Optional: Pass overrides to config
      configuration:
        catalog: "${var.catalog}"
        # user_schema: "${var.user_schema}"  # Uncomment to override
```

---

## 🎯 Usage Patterns

### **Pattern 1: Auto-Derive Everything (Recommended)**

```python
# Part 1 and Part 2: Identical!
from helpers.config import get_config

config = get_config(spark)
# ✅ Automatically uses current user
# ✅ Derives schema: robert_lee_dbx_sdp_cursor
# ✅ Builds all paths and table names
```

### **Pattern 2: Override Catalog**

```python
# Use different catalog (e.g., dev vs prod)
config = get_config(spark, catalog="dev_catalog")
```

### **Pattern 3: Override User (Testing)**

```python
# Test with different user
config = get_config(
    spark,
    user_email="test.user@databricks.com"
)
# ✅ Schema: test_user_dbx_sdp_cursor
```

### **Pattern 4: Custom Suffix**

```python
# Different project
config = get_config(
    spark,
    schema_suffix="my_project"
)
# ✅ Schema: robert_lee_my_project
```

---

## ✅ Benefits of Shared Configuration

### **1. Single Source of Truth**
- ✅ Same configuration logic in Part 1 and Part 2
- ✅ No manual syncing between notebook and databricks.yml
- ✅ Eliminates configuration drift

### **2. Automatic User Detection**
- ✅ Works for any user without changes
- ✅ Automatically creates user-specific schemas
- ✅ Perfect for multi-developer environments

### **3. Type-Safe Access**
- ✅ Dictionary keys are consistent
- ✅ No typos in path construction
- ✅ Easy to refactor

### **4. Easy Testing**
- ✅ Override any value for testing
- ✅ Test with different users/catalogs
- ✅ No need to mock spark.conf

### **5. Maintainability**
- ✅ Change schema pattern once, applies everywhere
- ✅ Add new config values in one place
- ✅ Clear documentation in config.py

---

## 🚀 Quick Start

### **Step 1: Update Part 1 Notebook**

Replace Cell 4 with:
```python
from helpers.config import get_config, create_schema_and_volumes, print_config

config = get_config(spark)
print_config(config)
create_schema_and_volumes(spark, config)

# For backward compatibility
schema_name = config["schema_name"]
```

Update other cells to use `config` dict:
```python
# Instead of: f"/Volumes/main/{schema_name}/landing/orders"
# Use:        config["landing_path"]

# Instead of: f"main.{schema_name}.orders_bronze"
# Use:        config["bronze_table"]
```

### **Step 2: Update Part 2 Pipeline**

Add import at top:
```python
from part1_autoloader.helpers.config import get_config

# Get configuration (replaces spark.conf.get calls)
config = get_config(spark)
```

Replace all spark.conf.get() calls:
```python
# Instead of: spark.conf.get("landing_path", "/Volumes/...")
# Use:        config["landing_path"]
```

### **Step 3: Simplify databricks.yml**

Remove manual variable definitions:
```yaml
# REMOVE:
# variables:
#   user_schema: ...
#   landing_path: ...
#   checkpoint_path: ...

# KEEP:
variables:
  catalog:
    default: "main"
```

### **Step 4: Test**

```bash
# Part 1: Run notebook
# ✅ Should auto-derive schema from your email

# Part 2: Deploy and run
cd part2_sdp
databricks bundle deploy --target dev
databricks bundle run orders_pipeline --target dev
# ✅ Should use same schema as Part 1!
```

---

## 🔍 Verification

### **Check Configuration Matches**

```python
# In Part 1 notebook:
from helpers.config import get_config, print_config
config = get_config(spark)
print_config(config)
```

Output:
```
📋 Configuration
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
User:       robert.lee@databricks.com
Catalog:    main
Schema:     robert_lee_dbx_sdp_cursor

📂 Paths:
Landing:    /Volumes/main/robert_lee_dbx_sdp_cursor/landing/orders
Checkpoint: /Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders

📊 Tables:
Bronze:     main.robert_lee_dbx_sdp_cursor.orders_bronze
Silver:     main.robert_lee_dbx_sdp_cursor.orders_silver
...
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
```

**This SAME configuration is used in Part 2!** 🎉

---

## 📚 For the Blog

### **Key Insight**

Configuration should be **code, not variables**!

**Old way** (manual sync):
```
Part 1: Derive schema in Python → robert_lee_dbx_sdp_cursor
Part 2: Copy to databricks.yml → user_schema: "robert_lee_dbx_sdp_cursor"
❌ If email changes, breaks!
❌ Manual sync required
❌ Error-prone
```

**New way** (code-based config):
```
helpers/config.py: def get_config(spark) → derives schema
Part 1: import config → auto-derived ✅
Part 2: import config → auto-derived ✅
✅ Always in sync
✅ Works for any user
✅ Single source of truth
```

### **Pattern Name**

**"Configuration as Code" Pattern**
- Configuration logic lives in code (config.py)
- Not in YAML files or environment variables
- Shared across local and production
- Type-safe and testable

### **Extends "Single Source of Truth"**

1. **Business Logic**: `helpers/silver_transformations.py`, `helpers/gold_aggregations.py`
2. **Configuration**: `helpers/config.py` ← NEW!
3. **Data Generation**: `helpers/data_generator.py`
4. **Ingestion**: `helpers/autoloader_ingest.py`

**Result**: Everything shared, nothing duplicated!

---

## 🎉 Summary

**What changed**:
- ✅ Created `helpers/config.py` with `get_config()`
- ✅ Part 1 uses `config = get_config(spark)`
- ✅ Part 2 uses `config = get_config(spark)`
- ✅ databricks.yml simplified (no manual variables)

**Benefits**:
- ✅ No manual configuration sync
- ✅ Works for any user automatically
- ✅ Same code in Part 1 and Part 2
- ✅ Easy to test and override
- ✅ True "Single Source of Truth"

**Try it**:
```bash
# Just run Part 1, then deploy Part 2
# Configuration automatically syncs! 🎉
```
