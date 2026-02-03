# Part 1: Local Development with Databricks Connect

> **Test Bronze → Silver → Gold layers locally with full AI assistance**

**📚 Part 1 of 4** in the AI-Assisted Databricks Development series

- [← Back to Overview](../README.md) - See all 4 parts and architectural patterns
- [Part 2: Production Deployment →](../part2_sdp/README.md) - Deploy this tested logic to DLT
- [Part 3: Patterns](../README.md#part-3-patterns-for-ai-assisted-development) - Architectural best practices
- [Part 4: Tips & Tricks →](../PART4_TIPS_AND_TRICKS.md) - Git workflows & notebook editing

---

## 🎯 What You'll Build in Part 1

By the end of this guide, you'll have:
- ✅ **15-cell notebook** that tests the complete medallion architecture locally
- ✅ **5 tables**: Bronze → Silver → 2 Gold summaries → Metrics
- ✅ **Shared helper modules** containing business logic
- ✅ **User-specific schema** (no conflicts with other developers)
- ✅ **100% tested code** ready for Part 2 deployment

**Key Steps:**
1. Generate synthetic order data with `dbldatagen`
2. Ingest with Autoloader into Bronze Delta tables
3. Apply Silver transformations (data quality + enrichment)
4. Create Gold aggregations (daily & customer summaries)
5. Generate pipeline monitoring metrics
6. **All running on Databricks Serverless compute from your local Cursor IDE**

**Why This Matters**: Every transformation you test here will work in production (Part 2) because you're using shared helper modules. AI can see errors and help fix them locally, which is impossible once deployed to DLT.

---

## 🏗️ Architecture

```
┌─────────────────┐
│ dbldatagen      │ Generate synthetic orders
│ (helpers/       │
│  data_generator)│
└────────┬────────┘
         │
         ↓ Write Parquet files
┌─────────────────┐
│ Volume          │ User-specific landing zone
│ /{schema_name}/ │ /Volumes/main/{username}_dbx_sdp_cursor/
│ landing/orders  │ landing/orders
└────────┬────────┘
         │
         ↓ Auto Loader reads
┌─────────────────┐
│ Autoloader      │ Stream ingest with schema evolution
│ (helpers/       │
│  autoloader_    │
│  ingest)        │
└────────┬────────┘
         │
         ↓ Write to Delta
┌─────────────────┐
│ Delta Table     │ main.{username}_dbx_sdp_cursor.orders_bronze
│ (Bronze Layer)  │
└─────────────────┘
```

**All orchestrated from**: `orders_pipeline.ipynb`

---

## ⚠️ IMPORTANT: Databricks Connect Configuration

**Read this BEFORE setting up Databricks Connect!**

The Databricks extension UI may create a root `databricks.yml` that syncs ALL project files (docs, backups, 26+ files!) to your workspace!

**📖 [Databricks Connect Setup Guide →](../DATABRICKS_CONNECT_SETUP.md)** - Read this first!

**Quick setup (correct way):**
```bash
# Use CLI authentication (no sync needed)
databricks auth login --host https://your-workspace.databricks.com

# Verify
databricks auth profiles  # Should show [DEFAULT]

# In notebook: spark and dbutils are auto-available!
```

**❌ Don't**: Use Databricks extension "Create Bundle" UI (creates wrong config)  
**✅ Do**: Use authentication only (CLI method above)

---

## 📋 Prerequisites Checklist

- ✅ Databricks CLI authenticated with OAuth (`databricks auth login`)
  - **See warning above** - use CLI, not UI setup!
- ✅ Python `.venv` created with correct version (3.10 or 3.11)
- ✅ Cursor IDE with Databricks extension installed
- ✅ Databricks extension configured for Serverless (NOT bundle sync!)
- ✅ Dependencies installed: `pip install -r requirements.txt`
  - **Note**: `databricks-connect` is NOT in requirements.txt (managed by extension)
  - Includes: `dbldatagen`, `jmespath`, `pyparsing` (explicitly listed)
- ✅ Unity Catalog access (schema and volumes created automatically in Cell 4)
- ✅ NO root `databricks.yml` file exists (see warning above!)

---

## 🚀 Step-by-Step Walkthrough

### 1. Open Notebook in Cursor
```bash
cd part1_autoloader
cursor orders_pipeline.ipynb
```

### 2. Connect to Databricks Serverless
The Databricks extension automatically provides:
- `spark` - pre-initialized and connected to Serverless compute
- `dbutils` - just like in workspace notebooks
- No manual session creation needed!

### 3. Run Cell-by-Cell
The notebook demonstrates:
- **Cell 1**: Verify `spark` and `dbutils` are available (auto-provided by Databricks extension)
- **Cell 2**: Install dependencies and enable autoreload
- **Cell 3**: Generate 100K synthetic orders with `dbldatagen`
- **Cell 4**: Create user-specific schema and volumes (prevents conflicts in shared workspaces)
- **Cell 5**: Write to landing zone (Volume)
- **Cell 6**: Ingest with Autoloader to Delta table
- **Cell 7**: Validate ingestion
- **Cell 8**: Query and analyze results

### 4. Iterate with AI
When you hit an error:
- ✅ AI can see the full stack trace
- ✅ AI can suggest fixes
- ✅ You can test immediately (seconds, not minutes)
- ✅ Full debugging tools available (breakpoints, variable inspection)

---

## 📂 Files in Part 1

### 🎯 **Architecture Philosophy: Thin Notebooks, Fat Modules**

This project follows the **"Notebook-Driven Development"** pattern - a best practice for production data engineering:

```
┌─────────────────────────────────────────────────────┐
│  orders_pipeline.ipynb (SMALL - 13 cells)           │
│  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━    │
│  • Orchestration only                               │
│  • Import from .py files                            │
│  • Pass spark/dbutils to functions                  │
│  • Test Bronze/Silver/Gold transformations          │
│  • Configure paths and parameters                   │
│  • Document the workflow                            │
│  🎯 TESTS FULL MEDALLION ARCHITECTURE LOCALLY!      │
└─────────────────────────────────────────────────────┘
                        ↓ imports
┌─────────────────────────────────────────────────────┐
│  helpers/*.py files (COMPLEX LOGIC)                 │
│  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━    │
│  • data_generator.py - Data generation logic        │
│  • autoloader_ingest.py - Streaming ingestion      │
│  • silver_transformations.py - Silver layer logic  │
│  • gold_aggregations.py - Gold layer logic         │
│  • Testable, version-controlled, reusable           │
│  🎯 USED IN BOTH PART 1 AND PART 2!                │
└─────────────────────────────────────────────────────┘
```

### **Why This Pattern?**

#### ✅ **Better AI/Cursor Experience**
- **Fact**: Cursor AI struggles with large files (degrades around 250+ lines)[¹]
- **Fact**: Cursor has known limitations with Jupyter notebooks[²]
- **Solution**: Small notebooks (~10 cells) work reliably with AI assistance
- **Benefit**: AI can read/edit .py files much more accurately than large .ipynb files

#### ✅ **Industry Best Practices**
- **Jupyter guideline**: "One notebook - one task"[³]
- **Databricks recommendation**: Extract reusable code into .py files[⁴]
- **Maintainability**: Small, focused notebooks are easier to understand and debug
- **Testability**: .py files can be unit tested; notebooks are harder to test

#### ✅ **Production-Ready Pattern**
- **Version control**: .py files diff cleanly in Git; notebooks are JSON (messy diffs)
- **CI/CD**: Can run tests on .py modules before deployment
- **Reusability**: Same .py logic works in notebooks, SDP, and other workflows
- **Collaboration**: Multiple developers can work on different .py files without merge conflicts

---

### `orders_pipeline.ipynb`
**Role**: Orchestration and documentation - **keep it small!**

Key pattern:
```python
# ✅ Notebook does: Import and orchestrate
from databricks.sdk import WorkspaceClient
from helpers.data_generator import generate_orders
from helpers.autoloader_ingest import ingest_with_autoloader

# Create user-specific schema (Cell 4)
w = WorkspaceClient()
my_email = w.current_user.me().user_name
username = my_email.split('@')[0].replace('.', '_')
schema_name = f"{username}_dbx_sdp_cursor"

# Generate data (Cell 3)
df_orders = generate_orders(spark=spark, rows=100_000)

# Ingest with Autoloader (Cell 6)
df_bronze = ingest_with_autoloader(
    spark=spark,
    source_path=f"/Volumes/main/{schema_name}/landing/orders",
    target_table=f"main.{schema_name}.orders_bronze",
    checkpoint_path=f"/Volumes/main/{schema_name}/checkpoints/orders"
)
```

**What belongs in notebooks:**
- ✅ Imports from helper modules
- ✅ Configuration (paths, parameters)
- ✅ Orchestration (calling functions in sequence)
- ✅ Documentation (markdown cells explaining the flow)
- ✅ Quick ad-hoc analysis and validation

**What does NOT belong in notebooks:**
- ❌ Complex business logic (move to .py files)
- ❌ Data transformations (move to .py files)
- ❌ Reusable functions (move to .py files)
- ❌ Hundreds of lines of code (split into modules)

---

### `helpers/data_generator.py`
**Role**: Complex data generation logic

**Why separate file?**
- ✅ **AI-friendly**: Cursor can edit .py files accurately (vs. large notebooks)
- ✅ **Reusable**: Import in any notebook or SDP pipeline
- ✅ **Testable**: Can write pytest tests for this module
- ✅ **Version control**: Clean Git diffs
- ✅ **IDE support**: Full autocomplete, type checking, refactoring tools
- ✅ **Autoreload**: Changes picked up instantly with `%autoreload 2`

**Pattern**: Accept `spark` as parameter, return DataFrame:
```python
def generate_orders(spark: SparkSession, rows: int = 100_000) -> DataFrame:
    """Generate synthetic orders - complex logic here, not in notebook!"""
    # ... 50+ lines of dbldatagen configuration
    return df
```

---

### `helpers/autoloader_ingest.py`
**Role**: Production-ready Autoloader ingestion logic

**Why separate file?**
- ✅ **Encapsulates complexity**: Autoloader has many configurations
- ✅ **Error handling**: Centralized validation and error messages
- ✅ **Easy to unit test**: Can test with mock DataFrames
- ✅ **Reusable in SDP**: Same code works in production pipelines (Part 2)
- ✅ **AI can refactor**: Cursor can improve this file without breaking notebooks
- ✅ **Pattern consistency**: Pass `spark` from caller, return result

**Pattern**: Modular, well-documented functions:
```python
def ingest_with_autoloader(
    spark: SparkSession,
    source_path: str,
    target_table: str,
    checkpoint_path: str
) -> DataFrame:
    """
    Ingest files with Autoloader - complex streaming logic here!
    All configuration and error handling in one place.
    """
    # ... 30+ lines of Autoloader configuration
    return df_bronze
```

---

### `helpers/silver_transformations.py`
**Role**: Silver layer transformation logic (data quality + enrichment)

**🎯 KEY BENEFIT: Used in BOTH Part 1 (testing) and Part 2 (production DLT)!**

**Why separate file?**
- ✅ **Single source of truth**: Business logic defined once, used everywhere
- ✅ **Test actual production code**: Part 1 tests the EXACT code that runs in DLT
- ✅ **Zero duplication**: No copy/paste between Part 1 and Part 2
- ✅ **Easy maintenance**: Change business rules in one place
- ✅ **AI can help**: Cursor can edit and improve .py files
- ✅ **Version controlled**: Track changes to business logic over time

**Pattern**: Pure transformations (DataFrame in, DataFrame out):
```python
def apply_silver_transformations(df: DataFrame) -> DataFrame:
    """
    Apply Silver layer transformations.
    Data quality filters + enrichment + business logic.
    """
    return (
        df
        # Data quality (same rules as @dlt.expect_or_drop)
        .filter("order_id IS NOT NULL AND order_id >= 100000")
        .filter("customer_id IS NOT NULL AND customer_id > 0")
        # Enrichment
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("is_high_value", F.when(F.col("quantity") >= 5, True).otherwise(False))
        # ... more transformations
    )
```

**Usage**:
- **Part 1**: `df_silver = apply_silver_transformations(df_bronze)`
- **Part 2**: `return apply_silver_transformations(dlt.read_stream("orders_bronze"))`

---

### `helpers/gold_aggregations.py`
**Role**: Gold layer aggregation logic (business metrics)

**🎯 KEY BENEFIT: Used in BOTH Part 1 (testing) and Part 2 (production DLT)!**

**Why separate file?**
- ✅ **Single source of truth**: Aggregation logic defined once
- ✅ **Test actual production code**: Part 1 tests the EXACT code that runs in DLT
- ✅ **Complex aggregations**: Window functions, joins, multi-step logic
- ✅ **Easy to iterate**: Change aggregations, test locally, deploy when ready
- ✅ **Reusable**: Same aggregations for batch and streaming
- ✅ **Documented**: Clear docstrings explain business logic

**Pattern**: Aggregation functions (Silver DataFrame in, Gold DataFrame out):
```python
def create_daily_summary(df_silver: DataFrame) -> DataFrame:
    """Create daily order summary aggregations."""
    return (
        df_silver
        .groupBy("date", "product", "status", "order_value_category")
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("quantity").alias("total_quantity"),
            F.countDistinct("customer_id").alias("unique_customers")
        )
    )

def create_customer_summary(df_silver: DataFrame) -> DataFrame:
    """Create customer-level aggregations with favorite product."""
    # ... complex window functions and joins ...
    return df_customer_summary

def create_pipeline_metrics(df_silver: DataFrame, window_duration: str = "1 hour") -> DataFrame:
    """Create pipeline monitoring metrics (hourly aggregations)."""
    return (
        df_silver
        .groupBy(F.window("processed_at", window_duration), "status")
        .agg(F.count("order_id").alias("orders_processed"), ...)
    )
```

**Usage**:
- **Part 1**: `df_gold = create_daily_summary(df_silver)`
- **Part 2**: `return create_daily_summary(dlt.read("orders_silver"))`
- **Monitoring**: `df_metrics = create_pipeline_metrics(df_silver)`

---

### 📊 **Size Guidelines**

Based on AI limitations and best practices:

| File Type | Recommended Size | Why |
|-----------|-----------------|-----|
| **Notebooks** | **< 20 cells** | Cursor AI works reliably with small notebooks |
| **Notebooks** | **< 200 lines total** | Beyond 250 lines, AI accuracy degrades |
| **.py modules** | **< 500 lines** | One module = one responsibility |
| **.py modules** | **Well-factored** | Break into functions, clear names |

**Rule of thumb**: If your notebook has complex logic, extract it to a .py file.

---

**References:**
- [¹] [Cursor Forum: Max file length for AI edits](https://forum.cursor.com/t/max-file-length-for-ai-edits-refactor-to-multiple-files/2989)
- [²] [Cursor Forum: Jupyter notebook compatibility issues](https://forum.cursor.com/t/jupyter-notebook-is-not-compatible-with-cursor-ai/93716)
- [³] [Jupyter Best Practices: One notebook - one task](https://shrra.github.io/python-intermediate-development/14-jup-best-practices/index.html)
- [⁴] [Databricks: Software Engineering Best Practices](https://databricks.com/blog/2022/06/25/software-engineering-best-practices-with-databricks-notebooks.html)

---

## 🎓 Key Patterns Demonstrated

### 1. Always Pass `spark` and `dbutils`

```python
# ❌ WRONG - Don't create session in helpers
def bad_ingest():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()  # Creates NEW session!
    # ...

# ✅ CORRECT - Accept spark as parameter from notebook
def good_ingest(spark, source_path, target_table):
    """
    spark and dbutils are automatically available in notebooks.
    Pass them to helper functions.
    """
    df = spark.readStream.format("cloudFiles").load(source_path)
    # ...
```

### 2. Use Typed Configurations

```python
from dataclasses import dataclass

@dataclass
class PipelineConfig:
    landing_path: str
    target_table: str
    checkpoint_path: str

# In notebook
config = PipelineConfig(
    landing_path="/Volumes/main/default/landing/orders",
    target_table="main.default.orders_bronze",
    checkpoint_path="/Volumes/main/default/checkpoints/orders"
)

# In helper
def ingest(spark, config: PipelineConfig):
    # Type-safe, auto-complete works!
    df = spark.readStream.load(config.landing_path)
```

### 3. Micro-Batch Mode for Development

```python
# Use trigger(availableNow=True) for fast iteration
query = (
    df.writeStream
    .trigger(availableNow=True)  # ← Process all available data, then stop
    .toTable(target_table)
)
query.awaitTermination()

# NOT: trigger(processingTime="10 seconds")  # ← Runs forever, bad for dev
```

---

## 💡 Key Learnings & Best Practices

### 1. **Keep Notebooks Small, Put Logic in .py Files** ⭐

This is the **most important pattern** for working with AI assistants like Cursor!

❌ **Wrong - Large notebooks with embedded logic:**
```python
# orders_pipeline.ipynb - 500+ lines, all in one notebook
import dbldatagen as dg

# Cell with 100 lines of data generation logic
spec = dg.DataGenerator(spark, rows=100000)
spec = spec.withColumn("order_id", IntegerType(), minValue=100000, maxValue=999999)
# ... 90 more lines ...

# Cell with 50 lines of Autoloader logic  
df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    # ... 40 more lines ...
)
```

✅ **Correct - Thin notebook, fat modules:**
```python
# orders_pipeline.ipynb - SMALL (10-20 cells, ~150 lines total)
from helpers.data_generator import generate_orders
from helpers.autoloader_ingest import ingest_with_autoloader

# Just orchestrate - no complex logic
df_orders = generate_orders(spark=spark, rows=100_000)
df_bronze = ingest_with_autoloader(spark, source_path, target_table, checkpoint_path)
```

```python
# helpers/data_generator.py - Complex logic here
def generate_orders(spark: SparkSession, rows: int) -> DataFrame:
    """All the complex data generation logic - 100+ lines"""
    # ... detailed implementation ...
    return df
```

**Why this matters:**

**🤖 AI/Cursor Limitations (Proven by Research):**
- Cursor AI **degrades around 250+ lines** of code[¹]
- Cursor has **known compatibility issues** with Jupyter notebooks[²]
- Large .ipynb files cause AI to **refuse reading** ("file is too long")[²]
- Autocomplete **doesn't work properly** in notebooks[³]
- **Solution**: Small notebooks (~10 cells, <200 lines) work reliably

**📚 Industry Best Practices:**
- Jupyter guideline: **"One notebook - one task"**[⁴]
- Databricks: **"Extract reusable code into .py files"**[⁵]
- Python: **"Flat is better than nested"** (Zen of Python)
- **Result**: Maintainable, testable, production-ready code

**✨ Real Benefits:**
- ✅ **AI accuracy**: Cursor can edit .py files 10x more reliably than large notebooks
- ✅ **Autoreload works**: Change .py file, save, re-run cell - instant updates
- ✅ **Version control**: Clean Git diffs on .py files (notebooks are JSON mess)
- ✅ **Testing**: Can pytest .py modules (can't easily test notebooks)
- ✅ **Reusability**: Import same .py logic in multiple notebooks or SDP pipelines
- ✅ **Collaboration**: No merge conflicts when team members work on different modules
- ✅ **Debugging**: IDE breakpoints, type checking, refactoring tools all work

**📏 Size Guidelines:**
- **Notebooks**: < 20 cells, < 200 lines total
- **.py files**: < 500 lines per module, well-factored functions
- **Rule**: If a cell has >30 lines of complex logic → extract to .py file

**References:**
- [¹] [Cursor: File size limitations](https://forum.cursor.com/t/max-file-length-for-ai-edits-refactor-to-multiple-files/2989)
- [²] [Cursor: Jupyter compatibility issues](https://forum.cursor.com/t/jupyter-notebook-is-not-compatible-with-cursor-ai/93716)
- [³] [Cursor: Autocomplete not working in notebooks](https://forum.cursor.com/t/autocomplete-is-not-working-on-jupyter-notebooks/63664)
- [⁴] [Jupyter Best Practices](https://shrra.github.io/python-intermediate-development/14-jup-best-practices/index.html)
- [⁵] [Databricks: Software Engineering Best Practices](https://databricks.com/blog/2022/06/25/software-engineering-best-practices-with-databricks-notebooks.html)

---

### 2. **DON'T Include `databricks-connect` in `requirements.txt`**

❌ **Wrong:**
```txt
databricks-connect==15.4.*
```

✅ **Correct:**
```txt
# databricks-connect is managed by the Databricks agent
# Don't include it in requirements.txt
```

**Why?**
- The Databricks extension/agent manages this dependency automatically
- It ensures version compatibility with your Databricks Runtime (DBR)
- Avoids version conflicts and confusion

---

### 2. **`spark` and `dbutils` are Automatically Available**

❌ **Wrong - Don't create sessions manually:**
```python
from databricks.connect import DatabricksSession
from pyspark.dbutils import DBUtils

spark = DatabricksSession.builder.serverless(True).getOrCreate()
dbutils = DBUtils(spark)
```

✅ **Correct - Just use them:**
```python
# They're already available!
print(f"spark: {spark}")
print(f"dbutils: {dbutils}")

df = spark.sql("SELECT 1")
dbutils.fs.ls("/Volumes")
```

**Why?**
- Makes local development identical to Databricks workspace notebooks
- No boilerplate code needed
- Less cognitive overhead and fewer opportunities for errors

---

### 3. **Use `%autoreload` Instead of `dbutils.library.restartPython()`**

❌ **Wrong - Doesn't work with Databricks Connect:**
```python
dbutils.library.restartPython()
# Error: cluster_id is required in the configuration
```

✅ **Correct - Use autoreload:**
```python
%load_ext autoreload
%autoreload 2

# Now edit helpers/data_generator.py, save, and re-run - changes are live!
from helpers.data_generator import generate_orders
```

**Why?**
- `restartPython()` requires a cluster_id (not available in Serverless)
- Autoreload automatically reloads modules when you make changes
- Instant feedback loop - no kernel restart needed
- Superior development experience

---

### 4. **`dbldatagen` Has Incomplete Dependencies**

The package doesn't properly declare all its dependencies. You must install them explicitly:

```python
%pip install dbldatagen jmespath pyparsing
```

```txt
# requirements.txt
dbldatagen>=0.3.0
jmespath>=1.0.0    # Required dependency for dbldatagen
pyparsing>=3.0.0   # Required dependency for dbldatagen
```

**Why?**
- Some packages have incomplete dependency declarations
- Being explicit ensures reproducible environments
- Saves debugging time with clear, upfront dependencies

---

### 5. **Spark Connect Limitations (No RDD Operations)**

❌ **Not available in Spark Connect:**
```python
partitions = df.rdd.getNumPartitions()
# Error: Attribute `rdd` is not supported in Spark Connect
```

✅ **Use DataFrame APIs instead:**
```python
# Just count rows and show data
print(f"Rows: {df.count():,}")
df.show(10)
```

**Why?**
- Spark Connect is a client-server architecture
- Doesn't provide direct JVM/RDD access
- Encourages better practices (DataFrames > RDDs)
- Trade-off for serverless compute convenience

---

### 6. **Unity Catalog Volumes Must Be Created First**

❌ **Error you'll see:**
```
AnalysisException: [UC_VOLUME_NOT_FOUND] Volume `main`.`default`.`landing` does not exist.
```

✅ **Create volumes before use:**
```python
spark.sql("""
    CREATE VOLUME IF NOT EXISTS main.default.landing
    COMMENT 'Landing zone for raw data ingestion'
""")

spark.sql("""
    CREATE VOLUME IF NOT EXISTS main.default.checkpoints  
    COMMENT 'Streaming checkpoints'
""")
```

**Why?**
- Unity Catalog manages governance and permissions
- Better performance and metadata than DBFS
- Integrated with Databricks security model
- Use `IF NOT EXISTS` for idempotency

---

### 7. **User-Specific Schemas for Team Environments**

✅ **Pattern for shared workspaces:**
```python
from databricks.sdk import WorkspaceClient

# Get current user and create schema name
w = WorkspaceClient()
my_email = w.current_user.me().user_name

# Create schema name: strip after @, replace . with _, add suffix
username = my_email.split('@')[0].replace('.', '_')
schema_name = f"{username}_dbx_sdp_cursor"
# Example: robert.lee@company.com → robert_lee_dbx_sdp_cursor

# Create schema and volumes in user's namespace
spark.sql(f"CREATE SCHEMA IF NOT EXISTS main.{schema_name}...")
spark.sql(f"CREATE VOLUME IF NOT EXISTS main.{schema_name}.landing...")

# Use f-strings for all paths
LANDING_PATH = f"/Volumes/main/{schema_name}/landing/orders"
TARGET_TABLE = f"main.{schema_name}.orders_bronze"
```

**Why?**
- Each developer has isolated namespace
- No risk of overwriting others' data
- Easy to identify ownership
- Can be cleaned up easily when done
- Essential for team environments

---

### 8. **Development Workflow Summary**

```python
# 1. No session creation needed - spark/dbutils auto-available
# 2. Use autoreload for instant module updates
%load_ext autoreload
%autoreload 2

# 3. Create user-specific schema
schema_name = f"{username}_dbx_sdp_cursor"

# 4. Use f-strings for dynamic paths
LANDING_PATH = f"/Volumes/main/{schema_name}/landing/orders"

# 5. Pass spark to helpers (never create inside)
from helpers.data_generator import generate_orders
df = generate_orders(spark=spark, rows=100_000)

# 6. Use micro-batch mode for development
query = df.writeStream.trigger(availableNow=True).toTable(table)
```

---

## 🐛 Debugging Tips

### Error: "Table not found"
```python
# Check current catalog/schema
print(f"Catalog: {spark.sql('SELECT current_catalog()').collect()[0][0]}")
print(f"Schema: {spark.sql('SELECT current_schema()').collect()[0][0]}")

# Explicitly set if needed
spark.sql("USE CATALOG main")
spark.sql("USE SCHEMA default")
```

### Error: "Path does not exist"
```python
# Use dbutils to check volumes
dbutils.fs.ls("/Volumes/main/default/")

# Create volume if missing (run in workspace)
# CREATE VOLUME IF NOT EXISTS main.default.landing;
```

### Error: "Cannot find module 'helpers'"
```python
# Ensure you're in the right directory
import os
print(f"Current directory: {os.getcwd()}")

# Add parent directory to path if needed
import sys
sys.path.append(os.path.dirname(os.getcwd()))
```

---

## 🎯 Success Criteria

After running `orders_pipeline.ipynb`, you should see:
1. ✅ User-specific schema created (e.g., `main.robert_lee_dbx_sdp_cursor`)
2. ✅ Volumes created in your schema (`landing`, `checkpoints`)
3. ✅ 100,000 rows generated with `dbldatagen`
4. ✅ Parquet files written to your landing volume
5. ✅ Delta table created in your schema (e.g., `main.robert_lee_dbx_sdp_cursor.orders_bronze`)
6. ✅ Autoloader checkpoint created
7. ✅ Query results showing sample orders

**Sample output:**
```
+----------+-------------+----------+----------+-----------+---------------------+
|order_id  |customer_id  |product   |quantity  |status     |order_timestamp      |
+----------+-------------+----------+----------+-----------+---------------------+
|123456    |5432         |Widget-A  |3         |delivered  |2024-06-15 10:23:45  |
|234567    |8901         |Gadget-X  |1         |shipped    |2024-07-20 14:56:12  |
...
+----------+-------------+----------+----------+-----------+---------------------+
```

---

## 🚦 Next Steps

Once your pipeline works locally:
1. ✅ Test with different data volumes
2. ✅ Add data quality checks
3. ✅ Test schema evolution (add new columns)
4. ✅ Run multiple times to verify idempotency

**Then**: Move to [Part 2: SDP Deployment](../part2_sdp/README.md) →

The logic you debugged here will be reused in SDP with minimal changes!

---

## 🆘 Troubleshooting

### **Issue**: "Databricks Connect session fails"
- Check: `databricks auth login --host <workspace-url>`
- Verify: `cat ~/.databrickscfg` shows `[DEFAULT]` profile
- **Note**: Don't manually create sessions - `spark` and `dbutils` are auto-available

### **Issue**: "Module 'helpers' not found"
- Check: You're running notebook from `part1_autoloader/` directory
- Verify: `helpers/__init__.py` exists
- **Tip**: Enable autoreload so changes are picked up automatically

### **Issue**: "Streaming query never completes"
- Change: Use `.trigger(availableNow=True)` not `.trigger(processingTime="...")`
- Micro-batch mode processes all data then stops (perfect for development)

### **Issue**: "Volume path not found" or `[UC_VOLUME_NOT_FOUND]`
- Run Cell 4 to create your user-specific schema and volumes
- Volumes are created automatically with `CREATE VOLUME IF NOT EXISTS`
- Check schema exists: `spark.sql("SHOW SCHEMAS IN main").show()`

### **Issue**: "ModuleNotFoundError: No module named 'jmespath'" or `'pyparsing'`
- Install explicitly: `%pip install dbldatagen jmespath pyparsing`
- Add to `requirements.txt` (already done in this repo)
- This is due to incomplete dependency declarations in `dbldatagen`

### **Issue**: "AttributeError: 'DataGenerator' object has no attribute 'withSeed'"
- Pass `seed` to `DataGenerator` constructor, not as a method:
- Correct: `DataGenerator(..., seed=42)`
- Wrong: `DataGenerator(...).withSeed(42)`

### **Issue**: "PySparkAttributeError: Attribute `rdd` is not supported"
- Don't use `.rdd.getNumPartitions()` or other RDD operations
- Spark Connect doesn't support direct RDD access
- Use DataFrame APIs instead: `df.count()`, `df.show()`

### **Issue**: "cluster_id is required in the configuration"
- You're trying to use `dbutils.library.restartPython()` - this doesn't work in Serverless
- Use `%autoreload 2` instead for auto-reloading modules
- This gives you a better development experience anyway!

### **Issue**: "Row count mismatch" when re-running the notebook
- **This is EXPECTED behavior!** 🎉
- Each notebook run generates new data and **appends** it to Bronze table
- Example: First run = 100K rows, Second run = 200K rows, Third run = 300K rows
- The validation function now handles this gracefully
- **To reset and start fresh**:
  ```python
  # Drop all tables and volumes
  spark.sql(f"DROP SCHEMA IF EXISTS main.{schema_name} CASCADE")
  
  # Or drop individual tables
  spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_bronze")
  spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_silver")
  # ... etc
  
  # Then re-run Cell 4 to recreate schema and volumes
  ```
- **Why append?** This simulates real streaming pipelines where new data arrives continuously
- **Autoloader checkpoint** prevents re-reading the same files, ensuring exactly-once processing

---

## 📚 Quick Reference

### Common Commands

```python
# Check your schema and volumes
spark.sql("SHOW SCHEMAS IN main LIKE '*dbx_sdp_cursor'").show()
spark.sql(f"SHOW VOLUMES IN main.{schema_name}").show()

# Check tables in your schema
spark.sql(f"SHOW TABLES IN main.{schema_name}").show()

# List files in landing zone
dbutils.fs.ls(f"/Volumes/main/{schema_name}/landing/orders")

# Query your bronze table
df = spark.table(f"main.{schema_name}.orders_bronze")
df.show(10)

# Check row counts across all tables
print(f"Bronze: {spark.table(f'main.{schema_name}.orders_bronze').count():,} rows")
print(f"Silver: {spark.table(f'main.{schema_name}.orders_silver').count():,} rows")
print(f"Gold (daily): {spark.table(f'main.{schema_name}.orders_gold_daily').count():,} rows")
```

### Reset Data (Start Fresh)

```python
# Option 1: Drop entire schema (removes all tables and volumes)
spark.sql(f"DROP SCHEMA IF EXISTS main.{schema_name} CASCADE")
# Then re-run Cell 4 to recreate schema and volumes

# Option 2: Drop individual tables (keeps volumes)
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_bronze")
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_silver")
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_gold_daily")
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_gold_customer")
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.pipeline_metrics")

# Option 3: Clear checkpoint (to re-process same files)
dbutils.fs.rm(f"/Volumes/main/{schema_name}/checkpoints/orders", True)

# After reset, re-run from Cell 3 onwards
```

### Development Workflow Checklist

1. ✅ Run Cell 1 - Verify `spark` and `dbutils` are available
2. ✅ Run Cell 2 - Install dependencies and enable autoreload
3. ✅ Run Cell 3 - Generate synthetic data
4. ✅ Run Cell 4 - Create user-specific schema and volumes
5. ✅ Run Cell 5 - Write to landing zone
6. ✅ Run Cell 6 - Ingest with Autoloader
7. ✅ Run Cell 7 - Validate ingestion
8. ✅ Run Cell 8 - Query and analyze results

### Clean Up (Optional)

```python
# When you're done, clean up your schema
spark.sql(f"DROP SCHEMA IF EXISTS main.{schema_name} CASCADE")

# This will remove:
# - Your schema
# - All tables in the schema
# - All volumes in the schema (including files)
```

---

## 🎉 Part 1 Complete!

**Congratulations!** You've successfully:
- ✅ Tested Bronze → Silver → Gold layers locally
- ✅ Created shared helper modules for business logic
- ✅ Validated 5 tables with AI assistance
- ✅ Built a user-specific schema for isolation
- ✅ **Tested the ACTUAL code that will run in production**

### 📊 What You've Accomplished

| Layer | Table | Tested Locally | Production-Ready |
|-------|-------|----------------|------------------|
| 🥉 Bronze | `orders_bronze` | ✅ | ✅ |
| 🥈 Silver | `orders_silver` | ✅ | ✅ |
| 🥇 Gold | `orders_gold_summary` | ✅ | ✅ |
| 🥇 Gold | `orders_gold_customer_summary` | ✅ | ✅ |
| 📊 Metrics | `orders_pipeline_metrics` | ✅ | ✅ |

**Key Achievement**: Your helper modules (`silver_transformations.py`, `gold_aggregations.py`) contain production-ready code that's been tested with real data and validated by AI.

---

## 🚀 Next Steps

### Ready to Deploy to Production?

**[→ Continue to Part 2: Production Deployment](../part2_sdp/README.md)**

In Part 2, you'll learn to:
- Import the SAME helper modules you just tested
- Wrap them in `@dlt.table` decorators
- Deploy with Databricks Asset Bundles
- Monitor in production with built-in DLT observability

**Why you'll succeed**: You've already tested every transformation locally. Part 2 is just adding the DLT wrapper!

---

### Need a Pattern Reference?

**[→ See Part 3: Architectural Patterns](../README.md#part-3-patterns-for-ai-assisted-development)**

Refer to Part 3 when you need guidance on:
- Single source of truth principle
- Test-then-deploy workflow
- Configuration management
- Helper module organization

---

**[→ See Part 4: Tips & Tricks](../PART4_TIPS_AND_TRICKS.md)**

Learn from our experience with:
- Git checkpoint workflow (commit frequently!)
- When to edit vs recreate notebooks
- Debugging with git diff and nbdime
- Recovery techniques when notebooks break

---

### Have Questions?

- Review the [Troubleshooting section](#troubleshooting) above
- Check the [Key Learnings & Best Practices](#key-learnings--best-practices) section
- Refer to [Quick Reference](#quick-reference) for common commands
- See [Part 4](../PART4_TIPS_AND_TRICKS.md) for notebook editing tips

---

**Ready?** Open `orders_pipeline.ipynb` and start developing! 🚀
