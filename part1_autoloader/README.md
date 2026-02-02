# Part 1: Local Autoloader Development

> **Fast iteration, AI-assisted debugging, instant feedback**

---

## 🎯 Goal

Develop a production-ready data pipeline **locally** using Databricks Connect:
1. Generate synthetic order data with `dbldatagen`
2. Ingest with Autoloader into Delta tables
3. Debug and iterate with AI assistance
4. **All running on Databricks Serverless compute from your local Cursor IDE**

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
│ Volume/ADLS     │ Landing zone for CDC/files
│ /landing/orders │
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
│ Delta Table     │ main.default.orders_bronze
│ (Bronze Layer)  │
└─────────────────┘
```

**All orchestrated from**: `orders_pipeline.ipynb`

---

## 📋 Prerequisites Checklist

- ✅ Databricks CLI authenticated with OAuth
- ✅ Python `.venv` created with correct version
- ✅ `databricks-connect` installed
- ✅ Cursor with Databricks extension configured for Serverless
- ✅ Unity Catalog volume created: `/Volumes/main/default/landing`

---

## 🚀 Step-by-Step Walkthrough

### 1. Open Notebook in Cursor
```bash
cd part1_autoloader
cursor orders_pipeline.ipynb
```

### 2. Connect to Databricks Serverless
The notebook will automatically:
- Create a `DatabricksSession` (using your OAuth config)
- Connect to Serverless compute
- Initialize `spark` and `dbutils`

### 3. Run Cell-by-Cell
The notebook demonstrates:
- **Cell 1**: Verify connection to Databricks
- **Cell 2**: Generate 100K synthetic orders with `dbldatagen`
- **Cell 3**: Write to landing zone (Volume)
- **Cell 4**: Ingest with Autoloader to Delta table
- **Cell 5**: Query and validate results

### 4. Iterate with AI
When you hit an error:
- ✅ AI can see the full stack trace
- ✅ AI can suggest fixes
- ✅ You can test immediately (seconds, not minutes)
- ✅ Full debugging tools available (breakpoints, variable inspection)

---

## 📂 Files in Part 1

### `orders_pipeline.ipynb`
Main notebook that orchestrates the pipeline. **This is where you develop and debug.**

Key pattern:
```python
from helpers.data_generator import generate_orders
from helpers.autoloader_ingest import ingest_with_autoloader

# Generate data
df_orders = generate_orders(spark=spark, rows=100_000)

# Ingest with Autoloader
df_bronze = ingest_with_autoloader(
    spark=spark,
    source_path="/Volumes/main/default/landing/orders",
    target_table="main.default.orders_bronze",
    checkpoint_path="/Volumes/main/default/checkpoints/orders"
)
```

### `helpers/data_generator.py`
Generates synthetic order data using `dbldatagen`.

**Why separate file?**
- ✅ Reusable across notebooks
- ✅ Testable independently
- ✅ AI can focus on one concern at a time
- ✅ Same logic will work in SDP (Part 2)

### `helpers/autoloader_ingest.py`
Production-ready Autoloader ingestion logic.

**Why separate file?**
- ✅ Encapsulates Autoloader complexity
- ✅ Easy to unit test
- ✅ Can be reused in SDP (Part 2) with minimal changes
- ✅ Follows production pattern: pass `spark` from caller

---

## 🎓 Key Patterns Demonstrated

### 1. Always Pass `spark` and `dbutils`

```python
# ❌ WRONG - Don't create session in helpers
def bad_ingest():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()  # Creates NEW session!
    # ...

# ✅ CORRECT - Accept spark as parameter
def good_ingest(spark, source_path, target_table):
    """Always pass spark from notebook."""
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
1. ✅ 100,000 rows generated with `dbldatagen`
2. ✅ Parquet files written to `/Volumes/main/default/landing/orders`
3. ✅ Delta table `main.default.orders_bronze` created
4. ✅ Autoloader checkpoint created
5. ✅ Query results showing sample orders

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

**Issue**: "Databricks Connect session fails"
- Check: `databricks auth login --host <workspace-url>`
- Verify: `cat ~/.databrickscfg` shows `[DEFAULT]` profile

**Issue**: "Module 'helpers' not found"
- Check: You're running notebook from `part1_autoloader/` directory
- Verify: `helpers/__init__.py` exists

**Issue**: "Streaming query never completes"
- Change: Use `.trigger(availableNow=True)` not `.trigger(processingTime="...")`

**Issue**: "Volume path not found"
- Create volume in workspace: `CREATE VOLUME IF NOT EXISTS main.default.landing;`
- Or use DBFS path: `/tmp/landing/orders` (for testing)

---

**Ready?** Open `orders_pipeline.ipynb` and start developing! 🚀
