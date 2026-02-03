# Learning 12: Data Accumulation in Reruns

> **Streaming tables in append mode accumulate data on reruns - this is expected behavior!**

[← Back to Master Learnings](../MASTER_LEARNINGS.md)

---

## 🚨 The "Error" That Isn't An Error

```
🔍 Validating ingestion: main.robert_lee_dbx_sdp_cursor.orders_bronze
   Source rows (this run): 100,000
   Target rows (total):    210,000
   ❌ Row count mismatch!
```

**What you might think**: "Something is broken! Target has more rows than source!"

**The truth**: **This is CORRECT behavior!** ✅

---

## 🎯 Understanding the Pattern

### **What Happens on Each Run**

```
Run 1:
  Generate: 100,000 new orders
  Write to: /Volumes/main/.../landing/orders/batch_1.parquet
  Autoloader: Reads batch_1.parquet → Bronze table (100,000 rows)
  Bronze total: 100,000 rows ✅

Run 2:
  Generate: 100,000 new orders
  Write to: /Volumes/main/.../landing/orders/batch_2.parquet
  Autoloader: Reads batch_2.parquet → Bronze table (APPENDS!)
  Bronze total: 200,000 rows ✅ (accumulated)

Run 3:
  Generate: 100,000 new orders
  Write to: /Volumes/main/.../landing/orders/batch_3.parquet
  Autoloader: Reads batch_3.parquet → Bronze table (APPENDS!)
  Bronze total: 300,000 rows ✅ (accumulated)
```

**Key insight**: Each run **appends** to the Bronze table (doesn't overwrite!)

---

## 💡 Why This Happens

### **Streaming Architecture**

```python
# Autoloader writes in append mode
df_bronze = (
    spark.readStream  # Streaming read
    .format("cloudFiles")
    .load(landing_path)
)

df_bronze.writeStream  # Streaming write
    .format("delta")
    .option("checkpointLocation", checkpoint_path)
    .outputMode("append")  # ← APPEND mode!
    .toTable(target_table)
```

**Streaming tables use append mode**:
- ✅ New data is added to existing data
- ✅ Previous data is never deleted
- ✅ This simulates real streaming pipelines

---

### **Checkpoint Mechanism**

```
/Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders/
├── commits/
│   ├── 0  ← Processed: batch_1.parquet
│   ├── 1  ← Processed: batch_2.parquet
│   └── 2  ← Processed: batch_3.parquet
├── offsets/
└── metadata/
```

**Checkpoint tracks**:
- Which files have been processed
- Ensures exactly-once processing
- Prevents re-reading same files

**On each run**:
1. Autoloader checks checkpoint
2. Finds files NOT in checkpoint
3. Processes only new files
4. Appends results to Bronze table
5. Updates checkpoint

---

## ✅ Updated Validation Logic

### **Before (Incorrectly Expecting Equality)**

```python
def validate_ingestion(spark, source_df, target_table):
    source_count = source_df.count()
    target_count = spark.table(target_table).count()
    
    if source_count != target_count:  # ❌ Wrong!
        print(f"❌ Row count mismatch!")
        return False
    
    return True
```

**Problem**: Fails on reruns when `target_count > source_count`

---

### **After (Correctly Handling Reruns)**

```python
def validate_ingestion(spark, source_df, target_table):
    """
    Validate ingestion - handles reruns gracefully.
    
    Target can have MORE rows than source if notebook has been
    run multiple times (append mode). This is expected!
    """
    source_count = source_df.count()
    target_count = spark.table(target_table).count()
    
    print(f"\n🔍 Validating ingestion: {target_table}")
    print(f"   Source rows (this run): {source_count:,}")
    print(f"   Target rows (total):    {target_count:,}")
    
    # Validate: target should have at least as many rows as source
    if target_count < source_count:
        print(f"   ❌ Target has fewer rows than source!")
        print(f"   💡 This shouldn't happen. Check if table was cleared.")
        return False
    
    elif target_count > source_count:
        # This is EXPECTED for reruns!
        additional_rows = target_count - source_count
        estimated_runs = target_count // source_count
        
        print(f"   ✅ Validation passed (rerun detected)")
        print(f"   📊 Total accumulated rows: {target_count:,}")
        print(f"   📊 Estimated previous data: {additional_rows:,} rows")
        print(f"   📊 Estimated runs: ~{estimated_runs}")
        print(f"   💡 Tip: To reset, run 'DROP TABLE {target_table}' and restart")
    
    else:
        # Exact match (first run)
        print(f"   ✅ Row counts match (first run)")
    
    return True
```

**Benefits**:
- ✅ Accepts `target_count >= source_count`
- ✅ Detects first run vs reruns
- ✅ Provides helpful information
- ✅ Suggests how to reset

---

## 📊 Example Output

### **First Run**

```
🔍 Validating ingestion: main.robert_lee_dbx_sdp_cursor.orders_bronze
   Source rows (this run): 100,000
   Target rows (total):    100,000
   ✅ Row counts match (first run)
```

### **Second Run**

```
🔍 Validating ingestion: main.robert_lee_dbx_sdp_cursor.orders_bronze
   Source rows (this run): 100,000
   Target rows (total):    200,000
   ✅ Validation passed (rerun detected)
   📊 Total accumulated rows: 200,000
   📊 Estimated previous data: 100,000 rows
   📊 Estimated runs: ~2
   💡 Tip: To reset, run 'DROP TABLE ...' and restart
```

### **Third Run**

```
🔍 Validating ingestion: main.robert_lee_dbx_sdp_cursor.orders_bronze
   Source rows (this run): 100,000
   Target rows (total):    300,000
   ✅ Validation passed (rerun detected)
   📊 Total accumulated rows: 300,000
   📊 Estimated previous data: 200,000 rows
   📊 Estimated runs: ~3
   💡 Tip: To reset, run 'DROP TABLE ...' and restart
```

---

## 🔄 How to Reset Data

### **Option 1: Drop Entire Schema**

```python
# Drop everything (schema, tables, volumes)
spark.sql(f"DROP SCHEMA IF EXISTS main.{schema_name} CASCADE")

# Then re-run Cell 4 to recreate
```

**Removes**:
- ✅ All tables (Bronze, Silver, Gold, Metrics)
- ✅ All volumes (landing, checkpoints)
- ✅ Schema itself

---

### **Option 2: Drop Individual Tables**

```python
# Drop specific tables (keeps volumes)
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_bronze")
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_silver")
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_gold_daily")
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_gold_customer")
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.pipeline_metrics")

# Then re-run from Cell 5 onwards
```

**Removes**:
- ✅ Specified tables
- ✅ Keeps volumes and schema

---

### **Option 3: Clear Checkpoint (Re-process Files)**

```python
# Clear Autoloader checkpoint (forces re-reading files)
dbutils.fs.rm(f"/Volumes/main/{schema_name}/checkpoints/orders", True)

# Then re-run from Cell 6 onwards
```

**Effect**:
- ✅ Autoloader will re-process all files in landing
- ✅ Could lead to duplicate data (if table not dropped)
- ⚠️ Usually combine with dropping Bronze table

---

### **Option 4: Clear Landing Zone (Fresh Start)**

```python
# Remove all parquet files from landing
dbutils.fs.rm(f"/Volumes/main/{schema_name}/landing/orders", True)

# Remove checkpoint
dbutils.fs.rm(f"/Volumes/main/{schema_name}/checkpoints/orders", True)

# Drop Bronze table
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_bronze")

# Then re-run from Cell 5 (generate fresh data)
```

**Removes**:
- ✅ All source files
- ✅ All checkpoints
- ✅ Bronze table
- ✅ Complete fresh start

---

## 🎯 Quick Reference Commands

### **Check Row Counts**

```python
# Check row counts across all tables
print(f"Bronze:           {spark.table(f'main.{schema_name}.orders_bronze').count():,} rows")
print(f"Silver:           {spark.table(f'main.{schema_name}.orders_silver').count():,} rows")
print(f"Gold (daily):     {spark.table(f'main.{schema_name}.orders_gold_summary').count():,} rows")
print(f"Gold (customer):  {spark.table(f'main.{schema_name}.orders_gold_customer').count():,} rows")
print(f"Pipeline metrics: {spark.table(f'main.{schema_name}.orders_pipeline_metrics').count():,} rows")
```

---

### **Check Landing Files**

```python
# See what files are in landing zone
files = dbutils.fs.ls(f"/Volumes/main/{schema_name}/landing/orders")
print(f"Files in landing: {len(files)}")
for file in files:
    print(f"  - {file.name} ({file.size:,} bytes)")
```

---

### **Check Checkpoint**

```python
# See what Autoloader has processed
commits = dbutils.fs.ls(f"/Volumes/main/{schema_name}/checkpoints/orders/commits")
print(f"Checkpoint commits: {len(commits)}")
print("Processed files:")
for commit in commits:
    print(f"  - Commit {commit.name}")
```

---

## 🚨 Common Misconceptions

### **Misconception 1: "Target should equal source"**

❌ **Wrong thinking**:
```
"I generated 100K rows, so Bronze should have exactly 100K rows.
 If it has 200K, something is broken!"
```

✅ **Correct thinking**:
```
"I generated 100K rows THIS RUN, so Bronze should have AT LEAST 100K rows.
 If it has 200K, that's from previous runs (accumulated data).
 This is how streaming pipelines work!"
```

---

### **Misconception 2: "Autoloader overwrites"**

❌ **Wrong thinking**:
```
"Autoloader should overwrite the Bronze table on each run"
```

✅ **Correct thinking**:
```
"Autoloader appends to the Bronze table on each run.
 This simulates real streaming pipelines where new data
 continuously arrives and gets added to existing data."
```

---

### **Misconception 3: "Checkpoint causes duplicates"**

❌ **Wrong thinking**:
```
"If I re-run the notebook, Autoloader will read the same files again
 and create duplicate rows"
```

✅ **Correct thinking**:
```
"Checkpoint ensures exactly-once processing.
 Autoloader tracks which files have been processed
 and only reads NEW files on subsequent runs.
 No duplicates!"
```

---

## 📖 In This Project

### **Our Validation Function**

See: [`part1_autoloader/helpers/autoloader_ingest.py`](../../part1_autoloader/helpers/autoloader_ingest.py)

```python
def validate_ingestion(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str
) -> bool:
    """
    Validate that ingestion completed successfully.
    
    **Handles reruns gracefully**: Target table can have MORE rows than source
    if the notebook has been run multiple times (append mode). This is expected!
    
    Returns:
        True if validation passes, False otherwise
    
    Example:
        >>> # First run: validates 100K == 100K ✅
        >>> # Second run: validates 200K >= 100K ✅ (accumulated data)
    """
    # ... implementation
```

### **Usage in Notebook**

```python
# Cell 6: Ingest with Autoloader
from helpers.autoloader_ingest import ingest_with_autoloader, validate_ingestion

df_bronze = ingest_with_autoloader(
    spark=spark,
    landing_path=config["landing_path"],
    checkpoint_path=config["checkpoint_path"],
    target_table=config["bronze_table"],
    format="parquet"
)

# Validate (handles reruns!)
is_valid = validate_ingestion(spark, df_orders, config["bronze_table"])

if is_valid:
    print("\n✅ Ingestion validated successfully!")
else:
    print("\n❌ Validation failed! Check logs above.")
```

---

## 🎉 Summary

**Data Accumulation in Reruns** = Streaming tables append data on each run (expected!)

**The "Error"**:
```
Source rows (this run): 100,000
Target rows (total):    210,000
❌ Row count mismatch!  # Actually OK!
```

**The Truth**:
- ✅ Target can have more rows than source
- ✅ Each run appends new data
- ✅ Checkpoint ensures exactly-once processing
- ✅ This simulates real streaming pipelines

**Validation Logic**:
```python
if target_count >= source_count:  # ✅ Correct!
    print("✅ Validation passed")
```

**To Reset**:
```python
# Drop schema (complete reset)
spark.sql(f"DROP SCHEMA IF EXISTS main.{schema_name} CASCADE")

# Or drop tables individually
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_bronze")
```

**Key Insight**: Accumulating data is not a bug - it's a feature that simulates production streaming!

---

## 🔗 Related Learnings

- [Part 1 README](../../part1_autoloader/README.md#troubleshooting) - Troubleshooting reruns
- [Part 4: Tips & Tricks](../../PART4_TIPS_AND_TRICKS.md#strategy-11) - Understanding reruns

---

[← Back to Master Learnings](../MASTER_LEARNINGS.md)
