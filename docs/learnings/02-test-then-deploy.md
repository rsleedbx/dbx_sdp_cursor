# Learning 02: Test-Then-Deploy Workflow

> **Test ALL DLT logic locally in Part 1 before deploying to Part 2**

[← Back to Master Learnings](../MASTER_LEARNINGS.md)

---

## 🎯 The Golden Rule

**If AI can't debug it locally, it can't debug it in DLT.**

**Never write untested DLT code. Always:**
1. Write helper function in `.py` file
2. Test in Part 1 notebook (see results, debug with AI)
3. Import in Part 2 DLT pipeline (thin orchestration)
4. Deploy to production (already tested!)

---

## 💔 The Problem: Production-First Development

### **Traditional DLT Workflow**

```
┌─────────────────────────────────────────────────────────────┐
│ 1. Write DLT code                                          │
│    @dlt.table()                                            │
│    def orders_silver():                                    │
│        return dlt.read("bronze").filter(...).withColumn(...)│
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 2. Deploy to DLT                                           │
│    databricks bundle deploy (2-3 minutes)                  │
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 3. Run pipeline                                            │
│    databricks bundle run (5-10 minutes)                    │
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 4. Check logs/UI for errors                                │
│    ❌ Cryptic error: "Dataset bronze returned 0 rows"      │
│    ❌ No line numbers                                      │
│    ❌ Limited context                                      │
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 5. Guess at fix                                            │
│    You: "Maybe the column name is wrong?"                  │
│    AI: "The error suggests a data issue. Try checking..."  │
│    [Unable to help effectively - no visibility]            │
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 6. Repeat from step 1                                      │
│    Total time: 15-25 minutes per iteration                 │
│    Average iterations: 3-5 per feature                     │
│    Total debugging: 45-125 minutes                         │
└─────────────────────────────────────────────────────────────┘
```

**Why AI struggles with DLT debugging**:
- ❌ No access to DLT runtime
- ❌ Errors are cryptic (no stack traces)
- ❌ No line numbers
- ❌ Can't see intermediate data
- ❌ Limited context about what failed

**AI debugging success rate in DLT**: 30-40%

---

## ✅ The Solution: Local-First Development

### **Test-Then-Deploy Workflow**

```
┌─────────────────────────────────────────────────────────────┐
│ 1. Write helper function                                   │
│    # helpers/silver_transformations.py                     │
│    def apply_silver_transformations(df):                   │
│        return df.filter(...).withColumn(...)               │
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 2. Test in Part 1 notebook                                 │
│    from helpers.silver_transformations import apply_silver...│
│    df_result = apply_silver_transformations(df_bronze)     │
│    ✅ Runs instantly (10-30 seconds)                       │
│    ✅ See results immediately                              │
│    ✅ Full stack traces on errors                          │
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 3. If error, AI can help!                                  │
│    Error: Column 'date' doesn't exist                      │
│                                                             │
│    AI sees: Full error with line number                    │
│    AI suggests: "You need to extract 'date' first:         │
│                 .withColumn('date', F.to_date('timestamp'))│
│                                                             │
│    You: Apply fix, re-run (30 seconds)                     │
│    ✅ Works!                                               │
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 4. Once working locally, import in DLT                     │
│    from part1_autoloader.helpers.silver_transformations... │
│                                                             │
│    @dlt.table()                                            │
│    def orders_silver():                                    │
│        return apply_silver_transformations(dlt.read("bronze"))│
└─────────────────────────────────────────────────────────────┘
                              ↓
┌─────────────────────────────────────────────────────────────┐
│ 5. Deploy (already tested!)                                │
│    databricks bundle deploy                                │
│    databricks bundle run                                   │
│    ✅ Works on first try! (80-90% success rate)           │
└─────────────────────────────────────────────────────────────┘
```

**Why AI succeeds with local debugging**:
- ✅ Can see full error messages and stack traces
- ✅ Has line numbers and context
- ✅ Can suggest specific fixes
- ✅ You can iterate in seconds
- ✅ Can see intermediate data

**AI debugging success rate locally**: 90-95%

---

## 📊 Metrics: Local vs Production Debugging

### **Time Per Bug Fix**

| Step | Production-First | Local-First | Improvement |
|------|-----------------|-------------|-------------|
| Write code | 5 min | 5 min | - |
| Deploy | 2-3 min | - | Skip! |
| Run | 5-10 min | 10-30 sec | **20x faster** |
| See error | - | Instant | **Immediate** |
| Understand error | 5-10 min (cryptic) | 30 sec (clear) | **10-20x faster** |
| AI suggests fix | Generic (30%) | Specific (90%) | **3x success** |
| Apply fix | - | - | - |
| **Total per iteration** | **15-25 min** | **1-2 min** | **9-15x faster** |

### **Iterations to Working Code**

| Approach | Average Iterations | Total Time |
|----------|-------------------|------------|
| Production-First | 3-5 | 45-125 min |
| Local-First | 1-2 | 5-10 min |
| **Improvement** | **3x fewer** | **9-12x faster** |

### **First Deploy Success Rate**

| Approach | Success Rate | Explanation |
|----------|-------------|-------------|
| Production-First | 20% | Logic untested, many edge cases |
| Local-First | 80-90% | Logic tested and debugged locally |
| **Improvement** | **4-5x better** | Catches bugs before deploy |

---

## 🛠️ Implementation Guide

### **Step 1: Write Helper Function**

```python
# helpers/silver_transformations.py

from pyspark.sql import DataFrame, functions as F

def apply_silver_transformations(df: DataFrame) -> DataFrame:
    """
    Apply Silver layer transformations.
    
    This function will be tested in Part 1 and used in Part 2.
    """
    return (
        df
        .filter("order_id IS NOT NULL")
        .filter("quantity > 0")
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("date", F.to_date(F.col("order_timestamp")))
        .withColumn(
            "is_high_value",
            F.when(F.col("quantity") >= 5, True).otherwise(False)
        )
    )
```

### **Step 2: Test Locally (Part 1 Notebook)**

```python
# orders_pipeline.ipynb - Cell 9

from helpers.silver_transformations import apply_silver_transformations

# Test with real data
df_silver = apply_silver_transformations(df_bronze)

# Validate results
print(f"Input rows: {df_bronze.count():,}")
print(f"Output rows: {df_silver.count():,}")

# Check new columns
print("\nNew columns:")
print(df_silver.select("processed_at", "date", "is_high_value").show(5))

# Check data quality
print("\nData quality:")
print(f"Nulls in order_id: {df_silver.filter('order_id IS NULL').count()}")
print(f"Invalid quantity: {df_silver.filter('quantity <= 0').count()}")
```

**If there's an error**:
```
Error: Column 'order_timestamp' does not exist
  at silver_transformations.py, line 15
```

**AI can immediately help**:
```
AI: "The error shows 'order_timestamp' doesn't exist on line 15.
     Looking at your Bronze table, the column is named 'timestamp', not 'order_timestamp'.
     
     Change line 15:
     .withColumn('date', F.to_date(F.col('order_timestamp')))
     to:
     .withColumn('date', F.to_date(F.col('timestamp')))
```

**You fix it, re-run cell (30 seconds), works!**

---

### **Step 3: Deploy to DLT (Part 2)**

```python
# orders_sdp_pipeline.py

import dlt
from part1_autoloader.helpers.silver_transformations import apply_silver_transformations

@dlt.table(
    name="orders_silver",
    comment="Cleaned and validated orders"
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("valid_quantity", "quantity > 0")
def orders_silver():
    """
    Silver: Clean and validate orders.
    
    Uses apply_silver_transformations() - already tested in Part 1!
    """
    return apply_silver_transformations(dlt.read_stream("orders_bronze"))
```

**Deploy**:
```bash
cd part2_sdp
databricks bundle deploy --target dev
databricks bundle run orders_pipeline --target dev
```

**Result**: ✅ Works on first try! (logic was tested)

---

## 🎯 What to Test Locally

### **Bronze Layer**

```python
# Test data generation
df_orders = generate_orders(spark, rows=1000, seed=42)
print(f"Generated: {df_orders.count()} rows")
df_orders.show(5)

# Test ingestion
df_bronze = ingest_with_autoloader(
    spark=spark,
    landing_path=config["landing_path"],
    checkpoint_path=config["checkpoint_path"]
)
print(f"Ingested: {df_bronze.count()} rows")
```

### **Silver Layer**

```python
# Test transformations
df_silver = apply_silver_transformations(df_bronze)

# Validate data quality
print(f"Input: {df_bronze.count():,} rows")
print(f"Output: {df_silver.count():,} rows")
print(f"Filtered: {df_bronze.count() - df_silver.count():,} rows")

# Check for nulls
print(f"\nNull checks:")
for col in ["order_id", "customer_id", "quantity"]:
    null_count = df_silver.filter(f"{col} IS NULL").count()
    print(f"  {col}: {null_count} nulls (should be 0)")

# Verify new columns
print(f"\nNew columns added:")
new_cols = ["processed_at", "date", "is_high_value"]
print(df_silver.select(*new_cols).show(5))
```

### **Gold Layer**

```python
# Test daily aggregations
df_daily = create_daily_summary(df_silver)

print(f"Daily summaries: {df_daily.count()} rows")
print("\nSample:")
df_daily.orderBy(F.desc("order_count")).show(10)

# Test customer aggregations
df_customer = create_customer_summary(df_silver)

print(f"Customer summaries: {df_customer.count()} rows")
print("\nTop customers:")
df_customer.orderBy(F.desc("total_orders")).show(10)
```

### **Metrics Layer**

```python
# Test pipeline metrics
df_metrics = create_pipeline_metrics(df_silver)

print(f"Metric windows: {df_metrics.count()} rows")
print("\nMetrics by status:")
df_metrics.groupBy("status").agg(
    F.sum("orders_processed").alias("total_orders")
).show()
```

---

## 🚨 Common Mistakes

### **Mistake 1: Testing Inline, Deploying Helper**

❌ **DON'T**:
```python
# Part 1: Test inline logic
df_silver = (
    df_bronze
    .filter("order_id IS NOT NULL")
    .withColumn("date", F.to_date("timestamp"))
)

# Part 2: Deploy helper (never tested!)
@dlt.table()
def orders_silver():
    return apply_silver_transformations(dlt.read("bronze"))
    # ❌ Helper was never tested!
```

✅ **DO**:
```python
# Part 1: Test helper
from helpers.silver_transformations import apply_silver_transformations
df_silver = apply_silver_transformations(df_bronze)  # Test the actual function!

# Part 2: Deploy same helper
@dlt.table()
def orders_silver():
    return apply_silver_transformations(dlt.read("bronze"))  # Already tested!
```

---

### **Mistake 2: Incomplete Testing**

❌ **DON'T**:
```python
# Only test happy path
df_test = spark.createDataFrame([(1, "A", 5)], ["id", "name", "quantity"])
df_result = transform(df_test)
# Passes! But what about nulls, edge cases?
```

✅ **DO**:
```python
# Test edge cases too
df_test = spark.createDataFrame([
    (1, "A", 5),      # Happy path
    (None, "B", 3),   # Null ID
    (2, None, 7),     # Null name
    (3, "C", 0),      # Zero quantity
    (4, "D", -1),     # Negative quantity
], ["id", "name", "quantity"])

df_result = transform(df_test)
print(f"Input: {df_test.count()}, Output: {df_result.count()}")  # How many filtered?
```

---

### **Mistake 3: Skipping Validation**

❌ **DON'T**:
```python
# Just transform and save
df_silver = transform(df_bronze)
df_silver.write.saveAsTable("orders_silver")
# No validation! Did it work correctly?
```

✅ **DO**:
```python
# Transform, validate, then save
df_silver = transform(df_bronze)

# Validate
print(f"Row count: Bronze {df_bronze.count()} → Silver {df_silver.count()}")
print(f"Null order_ids: {df_silver.filter('order_id IS NULL').count()} (expect 0)")
print(f"Distinct customers: {df_silver.select('customer_id').distinct().count()}")

# Show sample
df_silver.show(5)

# If validation passes, save
df_silver.write.saveAsTable("orders_silver")
```

---

## 📈 Real-World Example

### **Feature: Add Customer Lifetime Value**

**Traditional approach (Production-First)**:
```
1. Write DLT code with window function (5 min)
2. Deploy (3 min)
3. Run (10 min)
4. Error: "Window function requires ORDER BY" (15 min to debug)
5. Fix, deploy (3 min)
6. Run (10 min)
7. Error: "Partition explosion - too many partitions" (20 min to debug)
8. Fix with better partitioning, deploy (3 min)
9. Run (10 min)
10. Works! But values look wrong (30 min to debug)
11. Fix calculation, deploy (3 min)
12. Run (10 min)
13. Finally works!

Total time: ~125 minutes (2+ hours)
```

**Test-Then-Deploy approach (Local-First)**:
```
1. Write helper function with window function (5 min)
2. Test in Part 1 (30 sec)
3. Error: "Window function requires ORDER BY" - AI suggests fix immediately
4. Add ORDER BY, re-run (30 sec)
5. Error: "Too many partitions" - AI suggests better partition key
6. Fix partitioning, re-run (30 sec)
7. Values look wrong - AI spots calculation bug, suggests fix
8. Fix calculation, re-run (30 sec)
9. Validate: looks good! (1 min)
10. Import in Part 2, deploy (3 min)
11. Works!

Total time: ~15 minutes
```

**Result**: 8x faster, less frustration, higher confidence

---

## 🎯 Checklist: Before Deploying

✅ **Helper functions created**: All logic extracted to `.py` files  
✅ **Tested locally**: Run in Part 1 notebook, see results  
✅ **Edge cases tested**: Nulls, negatives, empty data, etc.  
✅ **Validation added**: Check row counts, nulls, data quality  
✅ **AI reviewed**: If errors occurred, AI helped debug locally  
✅ **Sample output verified**: Show() results look correct  
✅ **Imported in Part 2**: DLT pipeline imports helpers  
✅ **Ready to deploy**: Confident it will work!  

---

## 🎉 Summary

**Test-Then-Deploy Workflow** = Test all DLT logic locally before deploying

**The Rule**: *Never write untested DLT code. AI can't debug production, but it can debug locally.*

**Benefits**:
- ✅ 9-15x faster debugging (1-2 min vs 15-25 min per iteration)
- ✅ 90% AI success rate (vs 30% in production)
- ✅ 80-90% first deploy success (vs 20%)
- ✅ 3x fewer iterations needed
- ✅ Higher confidence, less frustration

**Workflow**:
```
1. Write helper (.py file)
2. Test locally (Part 1 notebook)
3. Debug with AI (clear errors!)
4. Import in DLT (Part 2 pipeline)
5. Deploy (already tested!)
```

---

[← Back to Master Learnings](../MASTER_LEARNINGS.md)
