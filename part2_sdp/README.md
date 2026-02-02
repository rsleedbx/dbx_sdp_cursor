# Part 2: From Autoloader to SDP Deployment

> **Same logic, production-ready deployment**

---

## 🎯 Goal

Take the pipeline you debugged in Part 1 and deploy it as a production Spark Declarative Pipeline (SDP / Delta Live Tables).

**Key Insight**: The hard work is done! You debugged locally with AI assistance. Now it's "just a deployment change."

---

## 🔄 What Changes from Part 1 to Part 2?

### Part 1 (Local Development)
```python
# In notebook: orders_pipeline.ipynb
from helpers.autoloader_ingest import ingest_with_autoloader

df = ingest_with_autoloader(
    spark=spark,
    source_path="/Volumes/main/default/landing/orders",
    target_table="main.default.orders_bronze"
)
```

### Part 2 (SDP Deployment)
```python
# In pipeline: orders_sdp_pipeline.py
import dlt

@dlt.table(name="orders_bronze")
def orders_bronze():
    # SAME LOGIC, different wrapper!
    return (
        spark.readStream
        .format("cloudFiles")
        .load("/Volumes/main/default/landing/orders")
    )
```

**That's it!** The Autoloader logic is the same, wrapped in `@dlt.table` decorator.

---

## 🏗️ SDP Architecture (Medallion)

```
Landing Zone              Bronze Layer           Silver Layer            Gold Layer
(Raw Files)               (Raw Ingestion)        (Cleaned)               (Aggregated)
                          
/Volumes/.../landing/     orders_bronze          orders_silver           orders_gold_summary
  orders/                 ↓                      ↓                       ↓
  ├─ file1.parquet       • Autoloader            • Validation            • Aggregations
  ├─ file2.parquet       • Schema evolution      • Deduplication         • Business metrics
  └─ ...                 • All columns           • Data quality          • Daily summaries
                                                                          
                         ✅ Same logic           🆕 Add quality          🆕 Add business
                         from Part 1!            checks                  logic
```

---

## 📋 Prerequisites

Before starting Part 2, ensure Part 1 works:
- ✅ `orders_pipeline.ipynb` runs successfully
- ✅ `orders_bronze` table exists and has data
- ✅ Helper modules work correctly
- ✅ You've debugged any issues locally

---

## 🚀 Deployment Steps

### 1. Review the SDP Pipeline

Open `orders_sdp_pipeline.py` and review the three layers:

**Bronze**: Raw ingestion (same as Part 1)
```python
@dlt.table(name="orders_bronze")
def orders_bronze():
    # Autoloader logic from Part 1
    return spark.readStream.format("cloudFiles").load(...)
```

**Silver**: Add data quality
```python
@dlt.table(name="orders_silver")
@dlt.expect_or_drop("valid_quantity", "quantity > 0")
def orders_silver():
    # Clean and validate
    return dlt.read_stream("orders_bronze").withColumn(...)
```

**Gold**: Business aggregations
```python
@dlt.table(name="orders_gold_summary")
def orders_gold_summary():
    # Aggregate by day/product/status
    return dlt.read("orders_silver").groupBy(...).agg(...)
```

### 2. Configure Databricks Asset Bundle

The `databricks.yml` file defines your pipeline deployment:

```yaml
bundle:
  name: orders_sdp_pipeline

resources:
  pipelines:
    orders_dlt:
      name: "Orders CDC Pipeline (Dev)"
      target: "main.default"
      libraries:
        - notebook:
            path: ./orders_sdp_pipeline.py
      configuration:
        landing_path: "/Volumes/main/default/landing/orders"
      development: true
```

### 3. Deploy Pipeline

```bash
cd part2_sdp

# Deploy to Databricks workspace
databricks bundle deploy --target dev

# Output:
#   ✅ Uploaded orders_sdp_pipeline.py
#   ✅ Created pipeline: orders_dlt
#   ✅ Pipeline ID: abc123-def456
```

### 4. Run Pipeline

```bash
# Start pipeline run
databricks bundle run orders_dlt

# Or run from UI:
# 1. Go to Databricks workspace
# 2. Workflows → Delta Live Tables
# 3. Find "Orders CDC Pipeline (Dev)"
# 4. Click "Start"
```

### 5. Monitor Pipeline

In Databricks UI:
- **Graph View**: See Bronze → Silver → Gold flow
- **Event Log**: Debug any failures
- **Data Quality**: See `expect_or_drop` metrics
- **Lineage**: Understand data transformations

---

## 🎓 Key Differences: Local vs SDP

| Aspect | Part 1 (Local) | Part 2 (SDP) |
|--------|----------------|--------------|
| **Development** | Instant feedback | Cloud deployment |
| **Debugging** | Full IDE tools | Event logs |
| **AI Assistance** | Can see errors | Can't run directly |
| **Data Quality** | Manual validation | Built-in `@dlt.expect` |
| **Orchestration** | Manual execution | Automatic scheduling |
| **Monitoring** | Print statements | DLT UI + metrics |
| **Cost** | Serverless compute | Pipeline compute |
| **Best For** | 🚀 Iteration & debug | 🏭 Production |

---

## 🐛 Debugging SDP Issues

### Issue: "Pipeline fails immediately"
**Solution**: Run the same logic in Part 1 notebook first!
```python
# Test in notebook before deploying to SDP
from helpers.autoloader_ingest import ingest_with_autoloader
df = ingest_with_autoloader(spark, ...)
```

### Issue: "Data quality checks failing"
**Solution**: Check Silver layer expectations
```python
# In orders_sdp_pipeline.py
@dlt.expect_or_drop("valid_quantity", "quantity > 0")  # ← Drops rows with quantity <= 0

# To see dropped rows, check DLT UI → Data Quality tab
```

### Issue: "Schema mismatch"
**Solution**: Enable schema evolution
```python
@dlt.table(
    name="orders_silver",
    table_properties={"delta.autoMerge.enabled": "true"}
)
```

---

## 🎯 Success Criteria

After deploying and running the SDP pipeline:

1. ✅ **Bronze table** (`main.default.orders_bronze`)
   - Same data as Part 1 validation
   - All columns from landing zone
   
2. ✅ **Silver table** (`main.default.orders_silver`)
   - Only valid rows (data quality applied)
   - Additional metadata columns (`processed_at`, `date`)
   
3. ✅ **Gold table** (`main.default.orders_gold_summary`)
   - Daily aggregations by product and status
   - Business metrics (order_count, total_quantity)

4. ✅ **DLT UI shows**:
   - Green checkmarks on all tables
   - Lineage graph: Bronze → Silver → Gold
   - Data quality metrics: rows processed, dropped, passed

---

## 🔄 Continuous Development Workflow

The ideal workflow combines both parts:

1. **Local First** (Part 1): Test new logic in notebook
   ```python
   # Quick test in orders_pipeline.ipynb
   df = ingest_with_autoloader(spark, ...)
   df.show()  # Instant feedback!
   ```

2. **Deploy to SDP** (Part 2): When logic is stable
   ```bash
   databricks bundle deploy --target dev
   databricks bundle run orders_dlt
   ```

3. **Monitor in Cloud**: Check DLT UI for issues

4. **Debug Locally**: If SDP fails, reproduce in Part 1
   - ✅ AI can help debug
   - ✅ Fast iteration
   - ✅ Full IDE tools

5. **Redeploy**: Once fixed locally
   ```bash
   databricks bundle deploy --target dev
   ```

---

## 📈 Production Deployment

When ready for production:

1. **Create production target** in `databricks.yml`
   ```yaml
   targets:
     prod:
       mode: production
       workspace:
         host: https://prod-workspace.databricks.com
   ```

2. **Deploy to production**
   ```bash
   databricks bundle deploy --target prod
   ```

3. **Schedule pipeline**
   - In DLT UI: Settings → Schedule
   - Or in `databricks.yml`:
     ```yaml
     continuous: true  # Always-on streaming
     # OR
     schedule:
       quartz_cron_expression: "0 0 * * * ?"  # Every hour
     ```

---

## 💡 Advanced: Reusing Part 1 Helpers in SDP

You can even import your Part 1 helper modules in SDP:

```python
# orders_sdp_pipeline.py
import dlt
import sys
sys.path.append("../part1_autoloader")

from helpers.data_generator import generate_orders

@dlt.table(name="synthetic_test_data")
def synthetic_test_data():
    # Reuse data generator in SDP for testing!
    df = generate_orders(spark, rows=1000, seed=42)
    return df
```

**Why this works**: Both Part 1 and Part 2 use the same pattern (passing `spark`).

---

## 🎉 Summary

**Part 1**: Developed and debugged locally with AI assistance
- ✅ Fast feedback loop
- ✅ Full IDE debugging
- ✅ AI could see and fix errors

**Part 2**: Deployed same logic to production with confidence
- ✅ Medallion architecture (Bronze → Silver → Gold)
- ✅ Built-in data quality checks
- ✅ Automatic orchestration and monitoring
- ✅ "Just a deployment change"

**The Winning Pattern**: Debug locally, deploy to cloud! 🚀

---

## 🤝 Next Steps

1. **Customize** the pipeline for your use case
2. **Add more layers**: Bronze → Silver → Gold → Platinum
3. **Add monitoring**: Alerting on data quality failures
4. **Automate**: CI/CD pipeline for deployments
5. **Scale**: Increase data volume, add more tables

---

**Questions?** Check the [main README](../README.md) or [Part 1 documentation](../part1_autoloader/README.md).
