# Part 2: Production Deployment with SDP

> **Deploy tested logic to production with confidence**

**📚 Part 2 of 4** in the AI-Assisted Databricks Development series

- [← Back to Overview](../README.md) - See all 4 parts and architectural patterns
- [← Part 1: Local Development](../part1_autoloader/README.md) - Test logic locally first
- [Part 3: Patterns](../README.md#part-3-patterns-for-ai-assisted-development) - Architectural best practices
- [Part 4: Tips & Tricks →](../PART4_TIPS_AND_TRICKS.md) - Git workflows & notebook editing

---

## ⚡ Quick Reference: After `Deployment complete!`

**Just deployed and wondering what's next?** → [Jump to What's Next](#-deployment-complete-whats-next)

**Quick commands**:
```bash
# Run pipeline immediately
databricks bundle run orders_pipeline --target dev

# Check pipeline status
databricks pipelines list

# View in UI
# Go to: Workflows → "Orders Medallion Pipeline (dev)" → Click "Start"
```

---

## 🎯 What You'll Do in Part 2

In Part 1, you tested Bronze → Silver → Gold transformations locally. Now you'll:
- ✅ **Import the SAME helper modules** you tested in Part 1
- ✅ **Wrap them in `@dlt.table` decorators** (that's it!)
- ✅ **Deploy with Databricks Asset Bundles** (one command)
- ✅ **Monitor with built-in DLT observability** (automatic)

**Key Insight**: The hard work is done! You tested all business logic in Part 1 with AI assistance. Part 2 is just a deployment wrapper.

**Zero Code Duplication**: The helper modules (`silver_transformations.py`, `gold_aggregations.py`) are imported by BOTH Part 1 and Part 2. You're deploying the exact code you tested locally.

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

The `databricks.yml` file defines your pipeline deployment.

**✅ AUTOMATIC CONFIGURATION!**

If you ran Part 1 notebook Cell 4.5, your `databricks.yml` is **already configured**! 

The notebook automatically updated:
```yaml
targets:
  dev:
    variables:
      user_schema: "robert_lee_dbx_sdp_cursor"  # ← Auto-set by Part 1!
```

**How it works**:
- **Part 1, Cell 4**: `get_config()` derives your schema from workspace user
- **Part 1, Cell 4.5**: Automatically writes to `part2_sdp/databricks.yml`
- **Part 2 deployment**: Uses the auto-configured schema

**Manual override** (if needed):
```bash
# Override at deploy time
databricks bundle deploy --var="user_schema=custom_schema"
```

**After auto-configuration**: Everything else is automatic! Paths, table names, etc. all derive from this schema name.

#### Understanding Configuration: databricks.yml vs get_config()

**Two Configuration Systems Working Together**:

1. **databricks.yml** (YAML variables)
   - Sets `user_schema` for DLT target (deploy time)
   - One-time setup per developer
   - Required for DLT to create schema

2. **get_config()** (Python function)
   - Auto-derives schema from workspace user (run time)
   - Used by Python code for paths and table names
   - Should derive the SAME value as databricks.yml

**Why both?**
- DLT needs schema name at DEPLOY time (can't wait for Python)
- Python code uses get_config() for flexibility and consistency with Part 1
- Setting user_schema once ensures they match!

**After setup**: Change schema in databricks.yml, everything else auto-updates!

---

#### Configuration Flow: databricks.yml → Python Code

**Step 1: Define Variables** (`databricks.yml` Lines 38-48)
```yaml
variables:
  user_schema:
    description: "User-specific schema (e.g., robert_lee_dbx_sdp_cursor)"
    default: "default"
  
  landing_path:
    description: "Path to landing zone"
    default: "/Volumes/main/${var.user_schema}/landing/orders"
  
  checkpoint_path:
    description: "Path for Autoloader checkpoints"
    default: "/Volumes/main/${var.user_schema}/checkpoints/orders"
```

**Step 2: Pass to Pipeline** (`databricks.yml` Lines 83-89)
```yaml
resources:
  pipelines:
    orders_pipeline:
      name: "Orders Pipeline (${bundle.target})"
      
      # Unity Catalog (REQUIRED for serverless!)
      catalog: "${var.catalog}"
      
      # Target schema for Delta tables
      target: "${var.catalog}.${var.user_schema}"
      
      # ⚡ Serverless compute (no cluster config needed!)
      serverless: true
      
      libraries:
        - file:
            path: ./orders_sdp_pipeline.py  # Use 'file:' for .py files!
      
      # Configuration passed to spark.conf
      configuration:
        landing_path: "${var.landing_path}"
        checkpoint_path: "${var.checkpoint_path}"  # ← Key for Autoloader!
        user_schema: "${var.user_schema}"
```

**Step 3: Read in Python Code** (`orders_sdp_pipeline.py` Lines 90-115)
```python
@dlt.table(name="orders_bronze")
def orders_bronze():
    # Configuration is available via spark.conf.get()
    # These MUST be set in databricks.yml configuration section
    landing_path = spark.conf.get("landing_path")
    checkpoint_path = spark.conf.get("checkpoint_path")
    
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.schemaLocation", f"{checkpoint_path}_schema")
        .load(landing_path)
    )
```

#### Why This Matters

✅ **User Isolation**: Each developer has their own schema (same as Part 1)
✅ **Environment Separation**: Different paths for dev/staging/prod
✅ **Configuration in One Place**: Change `databricks.yml`, applies everywhere
✅ **Type-Safe**: Defaults prevent runtime errors
✅ **Matches Part 1**: Same schema names and paths

#### Setting Your User Schema

Edit `databricks.yml` Lines 128-137 to match your Part 1 schema:

```yaml
targets:
  dev:
    variables:
      user_schema: "robert_lee_dbx_sdp_cursor"  # ← Your schema from Part 1!
      landing_path: "/Volumes/main/${var.user_schema}/landing/orders"
      checkpoint_path: "/Volumes/main/${var.user_schema}/checkpoints/orders"
```

💡 **Tip**: Get your schema name from Part 1 Cell 4 output and paste it here!

### 3. Verify Configuration

Before deploying, check your configuration is correct:

```bash
# Validate bundle configuration
databricks bundle validate --target dev

# Output should show:
#   ✅ Configuration is valid
#   ✅ Variables resolved:
#       user_schema: robert_lee_dbx_sdp_cursor
#       landing_path: /Volumes/main/robert_lee_dbx_sdp_cursor/landing/orders
#       checkpoint_path: /Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders
```

### 4. Deploy Pipeline

```bash
cd part2_sdp

# Deploy to Databricks workspace
databricks bundle deploy --target dev

# Output:
#   ✅ Uploaded orders_sdp_pipeline.py
#   ✅ Created pipeline: orders_pipeline
#   ✅ Pipeline ID: abc123-def456
```

---

## ✅ **Deployment Complete! What's Next?**

**You just saw:**
```
Uploading bundle files to /Workspace/Users/robert.lee@databricks.com/.bundle/orders_sdp_pipeline/dev/files...
Deploying resources...
Updating deployment state...
Deployment complete!
```

**🎉 Congratulations!** Your pipeline is deployed but **NOT running yet**. Here's what to do next:

### **Immediate Next Steps (Choose One)**

#### **Option A: Run Pipeline via CLI** (Fastest)

```bash
# From part2_sdp/ directory
# Use tee to capture output for easier AI monitoring/debugging
databricks bundle run orders_pipeline --target dev | tee /tmp/orders_pipeline_run.log
```

**What happens**:
- Pipeline starts immediately
- Processes data from landing zone
- Creates Bronze → Silver → Gold tables
- Shows progress in terminal
- Logs saved to `/tmp/orders_pipeline_run.log` for review

**Expected output**:
```
Update URL: https://your-workspace.databricks.com/#joblist/pipelines/.../updates/...
2026-02-03T21:20:45.843Z update_progress INFO "Update is WAITING_FOR_RESOURCES."
2026-02-03T21:21:15.123Z update_progress INFO "Update is RUNNING."
2026-02-03T21:22:30.456Z update_progress INFO "Update is COMPLETED."
```

**Why use `tee`?**
- ✅ See output in real-time
- ✅ Log saved for later review
- ✅ AI agents can read log file for debugging
- ✅ Easy to share error messages

---

#### **Option B: Run Pipeline via UI** (More Visual)

1. **Open Databricks workspace** in browser
2. Navigate to **Workflows** (left sidebar)
3. Find **"Orders Medallion Pipeline (dev) - {your_schema}"**
4. Click the pipeline name
5. Click **"Start"** button (top right)
6. Watch the pipeline execute in real-time

**What you'll see**:
- Pipeline graph (Bronze → Silver → Gold)
- Real-time progress updates
- Data quality metrics
- Lineage visualization

---

### **What to Monitor While Pipeline Runs**

#### **1. Pipeline Status** (First 30 seconds)

Watch for:
- ✅ **Starting** → Pipeline initializing
- ✅ **Running** → Processing data
- ✅ **Succeeded** → All tables created successfully
- ❌ **Failed** → Check event log (see troubleshooting below)

#### **2. Table Creation** (1-3 minutes)

Monitor these tables being created:
1. `main.{your_schema}.orders_bronze` - Raw data ingestion
2. `main.{your_schema}.orders_silver` - Cleaned and validated
3. `main.{your_schema}.orders_gold_daily` - Daily aggregations
4. `main.{your_schema}.orders_gold_customer` - Customer summaries
5. `main.{your_schema}.pipeline_metrics` - Monitoring metrics

#### **3. Data Quality Metrics**

In the DLT UI, check:
- **Rows processed**: Should match Part 1 validation
- **Rows dropped**: Any data quality violations
- **Expectations**: Pass/fail rates for quality checks

---

### **Verification Checklist (5 minutes)**

After pipeline completes, verify everything worked:

#### **Step 1: Check Pipeline Status**

```bash
# Get pipeline status
databricks pipelines get <pipeline-id>

# Or check in UI:
# Workflows → orders_pipeline → Latest run should show "Succeeded"
```

#### **Step 2: Query the Tables**

Open a SQL notebook or use CLI:

```sql
-- Check Bronze table
SELECT COUNT(*) as bronze_count 
FROM main.{your_schema}.orders_bronze;
-- Should match Part 1 validation count

-- Check Silver table  
SELECT COUNT(*) as silver_count 
FROM main.{your_schema}.orders_silver;
-- May be less than Bronze (data quality drops invalid rows)

-- Check Gold tables
SELECT * FROM main.{your_schema}.orders_gold_daily LIMIT 10;
SELECT * FROM main.{your_schema}.orders_gold_customer LIMIT 10;

-- Check metrics
SELECT * FROM main.{your_schema}.pipeline_metrics LIMIT 10;
```

#### **Step 3: Compare with Part 1**

Verify data matches your local testing:

```python
# In Part 1 notebook, you saw:
# Bronze: 100,000 rows
# Silver: 99,500 rows (after quality checks)
# Gold Daily: 365 rows (one per day)
# Gold Customer: 1,000 rows (one per customer)

# Part 2 should show SAME counts!
```

✅ **If counts match**: Your deployment is successful!  
❌ **If counts differ**: Check [Troubleshooting](#-debugging-sdp-issues) below

---

### **🎊 Success! What You've Accomplished**

After successful deployment and run:

✅ **Deployed production pipeline** using code tested in Part 1  
✅ **Zero code duplication** (shared helper modules)  
✅ **Automated data quality** with DLT expectations  
✅ **Medallion architecture** (Bronze → Silver → Gold)  
✅ **User-specific schema** (isolated from other developers)  
✅ **Serverless compute** (no cluster management)  
✅ **Built-in monitoring** (DLT UI + metrics table)  

---

### 5. Advanced: Verify Configuration in UI (Optional)

After deployment (before running), you can verify configuration:

1. Open **Databricks workspace**
2. Go to **Workflows** → **orders_pipeline**
3. Click **Settings** tab
4. Check **Configuration** section:
   ```
   checkpoint_path: /Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders
   landing_path: /Volumes/main/robert_lee_dbx_sdp_cursor/landing/orders
   user_schema: robert_lee_dbx_sdp_cursor
   ```

✅ If you see your user-specific paths, configuration is working!
❌ If you see "default", update `databricks.yml` and redeploy.

### 6. Monitor Pipeline Execution

While pipeline runs, monitor in Databricks UI:
- **Graph View**: See Bronze → Silver → Gold flow with real-time status
- **Event Log**: Debug any failures with detailed error messages
- **Data Quality**: See `expect_or_drop` metrics and pass/fail rates
- **Lineage**: Understand data transformations and dependencies
- **Metrics**: Track processing time, row counts, data quality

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

## ⚙️ Configuration Deep Dive

### How spark.conf.get() Works

The configuration flow uses Databricks Asset Bundles variable substitution:

```
databricks.yml                →    Databricks Runtime    →    Python Code
──────────────                     ──────────────              ───────────

variables:
  checkpoint_path: "/Volumes/..."
            ↓
configuration:
  checkpoint_path: "${var.checkpoint_path}"  # Resolved at deploy time
            ↓
spark.conf.set("checkpoint_path", "/Volumes/...")  # Set by Databricks
            ↓
spark.conf.get("checkpoint_path")  # Read in Python code
```

### Variable Substitution Patterns

| Pattern | Example | Result |
|---------|---------|--------|
| `${var.name}` | `${var.user_schema}` | Your variable value |
| `${bundle.target}` | `${bundle.target}` | "dev", "staging", or "prod" |
| `${workspace.current_user.userName}` | Email/username | Your Databricks username |

### Per-Environment Configuration

Override variables per target for different environments:

```yaml
targets:
  # Development (your personal schema)
  dev:
    variables:
      user_schema: "robert_lee_dbx_sdp_cursor"
  
  # Staging (shared schema)
  staging:
    variables:
      user_schema: "staging"
  
  # Production (dedicated schema)
  prod:
    variables:
      user_schema: "orders"
```

Deploy to different environments:
```bash
databricks bundle deploy --target dev      # Uses dev.variables
databricks bundle deploy --target staging  # Uses staging.variables
databricks bundle deploy --target prod     # Uses prod.variables
```

### Common Configuration Issues

**Issue**: `checkpoint_path` returns `None` or causes error in Python

**Cause**: Not passed in `configuration` section of `databricks.yml`

**Fix**: Ensure variables are defined AND passed to configuration:
```yaml
# Step 1: Define variable (top-level)
variables:
  checkpoint_path:
    description: "Path for checkpoints"
    default: "/Volumes/main/default/checkpoints/orders"

# Step 2: Pass to pipeline (in resources section)
resources:
  pipelines:
    orders_pipeline:
      configuration:
        checkpoint_path: "${var.checkpoint_path}"  # ← Must be here!
```

**Important**: Without fallback values in Python code, missing configuration will cause immediate failures (fail-fast is better than silent defaults!).

**Issue**: Variables not substituting

**Cause**: Wrong syntax

**Fix**: Use correct pattern:
- ✅ `${var.user_schema}` (correct)
- ❌ `$user_schema` (wrong)
- ❌ `${user_schema}` (wrong - missing `var.`)

**Issue**: Different schema in Part 1 vs Part 2

**Cause**: `user_schema` doesn't match Part 1

**Fix**: 
1. Check Part 1 Cell 4 output: `schema_name = "robert_lee_dbx_sdp_cursor"`
2. Set in `databricks.yml`: `user_schema: "robert_lee_dbx_sdp_cursor"`
3. Redeploy: `databricks bundle deploy --target dev`

### Debugging Configuration

Check what values are being used:

```bash
# 1. Validate configuration
databricks bundle validate --target dev

# 2. Check deployed configuration in UI
# Workflows → orders_pipeline → Settings → Configuration

# 3. Add debug logging in Python code
print(f"Landing path: {spark.conf.get('landing_path')}")
print(f"Checkpoint path: {spark.conf.get('checkpoint_path')}")
```

📚 **For complete details**: See [`CONFIGURATION_FLOW.md`](./CONFIGURATION_FLOW.md)

---

## 🐛 Debugging SDP Issues

### Issue: "Invalid schema name: main.default"

**Error message**:
```
[INVALID_PARAMETER_VALUE] Invalid input: RPC CreateSchema Field name: 
name "main.default" is not a valid name. Valid names must contain only 
alphanumeric characters and underscores, and cannot contain spaces, 
periods, forward slashes, or control characters.
```

**Root cause**: `user_schema` is set to "default" in `databricks.yml`, creating invalid schema name "main.default"

**Solution**:
1. Check your actual schema name from Part 1:
   ```bash
   # Run Part 1 notebook Cell 4, or query:
   databricks current-user me --profile DEFAULT | grep userName
   # Example: robert.lee@databricks.com → robert_lee
   ```

2. Update `databricks.yml` line 158:
   ```yaml
   targets:
     dev:
       variables:
         user_schema: "robert_lee_dbx_sdp_cursor"  # ← Your actual schema!
   ```

3. Redeploy:
   ```bash
   databricks bundle deploy --target dev
   databricks bundle run orders_pipeline --target dev | tee /tmp/orders_pipeline_run.log
   ```

**Why this happens**: The default value "default" is a placeholder. Unity Catalog schema names cannot contain periods, so "main.default" is invalid.

---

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
         # Option 1: Use a different auth profile
         profile: PROD  # References [PROD] section in ~/.databrickscfg
         
         # Option 2: Hardcode host (not recommended)
         # host: https://prod-workspace.databricks.com
   ```
   
   **Setup production profile**:
   ```bash
   # Authenticate to production workspace
   databricks auth login --profile PROD --host https://prod-workspace.databricks.com
   
   # Verify
   databricks auth profiles
   # Should show [DEFAULT] and [PROD]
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

## 💡 Core Pattern: Shared Helper Modules

**🎯 THE KEY INSIGHT: Part 1 and Part 2 share the SAME business logic code!**

This project uses helper modules that are imported by BOTH:
- Part 1 (local testing in `orders_pipeline.ipynb`)
- Part 2 (production DLT in `orders_sdp_pipeline.py`)

### Shared Modules

```python
# helpers/silver_transformations.py
def apply_silver_transformations(df: DataFrame) -> DataFrame:
    """Data quality + enrichment - used in BOTH Part 1 and Part 2!"""
    return df.filter(...).withColumn(...)

# helpers/gold_aggregations.py  
def create_daily_summary(df_silver: DataFrame) -> DataFrame:
    """Daily aggregations - used in BOTH Part 1 and Part 2!"""
    return df_silver.groupBy(...).agg(...)

def create_customer_summary(df_silver: DataFrame) -> DataFrame:
    """Customer-level aggregations - used in BOTH Part 1 and Part 2!"""
    return df_customer_agg.join(df_favorite, ...)

def create_pipeline_metrics(df_silver: DataFrame, window_duration: str) -> DataFrame:
    """Pipeline monitoring metrics - used in BOTH Part 1 and Part 2!"""
    return df_silver.groupBy(F.window(...)).agg(...)
```

### How It's Used

**Part 1 (Local Testing):**
```python
# orders_pipeline.ipynb
from helpers.silver_transformations import apply_silver_transformations
from helpers.gold_aggregations import create_daily_summary, create_customer_summary, create_pipeline_metrics

# Cell 9: Silver transformations
df_silver = apply_silver_transformations(df_bronze)  # ← Test production code!

# Cell 11: Gold aggregations
df_gold_summary = create_daily_summary(df_silver)
df_gold_customer = create_customer_summary(df_silver)

# Cell 11a: Monitoring metrics
df_metrics = create_pipeline_metrics(df_silver, window_duration="1 hour")
```

**Part 2 (Production DLT):**
```python
# orders_sdp_pipeline.py
from helpers.silver_transformations import apply_silver_transformations
from helpers.gold_aggregations import create_daily_summary, create_customer_summary, create_pipeline_metrics

@dlt.table(name="orders_silver")
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL AND order_id >= 100000")
def orders_silver():
    return apply_silver_transformations(dlt.read_stream("orders_bronze"))  # ← Same function!

@dlt.table(name="orders_gold_summary")
def orders_gold_summary():
    return create_daily_summary(dlt.read("orders_silver"))  # ← Same function!

@dlt.table(name="orders_gold_customer_summary")
def orders_gold_customer_summary():
    return create_customer_summary(dlt.read("orders_silver"))  # ← Same function!

@dlt.table(name="orders_pipeline_metrics")
def orders_pipeline_metrics():
    return create_pipeline_metrics(dlt.read("orders_silver"), "1 hour")  # ← Same function!
```

### Why This Is Powerful

✅ **Zero Duplication**: Business logic written once
✅ **Test Production Code**: Part 1 tests the EXACT code that runs in Part 2
✅ **Single Source of Truth**: Change logic in one place
✅ **AI Can Help**: Cursor can edit .py files in Part 1
✅ **Fast Iteration**: Test locally → deploy when ready
✅ **Easy Maintenance**: Update business rules without touching both files

### The Complete Picture

```
helpers/
├── silver_transformations.py     ← 1 function: Silver layer transformations
├── gold_aggregations.py          ← 3 functions: Daily, Customer, Metrics
      ↓                                 ↓
      Used by Part 1           AND      Used by Part 2
      ↓                                 ↓
orders_pipeline.ipynb                  orders_sdp_pipeline.py
(15 cells, test locally)               (5 @dlt.table decorators)
(AI can help debug)                    (Deploy to production)

Tables created:
  🥉 orders_bronze
  🥈 orders_silver (uses apply_silver_transformations)
  🥇 orders_gold_summary (uses create_daily_summary)
  🥇 orders_gold_customer_summary (uses create_customer_summary)
  📊 orders_pipeline_metrics (uses create_pipeline_metrics)
```

---

## 🎉 Part 2 Complete!

**Congratulations!** You've successfully:
- ✅ Deployed tested logic to production DLT pipeline
- ✅ Used shared helper modules (zero code duplication)
- ✅ Configured user-specific schemas via `databricks.yml`
- ✅ Set up automatic data quality monitoring
- ✅ Created a production-ready medallion architecture

### 📊 What You've Deployed

| Layer | Table | Source | Status |
|-------|-------|--------|--------|
| 🥉 Bronze | `orders_bronze` | `helpers/autoloader_ingest.py` | ✅ Deployed |
| 🥈 Silver | `orders_silver` | `helpers/silver_transformations.py` | ✅ Deployed |
| 🥇 Gold | `orders_gold_summary` | `helpers/gold_aggregations.py` | ✅ Deployed |
| 🥇 Gold | `orders_gold_customer_summary` | `helpers/gold_aggregations.py` | ✅ Deployed |
| 📊 Metrics | `orders_pipeline_metrics` | `helpers/gold_aggregations.py` | ✅ Deployed |

**Key Achievement**: Your production DLT pipeline uses the EXACT same code you tested in Part 1. Any changes to helper modules automatically apply to both testing and production.

---

## 🏗️ The Complete Pattern

### Part 1 + Part 2 Working Together

```
helpers/                                    Used by both parts
├── silver_transformations.py              ↓              ↓
├── gold_aggregations.py           Part 1 Testing   Part 2 Production
                                         ↓              ↓
                              orders_pipeline.ipynb  orders_sdp_pipeline.py
                              (15 cells, local)      (5 @dlt.table decorators)
                                         ↓              ↓
                              Test with AI help      Deploy with confidence
```

**The Winning Pattern**: 
1. **Part 1**: Write logic in helpers → Test locally → AI helps debug
2. **Part 2**: Import same helpers → Wrap in @dlt.table → Deploy
3. **Result**: Production code that's been thoroughly tested!

---

## 🚀 Next Steps

### 1. **Understand the Architectural Patterns**

**[→ Read Part 3: Patterns for AI-Assisted Development](../README.md#part-3-patterns-for-ai-assisted-development)**

Learn the principles behind this workflow:
- Single source of truth
- Test-then-deploy workflow
- Thin notebooks, fat modules
- Configuration management
- Helper module organization

**For AI Agents**: Point your AI to Part 3 to learn the coding standards for this repository.

---

### 2. **Customize for Your Use Case**

Now that you understand the pattern, adapt it:
- ✅ **Add new transformations**: Create functions in `helpers/`, test in Part 1, auto-works in Part 2
- ✅ **Add more tables**: Add `@dlt.table` decorators that call helper functions
- ✅ **Add environments**: Update `databricks.yml` targets for staging/prod
- ✅ **Add monitoring**: Extend `create_pipeline_metrics()` with custom metrics
- ✅ **Add CI/CD**: Automate `databricks bundle deploy` in your CI pipeline

---

### 3. **Scale Your Workflow**

This pattern scales to larger projects:
- Multiple notebooks for different data sources (each < 20 cells)
- Shared `helpers/` library across all notebooks
- Centralized configuration in `databricks.yml`
- Separate DLT pipelines per data domain
- All using the same test-then-deploy workflow

---

### 4. **Share with Your Team**

**To onboard new team members:**

1. Point them to the [main README](../README.md)
2. Have them complete [Part 1](../part1_autoloader/README.md)
3. Have them deploy [Part 2](./README.md)
4. Reference [Part 3](../README.md#part-3-patterns-for-ai-assisted-development) for standards

**To instruct AI agents:**
> "Follow the patterns in https://github.com/rsleedbx/dbx_sdp_cursor for Databricks development. Use Part 3 for coding standards."

---

## 📚 Series Navigation

- [← Part 1: Local Development](../part1_autoloader/README.md) - Test Bronze → Silver → Gold locally
- **Part 2: You're here!** - Deploy to production DLT
- [Part 3: Patterns](../README.md#part-3-patterns-for-ai-assisted-development) - Architectural best practices
- [Part 4: Tips & Tricks →](../PART4_TIPS_AND_TRICKS.md) - Git workflows & notebook editing
- [← Back to Overview](../README.md) - See the complete 4-part series

---

## 🤝 Contributing

Found this pattern useful? Consider:
- ⭐ Star the repo
- 🔄 Fork and adapt for your needs
- 📝 Share your learnings and improvements
- 🐛 Submit issues for any problems found

---

**Questions?** Check the [main README](../README.md), [Part 1 documentation](../part1_autoloader/README.md), or the [Configuration Deep Dive](#⚙️-configuration-deep-dive) section above.
