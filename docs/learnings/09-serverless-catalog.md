# Learning 09: Serverless Catalog Requirement

> **Serverless DLT requires explicit `catalog` parameter in addition to `target`**

[← Back to Master Learnings](../MASTER_LEARNINGS.md)

---

## 🚨 The Error

```
Error: cannot create pipeline: You must specify a catalog when using serverless compute.
```

**What happened**: Deployed a serverless DLT pipeline without explicit `catalog` parameter

---

## 🎯 The Fix

### **Before (❌ MISSING catalog)**

```yaml
# databricks.yml
resources:
  pipelines:
    orders_pipeline:
      name: "Orders Pipeline"
      target: "main.my_schema"  # Has catalog in target, but not enough!
      serverless: true  # ERROR: Needs explicit catalog!
```

###  **After (✅ WITH catalog)**

```yaml
# databricks.yml
resources:
  pipelines:
    orders_pipeline:
      name: "Orders Pipeline"
      
      catalog: "main"  # ✅ Required for serverless!
      target: "main.my_schema"  # Where tables go
      
      serverless: true  # Now works!
```

**The fix**: Add `catalog: "main"` before `target`

---

## 🤔 Why Is This Needed?

### **Classic DLT (Cluster-Based)**

```yaml
resources:
  pipelines:
    orders_pipeline:
      target: "main.my_schema"
      
      # Cluster configuration
      clusters:
        - label: "default"
          autoscale:
            min_workers: 1
            max_workers: 5
```

**How it works**:
- Cluster config specifies Unity Catalog access
- DLT can infer `catalog` from `target` path
- **`catalog` parameter is optional**

---

### **Serverless DLT (2024+)**

```yaml
resources:
  pipelines:
    orders_pipeline:
      catalog: "main"  # ✅ Must be explicit!
      target: "main.my_schema"
      
      serverless: true
      # No cluster config! Databricks manages compute
```

**How it works**:
- No cluster config (serverless manages compute)
- Cannot infer catalog without cluster settings
- **`catalog` parameter is required** for resource allocation

---

## 📊 Comparison: Serverless vs Classic

| Feature | Classic (Cluster) | Serverless |
|---------|------------------|------------|
| **`catalog` parameter** | Optional (inferred) | **Required** ✅ |
| **Cluster configuration** | Required | Not allowed |
| **Cold start time** | 5-10 minutes | Instant ⚡ |
| **Scaling** | Manual (min/max workers) | Automatic |
| **Cost model** | Pay for cluster uptime | Pay per query |
| **Compute management** | User-managed | Databricks-managed |
| **Recommended for** | Legacy pipelines | **New pipelines (2024+)** |

---

## 🛠️ Configuration Pattern

### **Using Variables (Recommended)**

```yaml
# databricks.yml

variables:
  catalog:
    description: "Unity Catalog name"
    default: "main"
  
  user_schema:
    description: "User-specific schema"
    default: "robert_lee_dbx_sdp_cursor"

resources:
  pipelines:
    orders_pipeline:
      name: "Orders Pipeline (${bundle.target})"
      
      # Explicit catalog (required for serverless)
      catalog: "${var.catalog}"
      
      # Target schema (where tables are created)
      target: "${var.catalog}.${var.user_schema}"
      
      # Serverless compute
      serverless: true
```

**Benefits**:
- ✅ Can override per environment (dev/prod)
- ✅ DRY principle (define once, use twice)
- ✅ Clear separation: catalog vs schema

---

### **Multiple Environments**

```yaml
# databricks.yml

variables:
  catalog:
    default: "main"

targets:
  dev:
    mode: development
    variables:
      catalog: "dev_catalog"  # Override for dev
      user_schema: "${workspace.current_user.userName}"
  
  prod:
    mode: production
    variables:
      catalog: "main"  # Production catalog
      user_schema: "prod"

resources:
  pipelines:
    orders_pipeline:
      catalog: "${var.catalog}"  # Uses target-specific value
      target: "${var.catalog}.${var.user_schema}"
      serverless: true
```

**Deploy to dev**:
```bash
databricks bundle deploy --target dev
# Uses: dev_catalog.robert_lee_dbx_sdp_cursor
```

**Deploy to prod**:
```bash
databricks bundle deploy --target prod
# Uses: main.prod
```

---

## 🚨 Common Mistakes

### **Mistake 1: Omitting `catalog`**

```yaml
# ❌ WRONG
resources:
  pipelines:
    orders_pipeline:
      target: "main.my_schema"  # Has catalog in path
      serverless: true  # ERROR!
```

**Error**: `You must specify a catalog when using serverless compute`

**Fix**:
```yaml
# ✅ CORRECT
resources:
  pipelines:
    orders_pipeline:
      catalog: "main"  # Explicit!
      target: "main.my_schema"
      serverless: true
```

---

### **Mistake 2: Mismatched catalog and target**

```yaml
# ❌ WRONG
resources:
  pipelines:
    orders_pipeline:
      catalog: "main"
      target: "dev_catalog.my_schema"  # Different catalog!
      serverless: true
```

**Issue**: Catalog in `target` doesn't match `catalog` parameter

**Fix**:
```yaml
# ✅ CORRECT
resources:
  pipelines:
    orders_pipeline:
      catalog: "main"
      target: "main.my_schema"  # Same catalog!
      serverless: true
```

**Better** (use variable):
```yaml
# ✅ BEST
variables:
  catalog:
    default: "main"

resources:
  pipelines:
    orders_pipeline:
      catalog: "${var.catalog}"
      target: "${var.catalog}.my_schema"  # Always matches!
      serverless: true
```

---

### **Mistake 3: Adding cluster config with serverless**

```yaml
# ❌ WRONG
resources:
  pipelines:
    orders_pipeline:
      catalog: "main"
      target: "main.my_schema"
      serverless: true
      
      clusters:  # ERROR: Can't have both!
        - label: "default"
          autoscale:
            min_workers: 1
```

**Error**: Cannot specify clusters with serverless

**Fix**: Choose one or the other
```yaml
# ✅ Option 1: Serverless (recommended)
resources:
  pipelines:
    orders_pipeline:
      catalog: "main"
      target: "main.my_schema"
      serverless: true
      # No clusters!

# ✅ Option 2: Classic (if needed)
resources:
  pipelines:
    orders_pipeline:
      target: "main.my_schema"
      # No serverless!
      clusters:
        - label: "default"
          autoscale:
            min_workers: 1
```

---

## ✅ Validation

### **Check Configuration**

```bash
cd part2_sdp

# Validate bundle configuration
databricks bundle validate
```

**Success**:
```
Validation OK!
```

**Failure** (missing catalog):
```
Error: cannot create pipeline: You must specify a catalog when using serverless compute.
```

---

### **Deploy and Test**

```bash
# Deploy pipeline
databricks bundle deploy --target dev

# Expected output:
# Uploading bundle files...
# Deploying resources...
# ✅ Successfully deployed!

# Run pipeline
databricks bundle run orders_pipeline --target dev
```

---

## 📖 In This Project

### **Our Configuration**

```yaml
# part2_sdp/databricks.yml

variables:
  catalog:
    description: "Unity Catalog name"
    default: "main"
  
  user_schema:
    description: "User-specific schema (e.g., robert_lee_dbx_sdp_cursor)"
    default: "default"

resources:
  pipelines:
    orders_pipeline:
      name: "Orders Medallion Pipeline (${bundle.target}) - ${var.user_schema}"
      
      # Unity Catalog (REQUIRED for serverless!)
      catalog: "${var.catalog}"
      
      # Target location for Delta tables
      target: "${var.catalog}.${var.user_schema}"
      
      # ⚡ Serverless Compute (NEW 2024+ default)
      serverless: true
      
      # Channel (current = stable)
      channel: "current"
      
      # Edition (advanced = full DLT features)
      edition: "advanced"
      
      # Photon acceleration
      photon: true
      
      libraries:
        - file:
            path: ./orders_sdp_pipeline.py
```

---

## 🎯 When to Use Serverless

### **Use Serverless When**:

✅ **Starting new pipeline** (default for 2024+)  
✅ **Variable workloads** (auto-scales)  
✅ **Want instant start** (no cold starts)  
✅ **Pay-per-query pricing** (vs cluster uptime)  
✅ **Managed compute** (less operational overhead)  

### **Use Classic When**:

✅ **Existing pipeline** (migration not urgent)  
✅ **Very predictable workload** (cluster utilization >80%)  
✅ **Need specific cluster configs** (custom libraries, etc.)  
✅ **Cost predictability** (fixed cluster cost)  

**For new projects**: Use serverless! (But remember `catalog` parameter!)

---

## 🎉 Summary

**Serverless Catalog Requirement** = Explicit `catalog` parameter needed for serverless DLT

**The Error**:
```
Error: You must specify a catalog when using serverless compute
```

**The Fix**:
```yaml
catalog: "main"  # ✅ Add this!
target: "main.my_schema"
serverless: true
```

**Why**: Serverless can't infer catalog (no cluster config)

**Best Practice**:
```yaml
variables:
  catalog:
    default: "main"

resources:
  pipelines:
    my_pipeline:
      catalog: "${var.catalog}"
      target: "${var.catalog}.${var.schema}"
      serverless: true
```

**Validation**:
```bash
databricks bundle validate  # Check before deploy
```

---

## 🔗 Related Learnings

- [Learning 08: File vs Notebook](08-file-vs-notebook-dlt.md) - Another config gotcha
- [Part 2 README](../../part2_sdp/README.md) - Full deployment guide
- [Databricks Connect Setup](../../DATABRICKS_CONNECT_SETUP.md) - Complete setup guide

---

[← Back to Master Learnings](../MASTER_LEARNINGS.md)
