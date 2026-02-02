# Instructions for AI Agents

> **Quick Reference**: Use this file when helping developers work with this repository.

---

## 🎯 Repository Purpose

This repository demonstrates a **production-ready pattern** for developing Databricks pipelines with AI assistance:
1. **Part 1**: Test all logic locally with AI help
2. **Part 2**: Deploy tested logic to production DLT
3. **Part 3**: Follow architectural patterns

---

## 🤖 Core Principles for AI Agents

When helping a developer with this codebase, follow these principles:

### 1. **Single Source of Truth**

**Rule**: Business logic lives in `helpers/` modules, imported by both Part 1 (testing) and Part 2 (production).

**Example**:
```python
# ✅ CORRECT: Logic in helper module
# helpers/silver_transformations.py
def apply_silver_transformations(df: DataFrame) -> DataFrame:
    return df.filter(...).withColumn(...)

# Part 1: orders_pipeline.ipynb Cell 9
df_silver = apply_silver_transformations(df_bronze)

# Part 2: orders_sdp_pipeline.py
@dlt.table(name="orders_silver")
def orders_silver():
    return apply_silver_transformations(dlt.read_stream("orders_bronze"))
```

**❌ INCORRECT**: Duplicating logic in both files

---

### 2. **Test Before Deploy**

**Rule**: When adding new transformations, ALWAYS test in Part 1 notebook before updating Part 2.

**Workflow**:
1. Developer asks: "Add validation that quantity > 0"
2. You respond:
   - Add to `helpers/silver_transformations.py`
   - Test in `orders_pipeline.ipynb` Cell 9
   - Show that it automatically works in Part 2 (same import)
3. Developer runs Part 1 locally → sees results → deploys Part 2

**Why**: AI can see errors in Part 1, but cannot debug DLT errors in Part 2.

---

### 3. **Thin Notebooks, Fat Modules**

**Rule**: Keep notebooks small (<20 cells), move complex logic to `.py` files.

**Size Limits**:
| File Type | Max Size | Reason |
|-----------|----------|--------|
| `.ipynb` notebooks | <20 cells, <200 lines | AI works reliably with small notebooks |
| `.py` modules | <500 lines | One responsibility per module |
| Functions | <100 lines | Easy to understand and test |

**Example**:
```python
# ❌ BAD: All logic in notebook (Cell becomes 200+ lines)
df_silver = (
    df_bronze
    .filter("order_id IS NOT NULL")
    .filter("customer_id > 0")
    # ... 50 more lines ...
)

# ✅ GOOD: Logic in helper, notebook calls it
# orders_pipeline.ipynb (3 lines)
from helpers.silver_transformations import apply_silver_transformations
df_silver = apply_silver_transformations(df_bronze)

# helpers/silver_transformations.py (50 lines)
def apply_silver_transformations(df: DataFrame) -> DataFrame:
    # Complex logic here
    return df.filter(...).withColumn(...)
```

---

### 4. **User-Specific Schemas**

**Rule**: Always use dynamic schema names based on user email to avoid conflicts.

**Pattern**:
```python
# Part 1: orders_pipeline.ipynb Cell 4
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
my_email = w.current_user.me().user_name  # robert.lee@company.com
username = my_email.split('@')[0].replace('.', '_')  # robert_lee
schema_name = f"{username}_dbx_sdp_cursor"  # robert_lee_dbx_sdp_cursor

# Use everywhere:
TARGET_TABLE = f"main.{schema_name}.orders_bronze"
LANDING_PATH = f"/Volumes/main/{schema_name}/landing/orders"
```

**Why**: Multiple developers can work in same workspace without conflicts.

---

### 5. **Configuration Management**

**Rule**: Configuration defined in `databricks.yml`, passed via `spark.conf`, read in Python.

**Flow**:
```yaml
# databricks.yml
variables:
  checkpoint_path: "/Volumes/main/${var.user_schema}/checkpoints/orders"

configuration:
  checkpoint_path: "${var.checkpoint_path}"
```

```python
# Python code (Part 1 and Part 2)
checkpoint_path = spark.conf.get(
    "checkpoint_path",
    "/Volumes/main/default/checkpoints/orders"  # Fallback
)
```

**Why**: Different configs for dev/staging/prod without code changes.

---

## 📁 File Organization

### When to Create/Edit Files

| Developer Says | You Should |
|----------------|------------|
| "Add Silver transformation" | Edit `helpers/silver_transformations.py` + test in Part 1 Cell 9 |
| "Add Gold aggregation" | Edit `helpers/gold_aggregations.py` + test in Part 1 Cell 11 |
| "Add new data source" | Create new helper in `helpers/` + add test cells in Part 1 |
| "Add DLT table" | Add `@dlt.table` in Part 2 that imports existing helper |
| "Change business rule" | Edit the helper module (applies to both Part 1 & 2 automatically) |
| "Add environment" | Add target in `databricks.yml` |

---

## 🚨 Common Mistakes to Avoid

### ❌ DON'T: Duplicate logic between Part 1 and Part 2

```python
# ❌ BAD: Logic in both files
# orders_pipeline.ipynb
df_silver = df_bronze.filter("quantity > 0").withColumn(...)

# orders_sdp_pipeline.py
@dlt.table(name="orders_silver")
def orders_silver():
    return dlt.read_stream("orders_bronze").filter("quantity > 0").withColumn(...)
```

### ✅ DO: Single source of truth in helper

```python
# ✅ GOOD: Logic in one place
# helpers/silver_transformations.py
def apply_silver_transformations(df):
    return df.filter("quantity > 0").withColumn(...)

# Both Part 1 and Part 2 import and use it
```

---

### ❌ DON'T: Add logic directly to DLT without testing

```python
# ❌ BAD: Writing new logic in Part 2 first
@dlt.table(name="orders_silver")
def orders_silver():
    return (
        dlt.read_stream("orders_bronze")
        .withColumn("new_column", F.when(...))  # ← Untested!
    )
```

### ✅ DO: Test in Part 1 first

```python
# ✅ GOOD: Test in Part 1 first
# 1. Add to helpers/silver_transformations.py
# 2. Test in orders_pipeline.ipynb Cell 9
# 3. Verify it works with AI help
# 4. Then it automatically works in Part 2 (same import)
```

---

### ❌ DON'T: Put complex logic in notebooks

```python
# ❌ BAD: 100-line cell in notebook
# Cell 9: (100+ lines of complex window functions, joins, etc.)
```

### ✅ DO: Extract to helper modules

```python
# ✅ GOOD: Simple notebook, complex logic in helper
# Cell 9: (3 lines)
from helpers.gold_aggregations import create_customer_summary
df_customer = create_customer_summary(df_silver)

# helpers/gold_aggregations.py: (100 lines of complex logic)
```

---

## 🔧 Common Tasks

### Adding a New Transformation

Developer: "Add a column `order_value = quantity * 10`"

**Your Response**:
```python
# 1. Edit helpers/silver_transformations.py
def apply_silver_transformations(df: DataFrame) -> DataFrame:
    return (
        df
        .filter(...)
        .withColumn("order_value", F.col("quantity") * 10)  # ← Add here
    )

# 2. Test in Part 1: orders_pipeline.ipynb Cell 9
# Run the cell to verify the new column appears

# 3. Part 2 automatically gets the change (same import)
```

---

### Adding a New Gold Table

Developer: "Create a table with daily product sales"

**Your Response**:
```python
# 1. Add function to helpers/gold_aggregations.py
def create_daily_product_sales(df_silver: DataFrame) -> DataFrame:
    """Create daily product sales aggregation."""
    return (
        df_silver
        .groupBy("date", "product")
        .agg(F.sum("quantity").alias("total_quantity"))
    )

# 2. Test in Part 1: Add new cell after Cell 11
df_product_sales = create_daily_product_sales(df_silver)
df_product_sales.show()

# 3. Add to Part 2: orders_sdp_pipeline.py
@dlt.table(name="orders_daily_product_sales")
def orders_daily_product_sales():
    return create_daily_product_sales(dlt.read("orders_silver"))
```

---

### Debugging DLT Errors

Developer: "DLT pipeline failed with error in Silver table"

**Your Response**:
```
Let's reproduce the error locally in Part 1 where I can see the full stack trace:

1. Open orders_pipeline.ipynb
2. Run up to Cell 9 (Silver transformations)
3. Check the error message
4. I can see the issue: [explain error]
5. Let's fix it in helpers/silver_transformations.py
6. Rerun Cell 9 to verify the fix
7. Once working, redeploy Part 2 (same code, so will work)
```

**Why**: AI can see and debug errors in Part 1, but cannot see DLT runtime errors.

---

## 📚 Documentation Structure

When developer asks about:
- **"How to get started?"** → Point to [Part 1 README](part1_autoloader/README.md)
- **"How to deploy?"** → Point to [Part 2 README](part2_sdp/README.md)
- **"What are the patterns?"** → Point to [Part 3 in main README](README.md#part-3-patterns-for-ai-assisted-development)
- **"How to configure for my environment?"** → Point to Part 2 [Configuration Deep Dive](part2_sdp/README.md#⚙️-configuration-deep-dive)

---

## 🎯 Success Criteria

Developer is successful when:
- ✅ Part 1 notebook runs end-to-end locally
- ✅ All 5 tables created and validated
- ✅ Helper modules contain all business logic
- ✅ Part 2 DLT pipeline deploys without errors
- ✅ Same helpers imported in both parts
- ✅ Zero code duplication

---

## 💡 Quick Responses

### "Can you add [feature]?"
"Sure! I'll add it to the helper module, test it in Part 1, then it will automatically work in Part 2. Let's start with..."

### "Why did my DLT pipeline fail?"
"Let's reproduce the error in Part 1 where I can see the full stack trace and help debug. Open orders_pipeline.ipynb and..."

### "How do I change [business rule]?"
"Edit the helper module at helpers/[module].py. The change will apply to both Part 1 (testing) and Part 2 (production) automatically."

### "Should I put this in the notebook or a helper?"
"If it's more than 5-10 lines or has complex logic, put it in helpers/. If it's just orchestration or calling functions, keep it in the notebook."

---

**For more details**: See [Part 3: Patterns for AI-Assisted Development](README.md#part-3-patterns-for-ai-assisted-development) in the main README.
