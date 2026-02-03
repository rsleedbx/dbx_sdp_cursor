# Learning 08: File vs Notebook in DLT

> **Use `file:` for `.py` files, `notebook:` for `.ipynb` files in DLT configuration**

[← Back to Master Learnings](../MASTER_LEARNINGS.md)

---

## 🚨 The Error

```
Error: expected a notebook for "resources.pipelines.orders_pipeline.libraries[0].notebook.path" 
but got a file: file at /Users/robert.lee/github/dbx_sdp_cursor/part2_sdp/orders_sdp_pipeline.py is not a notebook
```

**What happened**: Used `notebook:` for a `.py` file in `databricks.yml`

---

## 🎯 The Fix

### **Before (❌ WRONG)**

```yaml
# databricks.yml
resources:
  pipelines:
    orders_pipeline:
      name: "Orders Pipeline"
      target: "main.my_schema"
      serverless: true
      
      libraries:
        - notebook:  # ❌ WRONG for .py file!
            path: ./orders_sdp_pipeline.py
```

### **After (✅ CORRECT)**

```yaml
# databricks.yml
resources:
  pipelines:
    orders_pipeline:
      name: "Orders Pipeline"
      target: "main.my_schema"
      serverless: true
      
      libraries:
        - file:  # ✅ CORRECT for .py file!
            path: ./orders_sdp_pipeline.py
```

**The fix**: One word! `notebook:` → `file:`

---

## 📚 The Rules

### **When to use `file:`**

```yaml
libraries:
  - file:
      path: ./pipeline.py  # ✅ Python file (.py)
```

**Use for**:
- Python files (`.py`)
- File in bundle directory
- Programmatic pipeline definitions

**Benefits**:
- ✅ Better version control (readable diffs)
- ✅ IDE support (linting, autocomplete)
- ✅ Import statements work
- ✅ Can import helper modules
- ✅ Enables "Single Source of Truth" pattern

---

### **When to use `notebook:`**

**Option 1: Notebook in bundle**
```yaml
libraries:
  - notebook:
      path: ./pipeline.ipynb  # ✅ Jupyter notebook (.ipynb)
```

**Option 2: Workspace notebook**
```yaml
libraries:
  - notebook:
      path: /Workspace/Users/user@databricks.com/pipeline  # ✅ Workspace path
```

**Use for**:
- Jupyter notebooks (`.ipynb`)
- Existing workspace notebooks
- Interactive development style

---

## 🤔 Why This Project Uses `.py` Files

### **Python Files Enable the Pattern**

```python
# Part 1: Test helper locally (orders_pipeline.ipynb)
from helpers.silver_transformations import apply_silver_transformations

df_silver = apply_silver_transformations(df_bronze)
# ✅ Works! Import statement

# Part 2: Use same helper in DLT (orders_sdp_pipeline.py)
from part1_autoloader.helpers.silver_transformations import apply_silver_transformations

@dlt.table()
def orders_silver():
    return apply_silver_transformations(dlt.read_stream("orders_bronze"))
# ✅ Works! Import statement
```

**Key insight**: Both can import from `helpers/` because they're Python files!

---

### **Notebooks Have Limitations**

**If using `.ipynb` for DLT**:
```python
# ❌ Hard to import from other notebooks
# ❌ Git diffs are messy (JSON format)
# ❌ Limited IDE support
# ❌ Can't easily share code with Part 1

@dlt.table()
def orders_silver():
    # All logic must be inline or copy-pasted
    return (
        dlt.read_stream("orders_bronze")
        .filter(...)  # Can't import this from helpers
        .withColumn(...)  # All inline!
    )
```

---

## 📊 Comparison

| Feature | `.py` file | `.ipynb` notebook |
|---------|-----------|-------------------|
| **Git diffs** | ✅ Readable | ❌ JSON noise |
| **Import helpers** | ✅ Easy | ❌ Difficult |
| **IDE support** | ✅ Full | ⚠️ Limited |
| **Code reuse** | ✅ Import/export | ❌ Copy-paste |
| **Version control** | ✅ Git-friendly | ⚠️ Merge conflicts |
| **Single Source of Truth** | ✅ Enabled | ❌ Blocked |
| **databricks.yml syntax** | `file:` | `notebook:` |

---

## 🛠️ Project Structure

```
part2_sdp/
├── databricks.yml           # Bundle config
└── orders_sdp_pipeline.py   # ← Python file (.py)
    
    Uses: file: { path: ./orders_sdp_pipeline.py }
    
    Why .py?
    - Imports helpers from Part 1
    - Clean Git diffs
    - IDE autocomplete works
    - Enables test-then-deploy pattern
```

---

## 🚨 Common Mistakes

### **Mistake 1: Using `notebook:` for `.py`**

```yaml
# ❌ WRONG
libraries:
  - notebook:
      path: ./pipeline.py  # ERROR!
```

**Result**: Bundle validation fails

**Fix**:
```yaml
# ✅ CORRECT
libraries:
  - file:
      path: ./pipeline.py
```

---

### **Mistake 2: Mixing extensions and types**

```yaml
# ❌ WRONG: .ipynb with file:
libraries:
  - file:
      path: ./pipeline.ipynb  # Should use notebook:

# ❌ WRONG: .py with notebook:
libraries:
  - notebook:
      path: ./pipeline.py  # Should use file:
```

**Fix**: Match type to extension
```yaml
# ✅ CORRECT
libraries:
  - file:
      path: ./pipeline.py
  - notebook:
      path: ./other_pipeline.ipynb
```

---

## ✅ Validation

### **Check your configuration**

```bash
cd part2_sdp

# This should pass if configured correctly
databricks bundle validate
```

**Success**:
```
Validation OK!
```

**Failure** (file vs notebook mismatch):
```
Error: expected a notebook for "libraries[0].notebook.path" 
but got a file: .../pipeline.py is not a notebook
```

---

## 📖 In This Project

### **Part 2 Configuration**

```yaml
# part2_sdp/databricks.yml

resources:
  pipelines:
    orders_pipeline:
      name: "Orders Medallion Pipeline (${bundle.target})"
      
      catalog: "${var.catalog}"
      target: "${var.catalog}.${var.user_schema}"
      serverless: true
      
      libraries:
        - file:  # ✅ Correct for .py file!
            path: ./orders_sdp_pipeline.py
```

### **Why `.py` Matters Here**

```python
# orders_sdp_pipeline.py can import helpers!

from part1_autoloader.helpers.silver_transformations import apply_silver_transformations
from part1_autoloader.helpers.gold_aggregations import create_daily_summary

# This enables Single Source of Truth:
# - Same code tested in Part 1
# - Same code runs in Part 2
# - Zero duplication!

@dlt.table()
def orders_silver():
    return apply_silver_transformations(dlt.read_stream("orders_bronze"))
```

---

## 🎯 Decision Matrix

### **Should I use `.py` or `.ipynb` for DLT?**

**Choose `.py` if**:
- ✅ Want to import helper modules
- ✅ Multiple people collaborating (Git)
- ✅ Need IDE support (linting, autocomplete)
- ✅ Following "Single Source of Truth" pattern
- ✅ Want clean version control

**Choose `.ipynb` if**:
- ✅ Prefer interactive notebook development
- ✅ Simple pipeline (no helpers needed)
- ✅ Existing workspace notebook
- ✅ Not sharing code between environments

**For this project**: We chose `.py` to enable the test-then-deploy pattern!

---

## 🎉 Summary

**File vs Notebook in DLT** = Use `file:` for `.py`, `notebook:` for `.ipynb`

**The Rules**:
```yaml
.py file     → file: { path: ./file.py }
.ipynb file  → notebook: { path: ./file.ipynb }
Workspace    → notebook: { path: /Workspace/... }
```

**This Project**:
```yaml
# Uses .py file for DLT pipeline
libraries:
  - file:
      path: ./orders_sdp_pipeline.py
```

**Why**: Enables importing helpers from Part 1 (Single Source of Truth!)

**Validation**:
```bash
databricks bundle validate  # Check configuration
```

---

## 🔗 Related Learnings

- [Learning 01: Single Source of Truth](01-single-source-of-truth.md) - Why use .py files
- [Learning 02: Test-Then-Deploy](02-test-then-deploy.md) - The workflow enabled by .py files
- [Learning 03: Thin Notebooks, Fat Modules](03-thin-notebooks-fat-modules.md) - Code organization

---

[← Back to Master Learnings](../MASTER_LEARNINGS.md)
