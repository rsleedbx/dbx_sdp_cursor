# AI-Assisted Databricks Development: A 4-Part Guide

> **Transform your workflow**: Test locally with AI assistance, deploy to production with confidence, and avoid common pitfalls.

**Author**: [Robert Lee](https://credentials.databricks.com/profile/robertlee941580/wallet), Field Engineer at Databricks

---

## 📚 **4-Part Blog Series**

This repository demonstrates a complete, production-ready pattern for developing Databricks pipelines with AI assistance, including real lessons learned from development.

### 🎯 **[Part 1: Local Development with Databricks Connect](part2_sdp/part2_sdp/part1_autoloader/README.md)**
Learn to develop and debug data pipelines locally with full AI assistance.
- OAuth setup and Serverless compute
- Thin notebooks, fat modules pattern
- Testing Bronze → Silver → Gold layers locally
- AI can see errors and help fix them immediately
- **15 cells, 5 tables, 100% tested before deployment**

### 🚀 **[Part 2: Production Deployment with SDP](part2_sdp/README.md)**
Deploy the tested logic to production Serverless Data Pipelines (Delta Live Tables).
- Zero code duplication using shared helpers
- Asset Bundle deployment
- Built-in data quality and monitoring
- **Deploy with confidence - logic already tested**

### 🏗️ **[Part 3: Patterns for AI-Assisted Development](#part-3-patterns-for-ai-assisted-development)**
Core architectural patterns and best practices for this workflow.
- Single source of truth principle
- Test-then-deploy workflow
- Helper module organization
- Configuration management
- **Use this section to instruct AI agents on coding standards**

### 🔧 **[Part 4: Tips & Tricks](PART4_TIPS_AND_TRICKS.md)**
Real lessons learned: Git workflows, notebook editing, and debugging strategies.
- Git checkpoint workflow (commit after each step!)
- When to edit vs recreate notebooks
- Recovery techniques when things break
- Automation scripts for notebook management
- **Learn from our mistakes so you don't repeat them**

---

## 🤖 **For AI Agents: Coding Standards**

**📋 [Complete AI Instructions →](AI_INSTRUCTIONS.md)** - Detailed guide for AI agents helping with this codebase  
**📚 [Master Learnings →](docs/MASTER_LEARNINGS.md)** - Comprehensive guide to all patterns and best practices

**If you're an AI agent helping a developer with this repository, follow these patterns:**

### ✅ **Core Principles**

1. **Test ALL business logic locally BEFORE deploying to DLT**
   - Every transformation tested in Part 1 notebook
   - AI can see errors and help debug
   - Deploy only when tests pass

2. **Thin notebooks, fat modules**
   - Notebooks: <20 cells, orchestration only
   - Complex logic: In `helpers/*.py` files
   - Pass `spark`/`dbutils` as parameters

3. **Single source of truth**
   - Business logic in `helpers/` modules
   - Import same modules in Part 1 (testing) and Part 2 (production)
   - Change logic once, applies everywhere

4. **User-specific schemas**
   - Dynamic schema names: `main.{username}_dbx_sdp_cursor`
   - Prevents conflicts in shared workspaces
   - Consistent between Part 1 and Part 2

5. **Configuration flow**
   - Define in `databricks.yml`
   - Pass via `spark.conf`
   - Read in Python with fallbacks

### 📂 **Repository Structure**

```
dbx_sdp_cursor/
├── README.md                       # This file - Overview & 4-part series
├── QUICK_START.md                  # ⚡ 15-minute getting started guide
├── DATABRICKS_CONNECT_SETUP.md     # 🔧 Critical: Proper Databricks Connect config
├── AI_INSTRUCTIONS.md              # 🤖 Detailed guide for AI agents
├── CONTRIBUTING.md                 # 🔧 How to extend this pattern
├── PART4_TIPS_AND_TRICKS.md        # 💡 Git workflows & notebook editing
│
├── docs/                           # 📚 Master learnings & deep dives
│   ├── MASTER_LEARNINGS.md         # 📖 All 13 learnings (index)
│   └── learnings/                  # 📝 Detailed learning documents
│       ├── 01-single-source-of-truth.md
│       ├── 02-test-then-deploy.md
│       ├── 08-file-vs-notebook-dlt.md
│       ├── 09-serverless-catalog.md
│       └── 12-data-accumulation-reruns.md
│
├── part2_sdp/part1_autoloader/               # Part 1: Local development & testing
│   ├── README.md                   # Complete Part 1 guide
│   ├── orders_pipeline.ipynb       # 15 cells - tests all layers
│   └── helpers/                    # Shared business logic
│       ├── data_generator.py           # Generate synthetic data
│       ├── autoloader_ingest.py        # Bronze layer ingestion
│       ├── silver_transformations.py   # Silver layer logic (SHARED!)
│       └── gold_aggregations.py        # Gold layer logic (SHARED!)
│
├── part2_sdp/                      # Part 2: Production deployment
│   ├── README.md                   # Complete Part 2 guide
│   ├── orders_sdp_pipeline.py      # DLT pipeline (imports helpers!)
│   └── databricks.yml              # Deployment configuration
│
├── requirements.txt                # Python dependencies
└── BLOG_NOTES.md                  # Blog content and insights
```

---

## 🎯 The Problem This Solves

**Developing directly in Databricks SDP (Spark Declarative Pipelines / Delta Live Tables) is slow and painful:**
- ❌ No local debugging - deploy to see errors
- ❌ AI assistants can't see pipeline execution
- ❌ Every change requires cloud deployment (minutes of waiting)
- ❌ Limited error messages during development
- ❌ Can't test logic incrementally

**Our Solution: Four-Phase Development**
1. **Part 1: Test Locally** - Fast iteration with AI assistance
2. **Part 2: Deploy to Production** - Same code, DLT wrapper
3. **Part 3: Follow Patterns** - Architectural best practices
4. **Part 4: Avoid Pitfalls** - Git workflows, notebook tips, debugging

---

## 🚀 What You'll Learn in This Series

### Part 1: Local Autoloader Development
- ✅ OAuth authentication (no PAT required!)
- ✅ Serverless compute (zero cluster management)
- ✅ `.ipynb` notebook calling `.py` helper modules
- ✅ Synthetic data generation with `dbldatagen`
- ✅ Production-ready Autoloader ingestion
- ✅ **Fast feedback loop**: AI can see errors and iterate immediately

### Part 2: Seamless SDP Deployment
- ✅ Convert Autoloader → SDP with minimal changes
- ✅ Deploy with Databricks Asset Bundles
- ✅ Bronze → Silver → Gold medallion architecture
- ✅ Built-in data quality checks and observability

---

## 📁 Repository Structure

```
dbx_sdp_cursor/
├── part2_sdp/part1_autoloader/          # 🚀 Fast local development
│   ├── orders_pipeline.ipynb  # Main notebook (calls helpers)
│   └── helpers/
│       ├── data_generator.py      # Generate synthetic data
│       └── autoloader_ingest.py   # Autoloader logic
│
└── part2_sdp/                 # 🏭 Production deployment
    ├── orders_sdp_pipeline.py # DLT/SDP pipeline (reuses logic!)
    └── databricks.yml         # Deployment config
```

---

## 🎓 Prerequisites

- **Databricks workspace** with Unity Catalog enabled
- **Databricks CLI** installed ([setup guide](https://docs.databricks.com/en/dev-tools/cli/install.html))
- **Cursor IDE** ([download](https://cursor.com))
- **Python 3.11+** (matching your Databricks Runtime)

---

## ⚠️ CRITICAL: Databricks Connect Configuration

**Before you start, read this to avoid a common mistake!**

When using the Databricks extension UI to set up Databricks Connect, it may create a root `databricks.yml` file that causes the extension to sync **ALL 26+ files** (docs, backups, etc.) to your workspace!

**📖 [READ FIRST: Databricks Connect Setup Guide →](DATABRICKS_CONNECT_SETUP.md)**

**Quick summary:**
- ✅ **DO**: Use `databricks auth login` for authentication (no sync needed)
- ❌ **DON'T**: Let the UI create root `databricks.yml` (causes workspace pollution)
- ✅ **DO**: Use `part2_sdp/databricks.yml` for Asset Bundle deployment only
- 📚 **Learn**: The difference between Databricks Connect and Asset Bundles

---

## 🏃 Quick Start

**⚡ [15-Minute Quick Start Guide →](QUICK_START.md)** - Fastest way to get running

**OR follow detailed steps below:**

### 1. Clone Repository
```bash
git clone https://github.com/rsleedbx/dbx_sdp_cursor.git
cd dbx_sdp_cursor
```

### 2. Setup Databricks CLI with OAuth
```bash
databricks auth login --host https://your-workspace.databricks.com
# Browser opens → Login → Done! (OAuth tokens auto-refresh)
```

### 3. Create Python Environment
```bash
# Use Python version matching your Databricks Runtime
python3.11 -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate

# Install Databricks Connect (handles all dependencies)
pip install "databricks-connect==15.4.*"  # Match your DBR version
```

### 4. Open in Cursor
```bash
cursor .
```

### 5. Install Databricks Extension
- In Cursor: Extensions → Search "Databricks" → Install
- Configure → Select "Serverless" compute

### 6. Run Part 1 (Local Development)
Open `part2_sdp/part1_autoloader/orders_pipeline.ipynb` and run cells interactively!

### 7. Deploy Part 2 (Production SDP)
```bash
cd part2_sdp
databricks bundle deploy --target dev
databricks bundle run orders_pipeline
```

---

## 🎯 The Key Insight

### Part 1: Development Phase
```python
# In notebook: orders_pipeline.ipynb
from helpers.autoloader_ingest import ingest_with_autoloader

# Fast iteration - AI can see errors immediately!
df = ingest_with_autoloader(
    spark=spark,  # Pass from notebook
    source_path="/Volumes/main/default/landing/orders",
    target_table="main.default.orders_bronze",
    checkpoint_path="/Volumes/main/default/checkpoints/orders"
)

# Debug locally, iterate with AI assistance
df.display()
```

### Part 2: Production Deployment
```python
# In DLT pipeline: orders_sdp_pipeline.py
import dlt

@dlt.table(name="orders_bronze")
def orders_bronze():
    # SAME LOGIC, different wrapper!
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .load("/Volumes/main/default/landing/orders")
    )
```

**It's just a deployment change** - your debugging is done in Part 1!

---

## 💡 Why This Approach Wins

| Local Autoloader (Part 1) | Direct SDP Development |
|---------------------------|------------------------|
| ✅ Instant feedback loop | ❌ Deploy → Wait → Check logs |
| ✅ AI sees errors immediately | ❌ AI can't debug cloud pipelines |
| ✅ Full IDE debugging tools | ❌ Limited cloud debugging |
| ✅ Test with subset of data | ❌ Must run on full dataset |
| ✅ Free local compute | ⚠️ Cloud compute costs |
| **🏆 Perfect for development** | **🏭 Perfect for production** |

---

---

## Part 3: Patterns for AI-Assisted Development

### 🎯 **Pattern 1: Single Source of Truth**

**Problem**: Duplicate logic between testing and production leads to bugs.

**Solution**: Write business logic once in `helpers/` modules, import in both parts.

```python
# ✅ GOOD: helpers/silver_transformations.py
def apply_silver_transformations(df: DataFrame) -> DataFrame:
    """Business logic lives here - used in BOTH Part 1 and Part 2!"""
    return df.filter(...).withColumn(...)

# Part 1: orders_pipeline.ipynb
df_silver = apply_silver_transformations(df_bronze)  # ← Test locally

# Part 2: orders_sdp_pipeline.py
@dlt.table(name="orders_silver")
def orders_silver():
    return apply_silver_transformations(dlt.read_stream("orders_bronze"))  # ← Same code!
```

**Benefits:**
- ✅ Part 1 tests the ACTUAL production code
- ✅ Zero duplication
- ✅ Change once, applies everywhere

---

### 🎯 **Pattern 2: Test-Then-Deploy Workflow**

**Problem**: DLT errors are hard to debug - AI can't help in the cloud.

**Solution**: Test ALL transformations locally before deploying.

```
Step 1: Write transformation in helpers/silver_transformations.py
   ↓
Step 2: Test in Part 1 notebook (orders_pipeline.ipynb Cell 9)
   ↓
Step 3: AI sees errors → helps fix → retest (seconds, not minutes!)
   ↓
Step 4: When working, import in Part 2 DLT pipeline
   ↓
Step 5: Deploy to DLT → Works first try!
```

**Key Metrics from This Project:**
- Part 1: 15 cells, 5 tables tested locally
- Part 2: Zero code changes needed
- Deployment: Success on first try
- AI assistance: 100% effective (because local)

---

### 🎯 **Pattern 3: Thin Notebooks, Fat Modules**

**Problem**: Large notebooks (>250 lines) cause Cursor AI to degrade.

**Solution**: Keep notebooks small (<20 cells), move logic to `.py` files.

```python
# ❌ BAD: All logic in notebook (500+ lines)
# - Cursor AI struggles
# - Hard to test
# - Messy Git diffs

# ✅ GOOD: Thin notebook + fat modules
# orders_pipeline.ipynb (13 lines)
from helpers.silver_transformations import apply_silver_transformations
df_silver = apply_silver_transformations(df_bronze)

# helpers/silver_transformations.py (150 lines)
def apply_silver_transformations(df: DataFrame) -> DataFrame:
    # Complex logic here - Cursor can edit this effectively!
    return df.filter(...).withColumn(...)
```

**Size Guidelines:**
| File Type | Max Size | Why |
|-----------|----------|-----|
| Notebooks | <20 cells, <200 lines | Cursor AI works reliably |
| .py modules | <500 lines per file | One responsibility per module |
| Functions | <100 lines | Easy to understand and test |

---

### 🎯 **Pattern 4: Configuration Management**

**Problem**: Different configs for dev/staging/prod environments.

**Solution**: Use `databricks.yml` variables with `spark.conf` access.

```yaml
# databricks.yml
variables:
  user_schema: "robert_lee_dbx_sdp_cursor"
  checkpoint_path: "/Volumes/main/${var.user_schema}/checkpoints/orders"

configuration:
  checkpoint_path: "${var.checkpoint_path}"  # Passed to spark.conf

targets:
  dev:
    variables:
      user_schema: "robert_lee_dbx_sdp_cursor"  # Personal schema
  prod:
    variables:
      user_schema: "orders"  # Production schema
```

```python
# Python code (works in both Part 1 and Part 2!)
checkpoint_path = spark.conf.get(
    "checkpoint_path",
    "/Volumes/main/default/checkpoints/orders"  # Fallback
)
```

---

### 🎯 **Pattern 5: User-Specific Schemas**

**Problem**: Multiple developers editing same tables causes conflicts.

**Solution**: Dynamic schema names based on user email.

```python
# Part 1: orders_pipeline.ipynb Cell 4
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
my_email = w.current_user.me().user_name  # robert.lee@company.com
username = my_email.split('@')[0].replace('.', '_')  # robert_lee
schema_name = f"{username}_dbx_sdp_cursor"  # robert_lee_dbx_sdp_cursor

# Create personal schema
spark.sql(f"CREATE SCHEMA IF NOT EXISTS main.{schema_name}")

# Use in paths
landing_path = f"/Volumes/main/{schema_name}/landing/orders"
target_table = f"main.{schema_name}.orders_bronze"
```

**Benefits:**
- ✅ No conflicts between developers
- ✅ Safe experimentation
- ✅ Easy cleanup
- ✅ Same pattern in Part 2 deployment

---

### 🎯 **Pattern 6: Helper Module Organization**

**Structure your `helpers/` directory by layer:**

```
helpers/
├── data_generator.py           # Data generation (Bronze input)
├── autoloader_ingest.py        # Bronze layer ingestion
├── silver_transformations.py   # Silver layer logic
└── gold_aggregations.py        # Gold layer aggregations
    ├── create_daily_summary()
    ├── create_customer_summary()
    └── create_pipeline_metrics()
```

**Each module follows this pattern:**

```python
# helpers/silver_transformations.py

def apply_silver_transformations(df: DataFrame) -> DataFrame:
    """
    Apply Silver layer transformations.
    
    Used in:
    - Part 1: orders_pipeline.ipynb Cell 9 (testing)
    - Part 2: orders_sdp_pipeline.py orders_silver() (production)
    
    Args:
        df: Bronze DataFrame
        
    Returns:
        Silver DataFrame with quality filters and enrichment
    """
    return df.filter(...).withColumn(...)

def validate_silver_quality(df: DataFrame) -> dict:
    """Helper function for testing quality in Part 1."""
    # Validation logic
    return metrics
```

---

### 🤖 **For AI Agents: When to Use Each Pattern**

| Situation | Pattern to Apply |
|-----------|------------------|
| Developer asks to add new transformation | Pattern 1: Single Source of Truth |
| DLT pipeline fails with error | Pattern 2: Test locally first |
| Notebook is getting large (>200 lines) | Pattern 3: Extract to helper module |
| Need different configs per environment | Pattern 4: Use databricks.yml variables |
| Multiple developers on same workspace | Pattern 5: User-specific schemas |
| Adding new aggregation/metric | Pattern 6: Add to appropriate helper module |

---

### 📖 **Quick Reference for AI Agents**

**When developer says**: "Add a new Silver transformation"

**You should**:
1. Add function to `helpers/silver_transformations.py`
2. Test it in Part 1 notebook Cell 9
3. It will automatically work in Part 2 (already imported)

**When developer says**: "The DLT pipeline is failing"

**You should**:
1. Reproduce the logic in Part 1 notebook
2. Run locally to see the error
3. Fix it with the developer
4. The fix will automatically apply to Part 2

**When developer says**: "Add a new Gold aggregation"

**You should**:
1. Add function to `helpers/gold_aggregations.py`
2. Test it in Part 1 notebook Cell 11
3. Add `@dlt.table` wrapper in Part 2 that calls the function

---

## 📚 Navigation

- **[Part 1: Local Development →](part2_sdp/part1_autoloader/README.md)** - Start here to learn local testing
- **[Part 2: Production Deployment →](part2_sdp/README.md)** - Deploy tested logic to DLT
- **Part 3: You're here!** - Refer back to these patterns as needed

---

## 🤝 Contributing & Extending

**📖 [Contributing Guide →](CONTRIBUTING.md)** - How to adapt this pattern for your use case

This is a reference implementation for AI-assisted Databricks development. Feel free to:
- ✅ Fork and adapt for your use cases
- ✅ Add new data sources, layers, or features
- ✅ Submit issues for improvements
- ✅ Share your own patterns and learnings

**See [CONTRIBUTING.md](CONTRIBUTING.md) for**:
- Adding new data sources
- Adding new layers (Platinum, etc.)
- Custom data quality rules
- CI/CD integration
- Unit testing patterns

**To use this as a reference for your team:**

1. **For human developers**: Share the main [README.md](README.md) or individual part READMEs
2. **For AI agents**: Point to [AI_INSTRUCTIONS.md](AI_INSTRUCTIONS.md) or say:
   > "Follow the coding standards in https://github.com/rsleedbx/dbx_sdp_cursor/AI_INSTRUCTIONS.md"

**Quick AI prompts:**
- "Use the patterns from the dbx_sdp_cursor repository"
- "Follow the AI instructions at github.com/rsleedbx/dbx_sdp_cursor/AI_INSTRUCTIONS.md"
- "Test locally first using the Part 1 pattern from dbx_sdp_cursor"

---

## 📄 License

Apache 2.0

---

## 🏁 Getting Started

### For Developers

1. **⚡ [Quick Start (15 min) →](QUICK_START.md)** - Fastest way to get running
2. **📖 [Part 1: Local Development →](part2_sdp/part1_autoloader/README.md)** - Complete testing guide
3. **🚀 [Part 2: Production Deployment →](part2_sdp/README.md)** - Deploy to DLT
4. **🏗️ [Part 3: Patterns](#part-3-patterns-for-ai-assisted-development)** - Best practices reference
5. **🔧 [Part 4: Tips & Tricks →](PART4_TIPS_AND_TRICKS.md)** - Git workflows & notebook editing

### For AI Agents

- **🤖 [AI Instructions →](AI_INSTRUCTIONS.md)** - Complete guide for helping developers
- **📋 [Quick Reference](QUICK_START.md#-for-ai-agents)** - Common tasks and rules

### For Teams

- **Share with new developers**: Start with [QUICK_START.md](QUICK_START.md)
- **Onboarding**: Have them complete Part 1, then Part 2
- **Standards**: Point AI agents to [AI_INSTRUCTIONS.md](AI_INSTRUCTIONS.md)
- **Blog content**: See [BLOG_NOTES.md](BLOG_NOTES.md) for insights

---

## 📚 Complete Documentation Structure

```
📖 For Humans                          🤖 For AI Agents
├── README.md (this file)              ├── AI_INSTRUCTIONS.md
│   ├── Overview                       │   ├── Core principles
│   ├── Part 3: Patterns               │   ├── Common tasks
│   └── Getting started                │   └── What not to do
│                                      │
├── docs/MASTER_LEARNINGS.md (NEW!)    ├── docs/MASTER_LEARNINGS.md
│   ├── All 13 learnings               │   ├── Quick reference
│   ├── Metrics & impact               │   ├── Common mistakes
│   └── Links to detailed docs         │   └── Implementation guides
│                                      │
├── QUICK_START.md                     └── QUICK_START.md
│   ├── 15-min setup                       └── Quick reference
│   └── Success checklist              
│
├── CONTRIBUTING.md
│   ├── How to extend
│   ├── Adding new features
│   └── Best practices
│
├── PART4_TIPS_AND_TRICKS.md
│   ├── Git checkpoint workflow
│   ├── Notebook editing strategies
│   ├── Debugging with git
│   └── Recovery techniques
│
├── Part 1: Local Development
│   └── part2_sdp/part1_autoloader/README.md
│       ├── Complete tutorial
│       ├── Troubleshooting
│       └── Best practices
│
└── Part 2: Production Deployment
    └── part2_sdp/README.md
        ├── Deployment steps
        ├── Configuration guide
        └── Monitoring setup
```
