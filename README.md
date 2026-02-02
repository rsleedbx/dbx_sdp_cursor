# Databricks Development: Local Autoloader to SDP Deployment

> **The Modern Way**: Develop and debug locally with AI assistance, then deploy to production with one command.

**Author**: [Robert Lee](https://credentials.databricks.com/profile/robertlee941580/wallet), Field Engineer at Databricks

---

## 🎯 The Problem This Solves

**Developing directly in Databricks SDP (Spark Declarative Pipelines / Delta Live Tables) is slow and painful:**
- ❌ No local debugging
- ❌ AI assistants can't see pipeline execution
- ❌ Every change requires cloud deployment (minutes of waiting)
- ❌ Limited error messages during development

**Our Solution: Two-Phase Development**
1. **Part 1: Local Development** with Autoloader (fast iteration, AI-assisted debugging)
2. **Part 2: SDP Deployment** (same logic, production-ready)

---

## 🚀 What You'll Learn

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
├── part1_autoloader/          # 🚀 Fast local development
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

## 🏃 Quick Start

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
Open `part1_autoloader/orders_pipeline.ipynb` and run cells interactively!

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

## 📚 Blog Post Series

1. **Part 1: Local Autoloader Development**
   - OAuth setup, Serverless compute
   - Helper modules pattern (`spark`/`dbutils` passing)
   - dbldatagen + Autoloader integration
   - AI-assisted debugging

2. **Part 2: From Autoloader to SDP**
   - Convert pipeline to DLT/SDP
   - Asset Bundle deployment
   - Data quality checks
   - Production monitoring

---

## 🤝 Contributing

This is a reference implementation for the blog post series. Feel free to adapt for your use cases!

---

## 📄 License

Apache 2.0

---

**Next**: Jump to [Part 1: Local Autoloader Development](part1_autoloader/README.md) →
