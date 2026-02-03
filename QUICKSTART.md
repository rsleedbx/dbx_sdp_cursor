# 🚀 Quick Start (5 Minutes)

Get the tutorial running in 5 minutes!

---

## Prerequisites Checklist

Before starting, verify you have:
- [ ] Databricks workspace with Unity Catalog
- [ ] Python 3.11+ installed
- [ ] Git installed
- [ ] Cursor IDE installed (or VS Code)

---

## 1. Setup (2 minutes)

```bash
# Clone repository
cd ~/github  # Or your projects directory
git clone https://github.com/rsleedbx/dbx_sdp_cursor.git
cd dbx_sdp_cursor

# Install Databricks CLI (one-liner!)
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

# Authenticate with OAuth (opens browser)
databricks auth login --host https://your-workspace.databricks.com
# ✅ No PAT token needed! Just login in browser and done.

# Create Python environment
python3.11 -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate

# Install dependencies (this takes ~1 minute)
pip install -r requirements.txt
```

---

## 2. Test Connection (30 seconds)

```bash
# Test that everything works
python -c "
from databricks.connect import DatabricksSession
spark = DatabricksSession.builder.serverless(True).getOrCreate()
print(f'✅ Connected to Databricks!')
print(f'   Spark version: {spark.version}')
print(f'   Catalog: {spark.sql(\"SELECT current_catalog()\").collect()[0][0]}')
"
```

**Expected output:**
```
✅ Connected to Databricks!
   Spark version: 3.5.0
   Catalog: main
```

If you see this, you're ready! 🎉

---

## 3. Run Part 1 (2 minutes)

```bash
# Open notebook in Cursor
cd part1_autoloader
cursor orders_pipeline.ipynb
```

**In Cursor:**
1. Select kernel: `.venv` (Python 3.11)
2. Click "Run All" or run cells one-by-one
3. Watch as it:
   - Connects to Databricks Serverless
   - Generates 100K synthetic orders
   - Ingests with Autoloader
   - Creates Delta table

**Success!** You just ran a production-ready pipeline locally! 🚀

---

## 4. Deploy Part 2 (1 minute) - Optional

Once Part 1 works:

```bash
cd ../part2_sdp

# Deploy SDP pipeline to Databricks
databricks bundle deploy --target dev

# Run the pipeline
databricks bundle run orders_dlt
```

**Check Databricks UI:**
- Go to: Workflows → Delta Live Tables
- Find: "Orders CDC Pipeline (dev)"
- See: Bronze → Silver → Gold tables with data quality metrics

---

## 🎉 That's It!

You just:
- ✅ Set up Databricks Connect with OAuth
- ✅ Generated synthetic data with dbldatagen
- ✅ Ingested with Autoloader locally
- ✅ Deployed the same logic to SDP

**Total time**: ~5 minutes

---

## 🐛 Something Didn't Work?

### Issue: "databricks: command not found"
```bash
# Add to PATH
export PATH="$HOME/.databricks/bin:$PATH"
# Then try: databricks auth login again
```

### Issue: "Cannot connect to Databricks"
```bash
# Check authentication
cat ~/.databrickscfg
# Should show: [DEFAULT] with host and auth_type

# Re-authenticate if needed
databricks auth login --host https://your-workspace.databricks.com
```

### Issue: "Module not found"
```bash
# Make sure venv is activated
which python  # Should show: .../dbx_sdp_cursor/.venv/bin/python

# If not:
source .venv/bin/activate  # macOS/Linux
.venv\Scripts\activate     # Windows
```

### Issue: "Volume not found"
```sql
-- Create volume in Databricks SQL Editor
CREATE VOLUME IF NOT EXISTS main.default.landing;
```

---

## 📚 Next Steps

- **Understand the code**: Read [Part 1 README](part2_sdp/part1_autoloader/README.md)
- **Learn SDP deployment**: Read [Part 2 README](part2_sdp/README.md)
- **Complete setup**: See [SETUP.md](SETUP.md) for details

---

## 💡 Key Concepts

**Part 1: Local Development**
- Fast iteration (seconds, not minutes)
- AI can see errors and help debug
- Full IDE debugging tools
- **Perfect for development**

**Part 2: SDP Deployment**
- Same logic from Part 1
- Built-in data quality checks
- Production monitoring
- **Perfect for production**

**The Winning Pattern**: Debug locally → Deploy to cloud → Profit! 🚀

---

**Questions?** Check the [main README](README.md) or [detailed setup guide](SETUP.md).
