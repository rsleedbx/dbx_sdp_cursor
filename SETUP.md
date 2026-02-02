# Setup Guide

Complete setup instructions for the **Databricks Development: Local Autoloader to SDP Deployment** tutorial.

---

## ⚡ Quick Start (5 minutes)

```bash
# 1. Clone repository
git clone https://github.com/rsleedbx/dbx_sdp_cursor.git
cd dbx_sdp_cursor

# 2. Install Databricks CLI
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

# 3. Authenticate with OAuth (no PAT required!)
databricks auth login --host https://your-workspace.databricks.com

# 4. Create Python virtual environment
python3.11 -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate

# 5. Install dependencies
pip install -r requirements.txt

# 6. Open in Cursor
cursor .
```

**Done!** Open `part1_autoloader/orders_pipeline.ipynb` and start developing.

---

## 📋 Detailed Setup

### 1. Prerequisites

#### System Requirements
- **OS**: macOS, Linux, or Windows with WSL2
- **Python**: 3.11+ (match your Databricks Runtime)
- **Memory**: 8GB+ RAM recommended
- **Disk**: 2GB free space

#### Databricks Requirements
- **Workspace**: Unity Catalog enabled
- **Permissions**: 
  - Create schemas and tables
  - Read/write to Volumes
  - Create and run pipelines (for Part 2)
- **Compute**: Serverless enabled (preferred) or access to clusters

---

### 2. Install Databricks CLI

#### macOS / Linux
```bash
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
```

#### Windows (PowerShell)
```powershell
iwr -useb https://raw.githubusercontent.com/databricks/setup-cli/main/install.ps1 | iex
```

#### Verify Installation
```bash
databricks --version
# Output: Databricks CLI v0.xxx.x
```

---

### 3. Authenticate with Databricks

#### Option 1: OAuth (Recommended - No PAT Required!)

```bash
databricks auth login --host https://your-workspace.databricks.com
```

This will:
1. Open your browser
2. Ask you to authenticate
3. Save credentials to `~/.databrickscfg` as `DEFAULT` profile
4. Automatically refresh tokens (no manual management!)

**Verify:**
```bash
cat ~/.databrickscfg
# Should show:
# [DEFAULT]
# host = https://your-workspace.databricks.com
# auth_type = oauth
```

#### Option 2: Personal Access Token (Legacy)

Only use if OAuth is not available:

1. Generate PAT in Databricks:
   - Settings → Developer → Access Tokens → Generate New Token

2. Configure:
   ```bash
   databricks configure --token
   ```

3. Enter:
   - Host: `https://your-workspace.databricks.com`
   - Token: `dapi...`

---

### 4. Setup Python Environment

#### Check Python Version

Your Python version should match your Databricks Runtime:

| Databricks Runtime | Python Version |
|-------------------|----------------|
| DBR 13.3 LTS | Python 3.10 |
| DBR 15.4 LTS | Python 3.11 |
| DBR 17.3 LTS | Python 3.12 |

Check your runtime:
```bash
# In Databricks workspace:
# Compute → Your Cluster → Runtime version
```

#### Create Virtual Environment

```bash
# Use correct Python version for your DBR
python3.11 -m venv .venv

# Activate
source .venv/bin/activate  # macOS/Linux
# OR
.venv\Scripts\activate  # Windows
```

#### Install Dependencies

```bash
# This installs databricks-connect + all dependencies
pip install -r requirements.txt
```

**What gets installed:**
- `databricks-connect` (matches your DBR version)
- `pyspark` (automatically installed by databricks-connect)
- `delta-spark` (automatically installed)
- `dbldatagen` (for synthetic data generation)
- Development tools (ipykernel, black, ruff, pytest)

#### Verify Installation

```bash
python -c "from databricks.connect import DatabricksSession; print('✅ Setup complete!')"
```

---

### 5. Setup Cursor IDE

#### Install Cursor
Download from [cursor.com](https://cursor.com)

#### Install Databricks Extension
1. Open Cursor
2. Extensions (Cmd+Shift+X / Ctrl+Shift+X)
3. Search "Databricks"
4. Click "Install"

#### Configure Databricks Extension
1. Click Databricks icon in sidebar
2. Click "Configure"
3. Select "Serverless" compute (recommended)
4. Verify connection:
   - Should show green checkmark
   - Should see your workspace URL

#### Select Python Interpreter
1. Open Command Palette (Cmd+Shift+P / Ctrl+Shift+P)
2. Type "Python: Select Interpreter"
3. Choose `.venv/bin/python`

---

### 6. Create Unity Catalog Resources

#### In Databricks SQL Editor or Notebook:

```sql
-- Create catalog (if needed)
CREATE CATALOG IF NOT EXISTS main;
USE CATALOG main;

-- Create schema
CREATE SCHEMA IF NOT EXISTS default;
USE SCHEMA default;

-- Create volume for landing zone
CREATE VOLUME IF NOT EXISTS main.default.landing;

-- Verify
SHOW VOLUMES IN main.default;
```

---

### 7. Test Connection

Create a test notebook: `test_connection.ipynb`

```python
from databricks.connect import DatabricksSession
from pyspark.dbutils import DBUtils

# Create session
spark = DatabricksSession.builder.serverless(True).getOrCreate()
dbutils = DBUtils(spark)

# Test connection
print(f"✅ Connected!")
print(f"   Spark version: {spark.version}")
print(f"   Catalog: {spark.sql('SELECT current_catalog()').collect()[0][0]}")
print(f"   Schema: {spark.sql('SELECT current_schema()').collect()[0][0]}")

# Test Volume access
dbutils.fs.ls("/Volumes/main/default/")
print("✅ Volume access works!")
```

Run the notebook in Cursor. If successful, you're ready!

---

## 🐛 Troubleshooting

### Issue: "databricks command not found"

**Solution**: CLI not in PATH
```bash
# macOS/Linux
export PATH="$HOME/.databricks/bin:$PATH"
echo 'export PATH="$HOME/.databricks/bin:$PATH"' >> ~/.bashrc

# Windows: Add to System PATH manually
```

### Issue: "No module named 'databricks.connect'"

**Solution**: Wrong virtual environment or not activated
```bash
# Make sure .venv is activated
which python  # Should show: /path/to/project/.venv/bin/python

# If not, activate:
source .venv/bin/activate  # macOS/Linux
.venv\Scripts\activate     # Windows
```

### Issue: "Cannot connect to Databricks"

**Solution**: Check auth configuration
```bash
# Verify config
cat ~/.databrickscfg

# Re-authenticate
databricks auth login --host https://your-workspace.databricks.com
```

### Issue: "Python version mismatch"

**Solution**: Create new venv with correct Python version
```bash
# Check your DBR version in Databricks workspace
# Then create venv with matching Python version

# Example for DBR 15.4 LTS (Python 3.11)
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Issue: "Volume not found"

**Solution**: Create the volume in Databricks
```sql
-- In Databricks SQL Editor
CREATE VOLUME IF NOT EXISTS main.default.landing;
```

### Issue: "Permission denied"

**Solution**: Check workspace permissions
```sql
-- Check your permissions
SHOW GRANTS ON SCHEMA main.default;

-- Ask admin to grant permissions:
-- GRANT USE CATALOG, USE SCHEMA, CREATE TABLE ON main.default TO <your_user>;
```

---

## ✅ Verification Checklist

Before starting the tutorial, verify:

- [ ] Databricks CLI installed (`databricks --version`)
- [ ] Authenticated with OAuth or PAT (`cat ~/.databrickscfg` shows config)
- [ ] Python 3.11+ installed (`python --version`)
- [ ] Virtual environment created and activated (`which python` shows `.venv`)
- [ ] Dependencies installed (`pip list | grep databricks-connect`)
- [ ] Cursor IDE installed and configured
- [ ] Databricks extension installed in Cursor
- [ ] Unity Catalog volume created (`/Volumes/main/default/landing`)
- [ ] Test connection works (run `test_connection.ipynb`)

**All checked?** You're ready! Start with [Part 1](part1_autoloader/README.md) →

---

## 🆘 Need Help?

- **Databricks Connect Docs**: https://docs.databricks.com/en/dev-tools/databricks-connect/
- **Databricks CLI Docs**: https://docs.databricks.com/en/dev-tools/cli/
- **Unity Catalog Docs**: https://docs.databricks.com/en/data-governance/unity-catalog/
- **Cursor Docs**: https://docs.cursor.com

---

**Next**: Jump to [Part 1: Local Autoloader Development](part1_autoloader/README.md) →
