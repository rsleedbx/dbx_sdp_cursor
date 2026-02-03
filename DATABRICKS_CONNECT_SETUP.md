# Databricks Connect Configuration Guide

> **Critical distinction**: Databricks Connect setup vs Asset Bundle deployment

**⚠️ COMMON MISTAKE**: Using the Databricks extension UI to create a root `databricks.yml` file causes it to sync ALL project files (26+ files including docs, backups, etc.) to the workspace!

This guide explains how to properly configure Databricks Connect without polluting your workspace with unnecessary files.

---

## 📋 Prerequisites for Running Part 1 Notebook

**Before you can run `part1_autoloader/orders_pipeline.ipynb`, you MUST complete these setup steps:**

### **Required Setup (One-Time)**

1. **Authenticate with Databricks CLI**
   ```bash
   databricks auth login --host https://your-workspace.databricks.com
   ```
   - Creates `~/.databrickscfg` with `[DEFAULT]` profile
   - Stores workspace URL and credentials
   - Required for Databricks Connect to work

2. **Verify Authentication**
   ```bash
   databricks workspace list /
   ```
   - Should list workspace files
   - Confirms authentication is working

3. **Install Dependencies**
   ```bash
   pip install -r requirements.txt
   ```
   - Installs `databricks-connect`, `ipykernel`, etc.
   - Required for notebook execution

4. **Handle Root `databricks.yml` (Choose One)**
   - **Option A (Recommended)**: Don't create it, dismiss extension prompts
   - **Option B**: Create minimal version (see [Options](#-root-databricksyml-setup-options-what-should-you-do) below)
   - **Option C**: Add to `.gitignore` if accidentally created (already done!)

### **What You DON'T Need**

- ❌ Root `databricks.yml` file (Part 1 runs locally!)
- ❌ File sync to workspace (local execution only)
- ❌ Asset Bundle deployment (that's for Part 2)
- ❌ VSCode extension configuration UI (CLI auth is enough)

### **Verification: Is Setup Complete?**

Run this in a Python cell or terminal:
```python
# Test Databricks Connect
from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.getOrCreate()
print(f"✅ Spark version: {spark.version}")
print(f"✅ Connected to: {spark.conf.get('spark.databricks.workspaceUrl')}")
```

**Expected output**:
```
✅ Spark version: 3.5.0
✅ Connected to: https://your-workspace.databricks.com
```

**If this works, you're ready to run Part 1!** 🎉

---

## 🎯 Quick Answer: What to Do When You See This Screen

**If the Databricks extension shows you three options:**
- ✅ **"Choose a project"** → Click this, then select **`part2_sdp`**
- ❌ **"Create configuration"** → DON'T click this (creates root bundle)
- ❌ **"Create a new project"** → DON'T click this (not needed)

**Why**: The `part2_sdp` folder already has a pre-configured `databricks.yml` for deploying the DLT pipeline. You don't need a root configuration!

**See**: [Step 1.5 with screenshots](#step-15-when-the-databricks-extension-shows-project-options) for detailed instructions.

---

## 🎯 The Problem

When you use the Databricks extension UI to set up Databricks Connect, it may create a `databricks.yml` file at the **root** of your project:

```
dbx_sdp_cursor/
├── databricks.yml           ← Created by UI (WRONG location for this project!)
├── part2_sdp/
│   └── databricks.yml       ← Asset Bundle config (CORRECT for DLT deployment)
```

**What happens when you sync:**
```
Starting synchronization (26 files)
Uploaded __builtins__.pyi
Uploaded SETUP.md
Uploaded BLOG_NOTES.md
Uploaded part1_autoloader/orders_pipeline.ipynb.backup
Uploaded README.md
Uploaded PART4_TIPS_AND_TRICKS.md
... (all 26 files!)
```

**Result**: Your Databricks workspace gets cluttered with documentation, backup files, and other non-production code! ❌

---

## 📚 Understanding the Two Different `databricks.yml` Files

### **File 1: Root `databricks.yml` (Databricks Connect Sync)**

**Purpose**: General workspace file synchronization for development

**Location**: Project root (`/databricks.yml`)

**Created by**: Databricks extension UI when you click "Configure Databricks Connect"

**What it does**: Syncs ALL files in the project to Databricks workspace for interactive development

**Example content** (if it exists - which you should avoid!):
```yaml
bundle:
  name: dbx_sdp_cursor

targets:
  dev:
    mode: development
    default: true
    workspace:
      # WRONG: Hardcoded host
      host: https://your-workspace.databricks.com
      
      # CORRECT: Use profile from ~/.databrickscfg
      # profile: DEFAULT
      
      # BEST: Omit workspace section entirely (uses DEFAULT automatically)
```

**Problem**: Syncs everything (docs, tests, backups, etc.) to the workspace!

**Note**: If you authenticated with `databricks auth login`, the workspace host is already stored in `~/.databrickscfg` under the `[DEFAULT]` profile. You don't need to specify it again!

**CRITICAL DISCOVERY**: The Databricks VSCode extension UI **does NOT accept `profile: DEFAULT`** references in the root `databricks.yml` the same way that `databricks bundle deploy` does. This is a key difference:

| Tool | `profile: DEFAULT` Support | Authentication Method |
|------|---------------------------|----------------------|
| **databricks bundle deploy** | ✅ Works perfectly | Reads from `~/.databrickscfg` |
| **VSCode Extension UI** | ❌ Uses different method | OAuth via UI or hardcoded host |

**What this means**:
- If you create root `databricks.yml` with the **UI**, it will use OAuth or hardcoded `host:` values
- If you create root `databricks.yml` **manually** with `profile: DEFAULT`, the CLI tools work but the UI may not recognize it
- **Best practice**: Use CLI authentication (`databricks auth login`) and avoid creating root `databricks.yml` entirely!

---

### **File 2: `part2_sdp/databricks.yml` (Asset Bundle for DLT)**

**Purpose**: Deploy ONLY the DLT pipeline to production

**Location**: Part 2 subdirectory (`/part2_sdp/databricks.yml`)

**Created by**: You (manually, for production deployment)

**What it does**: Deploys ONLY the SDP pipeline and required helper modules

**Example content**:
```yaml
bundle:
  name: orders_sdp_pipeline

targets:
  dev:
    mode: development
    default: true
    workspace:
      # ✅ CORRECT: Uses profile from ~/.databrickscfg
      profile: DEFAULT
    
resources:
  pipelines:
    orders_pipeline:
      name: orders_pipeline_${bundle.target}
      target: main.${var.user_schema}
      serverless: true
      channel: CURRENT
      libraries:
        - file:
            path: ./orders_sdp_pipeline.py  # Use 'file:' for .py files!
```

**Correct**: Only syncs production pipeline code!

**Workspace Configuration**:
- ✅ `profile: DEFAULT` - Uses workspace from `~/.databrickscfg` (recommended!)
- ✅ No `workspace:` section - Defaults to `DEFAULT` profile (also works!)
- ❌ `host: https://...` - Hardcoded URL (not recommended when using auth profiles)

---

## 🔐 Understanding Authentication Methods

**IMPORTANT**: There are different ways credentials can be stored in `~/.databrickscfg`!

### **Method 1: Unified Authentication (✅ RECOMMENDED)**

```ini
[DEFAULT]
host = https://your-workspace.databricks.com
auth_type = databricks-cli
```

**Characteristics**:
- ✅ Uses Databricks Unified Authentication
- ✅ Credentials managed by Databricks CLI
- ✅ Created/refreshed by `databricks auth login`
- ✅ Works for Databricks Connect
- ✅ Works for Asset Bundle deployment
- ✅ Works for CLI commands
- ✅ **This is what you should have!**

**Note**: No visible `token` field - credentials are managed by the CLI's credential manager.

---

### **Method 2: Personal Access Token (PAT)**

```ini
[DEFAULT]
host = https://your-workspace.databricks.com
token = dapiXXXXXXXXXXXXXXXXXXXXX
auth_type = pat
```

**Characteristics**:
- ✅ Explicitly stored PAT token
- ✅ Works for everything
- ⚠️ Token visible in config file
- ⚠️ Need to manually refresh when it expires

**When to use**: When you need long-lived tokens or service principals

---

### **Verify Your Authentication Works**

**Step 1: Refresh authentication**
```bash
databricks auth login
```

**Expected output:**
```
Databricks profile name: DEFAULT
Profile DEFAULT was successfully saved
```

---

**Step 2: Test workspace access**
```bash
databricks workspace list /
```

**Expected output** (list of workspace objects):
```
ID                Type               Language  Path
3600285379184386  NOTEBOOK           PYTHON    /series_length_test_daily
3848608703984411  DIRECTORY                    /jobs-test
108969905396482   MLFLOW_EXPERIMENT            /prompt lab bug bash
... (many more files)
```

✅ **If you see files listed**: Authentication is working correctly!

❌ **If you get an error**: Check your authentication setup

---

**Step 3: Test bundle config**
```bash
cd part2_sdp
databricks bundle validate
```

**Expected output:**
```
Validation OK!
```

✅ **If validation succeeds**: Your `profile: DEFAULT` configuration is correct!

---

**What This Confirms**

When you see the workspace list:
- ✅ Your `auth_type = databricks-cli` is working
- ✅ Databricks Unified Authentication is active
- ✅ CLI can access your workspace
- ✅ Asset Bundles will work with `profile: DEFAULT`

**Your setup is correct!** The `auth_type = databricks-cli` format is the modern, secure authentication method.

---

## 🔧 Understanding Workspace Configuration Syntax

**When you run `databricks auth login`**, your workspace URL and credentials are stored in `~/.databrickscfg`:

```ini
[DEFAULT]
host = https://your-workspace.databricks.com
token = ...
```

**In your `databricks.yml`, you have THREE options:**

### **Option 1: Reference the Profile (✅ RECOMMENDED)**

```yaml
targets:
  dev:
    workspace:
      profile: DEFAULT  # Reads from ~/.databrickscfg [DEFAULT] section
```

**Pros**: 
- ✅ Works with `databricks auth login`
- ✅ Doesn't hardcode workspace URL
- ✅ Easy to switch workspaces (just change auth profile)

---

### **Option 2: Omit Workspace Section (✅ ALSO WORKS)**

```yaml
targets:
  dev:
    mode: development
    # No workspace: section at all!
```

**Pros**:
- ✅ Automatically uses `DEFAULT` profile from `~/.databrickscfg`
- ✅ Simplest syntax

**Note**: This is equivalent to `profile: DEFAULT`

---

### **Option 3: Hardcode Host URL (❌ NOT RECOMMENDED)**

```yaml
targets:
  dev:
    workspace:
      host: https://your-workspace.databricks.com  # Hardcoded!
```

**Cons**:
- ❌ Hardcoded in git (not portable)
- ❌ Different developers need different URLs
- ❌ Doesn't use `databricks auth login` profiles
- ❌ Need to manage tokens separately

**When to use**: Only if you can't use auth profiles (e.g., CI/CD with service principals)

---

### **🔍 CRITICAL DISCOVERY: `profile: DEFAULT` Support Differs Between Tools**

**Important finding from production use**: The Databricks VSCode extension UI and `databricks bundle deploy` handle `profile: DEFAULT` differently!

#### **Databricks Asset Bundles CLI** ✅

```yaml
# part2_sdp/databricks.yml
targets:
  dev:
    workspace:
      profile: DEFAULT  # ✅ Works perfectly!
```

```bash
cd part2_sdp
databricks bundle deploy --target dev
# ✅ SUCCESS: Reads from ~/.databrickscfg [DEFAULT] profile
```

**Behavior**:
- ✅ Explicitly supports `profile: DEFAULT` reference
- ✅ Reads `host` and credentials from `~/.databrickscfg`
- ✅ Works with `databricks auth login` authentication
- ✅ Portable across developers (each has their own DEFAULT profile)

#### **Databricks VSCode Extension UI** ⚠️

When you use the extension UI to create root `databricks.yml`:

```yaml
# databricks.yml (UI-generated)
targets:
  dev:
    workspace:
      host: https://your-workspace.databricks.com  # Hardcoded!
      # Does NOT use: profile: DEFAULT
```

**Behavior**:
- ⚠️ UI prefers OAuth authentication through visual configuration
- ⚠️ Creates hardcoded `host:` values, not `profile:` references
- ⚠️ Manages auth through extension settings, not `.databrickscfg` profiles
- ⚠️ Different authentication flow than CLI tools

**Documentation References**:
- [Databricks Asset Bundles Authentication](https://docs.databricks.com/aws/en/dev-tools/bundles/authentication) - Supports profiles
- [VSCode Extension Authentication](https://docs.databricks.com/aws/en/dev-tools/vscode-ext/authentication) - Uses OAuth UI

#### **Why This Matters**

| Scenario | Tool | `profile: DEFAULT` | Works? |
|----------|------|-------------------|--------|
| Deploy DLT pipeline | `databricks bundle deploy` | Yes | ✅ Perfect |
| Run Part 1 notebook | Databricks Connect | Uses `~/.databrickscfg` | ✅ Perfect |
| Extension UI setup | VSCode extension | No (uses OAuth/hardcoded host) | ⚠️ Different flow |

**Key Insight**: 
- **For this project**: Use CLI authentication (`databricks auth login`) for both Part 1 (Databricks Connect) and Part 2 (Asset Bundles)
- **Avoid**: Creating root `databricks.yml` with the extension UI
- **Why**: CLI authentication works consistently across all tools, while UI-generated configs may not

**Practical Impact**:
```bash
# ✅ This works everywhere:
databricks auth login                    # Creates ~/.databrickscfg [DEFAULT]
databricks workspace list /              # Uses DEFAULT profile
databricks bundle deploy --target dev    # Uses profile: DEFAULT from yml

# ⚠️ This is inconsistent:
# (UI creates root databricks.yml with hardcoded host)
# - Extension UI: Uses hardcoded host
# - CLI tools: May ignore root yml, use ~/.databrickscfg instead
# - Result: Confusing behavior!
```

**Recommendation**: Stick with CLI authentication for consistency! 🎯

---

### **What's in Your Project** ✅

Your `part2_sdp/databricks.yml` uses **Option 1 (CORRECT!)**:

```yaml
targets:
  dev:
    workspace:
      profile: DEFAULT  # ✅ This is correct!
```

This reads the workspace URL from `~/.databrickscfg` that you set up with `databricks auth login`.

**Verification**:
```bash
# Check your auth profile
databricks auth profiles
# Should show:
# [DEFAULT]
#   Host: https://your-workspace.databricks.com

# Test it works
databricks workspace list /
# Should list files in your workspace root
```

**Important**: The profile must have **valid credentials** managed by the Databricks CLI!

**Check your authentication works**:

```bash
# Method 1: Test with a simple command
databricks workspace list /

# Method 2: Check auth profiles
databricks auth profiles

# Method 3: Refresh authentication
databricks auth login
# Should say "Profile DEFAULT was successfully saved"
```

**Common formats in `~/.databrickscfg`**:

✅ **Unified Authentication** (recommended):
```ini
[DEFAULT]
host = https://your-workspace.databricks.com
auth_type = databricks-cli
```
**Note**: Credentials managed by CLI, not stored in plaintext

✅ **PAT Token**:
```ini
[DEFAULT]
host = https://your-workspace.databricks.com
token = dapiXXXXXXXXXXXXXXXXXXXXX
auth_type = pat
```

**Both formats work!** The key is that authentication is valid and active.

---

## 🚨 Root `databricks.yml` Setup Options: What Should You Do?

**Context**: The Databricks extension may prompt you to create a root `databricks.yml` file. This section explains your options and which one to choose.

### **Option 1: No Root `databricks.yml` (✅ RECOMMENDED for This Project)**

**What to do**: Don't create a root `databricks.yml` at all!

**Setup steps**:
1. Authenticate with CLI: `databricks auth login`
2. When extension prompts, click **"Choose a project"** → Select **`part2_sdp`**
3. Run Part 1 notebook locally (no sync needed!)
4. Deploy Part 2 from `part2_sdp/` directory

**Pros**:
- ✅ No file sync pollution (workspace stays clean)
- ✅ Part 1 runs locally (fast, debuggable)
- ✅ Part 2 deploys only pipeline code
- ✅ Follows "local-first" development pattern
- ✅ Simple and clean

**Cons**:
- ⚠️ Extension may show prompts asking to configure
- ⚠️ Need to manually select `part2_sdp` project each time

**Best for**: This project's architecture (local Part 1 + deployed Part 2)

---

### **Option 2: Minimal Root `databricks.yml` (✅ ACCEPTABLE Alternative)**

**What to do**: Create a minimal root `databricks.yml` that only specifies workspace, no sync

**Create file**: `/databricks.yml` (at project root)

```yaml
# Minimal configuration - authentication only, no file sync
bundle:
  name: dbx_sdp_cursor

targets:
  dev:
    mode: development
    default: true
    workspace:
      profile: DEFAULT  # Uses ~/.databrickscfg

# No resources, no sync - just authentication context
```

**Pros**:
- ✅ Extension stops prompting
- ✅ No file sync (no resources defined)
- ✅ Uses CLI authentication
- ✅ Part 1 still runs locally

**Cons**:
- ⚠️ Extra file in repo (but minimal)
- ⚠️ May confuse developers (two databricks.yml files)

**Best for**: Teams who want extension UI to stop prompting

---

### **Option 3: Auto-Generate from `~/.databrickscfg` (🔧 ADVANCED)**

**What to do**: Create a script that generates minimal root `databricks.yml` from your auth profile

**Create script**: `scripts/generate_databricks_yml.py`

```python
#!/usr/bin/env python3
"""
Generate minimal root databricks.yml from ~/.databrickscfg
Only creates authentication context, no file sync
"""
import configparser
import os
from pathlib import Path

def generate_minimal_databricks_yml():
    # Read ~/.databrickscfg
    config_path = Path.home() / '.databrickscfg'
    if not config_path.exists():
        print("❌ ~/.databrickscfg not found. Run: databricks auth login")
        return False
    
    config = configparser.ConfigParser()
    config.read(config_path)
    
    if 'DEFAULT' not in config:
        print("❌ No [DEFAULT] profile found. Run: databricks auth login")
        return False
    
    host = config['DEFAULT'].get('host', '')
    if not host:
        print("❌ No host in DEFAULT profile")
        return False
    
    # Generate minimal databricks.yml
    yml_content = f"""# Auto-generated minimal Databricks configuration
# This file provides authentication context for the Databricks extension
# It does NOT sync files (no resources defined)
#
# Generated from: ~/.databrickscfg [DEFAULT] profile
# Host: {host}
#
# To regenerate: python scripts/generate_databricks_yml.py

bundle:
  name: dbx_sdp_cursor

targets:
  dev:
    mode: development
    default: true
    workspace:
      profile: DEFAULT  # Uses ~/.databrickscfg

# No resources defined = no file sync
# Part 1: Run locally (no sync)
# Part 2: Deploy from part2_sdp/ directory
"""
    
    # Write to project root
    output_path = Path('databricks.yml')
    output_path.write_text(yml_content)
    
    print(f"✅ Created minimal databricks.yml")
    print(f"   Host: {host}")
    print(f"   Profile: DEFAULT")
    print(f"   File sync: DISABLED (no resources)")
    return True

if __name__ == '__main__':
    generate_minimal_databricks_yml()
```

**Usage**:
```bash
python scripts/generate_databricks_yml.py
```

**Pros**:
- ✅ Automatically syncs with auth profile
- ✅ No manual editing needed
- ✅ Can regenerate when workspace changes
- ✅ No file sync (no resources)

**Cons**:
- ⚠️ Requires script maintenance
- ⚠️ Extra complexity

**Best for**: Multi-workspace teams or automated setups

---

### **Option 4: UI-Created Root Bundle (❌ NOT RECOMMENDED)**

**What happens**: If you click "Create configuration" in the extension UI

**Result**:
```yaml
# UI-generated databricks.yml
bundle:
  name: dbx_sdp_cursor

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://your-workspace.databricks.com  # Hardcoded!
```

**Problems**:
- ❌ Hardcoded `host:` (not portable)
- ❌ Doesn't use `profile: DEFAULT`
- ❌ May sync ALL files when you use extension features
- ❌ Conflicts with `part2_sdp/databricks.yml`
- ❌ Pollutes workspace

**If you accidentally created this**: See [How to Fix](#how-to-fix-if-already-created) below

---

### **📊 Comparison Table: Which Option Should You Choose?**

| Option | Setup Effort | Extension Prompts | File Sync Risk | Best For |
|--------|-------------|-------------------|----------------|----------|
| **1. No root yml** | Low | Yes (dismissible) | None | ✅ This project |
| **2. Minimal yml** | Low | No | None | Teams wanting clean UI |
| **3. Auto-generate** | Medium | No | None | Multi-workspace teams |
| **4. UI-created** | Low | No | **HIGH** | ❌ Don't use |

---

### **🎯 Recommended Setup for This Project**

**Use Option 1** (No root `databricks.yml`) because:

1. **Part 1 is local-first**: Notebooks run locally with Databricks Connect, no sync needed
2. **Part 2 has its own bundle**: `part2_sdp/databricks.yml` handles deployment
3. **Clean separation**: Local development vs production deployment
4. **No workspace pollution**: Only production code goes to workspace

**Setup checklist**:
- ✅ Run `databricks auth login` (creates `~/.databrickscfg`)
- ✅ Verify with `databricks workspace list /`
- ✅ When extension prompts, click "Choose a project" → Select `part2_sdp`
- ✅ Add root `databricks.yml` to `.gitignore` (if it gets created accidentally)
- ✅ Run Part 1 notebook locally
- ✅ Deploy Part 2 from `part2_sdp/` directory

---

## ✅ Correct Setup: Databricks Connect WITHOUT Root Bundle

### **Step 1: Use Authentication (Not Bundle Sync)**

**Don't use**: Databricks extension "Create Bundle" or "Configure Databricks Connect" UI

**Instead use**: CLI authentication

```bash
# Authenticate once (stores credentials in ~/.databrickscfg)
databricks auth login --host https://your-workspace.databricks.com

# Verify authentication
databricks auth profiles
# Should show [DEFAULT] profile

# Test connection
databricks workspace list /
```

**Result**: Databricks Connect works WITHOUT creating root databricks.yml!

---

### **Step 1.5: When the Databricks Extension Shows Project Options**

**What you'll see**: When you open this project in Cursor/VSCode with the Databricks extension installed, and there's no root `databricks.yml`, the extension shows three options:

![Databricks Extension UI - Choose a Project](docs/images/ui-1-choose-a-project.png)

**The three options:**
1. **"Choose a project"** - Select an existing Databricks project folder
2. **"Create configuration"** - Create a NEW root databricks.yml (❌ DON'T DO THIS!)
3. **"Create a new project"** - Create a NEW project from template (❌ DON'T DO THIS!)

---

#### **✅ CORRECT: Choose the Existing `part2_sdp` Project**

**What to do:**
1. Click **"Choose a project"** (the first option)
2. Select the **`part2_sdp`** folder from the list:

![Select part2_sdp Project](docs/images/ui-2-choose-configure-template.png)

**Why this is correct:**
- ✅ Uses the pre-configured `part2_sdp/databricks.yml` Asset Bundle
- ✅ Only activates for DLT pipeline deployment (Part 2)
- ✅ Does NOT create a root `databricks.yml`
- ✅ Does NOT sync unnecessary files to workspace
- ✅ Keeps Part 1 (local development) separate from Part 2 (deployment)

**What happens:**
```
✅ Extension recognizes part2_sdp/databricks.yml
✅ Ready for: databricks bundle deploy (from part2_sdp/ directory)
✅ Will ONLY sync pipeline files when you deploy
✅ Part 1 notebooks still run locally (no sync!)
```

---

#### **❌ DON'T: Create Configuration or Create New Project**

**Avoid these options:**

**"Create configuration":**
- ❌ Creates root `databricks.yml`
- ❌ Syncs ALL 26+ files to workspace
- ❌ Pollutes workspace with docs, backups, etc.

**"Create a new project":**
- ❌ Creates a NEW project structure from template
- ❌ Not needed - project is already set up!
- ❌ Will overwrite existing configurations

**If you accidentally click these:** See [How to Fix](#how-to-fix-if-already-created) section below.

---

### **Step 2: Configure Databricks Extension Settings**

In Cursor/VSCode, update settings to avoid creating root bundle:

**Open Settings** (`Cmd/Ctrl + ,`) and search for "Databricks"

```json
{
  // Use existing auth profile (don't create bundle)
  "databricks.auth.profile": "DEFAULT",
  
  // Disable automatic sync on save
  "databricks.sync.enabled": false,
  
  // Only sync when explicitly requested
  "databricks.sync.watchChanges": false
}
```

Or create `.vscode/settings.json`:
```json
{
  "databricks.auth.profile": "DEFAULT",
  "databricks.sync.enabled": false,
  "databricks.sync.watchChanges": false,
  "python.pythonPath": "${workspaceFolder}/.venv_3.11/bin/python"
}
```

---

### **Step 3: Update `.gitignore`**

**Add to `.gitignore`** to prevent committing the root bundle:

```gitignore
# Databricks Connect (if accidentally created)
/databricks.yml

# Keep the Asset Bundle
!/part2_sdp/databricks.yml

# Virtual environments
.venv*/
venv*/

# Databricks Connect cache
.databricks/

# Python cache
__pycache__/
*.pyc

# Notebook checkpoints
.ipynb_checkpoints/

# Backups
*.backup
*.bak
```

---

### **Step 4: Verify Setup**

**Check that Databricks Connect works:**

```python
# In a Python notebook or REPL
from databricks.connect import DatabricksSession

# Should work without errors
spark = DatabricksSession.builder.getOrCreate()
print(spark.sql("SELECT current_user()").collect())
```

**Or in a Jupyter notebook:**
```python
# spark and dbutils should be auto-available
print(f"Spark version: {spark.version}")
print(f"Current user: {spark.sql('SELECT current_user()').collect()[0][0]}")
print(f"DBUtils: {dbutils}")
```

**✅ Success if:**
- `spark` and `dbutils` are available
- No root `databricks.yml` created
- No automatic file sync happening

---

## 🚀 Correct Workflow

### **For Part 1 (Local Development with Databricks Connect)**

```bash
# 1. Authenticate (one-time)
databricks auth login --host https://your-workspace.databricks.com

# 2. Open notebook in Cursor
code part1_autoloader/orders_pipeline.ipynb

# 3. Run cells interactively
# spark and dbutils are auto-available (no sync needed!)

# 4. Edit helper modules
vim part1_autoloader/helpers/silver_transformations.py

# 5. Auto-reload picks up changes
# (no need to sync anything!)
```

**Key point**: You're running code LOCALLY, connecting to remote Spark. No file sync needed!

---

### **For Part 2 (Deploy DLT Pipeline to Production)**

```bash
# Navigate to Part 2 directory
cd part2_sdp

# Validate bundle configuration
databricks bundle validate

# Deploy to dev environment
databricks bundle deploy --target dev

# Run the pipeline
databricks bundle run orders_pipeline --target dev
```

**Key point**: This uses `part2_sdp/databricks.yml` and only syncs pipeline code!

---

## 🔍 Comparing the Two Approaches

| Aspect | Root `databricks.yml` (WRONG) | Part 2 `databricks.yml` (CORRECT) |
|--------|-------------------------------|-----------------------------------|
| **Location** | Project root | `part2_sdp/` subdirectory |
| **Purpose** | General file sync | DLT pipeline deployment |
| **Files synced** | ALL 26+ files | Only pipeline + helpers (~5 files) |
| **Includes** | Docs, backups, tests | Production code only |
| **Used for** | Databricks Connect (not needed!) | Asset Bundle deployment |
| **Should commit?** | ❌ No (add to .gitignore) | ✅ Yes (production config) |
| **Command** | `databricks sync` (avoid!) | `databricks bundle deploy` |

---

## 📋 Checklist: Proper Configuration

### ✅ Databricks Connect Setup
- [ ] Authenticated via CLI: `databricks auth login`
- [ ] Credentials stored in `~/.databrickscfg`
- [ ] Extension uses `DEFAULT` profile
- [ ] When UI shows project options: Selected "Choose a project" → `part2_sdp`
- [ ] Did NOT click "Create configuration" or "Create a new project"
- [ ] Auto-sync disabled in settings
- [ ] NO root `databricks.yml` file exists (only `part2_sdp/databricks.yml`)
- [ ] `spark` and `dbutils` work in notebooks
- [ ] Helper module changes auto-reload

### ✅ Asset Bundle Setup (Part 2)
- [ ] `part2_sdp/databricks.yml` exists
- [ ] Bundle validates: `databricks bundle validate`
- [ ] Can deploy: `databricks bundle deploy --target dev`
- [ ] Only pipeline files sync (not docs/backups)
- [ ] Bundle config committed to git

### ✅ Project Hygiene
- [ ] `.gitignore` excludes root `/databricks.yml`
- [ ] `.gitignore` includes `!/part2_sdp/databricks.yml`
- [ ] No documentation files in workspace
- [ ] No backup files synced

---

## 🐛 Troubleshooting

### **Issue**: "Extension shows 'Choose a project', 'Create configuration', 'Create a new project'"

**What this means**: The extension detected no root `databricks.yml` and is offering to help you configure.

**What to do**:
1. ✅ Click **"Choose a project"**
2. ✅ Select **`part2_sdp`** from the list
3. ✅ This activates the pre-configured Asset Bundle for DLT deployment

**What NOT to do**:
- ❌ Don't click "Create configuration" (creates root bundle)
- ❌ Don't click "Create a new project" (not needed)

**See**: [Step 1.5: When the Extension Shows Project Options](#step-15-when-the-databricks-extension-shows-project-options) for detailed instructions with screenshots.

---

### **Issue**: "Workspace host not recognized" or "Invalid host in databricks.yml"

**Symptoms**:
- Bundle deploy fails with "invalid host"
- Can't connect to workspace
- Error: "workspace host is required"
- Using `profile: DEFAULT` but still getting errors

**Possible Causes & Solutions**:

---

#### **Cause 1: Authentication Not Set Up or Expired**

**Check your authentication**:
```bash
# Test authentication works
databricks workspace list /
```

**Expected**: List of workspace objects (notebooks, directories, experiments)

**Example of successful authentication**:
```
ID                Type               Language  Path
3600285379184386  NOTEBOOK           PYTHON    /series_length_test_daily
3848608703984411  DIRECTORY                    /jobs-test
108969905396482   MLFLOW_EXPERIMENT            /prompt lab bug bash
... (shows your workspace contents)
```

**If you see this output**: Your authentication is working! The issue is elsewhere (see other causes below).

---

**If authentication fails**, re-authenticate:
```bash
databricks auth login --host https://your-workspace.databricks.com
```

**This will**:
- Authenticate you (may open browser or use SSO)
- Save/refresh credentials in `~/.databrickscfg`
- Update the DEFAULT profile

**Then verify**:
```bash
databricks workspace list /
# Should show files now!

cd part2_sdp
databricks bundle validate
# Should succeed!
```

---

#### **Cause 2: Wrong Syntax in databricks.yml**

**Check your `databricks.yml` syntax**:

❌ **WRONG** (hardcoded host):
```yaml
targets:
  dev:
    workspace:
      host: https://your-workspace.databricks.com
```

✅ **CORRECT** (use profile):
```yaml
targets:
  dev:
    workspace:
      profile: DEFAULT  # Reads from ~/.databrickscfg
```

---

#### **Cause 3: Profile Name Mismatch**

**If using a custom profile name**:

Your `databricks.yml`:
```yaml
workspace:
  profile: DEFAULT
```

Your `~/.databrickscfg` must have matching section name:
```ini
[DEFAULT]  # Must match!
host = ...
token = ...
```

**If they don't match**, either:
- Option A: Change `databricks.yml` to match profile name
- Option B: Re-authenticate to correct profile

---

**See**: [Understanding Workspace Configuration Syntax](#-understanding-workspace-configuration-syntax) for complete explanation.

---

### **Issue**: "expected a notebook but got a file" error

**Error message**:
```
Error: expected a notebook for "resources.pipelines.orders_pipeline.libraries[0].notebook.path" 
but got a file: file at /path/to/orders_sdp_pipeline.py is not a notebook
```

**Cause**: Using `notebook:` for a Python `.py` file in the DLT pipeline configuration.

**Solution**: Use `file:` instead of `notebook:` for Python files.

❌ **WRONG**:
```yaml
resources:
  pipelines:
    orders_pipeline:
      libraries:
        - notebook:
            path: ./orders_sdp_pipeline.py  # .py file!
```

✅ **CORRECT**:
```yaml
resources:
  pipelines:
    orders_pipeline:
      libraries:
        - file:
            path: ./orders_sdp_pipeline.py  # Use 'file:' for .py
```

**When to use each**:
- `file: { path: ./file.py }` - For Python files (.py)
- `notebook: { path: ./file.ipynb }` - For Jupyter notebooks (.ipynb)
- `notebook: { path: /Workspace/path/to/notebook }` - For workspace notebooks

**Note**: The project uses Python files (.py), not notebooks, for the DLT pipeline to leverage:
- Better version control (Git)
- IDE support (linting, autocomplete)
- Testing capabilities
- Code reusability (import statements)

---

### **Issue**: "You must specify a catalog when using serverless compute"

**Error message**:
```
Error: cannot create pipeline: You must specify a catalog when using serverless compute.
```

**Cause**: When using `serverless: true`, DLT pipelines require an explicit `catalog` parameter.

**Solution**: Add `catalog` parameter to your pipeline configuration.

❌ **MISSING**:
```yaml
resources:
  pipelines:
    orders_pipeline:
      target: "main.my_schema"
      serverless: true  # Serverless requires catalog!
```

✅ **CORRECT**:
```yaml
resources:
  pipelines:
    orders_pipeline:
      catalog: "main"  # ← Add this for serverless!
      target: "main.my_schema"
      serverless: true
```

**Why it's needed**:
- Serverless compute needs to know which Unity Catalog to use
- The `target` specifies the schema, but `catalog` must be explicit
- Classic clusters can infer catalog from target, but serverless cannot

**Using variables (recommended)**:
```yaml
variables:
  catalog:
    default: "main"

resources:
  pipelines:
    orders_pipeline:
      catalog: "${var.catalog}"  # Use variable
      target: "${var.catalog}.${var.user_schema}"
      serverless: true
```

**Verify the fix**:
```bash
cd part2_sdp
databricks bundle validate  # Should pass
databricks bundle deploy --target dev  # Should now work!
```

---

### **Issue**: "Extension keeps creating root `databricks.yml`"

**Solution**: Update extension settings
```json
{
  "databricks.sync.enabled": false,
  "databricks.sync.watchChanges": false
}
```

**Or**: Use a different auth method
```bash
# Set environment variable
export DATABRICKS_CONFIG_FILE=~/.databrickscfg
```

---

### **Issue**: "Seeing 26 files uploaded when I sync"

**Cause**: You're using root `databricks.yml` for sync

**Solution**:
1. Delete root `databricks.yml`
2. Add to `.gitignore`
3. Use authentication-only (no sync)
4. For deployment, use `cd part2_sdp && databricks bundle deploy`

---

### **Issue**: "`spark` and `dbutils` not available in notebook"

**Check**:
1. Authentication: `databricks auth profiles` should show DEFAULT
2. Compute: Databricks extension should show "Serverless" or a cluster
3. Kernel: Use "Databricks" kernel (not regular Python)

**Fix**:
```bash
# Re-authenticate
databricks auth login --host https://your-workspace.databricks.com

# Verify in notebook
print(spark.sql("SELECT current_user()").collect())
```

---

### **Issue**: "How do I sync ONLY Part 2 for testing?"

**Use Asset Bundle deploy** (not sync):
```bash
cd part2_sdp
databricks bundle deploy --target dev
```

This uses `part2_sdp/databricks.yml` and only syncs production files!

---

## 📖 Best Practices Summary

### **DO ✅**
1. **Authenticate once** via CLI: `databricks auth login`
2. **When UI shows options**: Click "Choose a project" → Select `part2_sdp`
3. **Disable auto-sync** in extension settings
4. **Use local execution** for Part 1 (no sync needed)
5. **Use Asset Bundle** for Part 2 deployment
6. **Commit** `part2_sdp/databricks.yml` to git
7. **Gitignore** root `/databricks.yml`

### **DON'T ❌**
1. **Don't click** "Create configuration" or "Create a new project" in UI
2. **Don't use** "Create Bundle" workflow for Databricks Connect
3. **Don't sync** entire project to workspace
4. **Don't commit** root `databricks.yml` (if created)
5. **Don't enable** auto-sync in extension
6. **Don't deploy** from project root

---

## 🎓 Why This Matters

### **Problem with Root Bundle:**
```
Workspace after sync:
  /Users/robert.lee/dbx_sdp_cursor/
    ├── README.md (48 KB of docs!)
    ├── BLOG_NOTES.md (25 KB)
    ├── PART4_TIPS_AND_TRICKS.md (30 KB)
    ├── orders_pipeline.ipynb.backup (old version!)
    ├── __builtins__.pyi (IDE file!)
    └── ... (26 files total!)
```

**Result**: Workspace pollution, confusion, wasted storage

---

### **Correct with Part 2 Bundle:**
```
Workspace after bundle deploy:
  /Users/robert.lee/.bundle/orders_sdp_pipeline/dev/files/
    ├── orders_sdp_pipeline.py (pipeline code)
    └── helpers/
        ├── silver_transformations.py
        ├── gold_aggregations.py
        └── autoloader_ingest.py
```

**Result**: Clean workspace, only production code, clear ownership

---

## 🔗 Related Documentation

- [Part 1 README](part1_autoloader/README.md) - Local development with Databricks Connect
- [Part 2 README](part2_sdp/README.md) - Asset Bundle deployment
- [Configuration Flow](part2_sdp/CONFIGURATION_FLOW.md) - How variables are passed
- [Part 4: Tips & Tricks](PART4_TIPS_AND_TRICKS.md) - Git workflows and best practices

---

## 🎯 Quick Reference Commands

```bash
# ============================================================================
# Databricks Connect Setup (ONE-TIME)
# ============================================================================
databricks auth login --host https://your-workspace.databricks.com
databricks auth profiles  # Verify [DEFAULT] exists

# ============================================================================
# Part 1: Local Development (NO SYNC)
# ============================================================================
cd part1_autoloader
# Open notebook, run cells - spark/dbutils auto-available
# Edit helpers/*.py - changes auto-reload

# ============================================================================
# Part 2: Production Deployment (BUNDLE)
# ============================================================================
cd part2_sdp

# Validate
databricks bundle validate

# Deploy
databricks bundle deploy --target dev

# Run
databricks bundle run orders_pipeline --target dev

# Monitor
databricks bundle run orders_pipeline --target dev --verbose
```

---

**Remember**: Databricks Connect uses authentication (not sync), Asset Bundles handle deployment! 🚀
