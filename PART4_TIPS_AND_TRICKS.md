# Part 4: Tips & Tricks for Notebook Development

> **Lessons learned from real development**: Git workflows, notebook editing, and AI-assisted debugging

**📚 Part 4 of 4** in the AI-Assisted Databricks Development series

- [← Back to Overview](README.md) - See all 4 parts
- [Part 1: Local Development](part1_autoloader/README.md) - Test locally
- [Part 2: Production Deployment](part2_sdp/README.md) - Deploy to DLT
- [Part 3: Patterns](README.md#part-3-patterns-for-ai-assisted-development) - Best practices
- **Part 4: You're here!** - Tips & tricks from real development

---

## 🎯 What This Part Covers

**Real lessons learned** from developing this project:
1. **Notebook editing challenges** and how to avoid them
2. **Git workflow** for catching issues early
3. **When to recreate vs edit** large files
4. **Debugging strategies** with AI assistance
5. **Recovery techniques** when things go wrong

**Why This Matters**: Jupyter notebooks are JSON files that can get messy with repeated edits. Learn strategies to keep your development smooth.

---

## 💡 Core Lesson: The Notebook Editing Problem

### What Happened in This Project

While developing Part 1, we encountered a **classic notebook editing issue**:

**The Problem:**
```
Initial notebook: Cells 1-8 in correct order ✓
After adding Silver/Gold layers: Cells got inserted in wrong positions
Final state: Cells 9, 11, 13 appeared BEFORE Cells 5, 6 ❌
Result: Notebook unusable - wrong execution order
```

**Why It Happened:**
- `.ipynb` files are **JSON**, not simple text
- Multiple edits via `EditNotebook` tool can shift cell positions
- Large notebooks (>20 cells) harder to keep organized
- Cell references can become inconsistent

**The Solution:**
- Created clean notebook from scratch (Python script)
- Took 5 minutes vs hours of debugging
- Reinforced "thin notebooks, fat modules" principle

---

## 🔧 Strategy 1: Git Checkpoint Workflow

### The Golden Rule: Commit After Every Major Step

**❌ BAD: One commit at the end**
```bash
# Work for 2 hours making many changes
git add .
git commit -m "Added everything"
# Problem: If notebook breaks, can't recover intermediate states
```

**✅ GOOD: Commit after each working step**
```bash
# After Cell 1-4 working
git add part1_autoloader/orders_pipeline.ipynb
git commit -m "Part 1: Add Cells 1-4 (connection, setup, data gen)"

# After Cell 5-8 working
git add part1_autoloader/orders_pipeline.ipynb
git commit -m "Part 1: Add Cells 5-8 (landing, autoloader, validate)"

# After Cell 9-11 working
git add part1_autoloader/orders_pipeline.ipynb
git commit -m "Part 1: Add Cells 9-11 (silver, gold transformations)"
```

**Benefits:**
- ✅ Can rollback to last working state
- ✅ Clear history of what changed
- ✅ Easy to see when notebook broke
- ✅ Small, focused commits easier to review

---

## 🔍 Strategy 2: Verify Notebook After Each Edit

### Always Check Cell Order After Editing

**Quick Verification Script:**
```bash
# Save as: check_notebook.sh
python3 -c "
import json, sys
with open('$1', 'r') as f:
    nb = json.load(f)
    print(f'Total cells: {len(nb[\"cells\"])}')
    for i, cell in enumerate(nb['cells']):
        if cell['cell_type'] == 'markdown':
            line = cell['source'][0] if cell['source'] else ''
            if 'Cell' in line:
                print(f'  {i:2d}. {line.strip()}'[:60])
"
```

**Usage:**
```bash
# After each notebook edit:
./check_notebook.sh part1_autoloader/orders_pipeline.ipynb

# Expected output:
#   0. # Part 1: Local Autoloader Development
#   1. ## 🔌 Cell 1: Verify Databricks Connection
#   3. ## 📦 Cell 2: Install Dependencies
#   ...
#   25. ## 🎯 Cell 13: Summary
```

**If cells are out of order:** Rollback immediately!
```bash
git diff part1_autoloader/orders_pipeline.ipynb  # See what changed
git checkout -- part1_autoloader/orders_pipeline.ipynb  # Restore last commit
```

---

## 🎨 Strategy 3: When to Edit vs Recreate

### Decision Matrix

| Situation | Action | Reason |
|-----------|--------|--------|
| **Adding 1-2 cells** | Edit notebook | Quick, low risk |
| **Moving 1-2 cells** | Edit notebook | Can track visually |
| **Adding 5+ cells** | Commit after each cell | Catch issues early |
| **Cells out of order** | Recreate from scratch | Faster than fixing |
| **Duplicate cells** | Recreate from scratch | JSON structure corrupted |
| **Renumbering cells** | Recreate from scratch | Too error-prone to do manually |

### Recreate from Scratch Template

When notebook is broken, use this pattern:

```python
#!/usr/bin/env python3
"""Create clean notebook with correct structure"""
import json

cells = [
    {"type": "markdown", "source": "# Title"},
    {"type": "code", "source": "print('hello')"},
    # ... add all cells in correct order
]

notebook = {
    "cells": [],
    "metadata": { ... },
    "nbformat": 4,
    "nbformat_minor": 2
}

# Convert to notebook format
for cell in cells:
    source_lines = [line + "\n" for line in cell["source"].split("\n")]
    source_lines[-1] = source_lines[-1].rstrip("\n")
    
    notebook["cells"].append({
        "cell_type": cell["type"],
        "metadata": {},
        "outputs": [] if cell["type"] == "code" else None,
        "source": source_lines
    })

# Write
with open("notebook.ipynb", "w") as f:
    json.dump(notebook, f, indent=2)
```

**When to use:** Notebook has >3 issues OR cells are badly out of order.

---

## 🐛 Strategy 4: Debug with Git Diff

### Understanding What Changed

**Problem:** Notebook broke after edits, but you don't know why.

**Solution:** Use `git diff` to see exactly what changed.

```bash
# See what changed in the notebook
git diff part1_autoloader/orders_pipeline.ipynb

# Output is hard to read (JSON), so filter for cell content:
git diff part1_autoloader/orders_pipeline.ipynb | grep -A 2 "Cell"
```

**Better approach:** Use `nbdiff` tool
```bash
pip install nbdime

# Visual diff of notebooks
nbdiff part1_autoloader/orders_pipeline.ipynb

# Or compare with last commit
nbdiff-web HEAD part1_autoloader/orders_pipeline.ipynb
```

**Key things to check:**
1. ✅ Are cells in the right order?
2. ✅ Did cell numbers change unexpectedly?
3. ✅ Are there duplicate cells?
4. ✅ Is any content missing?

---

## 🔄 Strategy 5: Backup Before Major Changes

### Always Create a Backup

```bash
# Before major notebook edits:
cp part1_autoloader/orders_pipeline.ipynb \
   part1_autoloader/orders_pipeline.ipynb.backup

# Or with timestamp:
cp part1_autoloader/orders_pipeline.ipynb \
   part1_autoloader/orders_pipeline.ipynb.$(date +%Y%m%d_%H%M%S)

# Do your edits...

# If successful:
rm part1_autoloader/orders_pipeline.ipynb.backup

# If failed:
mv part1_autoloader/orders_pipeline.ipynb.backup \
   part1_autoloader/orders_pipeline.ipynb
```

**Pro tip:** Use git stash as a backup
```bash
# Before risky changes:
git add part1_autoloader/orders_pipeline.ipynb
git stash

# Try your changes...

# If successful:
git stash drop

# If failed:
git stash pop  # Restores previous version
```

---

## 📋 Strategy 6: Testing Workflow

### Test After Each Cell Addition

**Pattern:**
```
1. Add new cell (or 2-3 related cells)
2. Run cells in Cursor/Jupyter
3. Verify output is correct
4. Check cell order: ./check_notebook.sh notebook.ipynb
5. Commit: git add notebook.ipynb && git commit -m "Add Cell X"
6. Repeat
```

**Don't:**
- ❌ Add 10 cells at once without testing
- ❌ Edit notebook without running it
- ❌ Commit broken notebook
- ❌ Skip cell order verification

**Do:**
- ✅ Test each cell immediately
- ✅ Commit after each working state
- ✅ Verify cell order after edits
- ✅ Keep commits small and focused

---

## 🚨 Strategy 7: Recovery Techniques

### When Things Go Wrong

#### **Scenario 1: Cells Out of Order**

```bash
# Check git history
git log --oneline part1_autoloader/orders_pipeline.ipynb

# Find last working commit
git show <commit-hash>:part1_autoloader/orders_pipeline.ipynb > temp.ipynb

# Compare
nbdiff temp.ipynb part1_autoloader/orders_pipeline.ipynb

# Restore if needed
git checkout <commit-hash> -- part1_autoloader/orders_pipeline.ipynb
```

#### **Scenario 2: Corrupt Notebook (Won't Open)**

```bash
# Validate JSON structure
python3 -c "import json; json.load(open('notebook.ipynb'))"

# If error, try to fix:
# 1. Check for trailing commas
# 2. Check for unescaped quotes
# 3. Or restore from backup/git
```

#### **Scenario 3: Lost Recent Changes**

```bash
# Check reflog for lost commits
git reflog

# Find the commit you want
git show <commit-hash>:path/to/notebook.ipynb

# Cherry-pick specific changes
git cherry-pick <commit-hash>
```

#### **Scenario 4: Merge Conflicts in Notebook**

```bash
# DON'T manually edit JSON merge conflicts!
# Instead, choose one version:

# Keep your changes:
git checkout --ours path/to/notebook.ipynb
git add path/to/notebook.ipynb

# Or keep their changes:
git checkout --theirs path/to/notebook.ipynb
git add path/to/notebook.ipynb

# Then manually re-add any lost cells
```

---

## 💻 Strategy 8: Editor-Specific Tips

### Cursor/VSCode

**Extensions to install:**
- `Jupyter` - Official Jupyter extension
- `Python` - Python language support
- `Databricks` - Databricks Connect integration

**Settings for notebook editing:**
```json
{
  "notebook.cellToolbarVisibility": "hover",
  "notebook.output.scrolling": true,
  "notebook.consolidatedOutputButton": false,
  "jupyter.askForKernelRestart": false
}
```

**Keyboard shortcuts:**
- `Shift + Enter` - Run cell and move to next
- `Ctrl/Cmd + Enter` - Run cell and stay
- `A` (command mode) - Insert cell above
- `B` (command mode) - Insert cell below
- `DD` (command mode) - Delete cell
- `M` (command mode) - Convert to markdown
- `Y` (command mode) - Convert to code

**Tips:**
- ✅ Use command palette: `Cmd/Ctrl + Shift + P` → "Notebook: Clear All Outputs"
- ✅ Restart kernel often: Keeps state clean
- ✅ Run cells in order: Avoid out-of-order execution issues

---

## 🔧 Strategy 9: Automation Scripts

### Useful Scripts for Notebook Management

#### **1. Cell Counter**
```bash
# Count cells by type
python3 -c "
import json
nb = json.load(open('notebook.ipynb'))
md = sum(1 for c in nb['cells'] if c['cell_type']=='markdown')
code = sum(1 for c in nb['cells'] if c['cell_type']=='code')
print(f'Markdown: {md}, Code: {code}, Total: {len(nb[\"cells\"])}')
"
```

#### **2. Strip Outputs**
```bash
# Remove all cell outputs (clean for git)
jupyter nbconvert --clear-output --inplace notebook.ipynb
```

#### **3. Extract Cell Content**
```bash
# Extract specific cell (useful for debugging)
python3 -c "
import json, sys
nb = json.load(open('notebook.ipynb'))
cell_num = int(sys.argv[1])
print(''.join(nb['cells'][cell_num]['source']))
" 5  # Extract cell 5
```

#### **4. Validate All Notebooks**
```bash
# Check all notebooks in project
find . -name "*.ipynb" -not -path "*/.ipynb_checkpoints/*" | while read nb; do
    echo "Checking $nb"
    python3 -c "import json; json.load(open('$nb'))" || echo "ERROR in $nb"
done
```

---

## 📊 Strategy 10: Best Practices Summary

### The Complete Workflow

```
┌─────────────────────────────────────────┐
│ 1. Plan: What cells do you need?       │
│    Write outline first                   │
└────────────────┬────────────────────────┘
                 ↓
┌─────────────────────────────────────────┐
│ 2. Baseline: Commit current state       │
│    git add . && git commit              │
└────────────────┬────────────────────────┘
                 ↓
┌─────────────────────────────────────────┐
│ 3. Add: Add 1-3 cells                   │
│    Keep it small!                        │
└────────────────┬────────────────────────┘
                 ↓
┌─────────────────────────────────────────┐
│ 4. Test: Run cells, verify output       │
│    Does it work?                         │
└────────────────┬────────────────────────┘
                 ↓
┌─────────────────────────────────────────┐
│ 5. Verify: Check cell order             │
│    ./check_notebook.sh notebook.ipynb   │
└────────────────┬────────────────────────┘
                 ↓
┌─────────────────────────────────────────┐
│ 6. Commit: Save working state           │
│    git add . && git commit -m "..."     │
└────────────────┬────────────────────────┘
                 ↓
         Repeat 3-6 until done
                 ↓
┌─────────────────────────────────────────┐
│ 7. Final: Run entire notebook           │
│    Clear outputs, restart kernel, run   │
└─────────────────────────────────────────┘
```

### Checklist Before Major Notebook Edits

- [ ] Current notebook is committed to git
- [ ] Notebook runs successfully end-to-end
- [ ] Created backup: `notebook.ipynb.backup`
- [ ] Have rollback plan if edit fails
- [ ] Know which cells you're adding/modifying
- [ ] Will test after each change
- [ ] Will commit after each working state

### Checklist After Notebook Edits

- [ ] All cells run successfully
- [ ] Cell order is correct (verified with script)
- [ ] No duplicate cells
- [ ] Cell numbers are sequential
- [ ] Outputs are cleared (for clean git diff)
- [ ] Committed to git with clear message
- [ ] Backup removed (if successful)

---

## 🎓 Key Takeaways

### 1. **Notebooks Are Fragile**
- JSON structure can break with repeated edits
- Large notebooks (>20 cells) are harder to manage
- Small edits, frequent commits are safer

### 2. **Git Is Your Safety Net**
- Commit after every working state
- Use `git diff` to understand changes
- `git checkout` to recover from mistakes
- Branches for experimental changes

### 3. **When in Doubt, Recreate**
- Fixing broken notebooks manually is tedious
- Recreating from scratch is often faster
- Keep cell definitions in a script for easy regeneration

### 4. **Test Early, Test Often**
- Run cells immediately after adding them
- Don't add 10 cells without testing
- Verify cell order after each edit

### 5. **Thin Notebooks, Fat Modules**
- This pattern exists for a reason!
- Notebooks should be simple orchestration
- Complex logic goes in `.py` files
- `.py` files are much easier to edit and track in git

---

## 📚 Real Example: This Project

### What We Learned

**The Problem:**
- Added Silver/Gold cells to existing notebook
- Cells ended up in wrong order (9, 11, 13 before 5, 6)
- Notebook became unusable

**The Fix:**
1. Created backup of broken notebook
2. Wrote Python script to generate clean notebook
3. Defined all 27 cells in correct order
4. Generated new notebook in 5 minutes
5. Verified cell order
6. Tested end-to-end
7. Committed clean version

**Time Comparison:**
- Trying to fix manually: **2+ hours** (and might fail)
- Recreating from scratch: **5 minutes** ✅

**Lesson:** Don't be afraid to recreate. It's often the fastest solution.

---

## 🚀 Next Steps

### Apply These Patterns

1. **Set up verification script**: Create `check_notebook.sh` in your repo
2. **Commit frequently**: After each working cell
3. **Keep notebooks small**: <20 cells, move logic to modules
4. **Use backups**: Before major edits
5. **Test immediately**: Run cells right after adding them

### Tools to Install

```bash
# Notebook diffing
pip install nbdime

# Notebook validation
pip install nbformat

# Clear outputs for clean git diffs
pip install jupyter
```

### Git Hooks (Optional)

Create `.git/hooks/pre-commit`:
```bash
#!/bin/bash
# Strip notebook outputs before commit
for nb in $(git diff --cached --name-only --diff-filter=ACM | grep '\.ipynb$'); do
    jupyter nbconvert --clear-output --inplace "$nb"
    git add "$nb"
done
```

---

## 📖 Series Navigation

- [← Part 1: Local Development](part1_autoloader/README.md) - Test locally
- [← Part 2: Production Deployment](part2_sdp/README.md) - Deploy to DLT
- [← Part 3: Patterns](README.md#part-3-patterns-for-ai-assisted-development) - Best practices
- **Part 4: You're here!** - Tips & tricks
- [← Back to Overview](README.md) - Complete series

---

## 🤝 Contributing

**Have your own tips?** Share them!
- Open an issue with your lessons learned
- Submit a PR with additional strategies
- Share your notebook debugging stories

---

**Remember**: Notebooks are powerful but fragile. Commit often, test early, and don't be afraid to recreate when things break! 🚀

---

## 🔄 Strategy 11: Understanding Reruns and Data Accumulation

### The "Row Count Mismatch" Scenario

**Common Question:** "Why does validation fail when I re-run the notebook?"

**What you see:**
```
🔍 Validating ingestion: main.robert_lee_dbx_sdp_cursor.orders_bronze
   Source rows: 100,000
   Target rows: 210,000
   ❌ Row count mismatch!
```

**This is EXPECTED and CORRECT!** Here's why:

### Why Tables Accumulate Data

**Streaming pipelines use APPEND mode:**
1. **First run**: Generate 100K rows → Bronze table = 100K rows ✅
2. **Second run**: Generate 100K rows → Bronze table = 200K rows ✅
3. **Third run**: Generate 100K rows → Bronze table = 300K rows ✅

**This simulates real production:**
- New data arrives continuously
- Autoloader checkpoint prevents re-reading same files
- Each run processes new data only
- Tables accumulate historical data

### Updated Validation Logic

**Old validation (fails on reruns):**
```python
if source_count != target_count:
    print("❌ Row count mismatch!")
    return False
```

**New validation (handles reruns):**
```python
if target_count < source_count:
    print("❌ Target has fewer rows than source!")
    return False
elif target_count > source_count:
    # This is EXPECTED for reruns
    estimated_runs = target_count // source_count
    print(f"✅ Validation passed (rerun detected)")
    print(f"📊 Estimated previous runs: ~{estimated_runs-1}")
else:
    print("✅ Row counts match (first run)")
```

### When to Reset Data

**Reset if you want to:**
- Start with clean slate
- Test changes from scratch
- Fix data quality issues
- Change data generation parameters

**How to reset:**

```python
# Option 1: Drop entire schema (nuclear option)
spark.sql(f"DROP SCHEMA IF EXISTS main.{schema_name} CASCADE")
# Then re-run Cell 4 to recreate

# Option 2: Drop individual tables
spark.sql(f"DROP TABLE IF EXISTS main.{schema_name}.orders_bronze")
# Repeat for silver, gold tables

# Option 3: Clear checkpoint to re-process same files
dbutils.fs.rm(f"/Volumes/main/{schema_name}/checkpoints/orders", True)
```

### Production Implications

**In production DLT:**
- Same append behavior
- Autoloader tracks processed files
- Exactly-once processing guaranteed
- Historical data preserved
- Use time-travel to query past states

**Key insight:** This "issue" is actually correct behavior! Your development environment mirrors production streaming patterns.

### Testing Strategy

**For development/testing:**
```python
# Test 1: First run (clean state)
spark.sql(f"DROP SCHEMA IF EXISTS main.{schema_name} CASCADE")
# Run notebook → validation expects exact match

# Test 2: Incremental update (rerun)
# Run notebook again → validation expects target >= source

# Test 3: Data quality
# Check that filters work across all accumulated data
df = spark.table(f"main.{schema_name}.orders_silver")
invalid = df.filter("order_id < 100000 OR quantity > 100")
assert invalid.count() == 0, "Data quality violation!"
```

**For the blog, emphasize:**
- This confuses developers at first
- It's actually CORRECT behavior
- Mirrors real production streaming
- Updated validation handles gracefully
- Shows the value of testing locally before DLT

---


---

## ⚠️ Strategy 12: Databricks Connect vs Asset Bundles (CRITICAL!)

### The Costly Mistake: Root `databricks.yml` File

**One of the most common and confusing issues in Databricks development!**

### What Happens

**You**: Click "Configure Databricks Connect" in the Databricks extension UI

**Extension**: Creates `/databricks.yml` at project root

**Result**: Extension syncs ALL 26+ files to workspace!

```
Starting synchronization (26 files)
Uploaded __builtins__.pyi           ← IDE autocomplete file!
Uploaded BLOG_NOTES.md              ← 25 KB of internal notes!
Uploaded PART4_TIPS_AND_TRICKS.md   ← 30 KB of docs!
Uploaded orders_pipeline.ipynb.backup ← Old backup file!
Uploaded README.md                  ← 48 KB of documentation!
... (21 more files!)
Completed synchronization
```

**Your workspace is now polluted with documentation, backups, and IDE files!** ❌

---

### Understanding the Two Different Configs

**There are TWO completely different `databricks.yml` files with different purposes:**

| File | Purpose | Should Exist? | Used For |
|------|---------|---------------|----------|
| `/databricks.yml` (root) | Workspace sync | ❌ **NO!** | Databricks Connect (not needed!) |
| `/part2_sdp/databricks.yml` | Asset Bundle | ✅ **YES!** | DLT pipeline deployment |

---

### The Confusion Explained

**Databricks Connect** is TWO things:
1. **Connection protocol** - Runs Spark remotely, executes Python locally
2. **File sync** (optional) - Syncs project files to workspace

**You need:** #1 (connection) ✅  
**You DON'T need:** #2 (sync) ❌

**Why no sync needed?**
- Part 1: Code runs LOCALLY (just connects to remote Spark)
- Helper modules: Loaded from local filesystem
- Notebooks: Edited locally in Cursor
- No deployment happening!

---

### The Correct Setup

**Step 1: Authenticate (not sync!)**

```bash
# One-time authentication
databricks auth login --host https://your-workspace.databricks.com

# Verify
databricks auth profiles
# Output: [DEFAULT] https://your-workspace.databricks.com

# That's it! No databricks.yml needed!
```

**Step 2: Configure Extension (disable sync)**

Create `.vscode/settings.json`:
```json
{
  "databricks.auth.profile": "DEFAULT",
  "databricks.sync.enabled": false,
  "databricks.sync.watchChanges": false
}
```

**Step 3: Verify Databricks Connect Works**

```python
# In notebook - spark and dbutils auto-available
print(f"Spark version: {spark.version}")
print(f"Current user: {spark.sql('SELECT current_user()').collect()[0][0]}")
```

**✅ Success!** No root `databricks.yml` file exists, but Databricks Connect works!

---

### What If the Extension Shows "Choose a project"?

**When you open the project**, the Databricks extension may show three options:

1. **"Choose a project"** - Select existing project
2. **"Create configuration"** - Create root bundle
3. **"Create a new project"** - Create from template

**What to do:**
1. ✅ Click **"Choose a project"**
2. ✅ Select **`part2_sdp`** from the list
3. ✅ This uses the pre-configured Asset Bundle (DLT deployment only!)

**What NOT to do:**
- ❌ Don't click "Create configuration" (creates root bundle → syncs all files)
- ❌ Don't click "Create a new project" (overwrites existing setup)

**Why this works:**
- The `part2_sdp` folder has its own `databricks.yml` for DLT deployment
- Extension recognizes it as a valid Databricks project
- Only used when you run `databricks bundle deploy` from `part2_sdp/`
- Part 1 notebooks still run locally (no sync!)

**See**: [DATABRICKS_CONNECT_SETUP.md](DATABRICKS_CONNECT_SETUP.md) for screenshots and detailed instructions.

---

### When to Use Each Config

**Use authentication only (no bundle):**
- ✅ Part 1: Local development
- ✅ Running notebooks in Cursor
- ✅ Testing helper modules
- ✅ Interactive exploration

**Use `part2_sdp/databricks.yml` (Asset Bundle):**
- ✅ Part 2: Deploying DLT pipeline to production
- ✅ Running `databricks bundle deploy`
- ✅ Production CI/CD workflows

**Never use root `databricks.yml`:**
- ❌ Syncs entire project
- ❌ Includes docs, tests, backups
- ❌ Wastes workspace storage
- ❌ Confuses team members

---

### How to Fix If You Made This Mistake

**Step 1: Delete root bundle config**
```bash
# Delete the problematic file
rm databricks.yml

# Or if you want to be safe, move it
mv databricks.yml databricks.yml.old
```

**Step 2: Add to `.gitignore`**
```gitignore
# Ignore root databricks.yml (if accidentally created)
/databricks.yml

# But keep the Asset Bundle
!/part2_sdp/databricks.yml
```

**Step 3: Clean workspace**
```bash
# Remove synced files from workspace
databricks workspace list /Users/$(whoami)/dbx_sdp_cursor
databricks workspace rm -r /Users/$(whoami)/dbx_sdp_cursor
```

**Step 4: Use correct auth method**
```bash
# Just authenticate
databricks auth login

# Verify notebooks work
cd part1_autoloader
# Open orders_pipeline.ipynb and run cells
```

---

### Visual Comparison

**WRONG: Root databricks.yml syncs everything**
```
Project Root
├── databricks.yml                    ← ❌ PROBLEM!
├── README.md                         → Synced to workspace ❌
├── BLOG_NOTES.md                     → Synced to workspace ❌
├── PART4_TIPS_AND_TRICKS.md          → Synced to workspace ❌
├── orders_pipeline.ipynb.backup      → Synced to workspace ❌
└── part1_autoloader/
    └── ...                           → Synced to workspace ❌

Workspace pollution: 26 files!
```

**CORRECT: No root bundle, authentication only**
```
Project Root
├── (no databricks.yml)               ← ✅ CORRECT!
├── README.md                         → Stays local ✅
├── BLOG_NOTES.md                     → Stays local ✅
├── PART4_TIPS_AND_TRICKS.md          → Stays local ✅
└── part1_autoloader/
    ├── orders_pipeline.ipynb         → Runs locally ✅
    └── helpers/*.py                  → Imported locally ✅

Workspace: Clean! Only deployed bundles.
```

**CORRECT: Part 2 bundle for deployment**
```
part2_sdp/
├── databricks.yml                    ← ✅ Asset Bundle!
├── orders_sdp_pipeline.py            → Deployed ✅
└── (references ../helpers/*.py)      → Copied during deploy ✅

Workspace: Only production pipeline code!
```

---

### Common Questions

**Q: "But the UI told me to create a bundle?"**

A: The UI is for general workspace development. For this project pattern (local Part 1, deployed Part 2), you don't need it!

**Q: "How does Databricks Connect work without syncing files?"**

A: It uses a remote Spark cluster but runs Python code locally! Think of it like a remote database connection - you don't sync your entire project to the database server.

**Q: "What if I need to sync some files for testing?"**

A: Use Asset Bundle deploy from `part2_sdp/` for production code. For ad-hoc testing, use workspace notebooks directly.

**Q: "Can I use both configs?"**

A: Technically yes, but it's confusing and unnecessary. Stick to authentication for Part 1, Asset Bundle for Part 2.

---

### Checklist: Proper Configuration

**Part 1 (Local Development):**
- [ ] Authenticated via `databricks auth login`
- [ ] NO root `databricks.yml` exists
- [ ] Extension sync disabled
- [ ] Notebooks run locally in Cursor
- [ ] `spark` and `dbutils` work in notebooks
- [ ] Helper modules import from local filesystem

**Part 2 (Production Deployment):**
- [ ] `part2_sdp/databricks.yml` exists and is committed
- [ ] Bundle validates: `databricks bundle validate`
- [ ] Deploy from part2_sdp: `databricks bundle deploy`
- [ ] Only pipeline files sync (not docs/backups)
- [ ] Deployed to workspace bundle location

**Project Hygiene:**
- [ ] Root `/databricks.yml` in `.gitignore`
- [ ] `!/part2_sdp/databricks.yml` in `.gitignore` (allow this one!)
- [ ] No documentation in workspace
- [ ] No backup files in workspace

---

### Key Takeaway

**Databricks Connect = Authentication, NOT Sync!**

For this project pattern:
- Part 1: Local execution → Just authenticate
- Part 2: Production deployment → Use Asset Bundle

**Don't let the UI trick you into syncing your entire project!** 🚫

**📖 Complete guide**: See [DATABRICKS_CONNECT_SETUP.md](../DATABRICKS_CONNECT_SETUP.md) for full details.

