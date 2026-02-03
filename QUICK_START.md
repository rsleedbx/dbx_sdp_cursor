# Quick Start Guide

> **Get up and running in 15 minutes**

---

## ⚠️ Read This First!

**CRITICAL**: Before setting up Databricks Connect, read the [Databricks Connect Setup Guide](DATABRICKS_CONNECT_SETUP.md) to avoid syncing 26+ files to your workspace!

**Quick summary:**
- ✅ Use `databricks auth login` (authentication only)
- ❌ Don't let Databricks extension UI create root `databricks.yml`
- ✅ Only `part2_sdp/databricks.yml` should exist (for deployment)

---

## 🚀 For Developers

### Prerequisites (5 minutes)
```bash
# 1. Install Databricks CLI
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

# 2. Authenticate (OAuth - no token needed!)
databricks auth login --host https://your-workspace.databricks.com

# 3. Clone repo
git clone https://github.com/rsleedbx/dbx_sdp_cursor.git
cd dbx_sdp_cursor

# 4. Create Python environment
python3.11 -m venv .venv
source .venv/bin/activate

# 5. Install dependencies (Databricks Connect handles everything)
pip install "databricks-connect==15.4.*"
```

### Part 1: Test Locally (5 minutes)
```bash
# Open in Cursor
cursor .

# Install Databricks extension: Cmd+Shift+P → "Install Extensions" → "Databricks"
# Configure: Select "Serverless" compute

# Open part2_sdp/part1_autoloader/orders_pipeline.ipynb
# Run cells 1-11 (Bronze → Silver → Gold)
# ✅ All transformations tested locally with AI assistance!
```

### Part 2: Deploy to Production (5 minutes)
```bash
cd part2_sdp

# Edit databricks.yml - set your user_schema
# Then deploy
databricks bundle deploy --target dev
databricks bundle run orders_pipeline

# ✅ Same logic from Part 1, now running in DLT!
```

**Total time**: ~15 minutes from clone to deployed pipeline

---

## 🤖 For AI Agents

**Quick Reference**: When helping a developer with this repository:

### Core Rules
1. **Single source of truth**: Logic in `helpers/`, imported by Part 1 and Part 2
2. **Test first**: New transformations go to Part 1 notebook first, then auto-work in Part 2
3. **Thin notebooks**: <20 cells, complex logic in `.py` files
4. **User schemas**: Dynamic `{username}_dbx_sdp_cursor` for isolation

### Common Tasks

**Add transformation**: 
1. Edit `helpers/silver_transformations.py`
2. Test in `part2_sdp/part1_autoloader/orders_pipeline.ipynb` Cell 9
3. Automatically works in Part 2 (same import)

**Add aggregation**: 
1. Edit `helpers/gold_aggregations.py`
2. Test in `part2_sdp/part1_autoloader/orders_pipeline.ipynb` Cell 11
3. Add `@dlt.table` in Part 2 that calls function

**Debug DLT error**:
1. Reproduce in Part 1 (can see errors)
2. Fix with developer
3. Redeploy Part 2 (same code, will work)

### What NOT to Do
❌ Don't duplicate logic in Part 1 and Part 2
❌ Don't write new DLT code without testing in Part 1 first
❌ Don't put complex logic in notebooks (>5-10 lines → helper)

**Full Details**: See [AI_INSTRUCTIONS.md](AI_INSTRUCTIONS.md)

---

## 📚 Documentation Map

- **[Main README](README.md)** - Overview, 4-part series, Pattern reference (Part 3)
- **[Part 1 README](part2_sdp/part1_autoloader/README.md)** - Complete local development guide
- **[Part 2 README](part2_sdp/README.md)** - Complete deployment guide
- **[Part 4: Tips & Tricks](PART4_TIPS_AND_TRICKS.md)** - Git workflows & notebook editing
- **[AI Instructions](AI_INSTRUCTIONS.md)** - Detailed guide for AI agents
- **[Blog Notes](BLOG_NOTES.md)** - Insights and key learnings

---

## 🎯 Success Checklist

### Part 1 Complete ✅
- [ ] Ran all 15 cells in `orders_pipeline.ipynb`
- [ ] Created 5 tables: Bronze, Silver, 2 Gold, Metrics
- [ ] Used helper modules for transformations
- [ ] Created user-specific schema
- [ ] Validated data at every layer

### Part 2 Complete ✅
- [ ] Configured `databricks.yml` with user schema
- [ ] Deployed with `databricks bundle deploy`
- [ ] Pipeline runs successfully in DLT
- [ ] All 5 tables visible in Databricks
- [ ] Data quality metrics showing in DLT UI

### Ready for Production ✅
- [ ] Understand single source of truth pattern
- [ ] Know how to add new transformations
- [ ] Know how to debug locally before deploying
- [ ] Configured for staging/prod environments
- [ ] Team understands the pattern

---

## 💡 Key Insight

**The Winning Pattern**:
```
Write once (helpers) → Test locally (Part 1) → Deploy (Part 2)
      ↓                     ↓                        ↓
 Single source         AI helps debug          Production ready
```

---

## 🆘 Need Help?

- **Pattern questions**: [Part 3 in main README](README.md#part-3-patterns-for-ai-assisted-development)
- **Part 1 issues**: [Part 1 Troubleshooting](part2_sdp/part1_autoloader/README.md#troubleshooting)
- **Part 2 issues**: [Part 2 Configuration](part2_sdp/README.md#⚙️-configuration-deep-dive)
- **AI agent questions**: [AI Instructions](AI_INSTRUCTIONS.md)

---

**Ready? Start with [Part 1 →](part2_sdp/part1_autoloader/README.md)**
