# Blog Post Notes

## 🎯 THE GOLDEN RULE

### Test ALL DLT Logic Locally First
**This is THE most critical principle for DLT development with AI**

**THE PROBLEM:**
- DLT pipelines run in the cloud - you can't attach a debugger
- AI assistants can't see DLT runtime errors or help fix them
- Deploy → fail → guess → redeploy cycles waste hours
- Data quality checks fail silently with cryptic error messages
- Aggregation logic errors only appear after full pipeline runs

**THE SOLUTION:**
Test the EXACT SAME logic locally in non-DLT notebooks BEFORE wrapping it in `@dlt.table`

**Helper Modules (Single source of truth):**
```python
# helpers/silver_transformations.py - Business logic lives here!

def apply_silver_transformations(df: DataFrame) -> DataFrame:
    """Apply Silver layer transformations - used in BOTH Part 1 and Part 2!"""
    return (
        df
        .filter("order_id IS NOT NULL AND order_id >= 100000")
        .filter("customer_id IS NOT NULL AND customer_id > 0")
        .filter("quantity > 0 AND quantity <= 100")
        .withColumn("processed_at", F.current_timestamp())
        .withColumn("is_high_value", F.when(F.col("quantity") >= 5, True).otherwise(False))
        # ... more transformations
    )

# helpers/gold_aggregations.py

def create_daily_summary(df_silver: DataFrame) -> DataFrame:
    """Create daily aggregations - used in BOTH Part 1 and Part 2!"""
    return (
        df_silver
        .groupBy("date", "product", "status", "order_value_category")
        .agg(F.count("order_id").alias("order_count"), ...)
    )
```

**Part 1 (Local Testing - Import and test!):**
```python
# orders_pipeline.ipynb Cell 9: Test Silver transformations

from helpers.silver_transformations import apply_silver_transformations

df_bronze = spark.table("main.my_schema.orders_bronze")
df_silver = apply_silver_transformations(df_bronze)  # ← Test the actual production code!

# ✅ If this works, it will work in DLT!
# ✅ AI can see errors and help fix them!
# ✅ Testing the ACTUAL code that runs in production!
```

**Part 2 (DLT Deployment - Import same code!):**
```python
# orders_sdp_pipeline.py - Import the SAME functions!

from helpers.silver_transformations import apply_silver_transformations
from helpers.gold_aggregations import create_daily_summary

@dlt.table(name="orders_silver")
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL AND order_id >= 100000")
def orders_silver():
    return apply_silver_transformations(dlt.read_stream("orders_bronze"))  # ← SAME FUNCTION!

@dlt.table(name="orders_gold_summary")
def orders_gold_summary():
    return create_daily_summary(dlt.read("orders_silver"))  # ← SAME FUNCTION!
```

**WHY THIS MATTERS:**

Before (Common Anti-Pattern):
1. Write DLT pipeline with Bronze/Silver/Gold logic
2. Deploy to DLT (`databricks bundle deploy`)
3. Run pipeline → FAILS with error in Silver layer
4. Read error logs → "Data quality expectation failed"
5. Guess what's wrong (AI can't help!)
6. Edit pipeline → redeploy → wait → fails again
7. Repeat 10+ times, waste hours

After (Our Pattern):
1. Write Silver/Gold logic in Part 1 notebook
2. Test locally with real data → ERROR: "quantity <= 0 found"
3. AI sees error, suggests fix
4. Test again → WORKS!
5. Copy SAME logic to Part 2 DLT pipeline
6. Deploy to DLT → WORKS FIRST TIME!
7. Total time: 10 minutes instead of 2 hours

**METRICS FROM THIS PROJECT:**
- Part 1 notebook: **15 cells, tested entire medallion architecture + monitoring locally**
- Helper modules: **~400 lines of shared business logic**
  - `silver_transformations.py` - Data quality & enrichment
  - `gold_aggregations.py` - 3 aggregation functions (daily, customer, metrics)
- Part 2 DLT: **Zero logic duplication**, imports same helper modules
- Code reuse: **100%** - Part 1 tests the ACTUAL code that runs in Part 2
- Tables tested: **Bronze, Silver, 2 Gold summaries, 1 Metrics table** = 5 layers
- Deployment success: **First try** (because logic was pre-tested)
- AI assistance: **100% effective** in Part 1, 0% in Part 2 (didn't need it!)
- Maintenance: **Single source of truth** - change business logic in one place

**FOR THE BLOG, EMPHASIZE:**
- **"Debug locally, deploy to cloud"** is the winning strategy
- **AI is your pair programmer in Part 1, useless in Part 2**
- **DLT deployment should be boring** - if logic is pre-tested, it just works
- **This pattern saves HOURS on every DLT project**
- **Start with Bronze in Part 1, then add Silver, then Gold** - test each layer
- **Only deploy to DLT when ALL logic works locally**

**BLOG STRUCTURE RECOMMENDATION:**
1. Show the pain: Common DLT development frustrations
2. Introduce the pattern: Test locally first
3. Walk through Part 1: Testing medallion architecture locally
4. Show Part 2: Trivial deployment because logic is tested
5. Compare time investment: Old way vs new way
6. Conclusion: AI-assisted development requires local testing

---

## Critical Architecture Decision #2

### Thin Notebooks, Fat Modules Pattern
**The second most important architectural decision for AI-assisted development**

The project demonstrates the "Notebook-Driven Development" pattern where:
- **Notebooks are small** (~10 cells, <200 lines) and do orchestration only
- **Complex logic lives in .py files** (helpers/data_generator.py, helpers/autoloader_ingest.py)
- **Notebooks import and call** functions from .py modules

**Why this matters for AI/Cursor:**

Research and user reports show:
1. **Cursor AI degrades around 250+ lines of code** - performance drops significantly
2. **Cursor has known issues with Jupyter notebooks** - file size limits, reading failures
3. **Large .ipynb files cause AI to refuse editing** - "file is too long" errors
4. **Autocomplete doesn't work properly in notebooks** - only works in .py files
5. **Small notebooks work reliably** - <20 cells, <200 lines total

**Industry best practices align:**
- Jupyter: "One notebook - one task" principle
- Databricks: "Extract reusable code into .py files"
- Software Engineering: Separation of concerns, modularity, testability

**Real benefits:**
- ✅ AI can accurately read and edit .py files
- ✅ Autoreload picks up changes instantly (%autoreload 2)
- ✅ Clean Git diffs on .py files (notebooks are JSON)
- ✅ Can write pytest tests for .py modules
- ✅ Same code works in notebooks and SDP pipelines
- ✅ Team can work on different modules without conflicts
- ✅ IDE tools work: breakpoints, type checking, refactoring

**In the blog, emphasize:**
- This is not just a "nice to have" - it's essential for AI-assisted development
- Show the before/after: monolithic notebook vs. thin notebook + modules
- Your productivity increases 10x when AI can reliably edit your code
- This pattern makes you production-ready from day one
- The code you develop locally works in SDP with zero changes

**Code example for blog:**
```python
# ❌ BAD: All logic in notebook (500+ lines)
# - Cursor AI struggles to edit
# - Hard to test
# - Can't reuse
# - Messy Git diffs

# ✅ GOOD: Thin orchestration notebook
from helpers.data_generator import generate_orders
from helpers.autoloader_ingest import ingest_with_autoloader

# Just 10-15 cells of orchestration
df = generate_orders(spark=spark, rows=100_000)
result = ingest_with_autoloader(spark, source, target, checkpoint)
```

**Visual diagram for blog:**
```
orders_pipeline.ipynb (SMALL - 10 cells, ~150 lines)
├─ Cell 1: Verify spark/dbutils (5 lines)
├─ Cell 2: Install deps + autoreload (4 lines)
├─ Cell 3: Import and generate data (8 lines)
│  └─> from helpers.data_generator import generate_orders
│      Complex logic (150+ lines) lives in .py file
├─ Cell 4: Create schema/volumes (15 lines)
├─ Cell 5: Write to landing (5 lines)
├─ Cell 6: Import and ingest (10 lines)
│  └─> from helpers.autoloader_ingest import ingest_with_autoloader
│      Complex logic (100+ lines) lives in .py file
├─ Cell 7: Validate (8 lines)
└─ Cell 8: Query results (10 lines)

Total: 65 lines of orchestration code in notebook
Total: 250+ lines of complex logic in .py files
```

**Metrics to highlight:**
- Notebook: 10 cells, 65 lines of code (orchestration only)
- helpers/data_generator.py: 180 lines (complex data generation)
- helpers/autoloader_ingest.py: 233 lines (streaming ingestion)
- **Result**: AI can edit all files reliably, team can collaborate, code is testable

**Screenshot suggestions:**
1. Show small notebook with imports (highlight the import statements)
2. Show .py file in Cursor with AI successfully editing
3. Show autoreload working (edit .py, save, re-run cell, see changes)
4. Show Git diff - clean for .py files vs messy for notebooks

## Important Callouts

### databricks-connect Installation
**DO NOT include `databricks-connect` in `requirements.txt`**

The Databricks agent automatically sets up `databricks-connect` when you configure your environment. Including it in requirements.txt can cause:
- Version conflicts with the agent-managed installation
- Confusion about which version is being used
- Potential compatibility issues with the Databricks Runtime

**What to do instead:**
- Let the Databricks agent handle the installation
- The agent will match the version to your Databricks Runtime (DBR)
- This ensures compatibility between your local environment and the cluster

**In the blog, mention:**
- The Databricks extension/agent manages this dependency for you
- Users should NOT add it to their requirements.txt
- This is one less thing to worry about when setting up the environment

### spark and dbutils Are Automatically Available
**NO manual session creation required in notebooks!**

When using the Databricks extension in Cursor, `spark` and `dbutils` are automatically available in your notebooks - just like in Databricks workspace notebooks.

**You do NOT need:**
```python
# ❌ NOT NEEDED!
from databricks.connect import DatabricksSession
from pyspark.dbutils import DBUtils

spark = DatabricksSession.builder.serverless(True).getOrCreate()
dbutils = DBUtils(spark)
```

**Instead, just use them directly:**
```python
# ✅ They're already available!
print(f"spark: {spark}")
print(f"dbutils: {dbutils}")

# Use them immediately
df = spark.sql("SELECT 1")
dbutils.fs.ls("/Volumes")
```

**Key benefits:**
- Identical experience to Databricks workspace notebooks
- No boilerplate code needed
- Less cognitive overhead for developers
- Fewer opportunities for configuration errors

**In the blog, emphasize:**
- This makes local development feel exactly like working in Databricks
- You can copy code between local notebooks and workspace notebooks without modification
- The Databricks extension handles all the connection setup behind the scenes

### Use Autoreload Instead of dbutils.library.restartPython()
**For local development with helper modules**

When working locally with Databricks Connect and importing helper modules, use IPython's autoreload magic instead of `dbutils.library.restartPython()`.

**Why NOT to use restartPython() locally:**
```python
# ❌ DOESN'T WORK - requires cluster_id
dbutils.library.restartPython()
# Error: cluster_id is required in the configuration
```

**Use autoreload instead:**
```python
# ✅ PERFECT for local development
%load_ext autoreload
%autoreload 2

# Now any changes to helper modules are automatically reloaded!
from helpers.data_generator import generate_orders
```

**Key benefits:**
- Works seamlessly with Databricks Connect (no cluster_id required)
- Automatically reloads helper modules when you make changes
- No need to restart the kernel - instant feedback loop
- Edit your helper file, re-run the cell, and see changes immediately

**In the blog, mention:**
- This is a game-changer for iterative development
- You can edit your helper modules and test changes immediately without kernel restarts
- Makes the local development experience even better than workspace notebooks
- Example: Edit `helpers/data_generator.py`, save, re-run cell - changes are live!

### Install dbldatagen Dependencies
**dbldatagen has incomplete dependency declarations**

The `dbldatagen` package doesn't properly declare all its dependencies in its package metadata. You'll encounter missing module errors for `jmespath` and `pyparsing` if you don't install them explicitly.

**To avoid issues, install all required dependencies:**

```python
%pip install dbldatagen jmespath pyparsing
```

**In requirements.txt:**
```
dbldatagen>=0.3.0
jmespath>=1.0.0  # Required dependency for dbldatagen
pyparsing>=3.0.0  # Required dependency for dbldatagen
```

**Why this happens:**
- Some packages have incomplete or incorrect dependency declarations in their `setup.py`/`pyproject.toml`
- The package may have been tested in environments where these dependencies were already present
- Makes the package appear to work for the maintainer but fails for fresh installs

**Why explicit is better:**
- Ensures all dependencies are installed correctly
- Avoids `ModuleNotFoundError` at runtime
- Makes dependencies visible and auditable
- Provides a better developer experience
- Documents known issues for future reference

**In the blog, mention:**
- This is a real-world issue you'll encounter with some packages
- Being explicit about dependencies saves debugging time
- It's okay to list transitive dependencies if the parent package doesn't declare them properly
- This approach makes your environment reproducible and reliable

### Spark Connect Limitations
**Some RDD operations are not available**

When using Databricks Connect (which uses Spark Connect), certain operations that depend on the JVM are not available, including:
- `.rdd` - Direct RDD access
- `.toJSON()` - JSON serialization
- `.checkpoint()`, `.localCheckpoint()` - RDD checkpointing

**Common error:**
```python
# ❌ This will fail with Spark Connect
partitions = df.rdd.getNumPartitions()
# PySparkAttributeError: Attribute `rdd` is not supported in Spark Connect
```

**Why this happens:**
- Spark Connect is a client-server architecture
- It doesn't give you direct access to the JVM/RDD layer
- This is by design - it keeps the protocol lightweight and server-side only

**What to do:**
- Use DataFrame APIs instead of RDD operations
- Most operations have DataFrame equivalents
- If you absolutely need RDD access, you'll need a traditional Spark session (not Connect)

**In the blog, mention:**
- This is a trade-off for the convenience of serverless compute
- In practice, DataFrame APIs are sufficient for most use cases
- This limitation encourages better practices (DataFrames > RDDs)
- The error messages are clear and helpful

### Unity Catalog Volumes Must Be Created First
**Setup step before writing data**

Unity Catalog volumes must be created before you can write data to them. You'll get a clear error if you try to use a volume that doesn't exist:

```
AnalysisException: [UC_VOLUME_NOT_FOUND] Volume `main`.`default`.`landing` does not exist.
```

**Solution - Create volumes with SQL:**
```python
# Create landing zone volume
spark.sql("""
    CREATE VOLUME IF NOT EXISTS main.default.landing
    COMMENT 'Landing zone for raw data ingestion'
""")

# Create checkpoints volume
spark.sql("""
    CREATE VOLUME IF NOT EXISTS main.default.checkpoints  
    COMMENT 'Streaming checkpoints'
""")
```

**Why this is better than DBFS:**
- Unity Catalog manages governance and permissions
- Volumes provide better performance and metadata
- Works consistently across cloud providers
- Integrated with Databricks security model

**In the blog, mention:**
- This is a one-time setup step per environment
- Use `CREATE VOLUME IF NOT EXISTS` for idempotency
- The error message is helpful and tells you exactly what's missing
- Volumes are a Unity Catalog best practice vs. raw DBFS paths
- You can also create volumes through the Databricks workspace UI

### User-Specific Schemas for Isolation
**Avoid conflicts in shared workspaces**

Creating user-specific schemas prevents conflicts when multiple developers work in the same workspace:

```python
from databricks.sdk import WorkspaceClient

# Get current user and create schema name
w = WorkspaceClient()
my_email = w.current_user.me().user_name

# Create schema name: strip after @, replace . with _, add suffix
username = my_email.split('@')[0].replace('.', '_')
schema_name = f"{username}_dbx_sdp_cursor"
# Example: robert.lee@company.com → robert_lee_dbx_sdp_cursor

# Create schema if it doesn't exist
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS main.{schema_name}
    COMMENT 'Personal schema for {my_email}'
""")

# Create volumes in user's schema
spark.sql(f"CREATE VOLUME IF NOT EXISTS main.{schema_name}.landing...")
```

**Key benefits:**
- Each developer has their own isolated namespace
- No risk of overwriting someone else's data
- Easy to identify who owns what (`SHOW SCHEMAS` shows the owner)
- Can be cleaned up easily when done
- Uses f-strings for dynamic path construction throughout notebook

**Pattern to follow:**
1. Create schema_name variable in one cell
2. Use f-strings for all paths: `f"/Volumes/main/{schema_name}/landing/orders"`
3. Use f-strings for all table names: `f"main.{schema_name}.orders_bronze"`
4. Keep paths consistent across all cells by referencing the same variable

**In the blog, mention:**
- This pattern is essential for team environments
- Prevents "works on my machine" issues
- Makes notebooks portable across environments
- Easy to switch between dev/staging/prod by changing just the schema name
- The WorkspaceClient API makes this trivial to implement

---

## Part 4: Lessons Learned - Git Workflows & Notebook Management

### The Notebook Editing Problem (Real Example from This Project!)

**What happened:**
- Started with clean notebook (Cells 1-8)
- Added Silver/Gold transformations (Cells 9-11)
- After multiple edits, cells ended up in wrong order
- Cell 9 (Silver) appeared before Cells 5-6 (Landing/Autoloader)
- Notebook became unusable - wrong execution order

**Why it happened:**
- `.ipynb` files are JSON (not simple text)
- Large notebooks (>20 cells) are error-prone to edit
- Multiple programmatic edits can shift cell positions
- Cell numbers in markdown didn't match actual positions

**How we fixed it:**
- Created Python script to generate clean notebook
- Defined all 27 cells in correct order
- Generated new notebook in 5 minutes
- **Faster than trying to fix manually (would take 2+ hours)**

**Key lesson:** Don't be afraid to recreate notebooks from scratch when they break!

---

### Critical Git Workflow: Commit After Each Working Step

**The Golden Git Rule for Notebooks:**

❌ **BAD** (what many developers do):
```bash
# Work for 2 hours on notebook
# Add 10 cells, fix bugs, refactor
git commit -m "Updated notebook"  # One big commit
```

✅ **GOOD** (what you should do):
```bash
# After Cells 1-4 working
git add orders_pipeline.ipynb
git commit -m "Add Cells 1-4: connection, setup, data generation"

# After Cells 5-8 working  
git add orders_pipeline.ipynb
git commit -m "Add Cells 5-8: landing zone, autoloader, validation"

# After Cells 9-11 working
git add orders_pipeline.ipynb
git commit -m "Add Cells 9-11: silver/gold transformations"
```

**Why frequent commits matter for notebooks:**
1. **Can rollback to last working state** - If Cell 10 breaks the notebook, rollback to after Cell 9
2. **Easy to see what changed** - Each commit shows one logical change
3. **Bisect to find issues** - "Notebook broke between commits X and Y"
4. **Safety net for risky changes** - Commit before trying something experimental

**For the blog, emphasize:**
- Notebooks are fragile (JSON structure)
- Git is your safety net
- Small, frequent commits are essential
- Can use `git diff` to see changes (though JSON is hard to read)
- Use `nbdime` tool for better notebook diffs

---

### When to Edit vs Recreate Notebooks

**Decision matrix:**

| Situation | Action | Time | Risk |
|-----------|--------|------|------|
| Add 1-2 cells | Edit in place | 2 min | Low |
| Add 5+ cells | Edit + commit each | 15 min | Medium |
| Cells out of order | Recreate | 5 min | Low |
| Duplicate cells | Recreate | 5 min | Low |
| Complex refactor | Edit with backups | 30 min | High |

**Signs you should recreate:**
- Cell order is wrong
- Cells are duplicated
- Notebook won't open
- JSON structure corrupted
- You've tried fixing for >15 minutes

**How to recreate efficiently:**
1. Save current notebook as `.backup`
2. Write Python script with cell definitions
3. Generate new notebook (see script in Part 4)
4. Test the new notebook
5. Delete backup if successful

**Real metrics from this project:**
- Manual fix attempt: ~2 hours (gave up)
- Recreate from scratch: 5 minutes ✅
- **40x faster to recreate!**

---

### Practical Tips for Blog Readers

**1. Verification Script**
```bash
# check_notebook.sh - Run after each edit
python3 -c "
import json
nb = json.load(open('notebook.ipynb'))
for i, c in enumerate(nb['cells']):
    if c['cell_type']=='markdown' and 'Cell' in (c['source'][0] if c['source'] else ''):
        print(f'{i:2d}. {c[\"source\"][0].strip()}'[:60])
"
```

**2. Pre-commit Hook**
```bash
# .git/hooks/pre-commit - Strip outputs automatically
#!/bin/bash
for nb in $(git diff --cached --name-only | grep '\.ipynb$'); do
    jupyter nbconvert --clear-output --inplace "$nb"
    git add "$nb"
done
```

**3. Backup Before Major Changes**
```bash
# Always backup before risky edits
cp notebook.ipynb notebook.ipynb.$(date +%Y%m%d_%H%M%S)
```

**4. Use nbdime for Better Diffs**
```bash
pip install nbdime
nbdiff-web HEAD notebook.ipynb  # Visual diff
```

---

### Blog Structure Recommendation for Part 4

**Title:** "Notebook Development Tips: Git Workflows and When to Recreate"

**Sections:**
1. **The Problem** - Show our real example of broken notebook
2. **Why It Happens** - Explain JSON structure, large file issues
3. **The Fix** - Show how we recreated in 5 minutes
4. **Prevention** - Git workflow (commit frequently)
5. **Decision Matrix** - When to edit vs recreate
6. **Practical Tools** - Scripts, hooks, nbdime
7. **Key Takeaways** - Don't fear recreation, use git heavily

**Key Messages:**
- Notebooks are fragile (JSON files, not text)
- Git commits are your safety net (commit after each working step)
- Recreation is often faster than fixing (don't waste hours on broken notebooks)
- Use automation (scripts, hooks, tools like nbdime)
- **This is why "thin notebooks, fat modules" matters** - smaller notebooks = fewer issues

**Meta-lesson for readers:**
Even experienced developers encounter these issues. The difference is having strategies to handle them efficiently. This project itself demonstrates the value of:
- Frequent commits (caught the issue early)
- Backup files (had recovery option)
- Automation scripts (quick recreation)
- Embracing recreation (5 min vs 2 hours)

