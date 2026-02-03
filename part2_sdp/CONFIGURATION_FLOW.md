# Configuration Flow: databricks.yml → SDP Pipeline

## How `checkpoint_path` Gets Its Value

Your question about lines 101-102 in `orders_sdp_pipeline.py` is excellent! Here's the complete flow:

### 📋 Step-by-Step Configuration Flow

```
databricks.yml                    →    Pipeline Runtime    →    Python Code
─────────────────                      ─────────────            ────────────

1. Define variables:
   variables:
     user_schema: "robert_lee_dbx_sdp_cursor"
     checkpoint_path: "/Volumes/main/${var.user_schema}/checkpoints/orders"
                                    ↓
2. Substitute in configuration:
   configuration:
     checkpoint_path: "${var.checkpoint_path}"
     # Resolves to: "/Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders"
                                    ↓
3. Available via spark.conf:
   spark.conf.get("checkpoint_path")
   # Returns: "/Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders"
                                    ↓
4. Used in Python code:
   checkpoint_path = spark.conf.get("checkpoint_path")
   # MUST be set in databricks.yml configuration section
```

---

## Current Configuration

### In `databricks.yml` (Lines 28-41):

```yaml
variables:
  user_schema:
    description: "User-specific schema (e.g., robert_lee_dbx_sdp_cursor)"
    default: "default"
  
  checkpoint_path:
    description: "Path for Autoloader checkpoints"
    default: "/Volumes/main/${var.user_schema}/checkpoints/orders"
```

### In `databricks.yml` (Lines 83-89):

```yaml
configuration:
  landing_path: "${var.landing_path}"
  checkpoint_path: "${var.checkpoint_path}"  # ← This gets passed to pipeline!
  bundle.target: "${bundle.target}"
  user_schema: "${var.user_schema}"
```

### In `orders_sdp_pipeline.py` (Lines 92-98):

```python
# 🔄 Checkpoint path for Autoloader schema evolution
# Critical: This is where Autoloader stores inferred schemas
# Must be persistent and unique per pipeline
# MUST be set in databricks.yml configuration section
checkpoint_path = spark.conf.get("checkpoint_path")
```

---

## Variable Substitution Rules

Databricks Asset Bundles supports multiple substitution patterns:

| Pattern | Example | Result |
|---------|---------|--------|
| `${var.name}` | `${var.user_schema}` | Value from variables section |
| `${bundle.name}` | `${bundle.name}` | "orders_sdp_pipeline" |
| `${bundle.target}` | `${bundle.target}` | "dev", "staging", or "prod" |
| `${workspace.current_user.userName}` | `${workspace.current_user.userName}` | Your email/username |

### Example Variable Resolution:

```yaml
# Define variable
variables:
  user_schema: "robert_lee_dbx_sdp_cursor"

# Use in other variables (nested substitution)
variables:
  checkpoint_path: "/Volumes/main/${var.user_schema}/checkpoints/orders"
  # Resolves to: "/Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders"

# Pass to pipeline
configuration:
  checkpoint_path: "${var.checkpoint_path}"
  # Resolves to the fully substituted path
```

---

## Per-Environment Configuration

You can override variables per target (dev/staging/prod):

### Dev (Lines 128-137):

```yaml
targets:
  dev:
    variables:
      user_schema: "robert_lee_dbx_sdp_cursor"  # Your personal schema
      landing_path: "/Volumes/main/${var.user_schema}/landing/orders"
      checkpoint_path: "/Volumes/main/${var.user_schema}/checkpoints/orders"
```

### Staging (Lines 153-161):

```yaml
  staging:
    variables:
      user_schema: "staging"  # Shared staging schema
      landing_path: "/Volumes/main/staging/landing/orders"
      checkpoint_path: "/Volumes/main/staging/checkpoints/orders"
```

### Production (Lines 178-186):

```yaml
  prod:
    variables:
      user_schema: "orders"  # Production schema
      landing_path: "/Volumes/main/orders/landing/orders"
      checkpoint_path: "/Volumes/main/orders/checkpoints/orders"
```

---

## How to Set Your User-Specific Schema

### Method 1: Edit databricks.yml (Recommended)

1. Get your schema name from Part 1:
   ```python
   # From Part 1, Cell 4 output
   # Example: robert_lee_dbx_sdp_cursor
   ```

2. Update `databricks.yml` Line ~130:
   ```yaml
   targets:
     dev:
       variables:
         user_schema: "robert_lee_dbx_sdp_cursor"  # ← Your schema here
   ```

3. Deploy:
   ```bash
   databricks bundle deploy --target dev
   ```

### Method 2: Override at Deploy Time

```bash
databricks bundle deploy --target dev \
  --var="user_schema=robert_lee_dbx_sdp_cursor"
```

### Method 3: Environment Variable

```bash
export DATABRICKS_BUNDLE_VAR_user_schema="robert_lee_dbx_sdp_cursor"
databricks bundle deploy --target dev
```

---

## Verification

After deployment, verify the configuration was applied:

1. Open Databricks workspace
2. Go to **Workflows** → **orders_pipeline**
3. Click **Settings** tab
4. Check **Configuration** section:
   ```
   checkpoint_path: /Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders
   landing_path: /Volumes/main/robert_lee_dbx_sdp_cursor/landing/orders
   user_schema: robert_lee_dbx_sdp_cursor
   ```

---

## Why This Matters

✅ **User Isolation**: Each developer has their own schema/volumes
✅ **Environment Separation**: Different paths for dev/staging/prod
✅ **Configuration in One Place**: Change once, applies everywhere
✅ **Type-Safe**: Defaults prevent runtime errors
✅ **Matches Part 1**: Same schema names and paths

---

## Common Issues & Solutions

### Issue 1: "checkpoint_path returns None or causes AttributeError"

**Cause**: Configuration not passed from databricks.yml

**Solution**: Ensure variable is both DEFINED and PASSED:

```yaml
# Step 1: Define at top level
variables:
  checkpoint_path:
    description: "Path for checkpoints"
    default: "/Volumes/main/default/checkpoints/orders"

# Step 2: Pass to pipeline
resources:
  pipelines:
    orders_pipeline:
      configuration:
        checkpoint_path: "${var.checkpoint_path}"  # Must be present!
```

**Note**: Without fallbacks in Python code, missing configuration causes immediate failure (fail-fast pattern).

### Issue 2: "Variables not substituting"

**Cause**: Wrong syntax or missing variable definition

**Solution**: Use correct pattern:
- ✅ `${var.user_schema}` (correct)
- ❌ `$user_schema` (wrong)
- ❌ `${user_schema}` (wrong)

### Issue 3: "Different schema in Part 1 vs Part 2"

**Cause**: user_schema value doesn't match Part 1

**Solution**: 
1. Check Part 1 Cell 4 output for your schema name
2. Update databricks.yml Line ~130 with exact same value
3. Redeploy

---

## Best Practices

1. **Always set defaults** in variables section (Lines 28-45)
2. **Override per target** for environment-specific values (Lines 128+)
3. **Use variable substitution** to avoid duplication
4. **Document your variables** with clear descriptions
5. **Match Part 1 schemas** for consistency

---

## Quick Reference

| File | Purpose |
|------|---------|
| `databricks.yml` | Define and pass configuration |
| `orders_sdp_pipeline.py` | Read configuration with `spark.conf.get()` |
| Part 1 Cell 4 | Creates the schema/volumes that Part 2 uses |

**Key insight**: Configuration flows through three layers:
1. Define (databricks.yml variables)
2. Pass (databricks.yml configuration section)
3. Read (Python code spark.conf.get())

This pattern ensures configuration is centralized, type-safe, and environment-aware!
