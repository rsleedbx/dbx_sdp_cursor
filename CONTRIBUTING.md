# Contributing Guide

> **Adapting this pattern for your use case**

This repository is a reference implementation. Feel free to fork, adapt, and extend for your needs!

---

## 🎯 How to Extend This Pattern

### Adding New Data Sources

**Structure**:
```
part1_autoloader/
├── orders_pipeline.ipynb          # Existing
├── products_pipeline.ipynb        # NEW: Your new source
└── helpers/
    ├── orders_data_generator.py   # Renamed from data_generator.py
    ├── products_data_generator.py # NEW: Your new source
    └── common_transforms.py       # NEW: Shared logic
```

**Pattern**:
1. Create new notebook following the 15-cell structure
2. Create helper modules for the new source
3. Test locally (Part 1)
4. Add new `@dlt.table` decorators in Part 2

---

### Adding New Layers

**Example: Add a Platinum layer**

1. **Create helper**:
```python
# helpers/platinum_aggregations.py
def create_executive_summary(df_gold: DataFrame) -> DataFrame:
    """Create high-level executive summary."""
    return df_gold.groupBy("month").agg(...)
```

2. **Test in Part 1**: Add Cell 12 to notebook
```python
from helpers.platinum_aggregations import create_executive_summary
df_platinum = create_executive_summary(df_gold_summary)
```

3. **Deploy in Part 2**: Add to `orders_sdp_pipeline.py`
```python
@dlt.table(name="orders_platinum_executive_summary")
def orders_platinum_executive_summary():
    return create_executive_summary(dlt.read("orders_gold_summary"))
```

---

### Adding Custom Data Quality Rules

**In helper module**:
```python
# helpers/silver_transformations.py
def apply_silver_transformations(df: DataFrame, min_quantity: int = 1) -> DataFrame:
    """Apply transformations with configurable thresholds."""
    return df.filter(F.col("quantity") >= min_quantity)
```

**Test in Part 1**:
```python
# Test with different thresholds
df_silver = apply_silver_transformations(df_bronze, min_quantity=5)
```

**Use in Part 2**:
```python
@dlt.table(name="orders_silver")
@dlt.expect_or_drop("valid_quantity", f"quantity >= {min_quantity}")
def orders_silver():
    min_quantity = int(spark.conf.get("min_quantity", "1"))
    return apply_silver_transformations(
        dlt.read_stream("orders_bronze"),
        min_quantity=min_quantity
    )
```

---

### Adding Multiple Environments

**Update `databricks.yml`**:
```yaml
targets:
  dev:
    variables:
      user_schema: "${workspace.current_user.userName}_dev"
      
  staging:
    mode: development
    variables:
      user_schema: "staging"
      
  prod:
    mode: production
    variables:
      user_schema: "prod"
```

**Test locally**:
```python
# Part 1: Test with dev schema
schema_name = f"{username}_dev"
```

**Deploy to different environments**:
```bash
databricks bundle deploy --target dev
databricks bundle deploy --target staging
databricks bundle deploy --target prod
```

---

### Adding CI/CD

**GitHub Actions Example** (`.github/workflows/deploy.yml`):
```yaml
name: Deploy DLT Pipeline

on:
  push:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-python@v4
        with:
          python-version: '3.11'
      
      # Test Part 1 logic
      - name: Install dependencies
        run: pip install pytest pyspark
      
      - name: Run tests
        run: pytest tests/
  
  deploy:
    needs: test
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      # Deploy Part 2
      - name: Install Databricks CLI
        run: curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
      
      - name: Deploy to staging
        run: |
          cd part2_sdp
          databricks bundle deploy --target staging
        env:
          DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.DATABRICKS_TOKEN }}
```

---

### Adding Unit Tests

**Structure**:
```
tests/
├── test_silver_transformations.py
├── test_gold_aggregations.py
└── conftest.py
```

**Example test**:
```python
# tests/test_silver_transformations.py
import pytest
from pyspark.sql import SparkSession
from helpers.silver_transformations import apply_silver_transformations

@pytest.fixture
def spark():
    return SparkSession.builder.master("local").getOrCreate()

def test_silver_filters_invalid_quantity(spark):
    # Create test data
    df_bronze = spark.createDataFrame([
        (1, 100, 5),
        (2, 101, -1),  # Invalid
        (3, 102, 0),   # Invalid
    ], ["order_id", "customer_id", "quantity"])
    
    # Apply transformations
    df_silver = apply_silver_transformations(df_bronze)
    
    # Verify invalid rows filtered out
    assert df_silver.count() == 1
    assert df_silver.first().order_id == 1
```

**Run tests**:
```bash
pytest tests/
```

---

## 🏗️ Best Practices When Extending

### DO ✅

1. **Keep notebooks small**: <20 cells, <200 lines total
2. **Use helper modules**: Extract logic to `.py` files
3. **Test locally first**: Use Part 1 pattern for all new logic
4. **Document patterns**: Update README when adding new capabilities
5. **Use shared helpers**: Import same code in Part 1 and Part 2
6. **Add unit tests**: Test helper modules independently

### DON'T ❌

1. **Don't duplicate logic**: Single source of truth in helpers
2. **Don't skip local testing**: Always test in Part 1 before Part 2
3. **Don't hardcode configs**: Use `databricks.yml` + `spark.conf`
4. **Don't put complex logic in notebooks**: Move to helpers
5. **Don't deploy untested code**: Part 2 should only deploy tested logic
6. **Don't forget user isolation**: Use dynamic schema names

---

## 📝 Documentation Guidelines

When adding new features, update:

1. **Main README**: If adding new architectural patterns
2. **Part 1 README**: If changing notebook structure
3. **Part 2 README**: If changing deployment process
4. **AI_INSTRUCTIONS.md**: If changing patterns AI should follow
5. **QUICK_START.md**: If changing setup steps

---

## 🤝 Sharing Your Extensions

If you build something useful on top of this pattern:

1. **Fork this repo**
2. **Add your extensions**
3. **Document your changes**
4. **Share with the community**

**Consider sharing**:
- New data source integrations
- Custom helper modules
- CI/CD templates
- Additional layers (Platinum, etc.)
- Monitoring dashboards
- Testing frameworks

---

## 💡 Example Extensions

### Multi-Source Pipeline

```
helpers/
├── sources/
│   ├── orders.py
│   ├── customers.py
│   └── products.py
├── silver/
│   ├── orders_transforms.py
│   ├── customers_transforms.py
│   └── common_transforms.py
└── gold/
    ├── sales_aggregations.py
    └── customer_360.py
```

### Real-Time + Batch

```python
# helpers/ingestion.py
def ingest_streaming(spark, path):
    """For real-time sources."""
    return spark.readStream.format("cloudFiles").load(path)

def ingest_batch(spark, path):
    """For batch sources."""
    return spark.read.format("delta").load(path)
```

### Custom Expectations

```python
# helpers/data_quality.py
def validate_completeness(df: DataFrame, required_cols: list) -> dict:
    """Check for null values in required columns."""
    metrics = {}
    for col in required_cols:
        null_count = df.filter(F.col(col).isNull()).count()
        metrics[f"{col}_null_count"] = null_count
    return metrics
```

---

## 🆘 Questions?

- **Pattern questions**: See [Part 3](README.md#part-3-patterns-for-ai-assisted-development)
- **Technical issues**: Review [Troubleshooting](part1_autoloader/README.md#troubleshooting)
- **AI integration**: See [AI_INSTRUCTIONS.md](AI_INSTRUCTIONS.md)

---

**Ready to extend?** Start by forking this repo and experimenting with Part 1!
