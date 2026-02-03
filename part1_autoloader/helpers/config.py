"""
Shared Configuration for Part 1 and Part 2
===========================================

This module provides a SINGLE SOURCE OF TRUTH for configuration values
used by both:
- Part 1: Local development notebook (orders_pipeline.ipynb)
- Part 2: Production DLT pipeline (orders_sdp_pipeline.py)

Pattern: Configuration as Code
- Automatically derives schema from current user
- Ensures consistency between local testing and production
- Auto-configures Part 2's databricks.yml (no manual syncing!)

Usage:
    # In Part 1 notebook - Get config and auto-configure Part 2
    from helpers.config import get_config, update_bundle_config
    config = get_config(spark)
    schema_name = config["schema_name"]
    update_bundle_config(schema_name)  # Auto-updates databricks.yml!
    
    # In Part 2 DLT pipeline - Same get_config() call
    from part1_autoloader.helpers.config import get_config
    config = get_config(spark)
    landing_path = config["landing_path"]

Functions:
    get_config(spark, ...) -> Dict[str, str]
        Get unified configuration with auto-derived paths and table names
    
    update_bundle_config(schema_name, target="dev", ...) -> bool
        Auto-update Part 2's databricks.yml with derived schema name
    
    create_schema_and_volumes(spark, config) -> None
        Create Unity Catalog schema and volumes from config
    
    print_config(config) -> None
        Pretty-print configuration for debugging
"""

from typing import Dict, Optional
from pyspark.sql import SparkSession


def get_current_user() -> str:
    """
    Get current Databricks user email.
    
    Returns:
        str: User email (e.g., "robert.lee@databricks.com")
    
    Example:
        >>> user = get_current_user()
        >>> print(user)
        robert.lee@databricks.com
    """
    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()
        return w.current_user.me().user_name
    except Exception as e:
        raise RuntimeError(
            f"Failed to get current user. Ensure Databricks SDK is configured.\n"
            f"Error: {e}"
        )


def get_schema_name(user_email: str, suffix: str = "dbx_sdp_cursor") -> str:
    """
    Derive schema name from user email.
    
    Pattern: username_suffix
    - Strips domain (@databricks.com)
    - Replaces dots with underscores
    - Adds suffix
    
    Args:
        user_email: User email (e.g., "robert.lee@databricks.com")
        suffix: Schema suffix (default: "dbx_sdp_cursor")
    
    Returns:
        str: Schema name (e.g., "robert_lee_dbx_sdp_cursor")
    
    Example:
        >>> schema = get_schema_name("robert.lee@databricks.com")
        >>> print(schema)
        robert_lee_dbx_sdp_cursor
    """
    username = user_email.split("@")[0]  # Strip after @
    username = username.replace(".", "_")  # Replace . with _
    return f"{username}_{suffix}"


def get_config(
    spark: SparkSession,
    catalog: Optional[str] = None,
    user_email: Optional[str] = None,
    schema_suffix: str = "dbx_sdp_cursor"
) -> Dict[str, str]:
    """
    Get unified configuration for Part 1 and Part 2.
    
    This function provides a single source of truth for all configuration
    values, ensuring consistency between local development and production.
    
    Args:
        spark: SparkSession (required)
        catalog: Unity Catalog name (default: "main")
        user_email: User email (default: auto-detect from WorkspaceClient)
        schema_suffix: Schema suffix (default: "dbx_sdp_cursor")
    
    Returns:
        dict: Configuration values with keys:
            - user_email: Current user email
            - catalog: Unity Catalog name
            - schema_name: User-specific schema
            - schema_path: Fully qualified schema (catalog.schema)
            - landing_path: Path to landing zone volume
            - checkpoint_path: Path to checkpoint volume
            - bronze_table: Fully qualified Bronze table name
            - silver_table: Fully qualified Silver table name
            - gold_summary_table: Fully qualified Gold summary table name
            - gold_customer_table: Fully qualified Gold customer table name
            - metrics_table: Fully qualified metrics table name
    
    Example:
        >>> from helpers.config import get_config
        >>> config = get_config(spark)
        >>> print(config["schema_name"])
        robert_lee_dbx_sdp_cursor
        >>> print(config["bronze_table"])
        main.robert_lee_dbx_sdp_cursor.orders_bronze
    
    Part 1 Usage (Notebook):
        ```python
        from helpers.config import get_config
        
        config = get_config(spark)
        schema_name = config["schema_name"]
        
        # Use config values
        df.write.saveAsTable(config["bronze_table"])
        ```
    
    Part 2 Usage (DLT Pipeline):
        ```python
        from part1_autoloader.helpers.config import get_config
        
        config = get_config(spark)
        
        @dlt.table(name="orders_bronze")
        def orders_bronze():
            return spark.readStream.format("cloudFiles") \\
                .option("cloudFiles.format", "parquet") \\
                .load(config["landing_path"])
        ```
    
    Benefits:
        ✅ Single source of truth - no manual syncing
        ✅ Automatic schema derivation from user
        ✅ Type-safe configuration access
        ✅ Works in both notebook and DLT contexts
        ✅ Easy to test and override (optional parameters)
    """
    # Get catalog (default to "main")
    if catalog is None:
        catalog = "main"
    
    # Get current user (auto-detect or use provided)
    if user_email is None:
        user_email = get_current_user()
    
    # Derive schema name
    schema_name = get_schema_name(user_email, schema_suffix)
    
    # Build configuration dictionary
    config = {
        # User info
        "user_email": user_email,
        
        # Catalog and schema
        "catalog": catalog,
        "schema_name": schema_name,
        "schema_path": f"{catalog}.{schema_name}",
        
        # Volume paths
        "landing_path": f"/Volumes/{catalog}/{schema_name}/landing/orders",
        "checkpoint_path": f"/Volumes/{catalog}/{schema_name}/checkpoints/orders",
        
        # Table names (fully qualified)
        "bronze_table": f"{catalog}.{schema_name}.orders_bronze",
        "silver_table": f"{catalog}.{schema_name}.orders_silver",
        "gold_summary_table": f"{catalog}.{schema_name}.orders_gold_summary",
        "gold_customer_table": f"{catalog}.{schema_name}.orders_gold_customer_summary",
        "metrics_table": f"{catalog}.{schema_name}.orders_pipeline_metrics",
    }
    
    return config


def create_schema_and_volumes(spark: SparkSession, config: Dict[str, str]) -> None:
    """
    Create Unity Catalog schema and volumes if they don't exist.
    
    This function should be called once in Part 1 to set up the environment.
    Part 2 (DLT) assumes these already exist.
    
    Args:
        spark: SparkSession
        config: Configuration dictionary from get_config()
    
    Example:
        >>> from helpers.config import get_config, create_schema_and_volumes
        >>> config = get_config(spark)
        >>> create_schema_and_volumes(spark, config)
        ✅ Schema created: main.robert_lee_dbx_sdp_cursor
        ✅ Volume created: landing
        ✅ Volume created: checkpoints
    """
    catalog = config["catalog"]
    schema_name = config["schema_name"]
    user_email = config["user_email"]
    
    print(f"\n🔧 Setting up Unity Catalog resources...")
    print(f"   User: {user_email}")
    print(f"   Catalog: {catalog}")
    print(f"   Schema: {schema_name}")
    
    # Create schema
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}
        COMMENT 'Personal schema for {user_email}'
    """)
    print(f"   ✅ Schema: {catalog}.{schema_name}")
    
    # Create landing volume
    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS {catalog}.{schema_name}.landing
        COMMENT 'Landing zone for raw data ingestion'
    """)
    print(f"   ✅ Volume: landing")
    
    # Create checkpoints volume
    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS {catalog}.{schema_name}.checkpoints
        COMMENT 'Streaming checkpoints'
    """)
    print(f"   ✅ Volume: checkpoints")
    
    # Show volumes
    print(f"\n📂 Volumes in {catalog}.{schema_name}:")
    spark.sql(f"SHOW VOLUMES IN {catalog}.{schema_name}").show(truncate=False)


def print_config(config: Dict[str, str]) -> None:
    """
    Pretty-print configuration for debugging.
    
    Args:
        config: Configuration dictionary from get_config()
    
    Example:
        >>> config = get_config(spark)
        >>> print_config(config)
        
        📋 Configuration
        ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        User:       robert.lee@databricks.com
        Catalog:    main
        Schema:     robert_lee_dbx_sdp_cursor
        
        📂 Paths:
        Landing:    /Volumes/main/robert_lee_dbx_sdp_cursor/landing/orders
        Checkpoint: /Volumes/main/robert_lee_dbx_sdp_cursor/checkpoints/orders
        
        📊 Tables:
        Bronze:     main.robert_lee_dbx_sdp_cursor.orders_bronze
        Silver:     main.robert_lee_dbx_sdp_cursor.orders_silver
        Gold (sum): main.robert_lee_dbx_sdp_cursor.orders_gold_summary
        Gold (cus): main.robert_lee_dbx_sdp_cursor.orders_gold_customer_summary
        Metrics:    main.robert_lee_dbx_sdp_cursor.orders_pipeline_metrics
    """
    print("\n📋 Configuration")
    print("━" * 60)
    print(f"User:       {config['user_email']}")
    print(f"Catalog:    {config['catalog']}")
    print(f"Schema:     {config['schema_name']}")
    print()
    print("📂 Paths:")
    print(f"Landing:    {config['landing_path']}")
    print(f"Checkpoint: {config['checkpoint_path']}")
    print()
    print("📊 Tables:")
    print(f"Bronze:     {config['bronze_table']}")
    print(f"Silver:     {config['silver_table']}")
    print(f"Gold (sum): {config['gold_summary_table']}")
    print(f"Gold (cus): {config['gold_customer_table']}")
    print(f"Metrics:    {config['metrics_table']}")
    print("━" * 60)


def update_bundle_config(
    schema_name: str,
    target: str = "dev",
    bundle_path: Optional[str] = None
) -> bool:
    """
    Update Part 2's databricks.yml with the derived schema name.
    
    This bridges the gap between Part 1's runtime configuration (get_config)
    and Part 2's deploy-time configuration (databricks.yml).
    
    Args:
        schema_name: The derived schema name (e.g., "robert_lee_dbx_sdp_cursor")
        target: The target environment to update (default: "dev")
        bundle_path: Optional path to databricks.yml (default: ../part2_sdp/databricks.yml)
    
    Returns:
        bool: True if successful, False if file not found or error
    
    Example:
        >>> from helpers.config import get_config, update_bundle_config
        >>> config = get_config(spark)
        >>> update_bundle_config(config["schema_name"])
        ✅ Auto-configured Part 2 bundle!
        True
    """
    import re
    from pathlib import Path
    
    # Determine path to databricks.yml
    if bundle_path:
        yml_path = Path(bundle_path)
    else:
        # Default: one level up from helpers/, then into part2_sdp/
        # Works from notebook (part1_autoloader/) or when running this module directly
        current_dir = Path(__file__).parent  # helpers/
        project_root = current_dir.parent    # project root
        yml_path = project_root / "part2_sdp" / "databricks.yml"
    
    # Check if file exists
    if not yml_path.exists():
        print(f"⚠️  Part 2 bundle config not found at: {yml_path}")
        print(f"   This is OK if you're only running Part 1!")
        return False
    
    try:
        # Read the file
        with open(yml_path, 'r') as f:
            lines = f.readlines()
        
        # Find and update the user_schema line in the specified target
        in_target = False
        in_variables = False
        updated = False
        
        for i, line in enumerate(lines):
            # Check if we're entering the target section
            if re.match(rf'^  {target}:\s*$', line):
                in_target = True
                continue
            
            # Check if we're leaving the target section (new target starts)
            if in_target and re.match(r'^  \w+:\s*$', line):
                in_target = False
                in_variables = False
                continue
            
            # Check if we're in the variables section
            if in_target and re.match(r'^\s+variables:\s*$', line):
                in_variables = True
                continue
            
            # Update the user_schema line if we're in the right section
            if in_target and in_variables:
                match = re.match(r'^(\s+user_schema:\s*")[^"]*(".*?)$', line)
                if match:
                    lines[i] = f'{match.group(1)}{schema_name}{match.group(2)}\n'
                    updated = True
                    break
        
        if not updated:
            print(f"⚠️  Could not find user_schema in target '{target}'")
            print(f"   Part 2 databricks.yml may need manual update")
            return False
        
        # Write back
        with open(yml_path, 'w') as f:
            f.writelines(lines)
        
        print(f"✅ Auto-configured Part 2 bundle!")
        print(f"   Updated: {yml_path.relative_to(project_root) if bundle_path is None else yml_path}")
        print(f"   Target: {target}")
        print(f"   Schema: {schema_name}")
        print()
        print(f"🚀 Part 2 is ready! Next steps:")
        print(f"   cd part2_sdp")
        print(f"   databricks bundle deploy --target {target}")
        print(f"   databricks bundle run orders_pipeline --target {target}")
        
        return True
        
    except Exception as e:
        print(f"⚠️  Error updating Part 2 config: {e}")
        print(f"   You can manually set user_schema in part2_sdp/databricks.yml")
        return False


# Example usage and testing
if __name__ == "__main__":
    """
    Test the configuration module independently.
    
    Run with:
        python helpers/config.py
    """
    print("Testing configuration module...")
    
    # Test schema name derivation
    test_emails = [
        "robert.lee@databricks.com",
        "john.doe@company.com",
        "alice@test.org"
    ]
    
    print("\n📧 Schema Name Derivation:")
    for email in test_emails:
        schema = get_schema_name(email)
        print(f"  {email:30} → {schema}")
    
    print("\n✅ Configuration module is ready to use!")
    print("\nUsage:")
    print("  from helpers.config import get_config")
    print("  config = get_config(spark)")
    print("  schema_name = config['schema_name']")
