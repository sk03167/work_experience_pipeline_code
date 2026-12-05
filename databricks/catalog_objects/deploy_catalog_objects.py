# Databricks notebook source
# MAGIC %md
# MAGIC # deploy_catalog_objects: Declarative Lakehouse Schema Reconciler & RBAC Runner
# MAGIC
# MAGIC **Author:** Shivansh Kumar (Senior Data Engineer)  
# MAGIC **Pattern:** Declarative Infrastructure & Schema as Code (Catalogs -> Schemas -> Tables + Auto Schema Evolution -> Permissions)  
# MAGIC
# MAGIC ### Deployment & Schema Evolution Lifecycle:
# MAGIC 1. **Catalogs:** `catalog_objects/catalogs/*.sql`
# MAGIC 2. **Schemas:** `catalog_objects/schemas/*.sql`
# MAGIC 3. **Tables & Schema Reconciliation:** `catalog_objects/tables/*.sql`
# MAGIC    - Executes `CREATE TABLE IF NOT EXISTS`.
# MAGIC    - Diffs desired columns in `.sql` against live Unity Catalog `DESCRIBE TABLE` metadata.
# MAGIC    - **Auto-Adds** new columns in exact positional order (`FIRST` / `AFTER <col>`).
# MAGIC    - **Auto-Drops** removed columns by enabling Delta Column Mapping (`'delta.columnMapping.mode' = 'name'`) and running `ALTER TABLE ... DROP COLUMNS`.
# MAGIC 4. **Permissions:** `catalog_objects/permissions/*.sql`

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 1: Environment & Catalog Parameters

# COMMAND ----------

import os
import re

try:
    dbutils.widgets.text("catalog_name", "adb_ratecard_dev_001", "Target Catalog")
    dbutils.widgets.text("env", "dev", "Environment")
    dbutils.widgets.text("allow_drop_columns", "true", "Drop columns removed from SQL (true/false)")

    catalog_name = dbutils.widgets.get("catalog_name")
    env = dbutils.widgets.get("env")
    allow_drop_columns = dbutils.widgets.get("allow_drop_columns").lower() == "true"
except Exception:
    catalog_name = "adb_ratecard_dev_001"
    env = "dev"
    allow_drop_columns = True

print("=== Starting Declarative Lakehouse Catalog Objects Deployment ===")
print(f"Environment        : {env}")
print(f"Catalog            : {catalog_name}")
print(f"Allow Drop Columns : {allow_drop_columns}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 2: SQL Parser & Declarative Schema Evolution Reconciler

# COMMAND ----------

def find_catalog_objects_root():
    """Locate catalog_objects root folder reliably in Databricks Workspace or Repos."""
    possible_roots = [
        os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else None,
        os.getcwd(),
        "/Workspace/Users/sk03167@gmail.com/work_experience_pipeline_code/databricks/catalog_objects",
        "/Workspace/Repos/dev/work_experience_pipeline_code/ratecard_pipeline/databricks/catalog_objects",
        os.path.join(os.getcwd(), "ratecard_pipeline", "databricks", "catalog_objects"),
        os.path.join(os.getcwd(), "databricks", "catalog_objects"),
    ]

    for root in possible_roots:
        if root and os.path.exists(os.path.join(root, "catalogs")):
            return root

    raise FileNotFoundError("Could not locate 'catalog_objects' directory. Please check workspace path.")


def split_top_level_commas(text):
    """Splits a column definition block by commas, ignoring commas inside parentheses like DECIMAL(18, 4)."""
    items = []
    current = []
    depth = 0
    in_quote = False

    for ch in text:
        if ch == "'" and not in_quote:
            in_quote = True
            current.append(ch)
        elif ch == "'" and in_quote:
            in_quote = False
            current.append(ch)
        elif not in_quote:
            if ch == "(":
                depth += 1
                current.append(ch)
            elif ch == ")":
                depth -= 1
                current.append(ch)
            elif ch == "," and depth == 0:
                items.append("".join(current).strip())
                current = []
            else:
                current.append(ch)
        else:
            current.append(ch)

    if current:
        tail = "".join(current).strip()
        if tail:
            items.append(tail)
    return items


def parse_create_table_statement(stmt):
    """
    Parses a CREATE TABLE [IF NOT EXISTS] <table_name> ( <col_defs> ) statement.
    Returns (table_name, list_of_column_dicts) or (None, None) if not a CREATE TABLE statement.
    Each column dict has: {'name': str, 'type': str, 'comment': str | None}
    """
    non_comment_lines = [
        line.strip()
        for line in stmt.split("\n")
        if line.strip() and not line.strip().startswith("--")
    ]
    stmt = "\n".join(non_comment_lines)

    header_match = re.match(
        r"^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-zA-Z0-9_`.]+)\s*\(",
        stmt,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not header_match:
        return None, None

    table_name = header_match.group(1).strip()
    open_paren_idx = header_match.end() - 1

    # Find matching closing parenthesis for the column block
    depth = 0
    in_quote = False
    close_paren_idx = -1
    for idx in range(open_paren_idx, len(stmt)):
        ch = stmt[idx]
        if ch == "'":
            in_quote = not in_quote
        elif not in_quote:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    close_paren_idx = idx
                    break

    if close_paren_idx == -1:
        return None, None

    cols_block = stmt[open_paren_idx + 1 : close_paren_idx]
    raw_col_defs = split_top_level_commas(cols_block)

    parsed_cols = []
    col_pattern = re.compile(
        r"^`?([a-zA-Z0-9_]+)`?\s+([a-zA-Z0-9_]+(?:\s*\(\s*\d+\s*(?:,\s*\d+\s*)?\))?)(.*)$",
        flags=re.IGNORECASE | re.DOTALL,
    )

    for raw_def in raw_col_defs:
        # Strip inline SQL comments from each line in the column definition
        clean_lines = [
            re.sub(r"--.*$", "", line).strip()
            for line in raw_def.split("\n")
        ]
        clean_def = " ".join([line for line in clean_lines if line]).strip()
        if not clean_def:
            continue

        # Skip table-level constraints if any (PRIMARY KEY, CONSTRAINT, etc.)
        if re.match(r"^(CONSTRAINT|PRIMARY\s+KEY|FOREIGN\s+KEY)\b", clean_def, flags=re.IGNORECASE):
            continue

        m = col_pattern.match(clean_def)
        if not m:
            continue

        col_name = m.group(1).strip()
        col_type = re.sub(r"\s+", "", m.group(2).strip().upper())
        remainder = m.group(3)

        comment_match = re.search(r"COMMENT\s+'([^']*)'", remainder, flags=re.IGNORECASE)
        col_comment = comment_match.group(1) if comment_match else None

        parsed_cols.append({
            "name": col_name,
            "type": col_type,
            "comment": col_comment,
        })

    return table_name, parsed_cols


def get_existing_table_columns(table_name):
    """Fetches current data columns of an existing Unity Catalog table via DESCRIBE TABLE."""
    rows = spark.sql(f"DESCRIBE TABLE {table_name}").collect()
    existing_cols = []
    for row in rows:
        col_name = (row["col_name"] or "").strip()
        # Stop when reaching partition / detailed metadata section
        if not col_name or col_name.startswith("#"):
            break
        existing_cols.append({
            "name": col_name,
            "type": re.sub(r"\s+", "", (row["data_type"] or "").strip().upper()),
            "comment": row["comment"],
        })
    return existing_cols


def reconcile_table_schema(table_name, desired_cols, allow_drops=True):
    """
    Compares desired columns from SQL DDL against live Unity Catalog columns:
    - Adds missing columns (in exact positional order)
    - Drops columns removed from SQL DDL (enabling Delta Column Mapping automatically)
    """
    existing_cols = get_existing_table_columns(table_name)
    existing_by_name = {c["name"].lower(): c for c in existing_cols}
    desired_by_name = {c["name"].lower(): c for c in desired_cols}

    # 1. Detect and ADD new columns missing from the live table
    prev_col_name = None
    for col in desired_cols:
        cname_lower = col["name"].lower()
        if cname_lower not in existing_by_name:
            comment_sql = f" COMMENT '{col['comment']}'" if col["comment"] else ""
            position_sql = f" AFTER {prev_col_name}" if prev_col_name else " FIRST"
            alter_add_sql = (
                f"ALTER TABLE {table_name} ADD COLUMNS "
                f"({col['name']} {col['type']}{comment_sql}{position_sql})"
            )
            print(f"  [SCHEMA EVOLVE +] Adding column '{col['name']}' ({col['type']}) to {table_name}")
            spark.sql(alter_add_sql)
            existing_by_name[cname_lower] = col
        prev_col_name = col["name"]

    # 2. Detect and DROP columns removed from the SQL definition
    removed_cols = [
        c["name"] for c in existing_cols
        if c["name"].lower() not in desired_by_name
    ]
    if removed_cols:
        if allow_drops:
            print(f"  [SCHEMA EVOLVE -] Enabling Delta Column Mapping & dropping removed columns {removed_cols} from {table_name}")
            spark.sql(f"""
            ALTER TABLE {table_name} SET TBLPROPERTIES (
                'delta.columnMapping.mode' = 'name',
                'delta.minReaderVersion' = '2',
                'delta.minWriterVersion' = '5'
            )
            """)
            cols_csv = ", ".join(removed_cols)
            spark.sql(f"ALTER TABLE {table_name} DROP COLUMNS ({cols_csv})")
        else:
            print(f"  [SCHEMA NOTE] Columns {removed_cols} exist in {table_name} but not in SQL (allow_drop_columns=false, kept).")


def execute_sql_file(file_path, substitutions, allow_drops=True):
    """Reads a .sql file, performs variable interpolation, executes statements, and reconciles table schemas."""
    filename = os.path.basename(file_path)
    print(f"\n---> Executing: {filename}")

    with open(file_path, "r", encoding="utf-8") as f:
        content = f.read()

    for var_name, var_value in substitutions.items():
        content = content.replace(f"${{{var_name}}}", var_value)

    statements = [stmt.strip() for stmt in content.split(";") if stmt.strip()]

    executed_count = 0
    for stmt in statements:
        lines = [
            line.strip()
            for line in stmt.split("\n")
            if line.strip() and not line.strip().startswith("--")
        ]
        if not lines:
            continue

        cleaned_stmt = "\n".join(lines)
        first_line = lines[0][:80]
        try:
            spark.sql(cleaned_stmt)
            print(f"  [OK] {first_line}...")
            executed_count += 1

            # If this is a CREATE TABLE statement, automatically reconcile schema diffs
            table_name, desired_cols = parse_create_table_statement(cleaned_stmt)
            if table_name and desired_cols:
                reconcile_table_schema(table_name, desired_cols, allow_drops=allow_drops)

        except Exception as e:
            print(f"  [FAIL] Failed executing: {first_line}")
            print(f"  Error details: {e}")
            raise

    print(f"Completed {filename} ({executed_count} statements executed & reconciled).")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 3: Execute Hierarchical Lifecycle (Catalogs -> Schemas -> Tables -> Permissions)

# COMMAND ----------

if "spark" in globals():
    base_path = find_catalog_objects_root()
    print(f"Resolved Catalog Objects Base Path: {base_path}")

    substitutions = {
        "catalog_name": catalog_name,
        "env": env,
    }

    DEPLOYMENT_STAGES = [
        ("1. Catalogs", "catalogs"),
        ("2. Schemas", "schemas"),
        ("3. Tables", "tables"),
        ("4. Permissions", "permissions"),
    ]

    for stage_title, stage_dir_name in DEPLOYMENT_STAGES:
        stage_path = os.path.join(base_path, stage_dir_name)
        print("\n========================================================")
        print(f"Stage: {stage_title} ({stage_path})")
        print("========================================================")

        if not os.path.exists(stage_path):
            print(f"Directory {stage_dir_name} not found, skipping...")
            continue

        sql_files = sorted([
            os.path.join(stage_path, f)
            for f in os.listdir(stage_path)
            if f.endswith(".sql")
        ])

        for sql_file in sql_files:
            execute_sql_file(sql_file, substitutions, allow_drops=allow_drop_columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cell 4: Deployment Verification & Summary

# COMMAND ----------

if "spark" in globals():
    print("\n=== Lakehouse Catalog Deployment & Schema Reconciliation Complete ===")
    print(f"Active Catalog: {catalog_name}")

    df_schemas = spark.sql(f"SHOW SCHEMAS IN {catalog_name}")
    display(df_schemas)

    for schema in ["silver", "gold", "control"]:
        try:
            print(f"\nTables in {catalog_name}.{schema}:")
            display(spark.sql(f"SHOW TABLES IN {catalog_name}.{schema}"))
        except Exception as e:
            print(f"  Could not list tables in {schema}: {e}")
