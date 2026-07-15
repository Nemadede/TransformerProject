# TransformerProject — Process & Setup

## Overview

Event-driven ETL pipeline that reads CDC (Change Data Capture) payloads from an Apache Iceberg
event bus and writes structured SCD Type 2 dimension tables into a Polaris/Iceberg DWH catalog.
The pipeline is entirely configuration-driven: adding a new dimension table requires only a new
YAML spec — no Python changes needed.

---

## Architecture

```
lake_ejara_stage.event_bus          YAML spec
        │                               │
        ▼                               ▼
  scan_event_bus()            build_schema_from_yaml()
  (filter by db/table)         (Iceberg schema + field map)
        │                               │
        ▼                               ▼
  process_batch()                 setup_table()
  (JSON parse, serialize)       (create ns + table if absent)
        │
        ▼
   write_chunk()
   ├─ map expressions (nature dispatch)
   ├─ SCD2 close existing active rows
   └─ append new active rows
        │
        ▼
  dwh.<schema>.<table>   (Apache Iceberg via Polaris REST catalog)
```

**Source**: `lake_ejara_stage.event_bus` — an Iceberg table acting as a CDC bus.
Each row carries `db_name`, `table_name`, and `data` (JSON payload).

**Target**: Polaris catalog, namespace `dwh/<schema_name>/<table_name>`.

---

## Repository Layout

```
TransformerProject/
├── main.py                        # Entry point
├── config.py                      # Path constants (sql, scripts dirs)
├── src/
│   ├── connection.py              # Polaris REST catalog connection
│   ├── transformer.py             # Core pipeline functions
│   ├── utils.py                   # Helper: detect date columns
│   └── dwh/
│       └── customer_v1/
│           ├── customer_v1.yml    # Dimension table spec
│           └── status.yml         # Another table spec (same source)
```

---

## Environment Setup

### 1. Python environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install pyiceberg pyarrow pyyaml
```

### 2. Credentials

Connection is hardcoded in `src/connection.py`. The catalog parameters are:

| Parameter   | Value                                              |
|-------------|---------------------------------------------------|
| URI         | `https://polaris-data-team.ejaraapis.xyz/api/catalog` |
| Warehouse   | `polaris_catalog_stage`                            |
| Credential  | `<client_id>:<client_secret>` (OAuth2)             |
| Scope       | `PRINCIPAL_ROLE:ALL`                               |
| Environment | `stage`                                            |

> For production, move credentials to environment variables or a secrets manager and read them
> via `os.environ` rather than hardcoding in source.

### 3. Environment file

`src/.env` exists but is not currently loaded automatically. If needed, use `python-dotenv`:

```python
from dotenv import load_dotenv
load_dotenv("src/.env")
```

---

## Running the Pipeline

```bash
cd TransformerProject
source .venv/bin/activate
python main.py
```

`main.py` is currently hardcoded to `customer_v1.yml`. To run a different table, change:

```python
yml_file = read_table_spec('src/dwh/customer_v1/customer_v1.yml')
```

---

## YAML Spec Reference

Each dimension table is described by a YAML file under `src/dwh/<schema>/<table>.yml`.

```yaml
table_path:
  schema_name: customer_v1    # DWH namespace (dwh.customer_v1)
  table_name:  customer_v1    # Table name inside that namespace

dependencies:
  lake:
    ejara:                    # Source database name (db_name on event bus)
      tables:
        - name: customer      # Source table name (table_name on event bus)
          key:  id            # Source primary key — remapped to natural key
          creation_date: date_creation
          update_date:   date_update

columns:
  - name:       referal_code  # Output column name (written uppercase in Iceberg)
    nature:     common        # "common" or "computed" (see below)
    expression: referal_code  # Source field name (common) or Python expr (computed)
    type:       varchar        # Iceberg type (see type map below)

  - name:       can_sell
    nature:     computed
    expression: bool(can_sell)  # Evaluated as a Python expression against the raw record
    type:       boolean
```

### Column `nature` values

| `nature`   | How `expression` is used                                      |
|------------|---------------------------------------------------------------|
| `common`   | `raw.get(expression)` — plain source field lookup             |
| `computed` | `eval(expression, builtins, raw)` — Python expression with source fields in scope |
| `script`   | Reserved for future SQL-level transforms; not row-level       |

### Safe eval builtins (for `computed`)

`bool`, `int`, `float`, `str`, `round`, `safe_div(a, b)`

### Supported Iceberg types

`varchar` / `string` / `text` → `StringType`  
`int` / `integer` / `bigint` → `LongType`  
`float` / `double` → `DoubleType`  
`boolean` / `bool` → `BooleanType`  
`timestamp` → `TimestampType`  
`date` → `DateType`  

---

## Auto-generated Columns

`build_schema_from_yaml` prepends a natural key column and appends audit columns automatically.
You do not declare these in the YAML.

| Column                              | Type        | Description                                    |
|-------------------------------------|-------------|------------------------------------------------|
| `<db>__<table>_id`                  | `LongType`  | Natural key remapped from source `id`          |
| `<db>__<table>_sk`                  | `IntegerType` | Surrogate key (counter per batch)            |
| `ACTIVE_VERSION`                    | `BooleanType` | `True` = current row, `False` = closed       |
| `ACTIVE_VERSION_DATE_START_INCLUDED`| `TimestampType` | When this version became active            |
| `ACTIVE_VERSION_DATE_END_EXCLUDED`  | `TimestampType` | When this version was superseded           |
| `INSERT_DATE`                       | `TimestampType` | First time this natural key was seen       |
| `INSERT_JOB`                        | `StringType` | UUID prefix of the run that inserted it       |
| `UPDATE_DATE`                       | `TimestampType` | Timestamp of last SCD2 close+reinsert      |
| `UPDATE_JOB`                        | `StringType` | UUID prefix of the run that last updated it   |

---

## SCD Type 2 Logic (per batch)

`write_chunk` implements the following steps for each incoming batch:

1. **Map expressions** — for each raw record, apply `yaml_col_map` using `_evaluate(expr, nature, raw)`.
2. **Scan existing** — query the target table for any active rows (`ACTIVE_VERSION = True`) whose natural key matches an incoming key.
3. **Build closed rows** — for matched existing rows, set `ACTIVE_VERSION = False` and populate `ACTIVE_VERSION_DATE_END_EXCLUDED` from the source `update_date` field.
4. **Build new rows** — for updates, inherit `INSERT_DATE`/`INSERT_JOB` from the existing row and open a new active version. For net-new records, set `INSERT_DATE = now`.
5. **Write**:
   - If there were updates: `table.overwrite(closed + new, overwrite_filter)` — atomic replace of the active rows.
   - If pure inserts: `table.append(new_rows)`.

> Deleted-record handling is not yet implemented (marked with `# Todo: Deleted`).

---

## Key Implementation Notes

### `safe_record_batch_reader` workaround

PyIceberg's `.cast(target_schema)` breaks on `date32` Arrow fields due to a bug where
field-level metadata causes the cast to fail. The workaround rebuilds the Arrow schema
stripping all field-level metadata before casting each batch:

```python
clean_schema = pa.schema([
    pa.field(f.name, f.type, nullable=f.nullable)
    for f in batch.schema
])
yield batch.cast(clean_schema)
```

### Date column auto-detection

`utils.detect_date_cols` inspects the first record's keys for patterns:

- `"creat"` → treated as `date_creation_col`
- `"updat"` / `"modif"` → treated as `date_update_col`

This avoids hardcoding source column names for SCD2 date tracking.

### `to_arrow` schema drift

`write_chunk`'s inner `to_arrow` iterates `table.schema().fields` (the live Iceberg schema)
to build column arrays. This means any column in the live table but absent from the YAML
spec will produce a `KeyError`. The fix (planned) is to iterate the YAML-derived
`arrow_schema` instead.

---

## Adding a New Dimension Table

1. Create a directory: `src/dwh/<schema_name>/`
2. Add `__init__.py` (empty).
3. Write `<table_name>.yml` following the spec above.
4. In `main.py`, point `read_table_spec` at the new file.

No Python changes are needed for `nature: common` or `nature: computed` columns.
For `nature: script`, a SQL transform layer is not yet implemented.

---

## Catalog Namespacing

Tables are created under a two-level namespace inside the Polaris catalog:

```
dwh  →  <schema_name>  →  <table_name>
```

`setup_table` creates both namespace levels idempotently before creating the table.