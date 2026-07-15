from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.io.pyarrow import ArrowScan, schema_to_pyarrow
import pyarrow as pa
import json
import uuid
import logging
from datetime import date, datetime
from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField,
    StringType,
    IntegerType,
    LongType,
    BooleanType,
    TimestampType,
    FloatType,
    DoubleType,
    DateType,
)
from pyiceberg.expressions import EqualTo, And, In as IcebergIn

log = logging.getLogger(__name__)

LAKE_EVENT_BUS_PROD = 'lake_stage' # todo: change to prod, and no hardcoding
LAKE_EVENT_BUS_STAGE = 'lake_stage'

def read_table_spec(file_path):
    import yaml
    log.info("Reading table spec from %s", file_path)
    with open(file_path, "r") as f:
        try:
            spec = yaml.safe_load(f)
            log.info("Table spec loaded successfully")
            return spec
        except yaml.YAMLError as e:
            raise Exception(e)


def safe_record_batch_reader(scan):
    """Bypass PyIceberg's broken .cast(target_schema) on date32 fields."""
    batches = ArrowScan(
        scan.table_metadata,
        scan.io,
        scan.projection(),
        scan.row_filter,
        scan.case_sensitive,
        scan.limit,
    ).to_record_batches(scan.plan_files())

    # Rebuild schema stripping all field-level metadata
    first = True
    for batch in batches:
        if first:
            clean_schema = pa.schema([
                pa.field(f.name, f.type, nullable=f.nullable)
                for f in batch.schema
            ])
            first = False
        yield batch.cast(clean_schema)

def scan_event_bus(catalog, db_name: str, table_name: str, event_bus_ns: str = LAKE_EVENT_BUS_PROD):
    log.info("Reading event bus for db_name=%s table_name=%s", db_name, table_name)
    table = catalog.load_table((event_bus_ns, 'event_bus'))

    latest_snapshot = table.current_snapshot()
    log.info("Scanning snapshot %s (ts=%s)", latest_snapshot.snapshot_id, latest_snapshot.timestamp_ms)

    scan = table.scan(
        snapshot_id=latest_snapshot.snapshot_id, #Todo: Add full history,
        row_filter=f"db_name = '{db_name}' AND table_name = '{table_name}'",
        limit=1000
    )

    yield from safe_record_batch_reader(scan)

def serialize_value(v):
    """Convert types that Arrow can't auto-cast."""
    if isinstance(v, (date, datetime)):
        return v.isoformat()  # "2024-01-01"
    return v


def process_batch(batch: pa.RecordBatch) -> tuple[list[dict], list]:
    """Parse and transform each batch from the event bus."""
    records      = []
    insert_dates = []

    for i in range(batch.num_rows):
        raw = batch.column("data")[i].as_py()
        payload = json.loads(raw) if isinstance(raw, str) else raw
        records.append({**{k: serialize_value(v) for k, v in payload.items()}})
        insert_dates.append(batch.column("insert_date")[i].as_py())

    return records, insert_dates


def collect_event_bus_records(
    catalog, db_name: str, table_name: str
) -> tuple[list[dict], list]:
    records, insert_dates = [], []
    for batch in scan_event_bus(catalog, db_name, table_name):
        r, d = process_batch(batch)
        records.extend(r)
        insert_dates.extend(d)
    return records, insert_dates


def merge_lake_records(
    main_records: list[dict],
    main_insert_dates: list,
    secondaries: list[tuple],
) -> tuple[list[dict], list]:
    """Left-join secondary lake tables onto main records.

    secondaries: list of (records, insert_dates, sec_key_col, main_key_col)
    Multiple secondary rows per key: latest insert_date wins.
    Orphan secondary rows (no matching main row): kept with 'id' = sec_key value,
    main-side columns will resolve to None in write_chunk.
    """
    lookups = []
    for sec_records, sec_insert_dates, sec_key, main_key in secondaries:
        lookup: dict = {}
        for rec, ins_date in zip(sec_records, sec_insert_dates):
            k = rec.get(sec_key)
            if k is None:
                continue
            if k not in lookup or ins_date > lookup[k][1]:
                lookup[k] = (rec, ins_date)
        lookups.append((lookup, sec_key, main_key))

    result_records: list[dict] = []
    result_insert_dates: list  = []
    matched_keys = [set() for _ in lookups]

    for rec, ins_date in zip(main_records, main_insert_dates):
        merged = dict(rec)
        for i, (lookup, _sec_key, main_key) in enumerate(lookups):
            k = rec.get(main_key)
            if k in lookup:
                merged.update(lookup[k][0])
                matched_keys[i].add(k)
        result_records.append(merged)
        result_insert_dates.append(ins_date)

    for i, (lookup, _sec_key, _main_key) in enumerate(lookups):
        for k, (rec, ins_date) in lookup.items():
            if k not in matched_keys[i]:
                result_records.append({**rec, "id": k})
                result_insert_dates.append(ins_date)

    return result_records, result_insert_dates


# ─────────────────────────────────────────────
# Schema helpers
# ─────────────────────────────────────────────

_COMPUTED_BUILTINS = {"bool": bool, "int": int, "float": float, "str": str, "round": round,
                      "safe_div": lambda a, b: a / b if b else None,
                      }

def _evaluate(expr: str, nature: str, raw: dict, default=None):
    if nature == "computed":
        try:
            return eval(expr, {"__builtins__": _COMPUTED_BUILTINS}, raw)  # noqa: S307
        except NameError:
            return default
    return raw.get(expr)


def _load_fk_lookup(catalog, dep_namespace: str, dep_table: str, foreign_ids: set) -> dict:
    """Fetch the active SK for each foreign ID from a dimension table in one scan.

    Returns {foreign_id: sk}. Only active rows (ACTIVE_VERSION=True) are fetched,
    since the pipeline works in real-time and does not reconstruct historical state.
    """
    if not foreign_ids:
        return {}

    dep    = catalog.load_table(("dwh", dep_namespace, dep_table))
    nk_col = dep.schema().fields[0].name
    sk_col = nk_col[:-2] + "SK"

    arrow = dep.scan(
        row_filter=And(
            EqualTo("ACTIVE_VERSION", True),
            IcebergIn(nk_col, foreign_ids),
        )
    ).to_arrow()

    return {
        arrow.column(nk_col)[i].as_py(): arrow.column(sk_col)[i].as_py()
        for i in range(arrow.num_rows)
    }


_YAML_TYPE_MAP: dict = {
    "varchar":   StringType(),
    "string":    StringType(),
    "text":      StringType(),
    "int":       LongType(),
    "integer":   LongType(),
    "bigint":    LongType(),
    "float":     DoubleType(),
    "double":    DoubleType(),
    "boolean":   BooleanType(),
    "bool":      BooleanType(),
    "timestamp": TimestampType(),
    "date":      DateType(),
}


def build_schema_from_yaml(
    columns_info: list[dict],
    natural_key: str,
    sk_col: str,
) -> tuple[Schema, list[str], dict[str, tuple]]:
    """
    Build Iceberg schema from YAML column definitions.

    Returns:
        iceberg_schema  – used for table creation
        field_names     – lowercase list of all fields for row dict construction
        yaml_col_map    – {output_col_name: (expr, nature, dep_info)} for field mapping
    """
    field_id = 1

    # Natural key is the first payload field (remapped from source "id")
    nk_field = NestedField(field_id=field_id, name=natural_key.upper(), field_type=LongType(), required=False)
    field_id += 1

    yaml_col_map: dict[str, tuple] = {}
    payload_fields = [nk_field]

    for col in columns_info:
        col_name   = col["name"]
        col_expr   = col.get("expression") or col_name
        col_type   = (col.get("type") or "varchar").lower()
        col_nature = col.get("nature", "common")

        dep_str    = col.get("dependency") or ""
        is_fk_sk   = col_name.endswith("_sk") and bool(dep_str)
        dep_info   = tuple(dep_str.split(".")) if is_fk_sk else None
        eff_nature = "foreign_sk" if is_fk_sk else col_nature
        col_default = col.get("default")

        payload_fields.append(
            NestedField(field_id=field_id, name=col_name.upper(),
                        field_type=IntegerType() if is_fk_sk else _YAML_TYPE_MAP.get(col_type, StringType()),
                        required=False)
        )
        yaml_col_map[col_name] = (col_expr, eff_nature, dep_info, col_default)
        field_id += 1

    audit_fields = [
        NestedField(field_id=field_id,     name=sk_col.upper(),                       field_type=IntegerType(),   required=True),
        NestedField(field_id=field_id + 1, name="ACTIVE_VERSION",                     field_type=BooleanType(),   required=True),
        NestedField(field_id=field_id + 2, name="ACTIVE_VERSION_DATE_START_INCLUDED", field_type=TimestampType(), required=False),
        NestedField(field_id=field_id + 3, name="ACTIVE_VERSION_DATE_END_EXCLUDED",   field_type=TimestampType(), required=False),
        NestedField(field_id=field_id + 4, name="INSERT_DATE",                        field_type=TimestampType(), required=True),
        NestedField(field_id=field_id + 5, name="INSERT_JOB",                         field_type=StringType(),    required=True),
        NestedField(field_id=field_id + 6, name="UPDATE_DATE",                        field_type=TimestampType(), required=False),
        NestedField(field_id=field_id + 7, name="UPDATE_JOB",                         field_type=StringType(),    required=False),
    ]

    all_fields     = payload_fields + audit_fields
    iceberg_schema = Schema(*all_fields)
    field_names    = [f.name.lower() for f in all_fields]

    return iceberg_schema, field_names, yaml_col_map


# ─────────────────────────────────────────────
# Table setup
# ─────────────────────────────────────────────

def setup_table(
    catalog: RestCatalog,
    target_namespace: str,
    target_table: str,
    iceberg_schema: Schema,
):
    """Ensure dwh namespaces exist and the target table is created."""
    dwh_ns = ("dwh",)
    if dwh_ns not in catalog.list_namespaces():
        log.info("Creating namespace: dwh")
        catalog.create_namespace(dwh_ns)
    else:
        log.info("Namespace already exists: dwh")

    schema_ns = ("dwh", target_namespace)
    if schema_ns not in catalog.list_namespaces(dwh_ns):
        log.info("Creating namespace: dwh/%s", target_namespace)
        catalog.create_namespace(schema_ns)
    else:
        log.info("Namespace already exists: dwh/%s", target_namespace)

    full_identifier = ("dwh", target_namespace, target_table)

    if not catalog.table_exists(full_identifier):
        log.info("Creating table: dwh/%s/%s", target_namespace, target_table)
        catalog.create_table(identifier=full_identifier, schema=iceberg_schema)
        log.info("Table created: dwh/%s/%s", target_namespace, target_table)
    else:
        log.info("Table already exists: dwh/%s/%s", target_namespace, target_table)

    return catalog.load_table(full_identifier)


# ─────────────────────────────────────────────
# Per-batch SCD Type 2 writer
# ─────────────────────────────────────────────

def write_chunk(
    table,
    field_names: list[str],
    yaml_col_map: dict[str, tuple],
    batch_records: list[dict],
    insert_dates: list,
    natural_key: str,
    sk_col: str,
    catalog,
) -> None:
    """Apply YAML expression mappings, run SCD2 logic, and write one batch."""
    now    = datetime.now()
    job_id = str(uuid.uuid4())[:8]
    id_col = natural_key

    # ── 1. Pre-fetch all FK lookups (one scan per dep table, not per row) ──
    fk_foreign_ids: dict[tuple, set] = {}
    for raw in batch_records:
        for _out_name, (expr, nature, dep_info, _default) in yaml_col_map.items():
            if nature == "foreign_sk" and raw.get(expr):
                fk_foreign_ids.setdefault((dep_info[0], dep_info[1]), set()).add(raw[expr])

    fk_cache: dict[tuple, dict] = {
        key: _load_fk_lookup(catalog, key[0], key[1], ids)
        for key, ids in fk_foreign_ids.items()
    }

    # ── 2. Apply YAML expression mappings ────────────────────────────────
    mapped = []
    for raw, insert_date in zip(batch_records, insert_dates):
        row = {id_col: raw["id"]}
        for out_name, (expr, nature, dep_info, default) in yaml_col_map.items():
            if nature == "foreign_sk":
                if expr not in raw:
                    row[out_name] = -3
                elif not raw[expr]:
                    row[out_name] = -2
                else:
                    sk = fk_cache.get((dep_info[0], dep_info[1]), {}).get(raw[expr])
                    row[out_name] = sk if sk is not None else -1
            else:
                row[out_name] = _evaluate(expr, nature, raw, default)
        mapped.append(row)

    # ── 2. SCD2: read existing active rows for incoming keys ─────────────
    incoming_key_values = [r[id_col] for r in mapped]
    existing_by_key: dict = {}

    existing_scan = table.scan(
        row_filter=And(
            EqualTo("ACTIVE_VERSION", True),
            IcebergIn(id_col.upper(), set(incoming_key_values)),
        )
    )
    existing_arrow = existing_scan.to_arrow()
    for i in range(existing_arrow.num_rows):
        r = {col.lower(): existing_arrow.column(col)[i].as_py() for col in existing_arrow.schema.names}
        existing_by_key[r[id_col]] = r

    log.info("SCD2: %d existing active rows matched in this chunk", len(existing_by_key))

    # ── 3. Filter to rows that actually need writing ─────────────────────
    _audit_cols = {
        sk_col.lower(), "active_version",
        "active_version_date_start_included", "active_version_date_end_excluded",
        "insert_date", "insert_job", "update_date", "update_job",
    }
    business_cols = [f for f in field_names if f not in _audit_cols]

    pending: list[tuple] = []  # (mapped_record, insert_date, existing | None)
    for mapped_record, insert_date in zip(mapped, insert_dates):
        existing = existing_by_key.get(mapped_record[id_col])
        if existing and all(existing.get(c) == mapped_record.get(c) for c in business_cols):
            log.debug("SCD2: no change for key=%s, skipping", mapped_record[id_col])
            continue
        pending.append((mapped_record, insert_date, existing))

    if not pending:
        log.info("SCD2: all %d incoming rows unchanged, nothing to write (job=%s)", len(batch_records), job_id)
        return

    # ── 4. Fetch max SK only when there is work to do ────────────────────
    sk_arrow   = table.scan(selected_fields=[sk_col.upper()]).to_arrow()
    sk_counter = (max(sk_arrow.column(sk_col.upper()).to_pylist()) + 1) if sk_arrow.num_rows > 0 else 1

    new_rows:    list = []
    closed_rows: list = []
    changed_keys: set = set()

    for mapped_record, insert_date, existing in pending:
        key_val = mapped_record[id_col]
        if existing:
            changed_keys.add(key_val)
            closed = {
                **existing,
                "active_version":                   False,
                "active_version_date_end_excluded": insert_date,
                "update_date":                      now,
                "update_job":                       job_id,
            }
            closed_rows.append({f: closed.get(f) for f in field_names})
            enriched = {
                **mapped_record,
                sk_col:                               sk_counter,
                "active_version":                     True,
                "active_version_date_start_included": insert_date,
                "active_version_date_end_excluded":   None,
                "insert_date":                        existing["insert_date"],
                "insert_job":                         existing["insert_job"],
                "update_date":                        now,
                "update_job":                         job_id,
            }
        else:
            enriched = {
                **mapped_record,
                sk_col:                               sk_counter,
                "active_version":                     True,
                "active_version_date_start_included": insert_date,
                "active_version_date_end_excluded":   None,
                "insert_date":                        now,
                "insert_job":                         job_id,
                "update_date":                        None,
                "update_job":                         None,
            }
        new_rows.append({f: enriched.get(f) for f in field_names})
        sk_counter += 1
        # Todo: Deleted

    # ── 5. Write ──────────────────────────────────────────────────────────
    arrow_schema = schema_to_pyarrow(table.schema())

    def to_arrow(row_dicts):
        def _coerce(val, arrow_type):
            if val is None:
                return val
            if pa.types.is_timestamp(arrow_type) and isinstance(val, date) and not isinstance(val, datetime):
                return datetime(val.year, val.month, val.day)
            return val

        columns = {}
        for i, f in enumerate(table.schema().fields):
            arrow_type = arrow_schema.field(i).type
            columns[f.name] = [_coerce(r[f.name.lower()], arrow_type) for r in row_dicts]
        return pa.table(columns, schema=arrow_schema)

    if not new_rows and not closed_rows:
        log.info("SCD2: all %d incoming rows unchanged, nothing to write (job=%s)", len(batch_records), job_id)
        return

    if closed_rows:
        overwrite_filter = And(
            EqualTo("ACTIVE_VERSION", True),
            IcebergIn(id_col.upper(), changed_keys),
        )
        log.info(
            "SCD2 write: closing %d rows, inserting %d rows (job=%s)",
            len(closed_rows), len(new_rows), job_id,
        )
        table.overwrite(to_arrow(closed_rows + new_rows), overwrite_filter=overwrite_filter)
    else:
        log.info("Writing %d new records (job=%s)", len(new_rows), job_id)
        table.append(to_arrow(new_rows))


# ─────────────────────────────────────────────
# with_update cascade
# ─────────────────────────────────────────────

def find_superseded_sks(dep_table) -> dict[int, tuple]:
    """
    Returns {old_sk: (new_sk, active_version_date_start_included)} for every NK
    in dep_table that has both an active and at least one closed row.
    """
    arrow = dep_table.scan().to_arrow()
    if arrow.num_rows == 0:
        return {}

    nk_col = dep_table.schema().fields[0].name
    sk_col = nk_col[:-2] + "SK"

    active_by_nk:  dict = {}       # nk → (sk, start_date)
    closed_by_nk:  dict = {}       # nk → [sk, ...]

    for i in range(arrow.num_rows):
        nk        = arrow.column(nk_col)[i].as_py()
        sk        = arrow.column(sk_col)[i].as_py()
        is_active = arrow.column("ACTIVE_VERSION")[i].as_py()
        start     = arrow.column("ACTIVE_VERSION_DATE_START_INCLUDED")[i].as_py()

        if is_active:
            active_by_nk[nk] = (sk, start)
        else:
            closed_by_nk.setdefault(nk, []).append(sk)

    result: dict[int, tuple] = {}
    for nk, old_sks in closed_by_nk.items():
        if nk in active_by_nk:
            new_sk, start_date = active_by_nk[nk]
            for old_sk in old_sks:
                result[old_sk] = (new_sk, start_date)

    return result


def cascade_with_update(
    table,
    field_names: list[str],
    fk_sk_cols: list[str],
    superseded: dict[int, tuple],
    sk_col: str,
) -> None:
    """Close active rows whose FK SKs point to superseded dependency versions and reopen with updated SKs."""
    if not superseded:
        return

    old_sks      = set(superseded.keys())
    now          = datetime.now()
    job_id       = str(uuid.uuid4())[:8]
    arrow_schema = schema_to_pyarrow(table.schema())

    def _coerce(val, arrow_type):
        if val is None:
            return val
        if pa.types.is_timestamp(arrow_type) and isinstance(val, date) and not isinstance(val, datetime):
            return datetime(val.year, val.month, val.day)
        return val

    def to_arrow(row_dicts):
        columns = {}
        for idx, f in enumerate(table.schema().fields):
            at = arrow_schema.field(idx).type
            columns[f.name] = [_coerce(r[f.name.lower()], at) for r in row_dicts]
        return pa.table(columns, schema=arrow_schema)

    all_active = table.scan(row_filter=EqualTo("ACTIVE_VERSION", True)).to_arrow()

    sk_scan    = table.scan(selected_fields=[sk_col.upper()]).to_arrow()
    sk_counter = (max(sk_scan.column(sk_col.upper()).to_pylist()) + 1) if sk_scan.num_rows > 0 else 1

    closed_rows  = []
    new_rows     = []
    affected_nks = set()
    id_col       = field_names[0]  # NK is always first

    for i in range(all_active.num_rows):
        row = {col.lower(): all_active.column(col)[i].as_py() for col in all_active.schema.names}

        stale = {
            col: superseded[row[col]]
            for col in fk_sk_cols
            if row.get(col) in old_sks
        }
        if not stale:
            continue

        close_date = min(start for _, start in stale.values())

        closed_rows.append({f: {
            **row,
            "active_version":                   False,
            "active_version_date_end_excluded": close_date,
            "update_date":                      now,
            "update_job":                       job_id,
        }.get(f) for f in field_names})

        new_row = dict(row)
        for col, (new_sk, _) in stale.items():
            new_row[col] = new_sk
        new_row.update({
            sk_col:                               sk_counter,
            "active_version":                     True,
            "active_version_date_start_included": close_date,
            "active_version_date_end_excluded":   None,
            "update_date":                        now,
            "update_job":                         job_id,
        })
        new_rows.append({f: new_row.get(f) for f in field_names})

        affected_nks.add(row[id_col])
        sk_counter += 1

    if not closed_rows:
        log.info("cascade_with_update: no stale rows found for job=%s", job_id)
        return

    log.info(
        "cascade_with_update: closing %d rows, inserting %d (job=%s)",
        len(closed_rows), len(new_rows), job_id,
    )
    overwrite_filter = And(
        EqualTo("ACTIVE_VERSION", True),
        IcebergIn(id_col.upper(), affected_nks),
    )
    table.overwrite(to_arrow(closed_rows + new_rows), overwrite_filter=overwrite_filter)