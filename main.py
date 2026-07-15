import logging
import os
from collections import deque

# TODO: remove before prod — disables AWS SDK response checksum validation to avoid
# transient OSError: Response checksums mismatch on slow network connections
os.environ["AWS_REQUEST_CHECKSUM_CALCULATION"] = "when_required"
os.environ["AWS_RESPONSE_CHECKSUM_VALIDATION"] = "when_required"

import yaml

from src.connection import get_prod_catalog, get_stage_catalog
from src.transformer import read_table_spec, build_schema_from_yaml, setup_table, \
    scan_event_bus, process_batch, write_chunk, collect_event_bus_records, merge_lake_records, \
    find_superseded_sks, cascade_with_update

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)

log = logging.getLogger(__name__)


def discover_table_specs(dwh_root: str) -> list[str]:
    """Return all .yml file paths under dwh_root, one per table definition."""
    specs = []
    for schema_dir in sorted(os.scandir(dwh_root), key=lambda e: e.name):
        if not schema_dir.is_dir():
            continue
        for entry in sorted(os.scandir(schema_dir.path), key=lambda e: e.name):
            if entry.is_file() and entry.name.endswith(".yml"):
                specs.append(entry.path)
    return specs


def topological_sort_specs(specs: list[str]) -> list[str]:
    """Sort specs so dependencies are always processed before dependents."""
    id_to_path   = {}
    path_to_deps = {}

    for path in specs:
        schema = os.path.basename(os.path.dirname(path))
        table  = os.path.splitext(os.path.basename(path))[0]
        ident  = f"{schema}.{table}"
        id_to_path[ident] = path

        with open(path) as f:
            spec = yaml.safe_load(f)

        dwh_deps = ((spec.get("dependencies") or {}).get("dwh") or {})
        path_to_deps[ident] = (dwh_deps.get("with_update") or [])

    in_degree = {ident: 0 for ident in id_to_path}
    graph     = {ident: [] for ident in id_to_path}

    for ident, deps in path_to_deps.items():
        for dep in deps:
            if dep in graph:
                graph[dep].append(ident)
                in_degree[ident] += 1

    queue  = deque(ident for ident, deg in in_degree.items() if deg == 0)
    result = []

    log.info(queue)

    while queue:
        node = queue.popleft()
        result.append(id_to_path[node])
        for neighbor in graph[node]:
            in_degree[neighbor] -= 1
            if in_degree[neighbor] == 0:
                queue.append(neighbor)


    if len(result) != len(specs):
        raise ValueError("Cycle detected in table dependencies")

    return result


def process_table(read_catalog, write_catalog, yml_path: str) -> None:
    log.info("Processing spec: %s", yml_path)
    yml_file = read_table_spec(yml_path)

    dwh_schema_name = os.path.basename(os.path.dirname(yml_path))
    dwh_table_name  = os.path.splitext(os.path.basename(yml_path))[0]
    dependencies    = yml_file['dependencies']
    lake_info       = dependencies['lake']
    columns_info    = yml_file['columns']

    lake_db_name         = list(lake_info.keys())[0]
    all_lake_tables      = lake_info[lake_db_name]['tables']
    main_lake_table      = all_lake_tables[0]['name']
    join_table_infos     = all_lake_tables[1:]
    natural_key_col_name = f'{lake_db_name}__{main_lake_table}_id' if lake_db_name != main_lake_table else f'{main_lake_table}_id'
    sk_key_col_name      = f'{lake_db_name}__{main_lake_table}_sk'  if lake_db_name != main_lake_table else f'{main_lake_table}_sk'

    iceberg_schema, field_names, yaml_col_map = build_schema_from_yaml(
        columns_info, natural_key_col_name, sk_key_col_name
    )

    table = setup_table(write_catalog, dwh_schema_name, dwh_table_name, iceberg_schema)

    if not join_table_infos:
        batch_count = 0
        for batch in scan_event_bus(read_catalog, lake_db_name, main_lake_table):
            batch_count += 1
            parsed, insert_dates = process_batch(batch)
            write_chunk(
                table, field_names, yaml_col_map, parsed, insert_dates,
                natural_key_col_name, sk_key_col_name,
                read_catalog,
            )
        if batch_count == 0:
            log.warning("No event bus data found for %s.%s — table left unchanged", lake_db_name, main_lake_table)
    else:
        main_records, main_insert_dates = collect_event_bus_records(read_catalog, lake_db_name, main_lake_table)

        secondaries = []
        for jt in join_table_infos:
            sec_name = jt['name']
            sec_key  = jt['key']
            on_str   = jt.get('on') or ''
            main_key = on_str.split('.')[-1] if on_str else sec_key
            sec_records, sec_insert_dates = collect_event_bus_records(read_catalog, lake_db_name, sec_name)
            secondaries.append((sec_records, sec_insert_dates, sec_key, main_key))
            log.info("Collected %d records from %s.%s for join", len(sec_records), lake_db_name, sec_name)

        merged_records, merged_insert_dates = merge_lake_records(main_records, main_insert_dates, secondaries)

        if not merged_records:
            log.warning("No event bus data found for %s.%s — table left unchanged", lake_db_name, main_lake_table)
        else:
            log.info("Writing %d merged records for %s.%s", len(merged_records), lake_db_name, main_lake_table)
            write_chunk(
                table, field_names, yaml_col_map, merged_records, merged_insert_dates,
                natural_key_col_name, sk_key_col_name,
                read_catalog,
            )

    with_update_deps = (dependencies.get('dwh') or {}).get('with_update') or []
    for dep_str in with_update_deps:
        dep_namespace, dep_table_name = dep_str.split(".")
        dep_dwh_table = write_catalog.load_table(("dwh", dep_namespace, dep_table_name))
        dep_id        = tuple(dep_str.split("."))
        fk_sk_cols    = [
            col_name for col_name, (_expr, nature, dep_info, _default) in yaml_col_map.items()
            if nature == "foreign_sk" and dep_info == dep_id
        ]
        log.info("cascade_with_update: checking dependency %s (fk_cols=%s)", dep_str, fk_sk_cols)
        superseded = find_superseded_sks(dep_dwh_table)
        cascade_with_update(table, field_names, fk_sk_cols, superseded, sk_key_col_name)


if __name__ == "__main__":
    read_catalog  = get_prod_catalog()
    write_catalog = get_stage_catalog()
    specs         = topological_sort_specs(discover_table_specs("src/dwh"))

    log.info("Discovered %d table spec(s) (dependency order)", len(specs))
    for yml_path in specs:
        process_table(read_catalog, write_catalog, yml_path)