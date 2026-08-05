import logging
import os
from collections import deque
from pathlib import Path

# TODO: remove before prod — disables AWS SDK response checksum validation to avoid
# transient OSError: Response checksums mismatch on slow network connections
os.environ["AWS_REQUEST_CHECKSUM_CALCULATION"] = "when_required"
os.environ["AWS_RESPONSE_CHECKSUM_VALIDATION"] = "when_required"

import yaml

from src.connection import get_prod_catalog, get_stage_catalog
from src.transformer import (
    read_table_spec, build_schema_from_yaml, setup_table, evolve_schema_if_needed,
    scan_event_bus, process_batch, write_chunk,
    find_superseded_sks, cascade_with_update,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)

log = logging.getLogger(__name__)


def parse_spec_path(yml_path: str, dwh_root: str) -> tuple[str, str | None, str]:
    """Return (connection_name, schema_name, table_name) from a spec path.

    MySQL (flat):   dwh_root/<connection>/<table>.yml        → schema_name = None
    Postgres:       dwh_root/<connection>/<schema>/<table>.yml
    """
    parts = Path(yml_path).relative_to(dwh_root).parts
    table = Path(parts[-1]).stem
    if len(parts) == 2:
        return parts[0], None, table
    return parts[0], parts[1], table


def dwh_namespace(connection_name: str, schema_name: str | None) -> str:
    """Derive the DWH namespace from connection + schema.

    public schema collapses into the connection name (it's postgres's default,
    carries no semantic meaning). Any other schema is appended with __.
    """
    if not schema_name or schema_name == "public":
        return connection_name
    return f"{connection_name}__{schema_name}"


def discover_table_specs(dwh_root: str) -> list[str]:
    """Return all .yml file paths under dwh_root, one per table definition."""
    specs = []
    for connection_dir in sorted(os.scandir(dwh_root), key=lambda e: e.name):
        if not connection_dir.is_dir() or connection_dir.name.startswith("_"):
            continue
        for child in sorted(os.scandir(connection_dir.path), key=lambda e: e.name):
            if child.is_file() and child.name.endswith(".yml"):
                specs.append(child.path)          # MySQL: connection/table.yml
            elif child.is_dir():
                for grandchild in sorted(os.scandir(child.path), key=lambda e: e.name):
                    if grandchild.is_file() and grandchild.name.endswith(".yml"):
                        specs.append(grandchild.path)  # Postgres: connection/schema/table.yml
    return specs


def topological_sort_specs(specs: list[str]) -> list[str]:
    """Sort specs so dependencies are always processed before dependents."""
    id_to_path   = {}
    path_to_deps = {}

    for path in specs:
        connection, schema, table = parse_spec_path(path, "src/dwh")
        ident = f"{dwh_namespace(connection, schema)}.{table}"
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

    connection_name, schema_name, lake_table_name = parse_spec_path(yml_path, "src/dwh")
    dwh_schema_name = dwh_namespace(connection_name, schema_name)

    dependencies = yml_file['dependencies']
    yaml_cols    = yml_file.get('columns') or []

    natural_key_col_name = f'{connection_name}__{lake_table_name}_id' if connection_name != lake_table_name else f'{lake_table_name}_id'
    sk_key_col_name      = f'{connection_name}__{lake_table_name}_sk'  if connection_name != lake_table_name else f'{lake_table_name}_sk'

    iceberg_schema, field_names, yaml_col_map = build_schema_from_yaml(
        yaml_cols, natural_key_col_name, sk_key_col_name,
    )

    table = setup_table(write_catalog, dwh_schema_name, lake_table_name, iceberg_schema)
    table = evolve_schema_if_needed(write_catalog, table, iceberg_schema, yaml_cols, field_names)

    batch_count = 0
    for batch in scan_event_bus(read_catalog, connection_name, lake_table_name, schema_name):
        batch_count += 1
        parsed, insert_dates = process_batch(batch)
        write_chunk(
            table, field_names, yaml_col_map, parsed, insert_dates,
            natural_key_col_name, sk_key_col_name,
            write_catalog,
        )
    if batch_count == 0:
        log.warning("No event bus data found for %s.%s.%s — table left unchanged", connection_name, schema_name, lake_table_name)

    with_update_deps = (dependencies.get('dwh') or {}).get('with_update') or []
    for dep_str in with_update_deps:
        dep_namespace, dep_table_name = dep_str.split(".")
        dep_dwh_table = write_catalog.load_table(("dwh", dep_namespace, dep_table_name))
        dep_id        = tuple(dep_str.split("."))
        fk_sk_cols    = [
            col['name'][:-3] + '_sk'
            for col in yaml_cols
            if col.get('dependency') and tuple(col['dependency'].split('.')) == dep_id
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