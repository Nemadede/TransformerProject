import logging
import os
import sys

os.environ["AWS_REQUEST_CHECKSUM_CALCULATION"] = "when_required"
os.environ["AWS_RESPONSE_CHECKSUM_VALIDATION"] = "when_required"

import src.transformer as transformer

# Stub FK SK resolution — all foreign SK columns get -1 in mock mode
transformer.resolve_foreign_sk = lambda *args, **kwargs: -1

from src.transformer import (
    read_table_spec, build_schema_from_yaml, setup_table,
    scan_event_bus, process_batch, write_chunk,
    collect_event_bus_records, merge_lake_records,
)
from src.connection import get_prod_catalog, get_stage_catalog

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


def process_table_mock(yml_path: str) -> None:
    read_catalog  = get_prod_catalog()
    write_catalog = get_stage_catalog()

    log.info("(mock) Processing spec: %s", yml_path)
    yml_file = read_table_spec(yml_path)

    dwh_schema_name = os.path.basename(os.path.dirname(yml_path))
    dwh_table_name  = os.path.splitext(os.path.basename(yml_path))[0]
    lake_info       = yml_file['dependencies']['lake']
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

    # DWH with_update cascade intentionally skipped in mock mode


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python test.py <path/to/spec.yml>")
        print("Example: python test.py src/dwh/customer_v1/customer_v1.yml")
        sys.exit(1)

    process_table_mock(sys.argv[1])