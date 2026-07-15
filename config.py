from pathlib import Path

_BASE = Path(__file__).parent

# Directory that contains per-table SQL transform scripts
# Expected layout: scripts/transform/<schema>/<table>/<filename>.sql
transform_script_path: str = str(_BASE / "scripts" / "transform")

# Directory that contains shared SQL utility files (e.g. create_dwh_topic_table.sql)
sql_path: str = str(_BASE / "sql")