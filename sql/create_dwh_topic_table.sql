CREATE OR REPLACE TABLE {table_name} (
    {surrogate_key}    INT AUTOINCREMENT PRIMARY KEY,
    {table_scd}        INT NOT NULL,
    {column_definitions},
    {technical_column_definitions}
)
{cluster}
;