#!/bin/bash
set -euo pipefail

echo "Loading source CSV files into raw.mock_data..."

for file in /data/MOCK_DATA*.csv; do
  echo "Importing ${file}"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
\copy raw.mock_data FROM '${file}' WITH (FORMAT csv, HEADER true, DELIMITER ',', QUOTE '"', ESCAPE '"');
SQL
done

echo "All CSV files were loaded into raw.mock_data."
