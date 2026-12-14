set -e
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<SQL
create database apicurio;
create role dcg_app login password '$DCG_APP_PASSWORD';
create role dcg_reader login password '$DCG_READER_PASSWORD';
SQL
