set -euo pipefail
dir=${MIGRATIONS_DIR:-sql/migrations}
db=${MIGRATE_DB:-dcg}
pg() { docker exec -i dcg-postgres psql -X -q -v ON_ERROR_STOP=1 -U "${POSTGRES_USER:-dcg_admin}" -d "$db" "$@"; }
pg -c "create table if not exists public.schema_migrations (name text primary key, applied_at timestamptz not null default now())"
applied=0
for f in $(LC_ALL=C ls "$dir"/*.sql 2>/dev/null || true); do
  name=$(basename "$f")
  [[ $name =~ ^[A-Za-z0-9_.-]+$ ]] || { echo "bad migration name: $name" >&2; exit 2; }
  [ -z "$(pg -tA -c "select 1 from public.schema_migrations where name = '$name'")" ] || continue
  { cat "$f"; printf "\ninsert into public.schema_migrations (name) values ('%s');\n" "$name"; } | pg -1 -f -
  applied=$((applied + 1))
done
echo "applied $applied"
