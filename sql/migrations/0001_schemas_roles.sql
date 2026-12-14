set local lock_timeout = '2s';

create schema ops;
create schema mart;

grant usage on schema ops to dcg_app;
grant usage on schema mart to dcg_app, dcg_reader;

alter default privileges in schema ops grant select, insert, update, delete on tables to dcg_app;
alter default privileges in schema mart grant select, insert, update, delete on tables to dcg_app;
alter default privileges in schema mart grant select on tables to dcg_reader;
