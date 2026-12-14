set local lock_timeout = '2s';

update ops.landing_file
set path = substr(path, strpos(path, 'wiki-recentchange/'))
where path like '/%' and strpos(path, 'wiki-recentchange/') > 0;
