set local lock_timeout = '2s';

alter table ops.stream_commit drop constraint n_in_matches_range;
