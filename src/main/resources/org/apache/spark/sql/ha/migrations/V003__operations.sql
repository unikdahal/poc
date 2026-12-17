create table if not exists ha_operations (
  run_id varchar(100) primary key references ha_runs(run_id),
  domain_hash varchar(64) not null,
  ciphertext text not null,
  page_count integer not null default -1,
  next_page integer not null default 0,
  reader_until bigint not null default 0,
  expired boolean not null default false,
  check (page_count >= -1 and next_page >= 0 and (next_page = 0 or next_page <= page_count))
);
create index if not exists ha_operations_domain on ha_operations (domain_hash,run_id);
create index if not exists ha_finished on ha_attempts (ended,run_id,term);
