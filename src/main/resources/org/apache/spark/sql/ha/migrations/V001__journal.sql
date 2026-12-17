create table if not exists ha_runs (
  run_id varchar(100) primary key,
  request_hash varchar(64) not null,
  state varchar(24) not null,
  term bigint not null,
  owner varchar(64) not null,
  deadline bigint not null,
  application varchar(64) not null,
  next_shuffle int not null
);

create table if not exists ha_artifacts (
  run_id varchar(100) not null,
  item varchar(200) not null,
  payload text not null,
  digest varchar(64) not null,
  primary key (run_id, item)
);

create table if not exists ha_attempts (
  run_id varchar(100) not null,
  term bigint not null,
  started bigint not null,
  heartbeat bigint not null default 0,
  progress bigint not null default 0,
  ended bigint not null default 0,
  app varchar(256) not null default '',
  reason varchar(80) not null default '',
  produced bigint not null default 0,
  reused bigint not null default 0,
  stored_bytes bigint not null default 0,
  primary key (run_id, term)
);

create table if not exists ha_quarantine (
  run_id varchar(100) primary key,
  item varchar(200) not null,
  digest varchar(64) not null
);
