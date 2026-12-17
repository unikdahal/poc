create index if not exists ha_artifact_prefix on ha_artifacts (run_id, item varchar_pattern_ops);
