#!/usr/bin/env bash
curl -s -u "$COUCH_USER:$COUCH_PASS" "$COUCH_URL/_dbs_info" > dbs_info.json

echo "== Databases (excluding per-user meta), sorted by doc_count =="
jq -r '.[] | select(.info) | select(.key | test("^medic-user-.*-meta$") | not)
  | [.key, .info.doc_count, .info.doc_del_count, .info.sizes.file, .info.sizes.active,
     .info.cluster.q, .info.cluster.n, (.info.purge_seq | tostring | split("-")[0])]
  | @tsv' dbs_info.json | sort -t$'\t' -k2 -nr \
  | (echo -e "db\tdocs\tdeleted\tfile_bytes\tactive_bytes\tq\tn\tpurge_seq"; cat) | column -t -s$'\t'

echo "== Per-user meta databases (aggregate) =="
jq '[.[] | select(.info) | select(.key | test("^medic-user-.*-meta$")) | .info]
  | {count: length, docs: (map(.doc_count) | add), deleted: (map(.doc_del_count) | add), file_bytes: (map(.sizes.file) | add)}' dbs_info.json