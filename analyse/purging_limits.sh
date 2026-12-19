#!/usr/bin/env bash
echo "== purged_infos_limit =="
curl -s -u "$COUCH_USER:$COUCH_PASS" "$COUCH_URL/medic/_purged_infos_limit"
curl -s -u "$COUCH_USER:$COUCH_PASS" "$COUCH_URL/medic-sentinel/_purged_infos_limit"

echo "== design docs =="
curl -s -u "$COUCH_USER:$COUCH_PASS" "$COUCH_URL/medic/_design_docs" | jq -r '.rows[].id'
curl -s -u "$COUCH_USER:$COUCH_PASS" "$COUCH_URL/medic-sentinel/_design_docs" | jq -r '.rows[].id'

echo "== active tasks =="
curl -s -u "$COUCH_USER:$COUCH_PASS" "$COUCH_URL/_active_tasks" | jq -c '.[] | {type, database, design_document, progress}'