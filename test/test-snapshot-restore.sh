#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
image="${CASSANDRA_IMAGE:-cassandra:5.0}"
bin="${CASSANDRA_STREAM_BIN:-./target/debug/cassandra-stream}"
work="$(mktemp -d)"
containers=()
cleanup() {
  if (("${#containers[@]}")); then docker rm -fv "${containers[@]}" >/dev/null 2>&1 || true; fi
  rm -rf "$work"
}
trap cleanup EXIT

start() {
  docker run -d --network none --hostname stream-fixture \
    --add-host stream-fixture:127.0.0.1 -e CASSANDRA_LISTEN_ADDRESS=127.0.0.1 \
    -e CASSANDRA_RPC_ADDRESS=127.0.0.1 -e MAX_HEAP_SIZE=1G "$image"
}
cql() { docker exec "$1" cqlsh 127.0.0.1 --no-color -e "$2"; }
ready() {
  for _ in {1..90}; do
    if cql "$1" 'SELECT release_version FROM system.local;' >/dev/null 2>&1; then return; fi
    if [[ "$(docker inspect -f '{{.State.Running}}' "$1")" != true ]]; then break; fi
    sleep 2
  done
  docker logs --tail 80 "$1"
  return 1
}

source="$(start)"
containers+=("$source")
ready "$source"
schema="CREATE KEYSPACE stream_fixture WITH replication = {'class':'SimpleStrategy','replication_factor':1};
CREATE TABLE stream_fixture.items (id int PRIMARY KEY, payload text) WITH compression = {'enabled':'false'};"
cql "$source" "$schema"

python3 - "$work/expected.tsv" > "$work/seed.cql" <<'PY'
import hashlib
import sys

with open(sys.argv[1], "w") as expected:
    for row in range(256):
        payload = "snapshot-value" if row == 0 else hashlib.shake_256(str(row).encode()).hexdigest(256)
        print(f"INSERT INTO stream_fixture.items (id, payload) VALUES ({row}, '{payload}');")
        print(f"{row}\t{payload}", file=expected)
PY
docker cp "$work/seed.cql" "$source:/tmp/stream-seed.cql"
docker exec "$source" cqlsh 127.0.0.1 --no-color -f /tmp/stream-seed.cql
docker exec "$source" nodetool snapshot -t stream-test -cf items stream_fixture
snapshot="$(docker exec "$source" find /var/lib/cassandra/data/stream_fixture -name stream-test -type d)"
test -n "$snapshot"
docker cp "$source:$snapshot/." - > "$work/snapshot.tar"
cql "$source" "UPDATE stream_fixture.items SET payload='post-snapshot' WHERE id=0;"

identity="$("$bin" verify-snapshot --source "$work/snapshot.tar")"
read -r size digest < <(python3 -c 'import json,sys; d=json.load(sys.stdin);print(d["bytes"],d["blake3"])' <<< "$identity")
test "$size" -gt 65536
transfer=(snapshot-transfer --source "$work/snapshot.tar" --output "$work/restored.tar"
  --state-dir "$work/relay" --destination-state-dir "$work/destination"
  --chunk-bytes 4096 --relay-max-bytes 16384 --destination-max-bytes 16384)

# Let the kernel terminate the writer after a partial restore, leaving its WAL on disk.
status=0
(ulimit -c 0; ulimit -f 64; exec "$bin" "${transfer[@]}") || status=$?
test "$status" -eq "$((128 + $(kill -l XFSZ)))"
test -s "$work/restored.tar"
test "$(wc -c < "$work/restored.tar")" -lt "$size"
test -s "$work/destination/RESTORE"
"$bin" "${transfer[@]}"
"$bin" verify-snapshot --source "$work/restored.tar" --bytes "$size" --blake3 "$digest"

target="$(start)"
containers+=("$target")
ready "$target"
cql "$target" "$schema"
docker exec "$target" mkdir -p /tmp/stream-restore
docker cp - "$target:/tmp/stream-restore" < "$work/restored.tar"
docker exec -u root "$target" chown -R cassandra:cassandra /tmp/stream-restore
docker exec "$target" nodetool import stream_fixture items /tmp/stream-restore
cql "$target" 'SELECT id,payload FROM stream_fixture.items;' |
  awk -F '|' '$1 ~ /^[[:space:]]*[0-9]+[[:space:]]*$/ {
    gsub(/[[:space:]]/, "", $2)
    printf "%d\t%s\n", $1, $2
  }' | sort -n > "$work/actual.tsv"
cmp "$work/expected.tsv" "$work/actual.tsv"
echo 'Verified Cassandra 5.0 snapshot recovery after process termination and restored 256 rows.'
