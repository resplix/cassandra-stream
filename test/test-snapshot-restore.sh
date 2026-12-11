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
target="$(start)"
containers+=("$target")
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
# The backup CLI invokes the real Cassandra administration command. The
# wrapper exposes the container's node-local snapshot to the host process.
export FIXTURE_CONTAINER="$source" FIXTURE_DATA="$work/node-data"
mkdir -p "$FIXTURE_DATA"
cat > "$work/nodetool" <<'NODETOOL'
#!/usr/bin/env bash
set -euo pipefail
docker exec "$FIXTURE_CONTAINER" nodetool "$@"
table_dir="$(docker exec "$FIXTURE_CONTAINER" find /var/lib/cassandra/data/stream_fixture -maxdepth 1 -type d -name 'items-*')"
snapshot="$FIXTURE_DATA/stream_fixture/${table_dir##*/}/snapshots/stream-test"
mkdir -p "$snapshot"
docker cp "$FIXTURE_CONTAINER:$table_dir/snapshots/stream-test/." "$snapshot"
NODETOOL
chmod +x "$work/nodetool"
backup=(backup --keyspace stream_fixture --table items --tag stream-test
  --data-dir "$FIXTURE_DATA" --nodetool "$work/nodetool")
"$bin" "${backup[@]}" --output "$work/snapshot.tar"
"$bin" "${backup[@]}" --existing-snapshot --output "$work/repacked.tar"
cmp "$work/snapshot.tar" "$work/repacked.tar"
cql "$source" "UPDATE stream_fixture.items SET payload='post-snapshot' WHERE id=0;"

identity="$("$bin" verify-snapshot --source "$work/snapshot.tar")"
read -r size digest < <(python3 -c 'import json,sys; d=json.load(sys.stdin);print(d["bytes"],d["blake3"])' <<< "$identity")
test "$size" -gt 65536
transfer=("${backup[@]}" --existing-snapshot --mode relay --output "$work/restored.tar"
  --state-dir "$work/relay" --destination-state-dir "$work/destination"
  --chunk-bytes 4096 --relay-max-bytes 16384 --destination-max-bytes 16384)

# The target file remains private while the kernel terminates the writer.
status=0
(ulimit -c 0; ulimit -f 64; exec "$bin" "${transfer[@]}") || status=$?
test "$status" -eq "$((128 + $(kill -l XFSZ)))"
test ! -e "$work/restored.tar"
test -s "$work/restored.tar.cassandra-stream.partial"
test "$(wc -c < "$work/restored.tar.cassandra-stream.partial")" -lt "$size"
test -s "$work/destination/RESTORE"
"$bin" "${transfer[@]}"
cmp "$work/snapshot.tar" "$work/restored.tar"
"$bin" verify-snapshot --source "$work/restored.tar" --bytes "$size" --blake3 "$digest"

ready "$target"
cql "$target" "$schema"
unpacked=/tmp/stream-restore/unpacked
import_dir=/tmp/stream-restore/stream_fixture/items
docker exec "$target" mkdir -p "$unpacked" "$import_dir"
docker cp - "$target:$unpacked" < "$work/restored.tar"
sstables="$(docker exec "$target" find "$unpacked" -name '*-Data.db' -type f -printf '%h\n' | sort -u)"
if [[ -z "$sstables" || "$sstables" == *$'\n'* ]]; then
  docker exec "$target" find "$unpacked" -type f
  echo "expected one SSTable directory in the staged snapshot" >&2
  exit 1
fi
# Cassandra 5.0 reads the keyspace and table from the component path.
docker exec "$target" cp -a "$sstables/." "$import_dir/"
docker exec -u root "$target" chown -R cassandra:cassandra "$import_dir"
docker exec "$target" nodetool import stream_fixture items "$import_dir"
cql "$target" 'PAGING OFF; SELECT id,payload FROM stream_fixture.items;' > "$work/selected.txt"
awk -F '|' '$1 ~ /^[[:space:]]*[0-9]+[[:space:]]*$/ {
  gsub(/[[:space:]]/, "", $2)
  printf "%d\t%s\n", $1, $2
}' "$work/selected.txt" | sort -n > "$work/actual.tsv"
if ! cmp "$work/expected.tsv" "$work/actual.tsv"; then
  sed -n '1,8p' "$work/selected.txt"
  docker logs --tail 10 "$target"
  exit 1
fi
echo 'Verified Cassandra 5.0 snapshot recovery after process termination and restored 256 rows.'
