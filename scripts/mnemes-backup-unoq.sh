#!/usr/bin/env bash
# Run ON the UnoQ. Stages pooled.db + every device shard (SQLite online backup)
# into one tarball at the path given in "$1". No secrets, no encryption here:
# the laptop pulls the tarball and encrypts with a single operator passphrase.
set -euo pipefail

STAGE="$1"
rm -rf "$STAGE"; mkdir -p "$STAGE"
cd "$HOME/.local/share/mnemes"

backup_one() {
  local src="$1" dst="$2"
  python3 - "$src" "$dst" <<'PY'
import sqlite3, sys
s = sqlite3.connect("file:" + sys.argv[1] + "?mode=ro", uri=True, timeout=60)
s.execute("PRAGMA query_only=ON")
d = sqlite3.connect(sys.argv[2])
s.backup(d); d.commit(); d.close(); s.close()
PY
}

backup_one pooled.db "$STAGE/pooled.db"
for shard in memory/shards/*/memory.db; do
  [[ -f "$shard" ]] || continue
  dev="$(basename "$(dirname "$shard")")"
  backup_one "$shard" "$STAGE/shard-$dev.db"
done

tar -C "$STAGE" -cf "$STAGE.tar" .
rm -rf "$STAGE"
printf '%s\n' "$STAGE.tar"