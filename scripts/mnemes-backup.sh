#!/usr/bin/env bash
# Encrypted NAS backup of Mnemes stores (laptop source + UnoQ receiver).
#
#   * SQLite online-backup API (WAL-safe), never a raw copy of a live DB.
#   * One operator passphrase (owner-only, on the laptop) encrypts everything;
#     decrypted only on the laptop for restore.
#   * Manifest records plaintext sha256 + sizes; no secret in the manifest.
#   * Retention: keep the newest $KEEP generations, prune older.
#   * RPO = run interval (on-demand or via timer); RTO = decrypt+copy time.
set -euo pipefail

KEEP="${KEEP:-7}"
NAS_ROOT="${NAS_ROOT:-/mnt/msi-nas2tb/mnemes-backups}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
STAGE="$(mktemp -d /tmp/mnemes-backup.XXXXXX)"
trap 'rm -rf "$STAGE"' EXIT

log() { printf '%s %s\n' "$(date -Is)" "$*"; }
die() { log "FATAL: $*"; exit 1; }

UQ_HOST="${UQ_HOST:-arduino@100.100.54.84}"
UQ_PORT="${UQ_PORT:-2222}"
UQ_KEY="${UQ_KEY:-$HOME/.ssh/roko}"

command -v gpg >/dev/null || die "gpg not found"
command -v python3 >/dev/null || die "python3 not found"

passphrase_file="$HOME/.config/mnemes/backup-passphrase"
mkdir -p "$(dirname "$passphrase_file")"
if [[ ! -f "$passphrase_file" ]]; then
  umask 077
  head -c 48 /dev/urandom | base64 > "$passphrase_file"
  chmod 600 "$passphrase_file"
  log "generated new backup passphrase at $passphrase_file (keep this file safe)"
fi
chmod 600 "$passphrase_file"

backup_db() {
  local src="$1" dst="$2"
  python3 - "$src" "$dst" <<'PY'
import sqlite3, sys
s = sqlite3.connect("file:" + sys.argv[1] + "?mode=ro", uri=True, timeout=60)
s.execute("PRAGMA query_only=ON")
d = sqlite3.connect(sys.argv[2])
s.backup(d); d.commit(); d.close(); s.close()
PY
}

encrypt() {
  local plain="$1" out="$2"
  gpg --batch --yes --passphrase-file "$passphrase_file" \
      --symmetric --cipher-algo AES256 --output "$out" "$plain"
}

declare -A MANIFEST
record() { MANIFEST["$1"]="$2"; }

gen="$NAS_ROOT/$STAMP"
mkdir -p "$gen"

# ---- Laptop source store (device-owned primary/journal) ----
LAPTOP_DB="${MNEMES_LAPTOP_DB:-$HOME/.ares/semantic-memory.db/memory.db}"
[[ -f "$LAPTOP_DB" ]] || die "laptop source DB not found: $LAPTOP_DB"
log "backing up laptop source"
plain="$STAGE/laptop-source-memory.db"
backup_db "$LAPTOP_DB" "$plain"
encrypt "$plain" "$gen/laptop-source-memory.db.gpg"
record "laptop_source_sha256" "$(sha256sum "$plain" | cut -d' ' -f1)"
record "laptop_source_bytes" "$(stat -c%s "$plain")"

# ---- UnoQ receiver ----
log "backing up UnoQ receiver"
UQ_STAGE="/tmp/unoq-backup.$$"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
scp -q -P "$UQ_PORT" -i "$UQ_KEY" -o BatchMode=yes \
  "$SCRIPT_DIR/mnemes-backup-unoq.sh" "$UQ_HOST:$UQ_STAGE-remote.sh"
TAR_PATH="$(ssh -p "$UQ_PORT" -i "$UQ_KEY" -o BatchMode=yes -o ConnectTimeout=20 \
  "$UQ_HOST" "bash $UQ_STAGE-remote.sh $UQ_STAGE")"
log "UnoQ staged plaintext tarball; pulling it back"
scp -q -P "$UQ_PORT" -i "$UQ_KEY" -o BatchMode=yes \
  "$UQ_HOST:$TAR_PATH" "$STAGE/unoq.tar"
ssh -p "$UQ_PORT" -i "$UQ_KEY" -o BatchMode=yes \
  "$UQ_HOST" "rm -rf $UQ_STAGE $UQ_STAGE-remote.sh" || true

mkdir -p "$STAGE/unoq"
tar -C "$STAGE/unoq" -xf "$STAGE/unoq.tar"
for f in "$STAGE"/unoq/*.db; do
  base="$(basename "$f")"
  record "unoq_${base}_sha256" "$(sha256sum "$f" | cut -d' ' -f1)"
  record "unoq_${base}_bytes" "$(stat -c%s "$f")"
  encrypt "$f" "$gen/$base.gpg"
done

# ---- manifest (no secrets) ----
{
  printf 'generation %s\n' "$STAMP"
  printf 'created_at_utc %s\n' "$(date -Is)"
  for k in $(printf '%s\n' "${!MANIFEST[@]}" | sort); do
    printf '%s %s\n' "$k" "${MANIFEST[$k]}"
  done
} > "$gen/manifest.txt"
chmod 644 "$gen/manifest.txt"

# ---- retention ----
ls -1d "$NAS_ROOT"/20* 2>/dev/null | sort -r | tail -n +"$((KEEP + 1))" | while read -r old; do
  log "pruning $old"; rm -rf "$old"
done

log "backup complete: $gen"
printf '%s\n' "$gen"