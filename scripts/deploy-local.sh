#!/usr/bin/env bash
# Blue-Green local deployment with hard staging verification gate for bilibili-live-monitor-trpc-go.
# Requires var/.staging-verified-sha to match current git HEAD (produced by ./scripts/verify-staging.sh).
# Pass --emergency-skip-staging ONLY in true emergencies to bypass the staging gate.
set -euo pipefail

SKIP_STAGING_GATE=0
for arg in "$@"; do
  case "$arg" in
    --emergency-skip-staging)
      SKIP_STAGING_GATE=1
      ;;
    *)
      echo "[deploy] ERROR: unknown argument: $arg" >&2
      echo "Usage: $0 [--emergency-skip-staging]" >&2
      exit 2
      ;;
  esac
done

ROOT="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
CURRENT_SHA="$(git -C "$ROOT" rev-parse HEAD)"
STAMP_FILE="$ROOT/var/.staging-verified-sha"

if [ "$SKIP_STAGING_GATE" -eq 1 ]; then
  echo "[deploy] WARNING: --emergency-skip-staging set; bypassing staging verification gate for commit $CURRENT_SHA" >&2
else
  VERIFIED_SHA=""
  if [ -f "$STAMP_FILE" ]; then
    VERIFIED_SHA="$(tr -d '[:space:]' < "$STAMP_FILE")"
  fi
  if [ -z "$VERIFIED_SHA" ] || [ "$VERIFIED_SHA" != "$CURRENT_SHA" ]; then
    echo "[deploy] ERROR: Staging verification gate blocked production deploy." >&2
    echo "[deploy]   Current HEAD:  $CURRENT_SHA" >&2
    echo "[deploy]   Verified SHA:  ${VERIFIED_SHA:-<none>}" >&2
    echo "[deploy]   Run ./scripts/verify-staging.sh first (or pass --emergency-skip-staging in a true emergency)." >&2
    exit 1
  fi
  echo "[deploy] Staging gate OK: HEAD $CURRENT_SHA verified via var/.staging-verified-sha"
fi

DIST_DIR="$ROOT/dist"
BIN_PATH="$DIST_DIR/monitor"
NEW_BIN="$DIST_DIR/monitor.new"
PREV_BIN="$DIST_DIR/monitor.prev"
LABEL="com.bilibili.live-monitor"
DOMAIN="gui/$(id -u)"
TARGET="$DOMAIN/$LABEL"
PLIST="$HOME/Library/LaunchAgents/$LABEL.plist"
HEALTHZ_URL="${HEALTHZ_URL:-http://127.0.0.1:19029/healthz}"
HEALTHZ_RETRIES="${HEALTHZ_RETRIES:-20}"
HEALTHZ_SLEEP="${HEALTHZ_SLEEP:-0.5}"

mkdir -p "$DIST_DIR"

cleanup_new() {
  rm -f "$NEW_BIN"
}
trap cleanup_new EXIT

echo "[deploy] Building $NEW_BIN (CGO_ENABLED=0)..."
(cd "$ROOT" && CGO_ENABLED=0 go build -trimpath -o "$NEW_BIN" ./cmd/monitor)

echo "[deploy] Running check-config against $ROOT (no Feishu messages sent)..."
"$NEW_BIN" --root "$ROOT" check-config

HAD_PREV=0
if [ -f "$BIN_PATH" ]; then
  cp -p "$BIN_PATH" "$PREV_BIN"
  HAD_PREV=1
  echo "[deploy] Backed up current binary to $PREV_BIN"
fi

echo "[deploy] Atomically swapping $NEW_BIN -> $BIN_PATH"
mv -f "$NEW_BIN" "$BIN_PATH"

restart_service() {
  if launchctl print "$TARGET" >/dev/null 2>&1; then
    launchctl kickstart -k "$TARGET"
  elif [ -f "$PLIST" ]; then
    launchctl enable "$TARGET" || true
    launchctl bootstrap "$DOMAIN" "$PLIST"
  else
    echo "[deploy] ERROR: LaunchAgent $TARGET is not loaded and $PLIST does not exist" >&2
    return 1
  fi
}

echo "[deploy] Restarting LaunchAgent $TARGET..."
if ! restart_service; then
  echo "[deploy] Restart failed; attempting rollback..." >&2
  if [ "$HAD_PREV" -eq 1 ] && [ -f "$PREV_BIN" ]; then
    mv -f "$PREV_BIN" "$BIN_PATH"
    restart_service || true
  fi
  exit 1
fi

echo "[deploy] Probing $HEALTHZ_URL (up to $HEALTHZ_RETRIES attempts)..."
for i in $(seq 1 "$HEALTHZ_RETRIES"); do
  if curl -fsS --max-time 2 "$HEALTHZ_URL" >/dev/null 2>&1; then
    echo "[deploy] OK: $HEALTHZ_URL returned HTTP 200 (attempt $i/$HEALTHZ_RETRIES)"
    exit 0
  fi
  sleep "$HEALTHZ_SLEEP"
done

echo "[deploy] ERROR: $HEALTHZ_URL failed health check after $HEALTHZ_RETRIES attempts! Rolling back..." >&2
if [ "$HAD_PREV" -eq 1 ] && [ -f "$PREV_BIN" ]; then
  mv -f "$PREV_BIN" "$BIN_PATH"
  echo "[deploy] Restored $PREV_BIN -> $BIN_PATH; restarting LaunchAgent..." >&2
  restart_service || true
else
  echo "[deploy] WARNING: no previous binary found at $PREV_BIN to restore" >&2
fi
exit 1
