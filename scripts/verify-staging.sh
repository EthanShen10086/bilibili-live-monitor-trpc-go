#!/usr/bin/env bash
# Staging verification script for bilibili-live-monitor-trpc-go.
# Validates APP_ENV=staging compile & config isolation in an isolated temp root,
# sends one HMAC-SHA256 signed interactive test card to the staging Feishu group,
# and records the verified HEAD commit SHA into var/.staging-verified-sha.
# Never touches production config.yaml, .env, SQLite DB, or production NATS :4222.
set -euo pipefail

ROOT="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
ENV_FILE="${STAGING_ENV_FILE:-$ROOT/.env.staging}"
STAMP_DIR="$ROOT/var"
STAMP_FILE="$STAMP_DIR/.staging-verified-sha"
SERVICE_NAME="bilibili-live-monitor-trpc-go"

if [ ! -f "$ENV_FILE" ]; then
  echo "[verify-staging] ERROR: $ENV_FILE not found." >&2
  echo "[verify-staging] Create a chmod 600 .env.staging with STAGING_FEISHU_WEBHOOK and STAGING_FEISHU_WEBHOOK_SECRET first." >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

WEBHOOK_URL="${STAGING_FEISHU_WEBHOOK:-${STAGING_FEISHU_WEBHOOK:-}}"
WEBHOOK_SECRET="${STAGING_FEISHU_WEBHOOK_SECRET:-${STAGING_FEISHU_WEBHOOK_SECRET:-}}"

if [ -z "$WEBHOOK_URL" ]; then
  echo "[verify-staging] ERROR: STAGING_FEISHU_WEBHOOK is empty in $ENV_FILE" >&2
  exit 1
fi

if [ -n "${FEISHU_WEBHOOK:-}" ] && [ "$WEBHOOK_URL" = "$FEISHU_WEBHOOK" ]; then
  echo "[verify-staging] ERROR: staging webhook matches production FEISHU_WEBHOOK; refusing to proceed." >&2
  exit 1
fi

export STAGING_FEISHU_WEBHOOK="$WEBHOOK_URL"
export STAGING_FEISHU_WEBHOOK_SECRET="$WEBHOOK_SECRET"

STAGING_TMP="$(mktemp -d)"
cleanup() {
  rm -rf "$STAGING_TMP"
}
trap cleanup EXIT

echo "[verify-staging] Building $SERVICE_NAME with APP_ENV=staging (CGO_ENABLED=0)..."
(cd "$ROOT" && APP_ENV=staging CGO_ENABLED=0 go build -trimpath -o "$STAGING_TMP/monitor" ./cmd/monitor)

if [ ! -f "$ROOT/config.staging.example.yaml" ]; then
  echo "[verify-staging] ERROR: $ROOT/config.staging.example.yaml not found." >&2
  exit 1
fi

cp "$ROOT/config.staging.example.yaml" "$STAGING_TMP/config.yaml"
cp "$ENV_FILE" "$STAGING_TMP/.env"
chmod 600 "$STAGING_TMP/.env"

echo "[verify-staging] Running APP_ENV=staging check-config in isolated temp root (zero prod touch)..."
APP_ENV=staging "$STAGING_TMP/monitor" --root "$STAGING_TMP" check-config

COMMIT_SHA="$(git -C "$ROOT" rev-parse HEAD)"
SHORT_SHA="$(git -C "$ROOT" rev-parse --short HEAD)"
BRANCH_NAME="$(git -C "$ROOT" rev-parse --abbrev-ref HEAD)"
PAYLOAD_FILE="$STAGING_TMP/payload.json"
RESP_FILE="$STAGING_TMP/resp.json"

echo "[verify-staging] Sending HMAC-SHA256 signed staging card to Feishu test group..."
STAGING_CARD_SECRET="$WEBHOOK_SECRET" \
STAGING_CARD_SERVICE="$SERVICE_NAME" \
STAGING_CARD_BRANCH="$BRANCH_NAME" \
STAGING_CARD_SHA="$SHORT_SHA" \
STAGING_PAYLOAD_FILE="$PAYLOAD_FILE" \
python3 - <<'PY'
import base64
import datetime
import hashlib
import hmac
import json
import os
import time

secret = os.environ.get("STAGING_CARD_SECRET", "")
service = os.environ["STAGING_CARD_SERVICE"]
branch = os.environ["STAGING_CARD_BRANCH"]
short_sha = os.environ["STAGING_CARD_SHA"]
out_path = os.environ["STAGING_PAYLOAD_FILE"]

tz_sh = datetime.timezone(datetime.timedelta(hours=8))
ts_str = datetime.datetime.now(tz_sh).strftime("%Y-%m-%d %H:%M:%S UTC+8")

payload = {
    "msg_type": "interactive",
    "card": {
        "config": {"wide_screen_mode": True},
        "header": {
            "title": {
                "tag": "plain_text",
                "content": f"[STAGING] {service} 验收通过",
            },
            "template": "turquoise",
        },
        "elements": [
            {
                "tag": "div",
                "text": {
                    "tag": "lark_md",
                    "content": (
                        f"**服务**：`{service}`\n"
                        f"**环境**：`APP_ENV=staging`（与生产配置、数据库及 NATS :4222 隔离）\n"
                        f"**分支 / 提交**：`{branch}` @ `{short_sha}`\n"
                        f"**时间**：{ts_str}\n"
                        f"**校验项**：`CGO_ENABLED=0` 编译 + `APP_ENV=staging check-config` + 签名飞书测试群发卡"
                    ),
                },
            }
        ],
    },
}

if secret:
    ts = str(int(time.time()))
    string_to_sign = f"{ts}\n{secret}".encode("utf-8")
    sign = base64.b64encode(
        hmac.new(string_to_sign, digestmod=hashlib.sha256).digest()
    ).decode("utf-8")
    payload["timestamp"] = ts
    payload["sign"] = sign

with open(out_path, "w", encoding="utf-8") as f:
    json.dump(payload, f, ensure_ascii=False)
os.chmod(out_path, 0o600)
PY

HTTP_STATUS="$(curl -sS --max-time 15 -o "$RESP_FILE" -w '%{http_code}' \
  -H 'Content-Type: application/json; charset=utf-8' \
  --data-binary "@$PAYLOAD_FILE" \
  "$WEBHOOK_URL")"

if [ "$HTTP_STATUS" != "200" ]; then
  echo "[verify-staging] ERROR: unexpected HTTP status $HTTP_STATUS" >&2
  exit 1
fi

STAGING_RESP_FILE="$RESP_FILE" STAGING_HTTP_STATUS="$HTTP_STATUS" python3 - <<'PY'
import json
import os
import sys

with open(os.environ["STAGING_RESP_FILE"], "r", encoding="utf-8") as f:
    data = json.load(f)

code = data.get("code", data.get("StatusCode"))
if code != 0:
    print(f"[verify-staging] ERROR: Feishu API returned non-zero code={code}", file=sys.stderr)
    sys.exit(1)

print(f"[verify-staging] OK: Feishu staging card delivered (HTTP {os.environ['STAGING_HTTP_STATUS']}, code={code})")
PY

mkdir -p "$STAMP_DIR"
printf '%s\n' "$COMMIT_SHA" > "$STAMP_FILE"
chmod 600 "$STAMP_FILE"
echo "[verify-staging] Recorded verified SHA $SHORT_SHA in var/.staging-verified-sha"
