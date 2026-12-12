#!/usr/bin/env bash
# One-command setup for a new computer. Safe to re-run: every step skips
# work that is already done.
#
#   ./scripts/setup.sh
set -euo pipefail

cd "$(dirname "$0")/.."

CONNECT_URL="http://localhost:8084"
CONNECTOR_NAME="raw_data"
DBT_DIR="$HOME/.dbt"
KAFKA_KEY="rsa_key.p8"
DBT_KEY="$DBT_DIR/dbt_key.p8"

step() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
ok()   { printf '    \033[32m✓\033[0m %s\n' "$*"; }
die()  { printf '\033[31mError:\033[0m %s\n' "$*" >&2; exit 1; }

# Read a value from .env
env_get() { grep -E "^$1=" .env | head -1 | cut -d= -f2- || true; }

# Set KEY=VALUE in .env (replace the line, or append it)
env_set() {
  local key="$1" value="$2"
  if grep -qE "^$key=" .env; then
    awk -v k="$key" -v v="$value" 'BEGIN{FS=OFS="="} $1==k {print k "=" v; next} {print}' .env > .env.tmp
    mv .env.tmp .env
  else
    echo "$key=$value" >> .env
  fi
}

# Ask for a value if .env doesn't have it yet
env_prompt() {
  local key="$1" question="$2" secret="${3:-}" value
  if [[ -n "$(env_get "$key")" ]]; then ok "$key already set"; return; fi
  if [[ -n "$secret" ]]; then read -rsp "    $question: " value; echo
  else read -rp "    $question: " value; fi
  [[ -n "$value" ]] || die "$key can't be empty"
  env_set "$key" "$value"
}

# Private key file -> one line, no BEGIN/END (what Snowflake wants)
key_body() { grep -v "KEY-----" "$1" | tr -d '\n'; }

new_key_pair() {
  local private="$1"
  if [[ -f "$private" ]]; then ok "$private exists, reusing it"; return; fi
  openssl genrsa 2048 2>/dev/null | openssl pkcs8 -topk8 -inform PEM -out "$private" -nocrypt
  chmod 600 "$private"
  ok "created $private"
}

public_key_body() { openssl rsa -in "$1" -pubout 2>/dev/null | grep -v "KEY-----" | tr -d '\n'; }

# ---------------------------------------------------------------------------
step "1/6 Checking tools"
for tool in docker openssl curl; do
  command -v "$tool" >/dev/null || die "$tool is not installed"
done
docker info >/dev/null 2>&1 || die "can't reach Docker. Is Docker Desktop running? (WSL: enable WSL integration and add yourself to the docker group)"
ok "docker, openssl and curl found"

# ---------------------------------------------------------------------------
step "2/6 .env"
[[ -f .env ]] || { cp .env.example .env; ok "created .env from .env.example"; }
env_prompt ALPACA_KEY_ID     "Alpaca API key ID"
env_prompt ALPACA_SECRET_KEY "Alpaca secret key" secret
env_prompt SNOWFLAKE_URL     "Snowflake URL (e.g. ABCDEFG-XY12345.snowflakecomputing.com)"
SNOWFLAKE_URL="$(env_get SNOWFLAKE_URL)"
SNOWFLAKE_URL="${SNOWFLAKE_URL#https://}"
env_set SNOWFLAKE_URL "$SNOWFLAKE_URL"
SNOWFLAKE_ACCOUNT="${SNOWFLAKE_URL%%.snowflakecomputing.com*}"

# ---------------------------------------------------------------------------
step "3/6 Key pairs"
mkdir -p "$DBT_DIR"
new_key_pair "$KAFKA_KEY"
new_key_pair "$DBT_KEY"
env_set SNOWFLAKE_PRIVATE_KEY "$(key_body "$KAFKA_KEY")"
ok "SNOWFLAKE_PRIVATE_KEY written to .env"

# ---------------------------------------------------------------------------
step "4/6 Snowflake"
sed -e "s|{{KAFKA_PUBLIC_KEY}}|$(public_key_body "$KAFKA_KEY")|" \
    -e "s|{{DBT_PUBLIC_KEY}}|$(public_key_body "$DBT_KEY")|" \
    snowflake/setup.sql > snowflake/setup.generated.sql
ok "wrote snowflake/setup.generated.sql (contains your public keys)"
cat <<MSG
    Now, in Snowflake (https://app.snowflake.com):
      1. Open a new SQL worksheet as ACCOUNTADMIN
      2. Paste in $(pwd)/snowflake/setup.generated.sql
         (this exact file: it holds the keys made for THIS folder)
      3. Click "Run All" and check every statement succeeded
    Note: this replaces the public keys on KAFKA_USER_ANT and DBT_USER,
    so a pipeline set up elsewhere with other keys will stop connecting.
MSG
read -rp "    Press Enter once it has run... "

# ---------------------------------------------------------------------------
step "5/6 dbt profile"
if [[ -f "$DBT_DIR/profiles.yml" ]]; then
  ok "$DBT_DIR/profiles.yml exists, leaving it alone"
else
  cat > "$DBT_DIR/profiles.yml" <<YAML
jaffle_shop_1:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: $SNOWFLAKE_ACCOUNT
      user: DBT_USER
      role: DBT_ROLE
      private_key_path: "{{ env_var('DBT_KEY_PATH', '$DBT_KEY') }}"
      warehouse: ANTHROPIC
      database: ANTHROPIC_DATA
      schema: ANALYTICS
      threads: 4
YAML
  ok "created $DBT_DIR/profiles.yml"
fi

# ---------------------------------------------------------------------------
step "6/6 Starting containers and registering the connector"
docker compose up -d --build

printf '    waiting for Kafka Connect (it downloads the Snowflake plugin, ~1-2 min)'
for _ in $(seq 1 60); do
  if curl -sf "$CONNECT_URL/connectors" >/dev/null; then break; fi
  printf '.'; sleep 5
done
echo
curl -sf "$CONNECT_URL/connectors" >/dev/null || die "Kafka Connect didn't start. Check: docker logs kafka-connectors"

# PUT creates the connector, or updates it if it already exists
response="$(curl -s -w '\n%{http_code}' -X PUT -H "Content-Type: application/json" \
  --data @raw_connector_config.json \
  "$CONNECT_URL/connectors/$CONNECTOR_NAME/config")"
code="${response##*$'\n'}"
[[ "$code" == 2* ]] || die "registering the connector failed (HTTP $code): ${response%$'\n'*}"
ok "connector '$CONNECTOR_NAME' registered"

# Registering only validates the config: check the connector really runs
sleep 10
status="$(curl -s "$CONNECT_URL/connectors/$CONNECTOR_NAME/status")"
if [[ "$status" == *'"state":"RUNNING"'* && "$status" != *FAILED* ]]; then
  ok "connector is RUNNING"
else
  die "connector is not running: $status"
fi

AIRFLOW_PW="$(docker exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated 2>/dev/null || echo '(not ready yet, run: docker logs airflow 2>&1 | grep -i password)')"

cat <<MSG

Done!
  Dashboard:   http://localhost:8501
  Airflow:     http://localhost:8090   user: admin   password: $AIRFLOW_PW
               (turn on the dbt_ant_candles DAG, it starts paused)
MSG
