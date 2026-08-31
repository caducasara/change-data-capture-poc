#!/usr/bin/env bash
# Lê as variáveis do .env, gera o JSON final do conector
# (substituindo os placeholders ${VAR}) e registra no Kafka Connect.

set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
  echo "Arquivo .env não encontrado. Copie .env.example para .env primeiro."
  exit 1
fi

# Carrega as variáveis do .env no ambiente do shell
set -a
source .env
set +a

# Gera o JSON final substituindo ${VAR} pelos valores do .env
envsubst < connector/sqlserver-connector.json.template > connector/sqlserver-connector.json

echo "Registrando conector ${DEBEZIUM_CONNECTOR_NAME}..."

curl -s -X POST "http://localhost:${CONNECT_PORT}/connectors" \
  -H "Content-Type: application/json" \
  -d @connector/sqlserver-connector.json

echo ""
echo "Feito. Verifique o status com:"
echo "curl http://localhost:${CONNECT_PORT}/connectors/${DEBEZIUM_CONNECTOR_NAME}/status"