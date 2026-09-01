#!/usr/bin/env bash
# Lê as variáveis do .env, gera o SQL final (substituindo ${MSSQL_DATABASE})
# e executa dentro do container do SQL Server.

set -euo pipefail
cd "$(dirname "$0")/.."

if [ ! -f .env ]; then
  echo "Arquivo .env não encontrado. Copie .env.example para .env primeiro."
  exit 1
fi

set -a
source .env
set +a

envsubst < scripts/database.sql.template > scripts/database.sql

echo "Executando script de inicialização no banco ${MSSQL_DATABASE}..."

docker exec -i sqlserver //opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P "${MSSQL_SA_PASSWORD}" -C \
  < scripts/database.sql

echo "Banco e tabelas criados com sucesso."