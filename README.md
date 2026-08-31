# POC: Debezium + Kafka + SQL Server + Docker (Padrão Outbox)

## 1. O que estamos construindo e por quê

O objetivo dessa POC é entender o **Change Data Capture (CDC)** com Debezium usando o
**padrão Transactional Outbox**, que é o jeito mais comum de usar Debezium no dia a dia.

O problema que o Outbox resolve: se sua aplicação grava algo no banco e, em seguida,
tenta publicar um evento no Kafka em duas operações separadas, existe o risco de uma
das duas falhar (grava no banco mas cai antes de publicar no Kafka, ou vice-versa).

A solução: a aplicação grava o registro de negócio **e** o "evento a ser publicado"
(na tabela `out_box_user`) **na mesma transação SQL**. Depois, o Debezium lê o log de
transações do SQL Server (CDC) e publica automaticamente no Kafka o que foi inserido
na tabela outbox. Ou seja: a aplicação nunca fala com o Kafka diretamente.

```
Aplicação  --(transação única)-->  [user] + [out_box_user]
                                          |
                                   SQL Server transaction log (CDC)
                                          |
                                     Debezium (Kafka Connect)
                                          |
                                        Kafka topic: poc.dbo.out_box_user
```

## 2. Estrutura do projeto

```
change-data-capture-poc/
├── docker/
    └── connect.yml
    └── database.yml
    └── kafka-ui.yml
    └── kafka.yml
├── scripts/
│   └── database.sql
├── connector/
│   └── sqlserver-connector.json.template
├── docker-compose.yml
└── README.md
```

## 3. Pré-requisitos

- Docker e Docker Compose instalados
- Pelo menos 4GB de RAM livres (SQL Server + Kafka + Zookeeper + Connect consomem bastante)
- Um cliente para rodar SQL (Azure Data Studio, DBeaver, ou o próprio `sqlcmd` via container)

## 4. Passo 1 — Subir os containers

Na raiz do projeto:

```bash
docker compose up -d
```

Isso sobe 5 containers:

| Container   | Papel |
|-------------|-------|
| `sqlserver` | Banco de dados de origem |
| `zookeeper` | Coordenação do cluster Kafka |
| `kafka`     | O broker Kafka em si |
| `connect`   | Kafka Connect com o plugin do Debezium já instalado |
| `kafka-ui`  | Interface web para ver tópicos e mensagens (http://localhost:8080) |

Espere ~30-60 segundos para o SQL Server terminar de iniciar antes do próximo passo.
Verifique com:

```bash
docker logs sqlserver --tail 20
```

## 5. Passo 2 — Criar o banco, as tabelas e habilitar o CDC

O CDC do SQL Server precisa ser habilitado explicitamente (banco + tabela), por isso
não dá pra só "criar a tabela" — é um passo separado e importante.

Execute o script `init-scripts/01-init.sql` dentro do container:

```bash
docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P 'YourStrong!Passw0rd' -C \
  < init-scripts/01-init.sql
```

> Se seu container usar uma versão mais antiga da imagem, o caminho pode ser
> `/opt/mssql-tools/bin/sqlcmd` (sem o `18`) e sem a flag `-C`.

O script faz, em ordem:
1. `CREATE DATABASE PocDebezium`
2. `EXEC sys.sp_cdc_enable_db` — liga o CDC no banco
3. Cria a tabela `user` (id, nome, sobrenome, email, celular)
4. Cria a tabela `out_box_user` (id, id_user, payload, status)
5. `EXEC sys.sp_cdc_enable_table` — liga o CDC **só** na tabela `out_box_user`,
   que é a única que precisamos capturar

## 6. Passo 3 — Registrar o conector Debezium

Com o Kafka Connect rodando (container `connect`), registramos o conector via REST API:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector/sqlserver-outbox-connector.json
```

Verifique se ficou no status `RUNNING`:

```bash
curl http://localhost:8083/connectors/sqlserver-outbox-connector/status
```

O que essa configuração faz, campo a campo:
- `database.hostname/port/user/password` — como o Debezium se conecta ao SQL Server
- `database.names` + `topic.prefix` — nome lógico do banco e prefixo usado nos tópicos Kafka
- `table.include.list: dbo.out_box_user` — captura **somente** essa tabela
- `schema.history.internal.kafka.*` — o Debezium usa um tópico interno para guardar o
  histórico de schema da tabela (necessário para reconstruir os eventos corretamente)

O Debezium vai criar automaticamente o tópico Kafka `poc.dbo.out_box_user`
(padrão: `<topic.prefix>.<schema>.<tabela>`).

## 7. Passo 4 — Testar: inserir dados e ver o evento chegar no Kafka

Insira um usuário e, na mesma "transação lógica", um registro na tabela outbox
simulando o que sua aplicação faria:

```sql
USE PocDebezium;

INSERT INTO dbo.[user] (nome, sobrenome, email, celular)
VALUES ('João', 'Silva', 'joao@teste.com', '51999999999');

INSERT INTO dbo.out_box_user (id_user, payload, status)
VALUES (
  SCOPE_IDENTITY(),
  '{"evento":"USUARIO_CRIADO","id":1,"nome":"João","sobrenome":"Silva","email":"joao@teste.com"}',
  'PENDING'
);
```

Agora consuma o tópico Kafka para ver o evento chegando:

```bash
docker exec -it kafka /kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic poc.dbo.out_box_user \
  --from-beginning
```

Você verá um JSON grande do Debezium contendo `before`, `after`, `source` e `op`
(operação: `c` de create, `u` de update, `d` de delete). O campo `after.payload`
é exatamente o JSON que você inseriu na coluna `payload`.

Também dá pra visualizar tudo isso de forma mais amigável no Kafka UI:
**http://localhost:8080**

## 8. Passo 5 — Entendendo o que aconteceu

1. Você inseriu uma linha em `out_box_user`
2. O SQL Server registrou isso no transaction log
3. O job de captura do CDC (SQL Server Agent) leu esse log e populou a tabela de
   mudanças interna do CDC
4. O Debezium (rodando dentro do container `connect`) lê essa tabela de mudanças
   periodicamente
5. Para cada mudança, ele monta um evento e publica no tópico Kafka correspondente

Nenhuma linha de código de aplicação foi necessária para publicar no Kafka — isso é
o ponto central do Debezium: capturar mudanças "de fora", sem a aplicação precisar
saber que o Kafka existe.

## 9. Próximos passos (para você evoluir a POC)

- **Outbox Event Router SMT**: o Debezium tem uma transformação pronta
  (`io.debezium.transforms.outbox.EventRouter`) que redireciona o payload da tabela
  outbox para um tópico com o nome do agregado, e usa o `payload` como o próprio
  corpo da mensagem (em vez do envelope completo do Debezium). É o próximo passo
  natural depois de entender o fluxo básico.
- **Filtrar apenas eventos `PENDING`**: hoje qualquer INSERT na tabela é capturado;
  em um cenário real você normalmente só insere na outbox quando quer publicar.
- **Consumidor real**: escrever um pequeno consumer (Java/Node/Python) que lê o
  tópico e processa o evento, simulando um serviço consumidor de verdade.
- **Testar UPDATE/DELETE**: veja como o Debezium representa cada tipo de operação.
- **Snapshot inicial**: se a tabela já tiver dados quando o conector for criado, o
  Debezium faz um "snapshot" inicial — vale observar esse comportamento também.

## 10. Comandos úteis

```bash
# Ver status de todos os containers
docker compose ps

# Ver logs do Debezium/Connect (útil pra debugar erro de conector)
docker logs connect -f

# Remover o conector
curl -X DELETE http://localhost:8083/connectors/sqlserver-outbox-connector

# Derrubar tudo (mantendo volume do banco)
docker compose down

# Derrubar tudo e apagar os dados do banco também
docker compose down -v
```