# Chat em tempo real distribuído (Flask + Redis + Docker + Kubernetes)

Projeto final de Sistemas Distribuídos. Uma mensagem enviada a uma réplica do Flask chega,
em tempo real (SSE), aos usuários conectados a **qualquer outra réplica**, porque todo o
estado compartilhado (salas, sequência, histórico, presença, idempotência) e o Pub/Sub
vivem em **um único Redis**.

```
Clientes (navegador / curl)
          |
   Service "chat" (NodePort 30080 -> :5000)
      /          \
 Pod chat-1     Pod chat-2  ...  (Deployment + HPA, 2–6 réplicas)
      \          /
   Service "redis" (:6379)
          |
      Pod redis   (Deployment próprio – NÃO é sidecar)
```

## Versões usadas

| Componente | Versão |
|---|---|
| Python | 3.12 (imagem `python:3.12-slim`) |
| Flask / redis-py / gunicorn | 3.0.3 / 5.0.8 / 22.0.0 (ver `requirements.txt`) |
| Redis | 7.2 (`redis:7.2-alpine`) |
| Docker / kind / kubectl / Kubernetes | **preencher** com `docker --version`, `kind version`, `kubectl version` |

## Como rodar

### 1. Local, sem Kubernetes (duas cópias do Flask, mesmo Redis)

```bash
docker compose up --build          # redis + app1 (:5001) + app2 (:5002)
./scripts/demo.sh http://127.0.0.1:5001 http://127.0.0.1:5002
```
Interface web: abra `http://127.0.0.1:5001` e `http://127.0.0.1:5002` em duas abas, com
nomes diferentes, na mesma sala. (Sem Docker: `docker run -d -p 6379:6379 redis:7.2-alpine`,
`pip install -r requirements.txt`, `./scripts/run-local.sh`.)

### 2. Kubernetes (kind)

```bash
./scripts/deploy-k8s.sh            # cluster kind (1 control-plane + 2 workers), imagem, metrics-server, manifestos
./scripts/demo.sh http://127.0.0.1:8080
kubectl get pods -o wide           # 2+ Pods chat em nós diferentes, 1 Pod redis
kubectl get hpa chat
```
Interface: `http://127.0.0.1:8080` (o selo "réplica: …" no topo mostra o Pod que atende o
seu stream SSE; abra em duas abas/janelas para ver Pods diferentes).

**Por que kind:** roda o cluster dentro de contêineres Docker (sem VM), permite vários nós
(2 workers => os Pods são realmente espalhados entre nós), sobe em ~1 min, é gratuito e
reproduzível por qualquer pessoa da dupla/professor com Docker.

### 3. Testes automatizados

```bash
docker run -d --rm -p 6379:6379 redis:7.2-alpine
pip install -r requirements-dev.txt
pytest                              # usa o DB 15 do Redis (é esvaziado!). Outro Redis: TEST_REDIS_URL=...
```
Os testes sobem **duas réplicas** da aplicação (dois servidores HTTP, cada um com seu Hub
e Reaper) no mesmo Redis, então tudo é verificado entre réplicas diferentes:

| Arquivo | O que verifica |
|---|---|
| `test_api.py` | criar/listar salas, enviar, `after_seq`, histórico de tamanho fixo, exclusão lógica só pelo autor, presença, probes |
| `test_idempotency.py` | mesma chave → mesma mensagem (200), corpo diferente → 422, 20 requisições concorrentes com a mesma chave → 1 única mensagem |
| `test_load.py` | 400 envios em paralelo (40 threads) nas 2 réplicas: todas 201, sequências 1..N sem lacunas/duplicatas, `last_seq` == nº de 201, histórico armazenado = últimas `HISTORY_SIZE` contíguas; e carga com retentativas idempotentes |
| `test_realtime.py` | mensagem A→B via SSE, exclusão propagada e reenviada no replay (`Last-Event-ID`), `after_seq`, `offline` emitido **uma única vez** com 2 réplicas varrendo |

## Rotas

| Método | Rota | Descrição |
|---|---|---|
| POST | `/rooms` `{name}` | cria sala (id curto de 8 hex) |
| GET | `/rooms` | lista salas |
| POST | `/rooms/{id}/messages` `{user,text}` | envia (aceita `Idempotency-Key`); 201 criada, 200 repetição, 422 conflito |
| GET | `/rooms/{id}/messages?after_seq=N&limit=M` | histórico (sequência > N) |
| DELETE | `/rooms/{id}/messages/{msg_id}?user=nome` | tombstone; só o autor (403 caso contrário) |
| POST | `/rooms/{id}/heartbeat` `{user}` | presença |
| GET | `/rooms/{id}/presence` | usuários online |
| GET | `/rooms/{id}/events` | stream SSE (`?after_seq=N` ou `Last-Event-ID`) |
| GET | `/healthz`, `/readyz`, `/info`, `/` | liveness, readiness, info, interface web |

## Decisões de projeto

### Modelo de dados no Redis
| Chave | Tipo | Uso |
|---|---|---|
| `rooms` | ZSET | índice de salas (score = criação) |
| `room:{id}` | HASH | metadados da sala |
| `room:{id}:seq` | string (contador) | **sequência da mensagem** (contígua: 1, 2, 3…) |
| `room:{id}:ev` | string (contador) | **id do evento SSE** (ver abaixo) |
| `room:{id}:history` | LIST | últimas `HISTORY_SIZE` mensagens (JSON); `LTRIM` descarta as mais antigas |
| `room:{id}:presence` | ZSET | usuário → timestamp do último heartbeat |
| `idem:{id}:{chave}` | string + TTL | hash do corpo + mensagem da 1ª requisição |
| canal `chat:room:{id}:events` | Pub/Sub | eventos `message`, `delete`, `presence` |

### Atomicidade no envio (Lua em vez de MULTI/EXEC)
`INCR seq` + `RPUSH/LTRIM` + `PUBLISH` rodam em **um script Lua** (`app/scripts.py`). O Redis
executa um script sem intercalar outros comandos, então: (1) a sequência é atribuída e a
mensagem entra no histórico na mesma ordem, mesmo com envios simultâneos; (2) nunca existe
evento publicado sem a mensagem no histórico, nem o contrário. Escolhemos Lua porque
MULTI/EXEC não permite *ler e decidir* no meio da transação (precisamos da sequência
devolvida pelo `INCR` para montar a mensagem, e checar a idempotência antes). O script usa
`TIME` do Redis para timestamps: todas as réplicas compartilham o mesmo relógio.

### SSE e ids de evento
O enunciado sugere `id:` = número de sequência. Como a **exclusão precisa entrar no replay**
(quem estava desconectado deve descobrir que uma mensagem antiga foi apagada) e a sequência
das mensagens deve continuar contígua, há dois contadores:
- `seq` — posição da mensagem na sala (contígua; é o que `after_seq` do REST usa);
- `rev` — contador de eventos da sala; criação **e** exclusão consomem um `rev`. É o `id:` do SSE.

Sem exclusões, `rev == seq`. Cada mensagem guarda o `rev` do último evento que a alterou, e o
replay (`Last-Event-ID` ou `?after_seq=` no SSE) reenvia tudo com `rev > N`, em ordem: mensagens
normais como `message` e tombstones como `delete`. O cliente descarta ids já vistos e posiciona
cada mensagem pela `seq` (a UI faz isso). Eventos de presença não têm `id` (não entram no replay;
a cada conexão o servidor envia um *snapshot* de presença).

Fluxo por réplica: cada réplica tem **uma** assinatura `PSUBSCRIBE chat:room:*:events` (`app/hub.py`)
e distribui para filas em memória dos seus clientes SSE. Ao abrir um stream, a réplica **primeiro
registra a fila local e só depois lê o histórico**, assim nenhum evento se perde entre as duas etapas
(duplicatas são filtradas pelo id). Se a conexão Pub/Sub com o Redis cair, o Hub reconecta e manda
`RESYNC` a todos os clientes, que refazem o replay a partir do último id.

### Exclusão (tombstone)
Script Lua localiza a mensagem pela posição (`seq - primeira_seq_do_histórico`), confere o autor,
troca por `{deleted:true, text:""}` com `LSET` (mantém a posição) e publica `delete`. Repetir a
exclusão é idempotente (200, sem novo evento).

### Presença
ZSET com score = último heartbeat (cliente envia a cada 10 s; TTL 30 s). Todas as réplicas rodam a
varredura (`app/reaper.py`) chamando o script `REAP`: o `ZREM` só retorna 1 para **uma** réplica por
usuário, e essa mesma execução atômica publica `offline`. Sem lock distribuído. O evento `online` só
sai quando o `ZADD` cria o membro (primeiro heartbeat ou volta depois de offline).

### Idempotência
`Idempotency-Key` (≤128 caracteres) vale por sala; TTL = `IDEMPOTENCY_TTL` (24 h). A checagem e a
criação ocorrem no mesmo script Lua, o que substitui o `SET NX`: requisições concorrentes com a mesma
chave são serializadas pelo Redis (uma cria, as demais recebem a mesma mensagem). Corpo diferente
(hash de `user`+`text`) → 422.

### Kubernetes
`k8s/`: `configmap.yaml` (REDIS_URL, tamanho do histórico, TTLs), `redis.yaml` (Deployment + Service,
Pod próprio), `app.yaml` (Deployment `chat` com 2 réplicas, readiness `/readyz`, liveness `/healthz`,
requests/limits, Service NodePort), `hpa.yaml` (HPA v2 por CPU 60 %, 2–6 réplicas; aplicado por
`deploy-k8s.sh`, que instala o metrics-server). A aplicação acessa o Redis pelo DNS do Service
(`redis://redis:6379/0`). Readiness depende do Redis (Pod sem Redis sai do Service); liveness **não**
depende (um Redis fora do ar não deve causar reinício em cascata dos Pods Flask).

Para ver o HPA reagir (opcional):
```bash
kubectl run load --rm -it --image=busybox:1.36 --restart=Never -- \
  /bin/sh -c 'while true; do wget -q -O- http://chat/rooms >/dev/null; done'
kubectl get hpa chat -w
```

### Tolerância a falhas do Redis (ponto único de falha, assumido)
Usamos **um** Redis (sem Sentinel), conforme a opção permitida no enunciado. Comportamento esperado
numa queda do Pod do Redis:
- `/readyz` passa a 503 e os Pods saem do Service; as APIs falham com erro até o Redis voltar;
- conexões SSE abertas continuam, mas sem eventos novos; os Hubs reconectam sozinhos (retry 1 s) e,
  ao reconectar, forçam `RESYNC` (replay a partir do último id);
- o Deployment recria o Pod; com `--appendonly yes` os dados sobrevivem a reinício do **contêiner**,
  mas o volume é `emptyDir`, então se o **Pod** for recriado o estado se perde (para persistir de
  verdade seria necessário um PVC ou StatefulSet). Evolução natural: Redis com réplica + Sentinel.

### Limitações conhecidas
- Gunicorn `gthread` com 200 threads: cada stream SSE ocupa uma thread (≈200 usuários por Pod; o HPA
  adiciona Pods). Uma versão assíncrona (gevent/ASGI) escalaria mais por Pod.
- O HPA por CPU reage mal a carga dominada por conexões ociosas (SSE); serve para o requisito, mas o
  ideal seria escalar por nº de conexões.
- A identidade é só um nome (sem autenticação), como pede o enunciado; o autor é comparado por nome.
- A varredura de presença percorre todas as salas a cada `REAPER_INTERVAL`; para muitas salas, manter
  um conjunto de "salas com usuários online".
- Mensagens que já saíram do histórico (limite) não podem ser reenviadas no replay.

## Estrutura

```
app/            __init__ (fábrica), routes, scripts (Lua), hub (Pub/Sub→SSE), reaper, keys, config, static/index.html
k8s/            configmap, redis, app (Deployment+Service), hpa, kind-config
scripts/        demo.sh, deploy-k8s.sh, run-local.sh
tests/          conftest (2 réplicas) + test_api / test_idempotency / test_load / test_realtime
Dockerfile  docker-compose.yml  requirements*.txt  wsgi.py
```
