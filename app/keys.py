"""Nomes das chaves/canais no Redis (um único lugar para não divergir)."""

ROOMS_INDEX = "rooms"                      # ZSET  id -> timestamp de criação
CHANNEL_PATTERN = "chat:room:*:events"     # padrão assinado por cada réplica


def room(rid):        return f"room:{rid}"             # HASH  metadados
def seq(rid):         return f"room:{rid}:seq"         # contador de mensagens
def ev(rid):          return f"room:{rid}:ev"          # contador de eventos (id SSE)
def history(rid):     return f"room:{rid}:history"     # LIST  últimas N mensagens (JSON)
def presence(rid):    return f"room:{rid}:presence"    # ZSET  usuário -> último heartbeat
def idem(rid, key):   return f"idem:{rid}:{key}"       # STRING resposta da 1ª requisição
def channel(rid):     return f"chat:room:{rid}:events" # Pub/Sub da sala
