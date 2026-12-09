"""Scripts Lua executados *dentro* do Redis.

Um script Lua é executado de forma atômica pelo Redis: nenhum outro comando
(de nenhuma réplica) é intercalado. Por isso "atribuir sequência + gravar no
histórico + publicar o evento" (e a checagem de idempotência) acontecem como
uma única operação indivisível. Também usamos o relógio do Redis (TIME), de modo
que todas as réplicas compartilham o mesmo relógio (sem clock skew entre Pods).
"""

# KEYS: 1=seq 2=ev 3=history 4=channel 5=idem
# ARGV: 1=user 2=text 3=history_size 4=body_hash ('' = sem Idempotency-Key)
#       5=idem_ttl 6=room_id
# Retorno: {status, mensagem_json}   status: 1=criada  0=repetição  2=conflito
SEND = """
if ARGV[4] ~= '' then
  local ex = redis.call('GET', KEYS[5])
  if ex then
    local rec = cjson.decode(ex)
    if rec.h ~= ARGV[4] then return {2, ''} end
    return {0, rec.m}
  end
end
local t = redis.call('TIME')
local ts = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local seq = redis.call('INCR', KEYS[1])
local rev = redis.call('INCR', KEYS[2])
local msg = cjson.encode({id=tostring(seq), seq=seq, rev=rev, room=ARGV[6],
                          user=ARGV[1], text=ARGV[2], ts=ts, deleted=false})
redis.call('RPUSH', KEYS[3], msg)
redis.call('LTRIM', KEYS[3], -tonumber(ARGV[3]), -1)
redis.call('PUBLISH', KEYS[4], '{"type":"message","id":' .. rev .. ',"data":' .. msg .. '}')
if ARGV[4] ~= '' then
  redis.call('SET', KEYS[5], cjson.encode({h=ARGV[4], m=msg}), 'EX', tonumber(ARGV[5]))
end
return {1, msg}
"""

# KEYS: 1=seq 2=ev 3=history 4=channel     ARGV: 1=msg_id 2=user
# Retorno: 0=não encontrada  1=já estava apagada  2=apagada agora  3=não é o autor
DELETE = """
local target = tonumber(ARGV[1])
if not target then return {0, ''} end
local last = tonumber(redis.call('GET', KEYS[1]) or '0')
local len = redis.call('LLEN', KEYS[3])
local first = last - len + 1
if target < first or target > last then return {0, ''} end
local raw = redis.call('LINDEX', KEYS[3], target - first)
local m = cjson.decode(raw)
if m.user ~= ARGV[2] then return {3, ''} end
if m.deleted then return {1, raw} end
local t = redis.call('TIME')
m.deleted = true
m.text = ''
m.deleted_at = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
m.rev = redis.call('INCR', KEYS[2])
local out = cjson.encode(m)
redis.call('LSET', KEYS[3], target - first, out)
redis.call('PUBLISH', KEYS[4], '{"type":"delete","id":' .. m.rev .. ',"data":' .. out .. '}')
return {2, out}
"""

# KEYS: 1=presence 2=channel    ARGV: 1=user
# Retorno: 1 se o usuário acabou de ficar online (publica "online"), 0 se só renovou.
HEARTBEAT = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local added = redis.call('ZADD', KEYS[1], now, ARGV[1])
if added == 1 then
  redis.call('PUBLISH', KEYS[2],
    cjson.encode({type='presence', data={user=ARGV[1], status='online'}}))
end
return added
"""

# KEYS: 1=presence 2=channel    ARGV: 1=ttl
# Várias réplicas rodam isto ao mesmo tempo, mas o ZREM só devolve 1 para quem
# de fato removeu o usuário => o evento "offline" é publicado uma única vez.
REAP = """
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[1]))
local gone = {}
for _, u in ipairs(expired) do
  if redis.call('ZREM', KEYS[1], u) == 1 then
    redis.call('PUBLISH', KEYS[2],
      cjson.encode({type='presence', data={user=u, status='offline'}}))
    gone[#gone + 1] = u
  end
end
return gone
"""
