import hashlib
import json
import queue
import uuid
from pathlib import Path

import redis
from flask import Blueprint, Response, current_app, jsonify, request, send_file, stream_with_context

from . import keys
from .hub import RESYNC

bp = Blueprint("api", __name__)

MAX_ROOM_NAME, MAX_USER, MAX_TEXT = 60, 32, 2000


# --------------------------------------------------------------------------- helpers
def st():
    return current_app.extensions["chat"]


def err(status, message):
    return jsonify(error=message), status


def room_exists(rid):
    return bool(st().redis.exists(keys.room(rid)))


def parse_json_object():
    data = request.get_json(silent=True)
    return data if isinstance(data, dict) else None


def clean_user(value):
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value if 1 <= len(value) <= MAX_USER else None


def redis_now(r):
    sec, micro = r.time()
    return sec + micro / 1_000_000


def online_users(rid):
    """Usuários com heartbeat dentro do TTL (mesmo que o reaper ainda não tenha passado)."""
    s = st()
    cutoff = redis_now(s.redis) - s.cfg.presence_ttl
    return sorted(s.redis.zrangebyscore(keys.presence(rid), cutoff, "+inf"))


def sse_format(event):
    out = ""
    if event.get("id") is not None:
        out += f"id: {event['id']}\n"
    out += f"event: {event['type']}\n"
    out += "data: " + json.dumps(event["data"], ensure_ascii=False, separators=(",", ":")) + "\n\n"
    return out


def replay_events(rid, after):
    """Eventos de mensagem/exclusão com id > after, reconstruídos do histórico.

    Cada entrada do histórico guarda `rev` = id do último evento que a modificou
    (criação ou exclusão). Mensagem apagada vira evento `delete` (tombstone).
    """
    raw = st().redis.lrange(keys.history(rid), 0, -1)
    msgs = [json.loads(x) for x in raw]
    msgs = sorted((m for m in msgs if m["rev"] > after), key=lambda m: m["rev"])
    return [{"type": "delete" if m["deleted"] else "message", "id": m["rev"], "data": m}
            for m in msgs]


def presence_snapshot(rid):
    return {"type": "presence",
            "data": {"snapshot": True, "users": online_users(rid), "instance": st().cfg.instance}}


# --------------------------------------------------------------------------- infra
@bp.get("/")
def index():
    return send_file(Path(__file__).parent / "static" / "index.html")


@bp.get("/healthz")
def healthz():                      # liveness: o processo responde (não depende do Redis)
    return jsonify(status="ok")


@bp.get("/readyz")
def readyz():                       # readiness: só recebe tráfego se alcança o Redis
    try:
        st().redis.ping()
    except redis.RedisError:
        return err(503, "redis indisponível")
    return jsonify(status="ready", instance=st().cfg.instance)


@bp.get("/info")
def info():
    c = st().cfg
    return jsonify(instance=c.instance, history_size=c.history_size,
                   presence_ttl=c.presence_ttl)


# --------------------------------------------------------------------------- salas
@bp.post("/rooms")
def create_room():
    data = parse_json_object() or {}
    name = str(data.get("name", "")).strip()
    if not 1 <= len(name) <= MAX_ROOM_NAME:
        return err(400, f"'name' é obrigatório (1 a {MAX_ROOM_NAME} caracteres)")
    r = st().redis
    rid = uuid.uuid4().hex[:8]
    created_at = int(redis_now(r) * 1000)
    room = {"id": rid, "name": name, "created_at": created_at}
    pipe = r.pipeline(transaction=True)
    pipe.hset(keys.room(rid), mapping=room)
    pipe.zadd(keys.ROOMS_INDEX, {rid: created_at})
    pipe.execute()
    resp = jsonify(room)
    resp.status_code = 201
    resp.headers["Location"] = f"/rooms/{rid}"
    return resp


@bp.get("/rooms")
def list_rooms():
    r = st().redis
    ids = r.zrange(keys.ROOMS_INDEX, 0, -1)
    pipe = r.pipeline(transaction=False)
    for rid in ids:
        pipe.hgetall(keys.room(rid))
    rooms = [x for x in pipe.execute() if x]
    for room in rooms:
        room["created_at"] = int(room["created_at"])
    return jsonify(rooms=rooms)


# --------------------------------------------------------------------------- mensagens
@bp.post("/rooms/<rid>/messages")
def send_message(rid):
    s = st()
    if not room_exists(rid):
        return err(404, "sala não encontrada")
    data = parse_json_object()
    if data is None:
        return err(400, "corpo JSON inválido")
    user, text = clean_user(data.get("user")), data.get("text")
    if user is None:
        return err(400, f"'user' é obrigatório (1 a {MAX_USER} caracteres)")
    if not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT:
        return err(400, f"'text' é obrigatório (1 a {MAX_TEXT} caracteres)")

    idem_key = request.headers.get("Idempotency-Key", "").strip()
    if len(idem_key) > 128:
        return err(400, "Idempotency-Key muito longa (máx. 128)")
    body_hash = ""
    if idem_key:
        canonical = json.dumps({"user": user, "text": text}, sort_keys=True, ensure_ascii=False)
        body_hash = hashlib.sha256(canonical.encode()).hexdigest()

    status, raw = s.send(
        keys=[keys.seq(rid), keys.ev(rid), keys.history(rid), keys.channel(rid),
              keys.idem(rid, idem_key or "-")],
        args=[user, text, s.cfg.history_size, body_hash, s.cfg.idempotency_ttl, rid])

    if status == 2:
        return err(422, "Idempotency-Key já usada com um corpo diferente")
    resp = Response(raw, mimetype="application/json")
    if status == 1:
        resp.status_code = 201
    else:                                   # repetição: mesma mensagem, nada novo criado
        resp.status_code = 200
        resp.headers["Idempotent-Replayed"] = "true"
    return resp


@bp.get("/rooms/<rid>/messages")
def get_messages(rid):
    s = st()
    if not room_exists(rid):
        return err(404, "sala não encontrada")
    try:
        after = int(request.args.get("after_seq", 0))
        limit = min(max(int(request.args.get("limit", 100)), 1), 1000)
    except ValueError:
        return err(400, "'after_seq' e 'limit' devem ser inteiros")
    pipe = s.redis.pipeline(transaction=True)     # leitura consistente (MULTI/EXEC)
    pipe.get(keys.seq(rid))
    pipe.lrange(keys.history(rid), 0, -1)
    last, raw = pipe.execute()
    msgs = [json.loads(x) for x in raw]
    msgs = [m for m in msgs if m["seq"] > after][:limit]
    return jsonify(messages=msgs, last_seq=int(last or 0))


@bp.delete("/rooms/<rid>/messages/<msg_id>")
def delete_message(rid, msg_id):
    s = st()
    if not room_exists(rid):
        return err(404, "sala não encontrada")
    body = parse_json_object() or {}
    user = clean_user(request.args.get("user") or request.headers.get("X-User") or body.get("user"))
    if user is None:
        return err(400, "informe o usuário (?user=, cabeçalho X-User ou corpo JSON)")
    code, raw = s.delete(
        keys=[keys.seq(rid), keys.ev(rid), keys.history(rid), keys.channel(rid)],
        args=[msg_id, user])
    if code == 0:
        return err(404, "mensagem não encontrada (ou já saiu do histórico)")
    if code == 3:
        return err(403, "apenas o autor pode excluir a própria mensagem")
    return Response(raw, mimetype="application/json")     # 2 = apagada agora, 1 = já estava


# --------------------------------------------------------------------------- presença
@bp.post("/rooms/<rid>/heartbeat")
def heartbeat(rid):
    s = st()
    if not room_exists(rid):
        return err(404, "sala não encontrada")
    user = clean_user((parse_json_object() or {}).get("user"))
    if user is None:
        return err(400, f"'user' é obrigatório (1 a {MAX_USER} caracteres)")
    s.heartbeat(keys=[keys.presence(rid), keys.channel(rid)], args=[user])
    return jsonify(ok=True, user=user, ttl=s.cfg.presence_ttl)


@bp.get("/rooms/<rid>/presence")
def presence(rid):
    if not room_exists(rid):
        return err(404, "sala não encontrada")
    return jsonify(users=online_users(rid))


# --------------------------------------------------------------------------- SSE
@bp.get("/rooms/<rid>/events")
def events(rid):
    s = st()
    if not room_exists(rid):
        return err(404, "sala não encontrada")
    raw = request.headers.get("Last-Event-ID") or request.args.get("after_seq") or "0"
    try:
        last = max(int(raw), 0)
    except ValueError:
        last = 0

    def stream(last):
        q = s.hub.subscribe(rid)         # 1º assina localmente, 2º lê o histórico:
        try:                             # nenhum evento cai no intervalo entre os dois
            yield "retry: 3000\n\n"
            while True:
                try:
                    for ev in replay_events(rid, last):
                        last = max(last, ev["id"])
                        yield sse_format(ev)
                    yield sse_format(presence_snapshot(rid))
                except redis.RedisError:
                    return               # o navegador reconecta sozinho (Last-Event-ID)
                # loop ao vivo; volta ao topo apenas se for preciso ressincronizar
                resync = False
                while not resync:
                    try:
                        ev = q.get(timeout=s.cfg.sse_keepalive)
                    except queue.Empty:
                        yield ": keep-alive\n\n"
                        continue
                    if ev is RESYNC:
                        resync = True
                    elif ev["type"] == "presence":
                        yield sse_format(ev)
                    elif ev["id"] > last:                 # descarta duplicados
                        last = ev["id"]
                        yield sse_format(ev)
        finally:
            s.hub.unsubscribe(rid, q)

    return Response(stream_with_context(stream(last)), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
