"""Ponte Pub/Sub (Redis) -> clientes SSE conectados *a esta réplica*.

Cada réplica mantém UMA conexão de Pub/Sub (PSUBSCRIBE chat:room:*:events) e
distribui os eventos para as filas em memória dos clientes SSE locais. Assim o
número de conexões com o Redis não cresce com o número de clientes.
"""
import json
import logging
import queue
import threading
import time
from collections import defaultdict

import redis

from . import keys

log = logging.getLogger("chat.hub")
RESYNC = object()   # sentinela: "pode ter perdido eventos, refaça o replay"


class Hub:
    def __init__(self, url):
        self._url = url
        self._subs = defaultdict(set)
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None

    # -- ciclo de vida -------------------------------------------------------
    def start(self):
        if self._thread is None:
            self._thread = threading.Thread(target=self._loop, name="hub", daemon=True)
            self._thread.start()

    def stop(self):
        self._stop.set()

    # -- clientes locais -----------------------------------------------------
    def subscribe(self, room_id):
        q = queue.Queue(maxsize=1000)
        with self._lock:
            self._subs[room_id].add(q)
        return q

    def unsubscribe(self, room_id, q):
        with self._lock:
            self._subs[room_id].discard(q)
            if not self._subs[room_id]:
                del self._subs[room_id]

    def _deliver(self, q, item):
        try:
            q.put_nowait(item)
        except queue.Full:                      # cliente lento: força ressincronização
            with q.mutex:
                q.queue.clear()
            q.put_nowait(RESYNC)

    def _dispatch(self, room_id, event):
        with self._lock:
            targets = list(self._subs.get(room_id, ()))
        for q in targets:
            self._deliver(q, event)

    def _resync_all(self):
        with self._lock:
            targets = [q for qs in self._subs.values() for q in qs]
        for q in targets:
            self._deliver(q, RESYNC)

    # -- thread de escuta ----------------------------------------------------
    def _loop(self):
        while not self._stop.is_set():
            try:
                client = redis.Redis.from_url(self._url, decode_responses=True,
                                              health_check_interval=15)
                ps = client.pubsub(ignore_subscribe_messages=True)
                ps.psubscribe(keys.CHANNEL_PATTERN)
                log.info("hub: assinatura Pub/Sub ativa")
                # Ao (re)conectar, eventos podem ter passado: clientes refazem replay.
                self._resync_all()
                while not self._stop.is_set():
                    msg = ps.get_message(timeout=1.0)
                    if not msg or msg.get("type") != "pmessage":
                        continue
                    room_id = msg["channel"].split(":")[2]
                    try:
                        self._dispatch(room_id, json.loads(msg["data"]))
                    except ValueError:
                        log.warning("evento inválido ignorado: %r", msg["data"])
            except redis.RedisError as exc:
                log.warning("hub: Redis indisponível (%s); tentando de novo", exc)
                time.sleep(1.0)
