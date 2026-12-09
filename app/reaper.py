"""Varredura em segundo plano que marca usuários sem heartbeat como offline.

Todas as réplicas executam esta thread. A exclusão no Redis (ZREM dentro do
script REAP) é atômica: só uma réplica "ganha" cada usuário e publica o evento.
"""
import logging
import threading

import redis

from . import keys

log = logging.getLogger("chat.reaper")


class Reaper:
    def __init__(self, client, reap_script, ttl, interval):
        self._r, self._reap, self._ttl, self._interval = client, reap_script, ttl, interval
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        if self._thread is None:
            self._thread = threading.Thread(target=self._loop, name="reaper", daemon=True)
            self._thread.start()

    def stop(self):
        self._stop.set()

    def run_once(self):
        for rid in self._r.zrange(keys.ROOMS_INDEX, 0, -1):
            self._reap(keys=[keys.presence(rid), keys.channel(rid)], args=[self._ttl])

    def _loop(self):
        while not self._stop.wait(self._interval):
            try:
                self.run_once()
            except redis.RedisError as exc:
                log.warning("reaper: Redis indisponível (%s)", exc)
