"""Fixtures: sobe DUAS réplicas da aplicação (dois servidores HTTP no mesmo
processo, cada um com seu próprio Hub/Reaper) apontando para o MESMO Redis.
Isso reproduz, em teste, o cenário do cluster: clientes em réplicas diferentes.

Requer um Redis acessível em TEST_REDIS_URL (padrão: redis://localhost:6379/15).
ATENÇÃO: o banco indicado é esvaziado (FLUSHDB) no início da sessão de testes.
"""
import json
import os
import threading
import time
import uuid

import pytest
import redis
import requests
from werkzeug.serving import make_server

from app import create_app
from app.config import Config

REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")
HISTORY = 100


class _Server:
    def __init__(self, app):
        self.srv = make_server("127.0.0.1", 0, app, threaded=True)
        self.url = f"http://127.0.0.1:{self.srv.server_port}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def stop(self):
        self.srv.shutdown()


@pytest.fixture(scope="session")
def redis_client():
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        r.ping()
    except redis.RedisError:
        pytest.skip(f"Redis indisponível em {REDIS_URL}")
    r.flushdb()
    return r


@pytest.fixture(scope="session")
def replicas(redis_client):
    servers = []
    for name in ("replica-a", "replica-b"):
        cfg = Config(redis_url=REDIS_URL, history_size=HISTORY, presence_ttl=2,
                     reaper_interval=0.5, sse_keepalive=1.0, instance=name)
        servers.append(_Server(create_app(cfg)))
    time.sleep(0.5)                          # tempo p/ os Hubs assinarem o Pub/Sub
    yield [s.url for s in servers]
    for s in servers:
        s.stop()


@pytest.fixture()
def A(replicas):
    return replicas[0]


@pytest.fixture()
def B(replicas):
    return replicas[1]


@pytest.fixture()
def room(A):
    return new_room(A)


def new_room(base, name="sala de teste"):
    r = requests.post(f"{base}/rooms", json={"name": name})
    assert r.status_code == 201, r.text
    return r.json()["id"]


def post_msg(base, rid, user, text, key=None):
    headers = {"Idempotency-Key": key} if key else {}
    return requests.post(f"{base}/rooms/{rid}/messages",
                         json={"user": user, "text": text}, headers=headers)


class SSEClient:
    """Cliente SSE mínimo (thread de leitura + lista de eventos recebidos)."""

    def __init__(self, url, headers=None):
        self.events, self._ev = [], {}
        self.resp = requests.get(url, stream=True, headers=headers or {}, timeout=(3, 30))
        assert self.resp.status_code == 200
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        try:
            for line in self.resp.iter_lines(chunk_size=1, decode_unicode=True):
                if line == "":
                    if "event" in self._ev:
                        self._ev["data"] = json.loads(self._ev.get("data", "null"))
                        self.events.append(self._ev)
                    self._ev = {}
                elif not line.startswith(":"):
                    k, _, v = line.partition(":")
                    self._ev[k] = v.lstrip(" ")
        except Exception:
            pass

    def of(self, event):
        return [e for e in self.events if e["event"] == event]

    def wait_for(self, pred, timeout=8):
        end = time.time() + timeout
        while time.time() < end:
            for e in list(self.events):
                if pred(e):
                    return e
            time.sleep(0.05)
        raise AssertionError(f"evento esperado não chegou; recebidos: {self.events}")

    def close(self):
        self.resp.close()
