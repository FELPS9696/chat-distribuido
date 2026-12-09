"""Configuração da aplicação (lida de variáveis de ambiente / ConfigMap)."""
import os
import socket
from dataclasses import dataclass


def _env(name, default, cast=str):
    value = os.environ.get(name)
    return cast(value) if value not in (None, "") else default


@dataclass(frozen=True)
class Config:
    redis_url: str = "redis://localhost:6379/0"
    history_size: int = 200          # mensagens mantidas por sala (tamanho fixo)
    presence_ttl: int = 30           # segundos sem heartbeat => offline
    reaper_interval: float = 5.0     # periodicidade da varredura de presença
    idempotency_ttl: int = 86400     # TTL das chaves de idempotência (s)
    sse_keepalive: float = 15.0      # comentário ": keep-alive" no SSE (s)
    instance: str = "local"          # nome da réplica (Pod) – só informativo

    @classmethod
    def from_env(cls):
        return cls(
            redis_url=_env("REDIS_URL", cls.redis_url),
            history_size=_env("HISTORY_SIZE", cls.history_size, int),
            presence_ttl=_env("PRESENCE_TTL", cls.presence_ttl, int),
            reaper_interval=_env("REAPER_INTERVAL", cls.reaper_interval, float),
            idempotency_ttl=_env("IDEMPOTENCY_TTL", cls.idempotency_ttl, int),
            sse_keepalive=_env("SSE_KEEPALIVE", cls.sse_keepalive, float),
            instance=_env("INSTANCE", socket.gethostname()),
        )
