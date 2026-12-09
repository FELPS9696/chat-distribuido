"""Plataforma de chat em tempo real distribuída (Flask + Redis)."""
import logging
from types import SimpleNamespace

import redis
from flask import Flask

from . import scripts
from .config import Config
from .hub import Hub
from .reaper import Reaper


def create_app(cfg=None, start_background=True):
    cfg = cfg or Config.from_env()
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    client = redis.Redis.from_url(cfg.redis_url, decode_responses=True,
                                  socket_timeout=5, socket_connect_timeout=2,
                                  health_check_interval=30)
    st = SimpleNamespace(
        cfg=cfg,
        redis=client,
        send=client.register_script(scripts.SEND),
        delete=client.register_script(scripts.DELETE),
        heartbeat=client.register_script(scripts.HEARTBEAT),
        reap=client.register_script(scripts.REAP),
        hub=Hub(cfg.redis_url),
    )
    st.reaper = Reaper(client, st.reap, cfg.presence_ttl, cfg.reaper_interval)

    app = Flask(__name__)
    app.extensions["chat"] = st

    from .routes import bp
    app.register_blueprint(bp)

    @app.after_request
    def _served_by(resp):
        resp.headers["X-Served-By"] = cfg.instance   # útil p/ ver qual réplica respondeu
        return resp

    if start_background:
        st.hub.start()
        st.reaper.start()
    return app
