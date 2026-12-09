import time

import requests

from tests.conftest import SSEClient, post_msg


def test_mensagem_chega_na_outra_replica(A, B, room):
    sse_b = SSEClient(f"{B}/rooms/{room}/events")
    try:
        sse_b.wait_for(lambda e: e["event"] == "presence")          # conectado
        m = post_msg(A, room, "ana", "olá da réplica A").json()
        ev = sse_b.wait_for(lambda e: e["event"] == "message")
        assert ev["data"]["text"] == "olá da réplica A"
        assert int(ev["id"]) == ev["data"]["rev"] and ev["data"]["seq"] == m["seq"]
    finally:
        sse_b.close()


def test_exclusao_propaga_e_entra_no_replay(A, B, room):
    m = post_msg(A, room, "ana", "vai sumir").json()
    sse_b = SSEClient(f"{B}/rooms/{room}/events")
    sse_a = SSEClient(f"{A}/rooms/{room}/events")
    try:
        first = sse_b.wait_for(lambda e: e["event"] == "message")   # replay inicial
        last_id = first["id"]
        r = requests.delete(f"{A}/rooms/{room}/messages/{m['id']}", params={"user": "ana"})
        assert r.status_code == 200
        for client in (sse_a, sse_b):
            ev = client.wait_for(lambda e: e["event"] == "delete")
            assert ev["data"]["deleted"] is True and ev["data"]["text"] == ""
    finally:
        sse_a.close(); sse_b.close()

    # reconexão com Last-Event-ID: o servidor reenvia a exclusão perdida
    again = SSEClient(f"{B}/rooms/{room}/events", headers={"Last-Event-ID": last_id})
    try:
        ev = again.wait_for(lambda e: e["event"] == "delete")
        assert ev["data"]["id"] == m["id"]
        assert not again.of("message")                               # nada antigo reenviado
    finally:
        again.close()


def test_replay_apos_last_event_id(A, B, room):
    for i in range(5):
        post_msg(A, room, "ana", f"m{i}")
    c = SSEClient(f"{B}/rooms/{room}/events", headers={"Last-Event-ID": "3"})
    try:
        c.wait_for(lambda e: e["event"] == "message" and e["data"]["seq"] == 5)
        assert [e["data"]["seq"] for e in c.of("message")] == [4, 5]
    finally:
        c.close()
    c = SSEClient(f"{A}/rooms/{room}/events?after_seq=4")           # 1ª conexão com after_seq
    try:
        c.wait_for(lambda e: e["event"] == "message")
        assert [e["data"]["seq"] for e in c.of("message")] == [5]
    finally:
        c.close()


def test_presenca_online_e_offline_unico(A, B, room):
    sse_a = SSEClient(f"{A}/rooms/{room}/events")
    sse_b = SSEClient(f"{B}/rooms/{room}/events")
    try:
        requests.post(f"{A}/rooms/{room}/heartbeat", json={"user": "bia"})
        for c in (sse_a, sse_b):
            c.wait_for(lambda e: e["event"] == "presence" and e["data"].get("user") == "bia"
                       and e["data"].get("status") == "online")
        # sem novos heartbeats: TTL=2s no conftest; as DUAS réplicas rodam o reaper
        for c in (sse_a, sse_b):
            c.wait_for(lambda e: e["event"] == "presence" and e["data"].get("user") == "bia"
                       and e["data"].get("status") == "offline", timeout=10)
        time.sleep(2)                                                # janela p/ eventuais duplicatas
        for c in (sse_a, sse_b):
            offline = [e for e in c.of("presence") if e["data"].get("status") == "offline"]
            assert len(offline) == 1, "evento offline deve ser emitido uma única vez"
        assert requests.get(f"{A}/rooms/{room}/presence").json()["users"] == []
    finally:
        sse_a.close(); sse_b.close()
