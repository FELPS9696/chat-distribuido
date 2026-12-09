import requests

from tests.conftest import new_room, post_msg


def test_criar_e_listar_salas(A, B):
    rid = new_room(A, "geral")
    assert len(rid) == 8
    salas = requests.get(f"{B}/rooms").json()["rooms"]      # lida por OUTRA réplica
    assert any(s["id"] == rid and s["name"] == "geral" for s in salas)


def test_criar_sala_validacao(A):
    assert requests.post(f"{A}/rooms", json={}).status_code == 400
    assert requests.post(f"{A}/rooms", json={"name": "   "}).status_code == 400
    assert requests.post(f"{A}/rooms", json={"name": "x" * 61}).status_code == 400


def test_enviar_e_consultar_historico(A, B, room):
    for i in range(1, 6):
        r = post_msg(A if i % 2 else B, room, "ana", f"msg {i}")
        assert r.status_code == 201
        assert r.json()["seq"] == i
    hist = requests.get(f"{B}/rooms/{room}/messages").json()
    assert [m["seq"] for m in hist["messages"]] == [1, 2, 3, 4, 5]
    assert hist["last_seq"] == 5


def test_after_seq(A, room):
    for i in range(5):
        post_msg(A, room, "ana", f"m{i}")
    r = requests.get(f"{A}/rooms/{room}/messages", params={"after_seq": 3}).json()
    assert [m["seq"] for m in r["messages"]] == [4, 5]
    r = requests.get(f"{A}/rooms/{room}/messages", params={"after_seq": 5}).json()
    assert r["messages"] == []


def test_validacao_de_mensagem(A, room):
    assert requests.post(f"{A}/rooms/{room}/messages", json={"user": "ana"}).status_code == 400
    assert requests.post(f"{A}/rooms/{room}/messages", json={"text": "oi"}).status_code == 400
    assert requests.post(f"{A}/rooms/{room}/messages", data="nao-json").status_code == 400
    assert post_msg(A, "inexistente", "ana", "oi").status_code == 404


def test_historico_tem_tamanho_fixo(A, room):
    for i in range(130):                      # HISTORY = 100 (conftest)
        assert post_msg(A, room, "ana", f"m{i}").status_code == 201
    msgs = requests.get(f"{A}/rooms/{room}/messages", params={"limit": 1000}).json()["messages"]
    assert [m["seq"] for m in msgs] == list(range(31, 131))   # as 30 mais antigas saíram


def test_exclusao_logica_apenas_autor(A, B, room):
    m1 = post_msg(A, room, "ana", "segredo").json()
    post_msg(A, room, "bia", "outra")
    # outro usuário não pode apagar
    assert requests.delete(f"{B}/rooms/{room}/messages/{m1['id']}", params={"user": "bia"}).status_code == 403
    # sem identificar o usuário
    assert requests.delete(f"{B}/rooms/{room}/messages/{m1['id']}").status_code == 400
    # autor apaga, por OUTRA réplica
    r = requests.delete(f"{B}/rooms/{room}/messages/{m1['id']}", params={"user": "ana"})
    assert r.status_code == 200 and r.json()["deleted"] is True
    # idempotente
    assert requests.delete(f"{A}/rooms/{room}/messages/{m1['id']}", params={"user": "ana"}).status_code == 200
    # tombstone: continua no histórico, na mesma posição, sem o texto
    msgs = requests.get(f"{A}/rooms/{room}/messages").json()["messages"]
    assert [m["seq"] for m in msgs] == [1, 2]
    assert msgs[0]["deleted"] is True and msgs[0]["text"] == ""
    # inexistente
    assert requests.delete(f"{A}/rooms/{room}/messages/999", params={"user": "ana"}).status_code == 404


def test_presenca(A, B, room):
    for base, user in ((A, "ana"), (B, "bia")):
        r = requests.post(f"{base}/rooms/{room}/heartbeat", json={"user": user})
        assert r.status_code == 200
    users = requests.get(f"{A}/rooms/{room}/presence").json()["users"]
    assert users == ["ana", "bia"]
    assert requests.post(f"{A}/rooms/{room}/heartbeat", json={}).status_code == 400


def test_probes(A):
    assert requests.get(f"{A}/healthz").status_code == 200
    assert requests.get(f"{A}/readyz").status_code == 200
