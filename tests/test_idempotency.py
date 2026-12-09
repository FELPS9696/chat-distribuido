from concurrent.futures import ThreadPoolExecutor

import requests

from tests.conftest import post_msg


def test_mesma_chave_retorna_mesma_mensagem(A, B, room):
    r1 = post_msg(A, room, "ana", "oi", key="k-1")
    r2 = post_msg(B, room, "ana", "oi", key="k-1")          # retentativa em outra réplica
    assert r1.status_code == 201
    assert r2.status_code == 200 and r2.headers["Idempotent-Replayed"] == "true"
    assert r1.json() == r2.json()
    msgs = requests.get(f"{A}/rooms/{room}/messages").json()["messages"]
    assert len(msgs) == 1


def test_chave_com_corpo_diferente_da_422(A, room):
    assert post_msg(A, room, "ana", "oi", key="k-2").status_code == 201
    assert post_msg(A, room, "ana", "outro texto", key="k-2").status_code == 422
    assert post_msg(A, room, "bia", "oi", key="k-2").status_code == 422


def test_chaves_diferentes_criam_mensagens_diferentes(A, room):
    a = post_msg(A, room, "ana", "oi", key="x1").json()
    b = post_msg(A, room, "ana", "oi", key="x2").json()
    assert a["seq"] != b["seq"]


def test_requisicoes_concorrentes_com_mesma_chave(A, B, room):
    def send(i):
        return post_msg((A, B)[i % 2], room, "ana", "concorrente", key="k-conc")

    with ThreadPoolExecutor(20) as ex:
        results = list(ex.map(send, range(20)))
    codes = sorted(r.status_code for r in results)
    assert codes.count(201) == 1 and codes.count(200) == 19
    assert len({r.json()["id"] for r in results}) == 1
    msgs = requests.get(f"{A}/rooms/{room}/messages").json()["messages"]
    assert len(msgs) == 1
