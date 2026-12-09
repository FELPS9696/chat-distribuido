"""Teste de carga: envios em paralelo para as duas réplicas."""
from concurrent.futures import ThreadPoolExecutor

import requests

from tests.conftest import HISTORY, post_msg

TOTAL, WORKERS = 400, 40


def test_sequencias_sem_lacunas_nem_duplicatas(A, B, room):
    def send(i):
        return post_msg((A, B)[i % 2], room, f"user{i % 7}", f"carga {i}")

    with ThreadPoolExecutor(WORKERS) as ex:
        results = list(ex.map(send, range(TOTAL)))

    ok = [r for r in results if r.status_code == 201]
    assert len(ok) == TOTAL, "todas as requisições deveriam ter retornado 201"

    # a sequência devolvida a cada cliente é única e vai de 1 a TOTAL
    returned = sorted(r.json()["seq"] for r in ok)
    assert returned == list(range(1, TOTAL + 1))

    # o que ficou armazenado: últimas HISTORY mensagens, contíguas, sem duplicatas
    data = requests.get(f"{A}/rooms/{room}/messages", params={"limit": 1000}).json()
    stored = [m["seq"] for m in data["messages"]]
    assert data["last_seq"] == len(ok)                              # nº de 201 == nº de sequências
    assert stored == list(range(TOTAL - HISTORY + 1, TOTAL + 1))    # sem lacunas, sem duplicatas
    assert len(stored) == min(len(ok), HISTORY)


def test_carga_com_retentativas_idempotentes(A, B, room):
    """Cada envio é repetido 3x (rede ruim): só deve existir 1 mensagem por chave."""
    N = 60

    def send(i):
        out = []
        for attempt in range(3):
            out.append(post_msg((A, B)[(i + attempt) % 2], room, "ana", f"m{i}", key=f"carga-{i}"))
        return out

    with ThreadPoolExecutor(30) as ex:
        results = [r for batch in ex.map(send, range(N)) for r in batch]

    assert sum(r.status_code == 201 for r in results) == N
    assert sum(r.status_code == 200 for r in results) == 2 * N
    data = requests.get(f"{A}/rooms/{room}/messages", params={"limit": 1000}).json()
    assert data["last_seq"] == N and len(data["messages"]) == N
