"""Contrato GET de historial: mismo filtro, orden y relevancia que Cerradas."""
from fastapi import FastAPI
import asyncio
import json
from types import SimpleNamespace
from urllib.parse import urlencode
import pytest

from api.routers import public
from api.services.sql import build_cargo_relevance, build_ofertas_filters

@pytest.fixture
def api(monkeypatch):
    calls = []
    def select(sql, params):
        calls.append(("select", sql, list(params)))
        return [{"id": 75, "estado": "closed", "cargo": "Administrador"}]
    def count(sql, params):
        calls.append(("count", sql, list(params)))
        return {"total": 101}
    monkeypatch.setattr(public, "execute_fetch_all", select)
    monkeypatch.setattr(public, "execute_fetch_one", count)
    monkeypatch.setattr(public, "serialize_offer_batch", lambda rows, **_: rows)
    app = FastAPI()
    app.include_router(public.router)
    # Usar ASGI directamente: la versión fijada de Starlette cambió TestClient
    # a httpx2. No hace falta red, servidor ni dependencia HTTP adicional.
    async def request(path, params):
        messages = []
        async def send(message): messages.append(message)
        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}
        await app({"type": "http", "method": "GET", "path": path,
                   "raw_path": path.encode(), "query_string": urlencode(params).encode(),
                   "scheme": "http", "server": ("test", 80), "client": ("test", 1),
                   "headers": [], "http_version": "1.1", "asgi": {"version": "3.0"}}, receive, send)
        body = b"".join(m.get("body", b"") for m in messages if m["type"] == "http.response.body")
        return SimpleNamespace(status_code=messages[0]["status"], json=lambda: json.loads(body))
    client = SimpleNamespace(get=lambda path, params: asyncio.run(request(path, params)))
    return client, calls

def test_historial_and_closed_list_use_identical_filters_and_order(api):
    client, calls = api
    params = {"q": "administrador público", "institucion": "12,34",
              "region": "Antofagasta", "tipo": "contrata", "nuevas": "true",
              "excluir_empleos_publicos": "true", "orden": "renta_asc",
              "pagina": 2, "por_pagina": 10}
    r = client.get("/api/historial", params=params)
    assert r.status_code == 200
    assert r.json() == {"total": 101, "pagina": 2, "por_pagina": 10,
                        "paginas": 11, "historial": [{"id": 75, "estado": "closed", "cargo": "Administrador"}]}
    expected_where, expected_params = build_ofertas_filters(
        q=params["q"], institucion_id="12,34", region="Antofagasta", tipo="contrata",
        nuevas=True, excluir_empleos_publicos=True, solo_activas=False, closed_only=True)
    rel, rel_params = build_cargo_relevance(params["q"])
    assert expected_where in calls[0][1] and expected_where in calls[1][1]
    assert "NOT ILIKE" in calls[0][1] and "24 hours" in calls[0][1]
    assert "ORDER BY " + rel in calls[0][1]
    assert "LEAST(COALESCE" in calls[0][1] and "id DESC" in calls[0][1]
    assert calls[0][2] == expected_params + rel_params + [10, 10]
    assert calls[1][2] == expected_params
    old = list(calls)
    calls.clear()
    r = client.get("/api/ofertas", params={**params, "vista": "cerradas"})
    assert r.status_code == 200 and r.json()["ofertas"][0]["id"] == 75
    # Ambos endpoints consultan exactamente el mismo universo y paginación.
    assert [" ".join(sql.split()) for _, sql, _ in calls] == [" ".join(sql.split()) for _, sql, _ in old]
    assert [p for _, _, p in calls] == [p for _, _, p in old]

@pytest.mark.parametrize("orden,needle", [
    ("recientes", "detectada_en DESC NULLS LAST, id DESC"),
    ("cierre", "fecha_cierre ASC NULLS LAST, id DESC"),
    ("renta", "renta_bruta_max DESC NULLS LAST, renta_bruta_min DESC NULLS LAST, id DESC"),
    ("renta_desc", "renta_bruta_max DESC NULLS LAST, renta_bruta_min DESC NULLS LAST, id DESC"),
    ("renta_asc", "ASC NULLS LAST, id DESC"),
    ("az", "cargo ASC NULLS LAST, id ASC"),
    ("invalido; DROP TABLE ofertas", "detectada_en DESC NULLS LAST, id DESC"),
])
def test_historial_order_is_whitelisted_and_stable(api, orden, needle):
    client, calls = api
    r = client.get("/api/historial", params={"orden": orden, "institucion_id": 12})
    assert r.status_code == 200
    assert needle in calls[0][1]
    assert "DROP TABLE" not in calls[0][1]
    assert "CASE WHEN fecha_cierre IS NULL THEN 1 ELSE 0 END ASC" in calls[0][1]
    assert calls[0][2] == [12, 50, 0]

def test_historial_query_validation(api):
    client, calls = api
    assert client.get("/api/historial", params={"pagina": 0}).status_code == 422
    assert client.get("/api/historial", params={"nuevas": "bad"}).status_code == 422
    assert calls == []
