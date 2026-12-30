"""Regresiones de telemetría privada y atribución; sin acceso a BD productiva."""
import ast
import asyncio
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import unittest

from api.services.scraper_health import build_health_snapshot, classify_report

NOW = datetime(2026, 12, 30, 12, tzinfo=timezone.utc)


def report(found=0, saved=0, refreshed=0, errors=0, net=0):
    return {"total_encontradas": found, "guardadas": saved, "ya_existian": refreshed,
            "errores": errors, "errores_red": net}


def run(id, reports, *, when="2026-12-30T03:00:00+00:00", started=None, finished=None):
    return {"id": id, "ejecutado_en": when, "started_at": started, "finished_at": finished,
            "detalle": {"reports": reports}, "duracion_segundos": 180}


class HealthTest(unittest.TestCase):
    def test_zero_is_not_empty_confirmed(self):
        self.assertEqual(classify_report(report())["estado"], "sin_resultados")
        self.assertEqual(classify_report({})["estado"], "sin_telemetria")
        self.assertIsNone(classify_report({})["encontradas"])
        self.assertEqual(classify_report(report(found=2))["estado"], "sin_persistencia")

    def test_updated_without_new_is_positive_only_if_counts_complete(self):
        r = report(found=3, refreshed=2)
        self.assertEqual(classify_report(r)["estado"], "positivo")
        del r["errores_red"]
        self.assertEqual(classify_report(r)["estado"], "incompleto")
        self.assertIsNone(classify_report(r)["errores_red"])
        self.assertEqual(classify_report(report(found=0, saved=4))["estado"], "incompleto")
        self.assertEqual(classify_report(report(found=True))["estado"], "incompleto")

    def test_network_and_parse_error_distinguished(self):
        self.assertEqual(classify_report(report(net=2))["estado"], "error")
        self.assertEqual(classify_report(report(found=1, errors=2))["estado"], "parcial")
        self.assertEqual(classify_report(report(found=2, refreshed=1, net=1))["estado"], "parcial")

    def test_legacy_timestamp_and_window_no_invented_start(self):
        snap = build_health_snapshot([run(1, {"municipios": report(found=3, saved=1)},
                                          started="2026-12-30T00:00:00-03:00")],
                                     [], [], now=NOW)
        self.assertIsNone(snap["corridas"][0]["inicio"])
        self.assertEqual(snap["corridas"][0]["registro"], "2026-12-30T03:00:00+00:00")
        municipio = next(r for r in snap["modulos"] if r["nombre"] == "municipios")
        self.assertEqual(municipio["ultimo_intento"]["tipo_marca"], "registro_corrida")
        self.assertEqual(municipio["ultimo_exito"]["run_id"], 1)
        self.assertEqual(municipio["estado"], "persistencia_red_no_medida")
        self.assertIsNone(municipio["ultimo_intento"]["errores_red"])
        self.assertFalse(municipio["registro_antiguo"])
        pdi = next(r for r in snap["modulos"] if r["nombre"] == "pdi (162)")
        self.assertEqual(pdi["estado"], "sin_telemetria")
        self.assertIsNone(pdi["ultimo_intento"])
        self.assertIsNone(pdi["ultimo_exito"])
        specific = next(r for r in snap["modulos"] if r["nombre"] == "concursos específicos")
        self.assertEqual(specific["estado"], "sin_telemetria")
        self.assertIn("#398", specific["nota"])

    def test_batch_default_zero_network_is_unknown_not_green(self):
        for name in ("municipios", "empleospublicos.cl", "concursos específicos"):
            snap = build_health_snapshot([run(1, {name: report(found=4, saved=2)})],
                                         [], [], now=NOW)
            row = next(r for r in snap["modulos"] if r["nombre"] == name)
            self.assertEqual(row["estado"], "persistencia_red_no_medida")
            self.assertIsNone(row["ultimo_intento"]["errores_red"])
            self.assertEqual(row["ultimo_exito"]["run_id"], 1)
        self.assertEqual(classify_report(report(), batch=True)["estado"], "sin_resultados")
        self.assertEqual(classify_report(report(errors=2), batch=True)["estado"], "error")
        self.assertEqual(classify_report(report(net=2), batch=True)["estado"], "error")
        self.assertEqual(classify_report(report(net=2), batch=True)["errores_red"], 2)
        self.assertEqual(classify_report(report(found=2, saved=1, net=2), batch=True)["estado"], "parcial")
        self.assertEqual(classify_report(report(found=2, saved=1, errors=1), batch=True)["estado"], "parcial")
        self.assertEqual(classify_report(report(found=2, saved=1), batch=True)["errores_red"], None)
        measured = {**report(found=2, saved=1), "errores_red_medidos": True}
        self.assertEqual(classify_report(measured, batch=True)["estado"], "positivo")
        self.assertEqual(classify_report({**measured, "errores_red": 1}, batch=True)["estado"], "parcial")
        self.assertEqual(classify_report({**measured, "errores_red_medidos": 1}, batch=True)["estado"],
                         "persistencia_red_no_medida")

    def test_backfilled_start_and_completed_status_do_not_prove_success(self):
        r = run(1, {"municipios": report()}, started="2026-12-30T03:00:00Z")
        r["status"] = "completed"
        real = run(2, {}, started="2026-12-30T03:00:00Z", finished="2026-12-30T03:10:00Z")
        snap = build_health_snapshot([real, r], [], [], now=NOW)
        self.assertEqual(snap["corridas"][0]["inicio"], "2026-12-30T03:00:00+00:00")
        self.assertIsNone(snap["corridas"][1]["inicio"])
        self.assertEqual(snap["corridas"][1]["tipo_marca"], "registro_corrida")
        row = next(m for m in snap["modulos"] if m["nombre"] == "municipios")
        self.assertEqual(row["estado"], "sin_resultados")
        self.assertIsNone(row["ultimo_exito"])

    def test_latest_failure_does_not_erase_previous_confirmed_persistence(self):
        records = [run(3, {"x": report(net=1)}),
                   run(2, {"x": report(found=2, saved=1)}, when="2026-12-28T03:00:00Z"),
                   run(1, {"x": report(found=2, saved=1)}, when="2026-12-27T03:00:00Z")]
        snap = build_health_snapshot(records, [], [], now=NOW)
        x = next(r for r in snap["modulos"] if r["nombre"] == "x")
        self.assertEqual(x["estado"], "error")
        self.assertEqual(x["ultimo_intento"]["run_id"], 3)
        self.assertEqual(x["ultimo_exito"]["run_id"], 2)

    def test_missing_latest_report_means_old_evidence_not_failure(self):
        records = [run(3, {}), run(2, {"buk.cl": report(found=3, refreshed=3)},
                                   when="2026-12-28T03:00:00Z")]
        snap = build_health_snapshot(records, [], [], now=NOW)
        row = next(r for r in snap["modulos"] if r["nombre"] == "buk.cl")
        self.assertEqual(row["estado"], "persistencia_red_no_medida")
        self.assertTrue(row["registro_antiguo"])
        self.assertEqual(row["ultimo_intento"]["run_id"], 2)

    def test_group_never_distributed_and_name_match_labeled_nominal(self):
        catalog = [{"id": 351, "nombre": "Municipalidad X", "status": "active", "kind": "wordpress"},
                   {"id": 352, "nombre": "Exacta", "status": "active"},
                   {"id": 353, "nombre": "Repetida"}, {"id": 354, "nombre": "Repetida"},
                   {"id": 355, "nombre": "Sin reporte"}, {"id": 356, "nombre": "Otra"}]
        rows = [run(1, {"municipios": report(found=20, saved=10),
                        "Exacta": report(found=2, refreshed=1),
                        "Repetida": report(found=9, saved=2),
                        "otra denominación": {**report(found=3, refreshed=1), "institucion_id": 356}})]
        snap = build_health_snapshot(rows, catalog, [], now=NOW)
        fs = {r["id"]: r for r in snap["fuentes"]}
        self.assertEqual(fs[351]["estado"], "sin_telemetria")
        self.assertEqual(fs[352]["ultimo_intento"]["atribucion"], "nombre_literal")
        self.assertEqual(fs[353]["estado"], "sin_telemetria")
        self.assertEqual(fs[354]["estado"], "sin_telemetria")
        self.assertEqual(fs[356]["ultimo_intento"]["atribucion"], "id_explicito")
        self.assertIsNone(fs[355]["ultimo_intento"])
        self.assertTrue(any(r["nombre"] == "Repetida" and r["ambito"] == "otro_reporte_no_atribuido"
                            for r in snap["modulos"]))

    def test_evaluation_no_open_calls_is_not_execution_success(self):
        catalog = [{"id": 7, "nombre": "Fuente", "status": "active", "kind": "generic"}]
        ev = [{"institucion_id": 7, "decision": "skip", "availability": "ok",
               "http_status": 200, "open_calls_status": "no_calls_found",
               "evaluated_at": "2026-12-30T02:00:00Z"}]
        r = build_health_snapshot([], catalog, ev, now=NOW)["fuentes"][0]
        self.assertEqual(r["estado"], "evaluacion_sin_extraccion")
        self.assertTrue(r["evaluacion_sin_llamados"])
        self.assertIsNone(r["ultimo_intento"])
        self.assertIsNone(r["ultimo_exito"])


class EndpointContract(unittest.TestCase):
    """Ejecuta la función/ruta real extraída de admin.py pero sin sus otras
    dependencias de producción. El JWT se sustituye por guardia de prueba."""
    def test_private_get_auth_and_legacy_sql(self):
        from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Response

        source = (Path(__file__).resolve().parents[1] / "api/routers/admin.py").read_text("utf-8")
        tree = ast.parse(source)
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and
                  n.name == "admin_scraper_health")
        router = APIRouter()
        calls = []

        def auth(authorization: str | None = Header(None)):
            if authorization != "Bearer fixture":
                raise HTTPException(401, "JWT requerido")
            return "lector"

        def fetch(sql, params):
            calls.append((sql, params))
            return [run(9, {"municipios": report()})]

        class Logger:
            def warning(self, *_): pass

        namespace = {
            "router": router, "ADMIN_PATH": "private-fixture", "Query": Query,
            "Depends": Depends, "Any": Any, "Response": Response, "_verify_admin_jwt": auth,
            "_table_columns": lambda _: {"id", "ejecutado_en", "detalle", "duracion_segundos"},
            "_coalesce_present": lambda cols, candidates: next((c for c in candidates if c in cols), "NULL"),
            "execute_fetch_all": fetch,
            "admin_scraper_catalog": lambda **_: [{"id": 2, "nombre": "Municipalidad"}],
            "admin_evaluaciones": lambda **_: [],
            "logger": Logger(),
        }
        isolated = ast.Module(body=[fn], type_ignores=[])
        exec(compile(isolated, "admin_scraper_health", "exec"), namespace)
        app = FastAPI()
        app.include_router(router)

        async def get(path, auth_header=()):
            messages = []
            async def send(message):
                messages.append(message)
            async def receive():
                return {"type": "http.request", "body": b"", "more_body": False}
            await app({"type": "http", "method": "GET", "path": path,
                       "raw_path": path.encode(), "query_string": b"limit=10",
                       "scheme": "http", "server": ("test", 80), "client": ("test", 1),
                       "headers": list(auth_header), "http_version": "1.1",
                       "asgi": {"version": "3.0"}}, receive, send)
            return messages

        unauth = asyncio.run(get("/api/private-fixture/scraper-health"))
        self.assertEqual(unauth[0]["status"], 401)
        self.assertFalse(calls)
        public = asyncio.run(get("/api/scraper-health", ((b"authorization", b"Bearer fixture"),)))
        self.assertEqual(public[0]["status"], 404)
        self.assertFalse(calls)
        ok = asyncio.run(get("/api/private-fixture/scraper-health", ((b"authorization", b"Bearer fixture"),)))
        self.assertEqual(ok[0]["status"], 200)
        self.assertIn((b"cache-control", b"no-store, private"), ok[0]["headers"])
        self.assertEqual(len(calls), 1)
        sql, params = calls[0]
        self.assertIn("NULL AS started_at", sql)
        self.assertIn("ejecutado_en", sql)
        self.assertIn("SELECT", sql)
        self.assertNotIn("UPDATE", sql)
        self.assertEqual(params, [10])


if __name__ == "__main__":
    unittest.main()
