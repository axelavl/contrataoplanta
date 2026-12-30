"""Semáforo de salud de scrapers a partir de telemetría histórica privada.

No usa ofertas vigentes, altas globales ni status del catálogo como prueba
de ejecución. Un reporte legacy con cuatro ceros no confirma un resultado
vacío: el adaptador de batches podía devolver esos mismos ceros sin evidencia.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone, timedelta
from typing import Any

# Labels EXACTOS de _run_modulo_ejecutar_sync y _run_empleos_publicos_sync
# de scrapers/run_all.py. No importar ese orquestador: crea logging/pool.
# Los extractores dinámicos se registran por nombre de institución, no
# por clase; no hay forma de deducir la clase ejecutada de un reporte viejo.
EXPECTED_BATCHES = (
    "empleospublicos.cl", "carabineros (161)", "trabajando.cl", "buk.cl",
    "pdi (162)", "banco central (145)", "armada (158)", "divsal (706)",
    "famae (165)", "laborum", "codelco (275)", "tribunal_constitucional (139)",
    "senado (135)", "poder_judicial (138)", "fiscalia (146)", "puertos/empresas",
    "municipios", "linkedin_penalolen (401)", "aira_integra (132)", "adp (130)",
    "universidades", "universidades_wp", "universidades_portal", "universidades_tabla",
    "concursos específicos",  # lote de la versión propuesta en #398
)
CONDITIONAL = {
    "linkedin_penalolen (401)": "Condicional: requiere archivo de URLs curadas",
    "concursos específicos": "Condicional: disponible desde versión con scraper de concursos específicos (#398)",
}
DYNAMIC_CLASSES = (
    "WordPressScraper", "GenericSiteScraper", "HiringRoomScraper",
    "FfaaScraper", "PlaywrightScraper",
)
FRESH_HOURS = 30  # referencia operativa conservadora, no SLA ni fallo automático
HISTORY_PER_ROW = 10
COUNT_FIELDS = {
    "encontradas": "total_encontradas", "guardadas": "guardadas",
    "actualizadas": "ya_existian", "errores": "errores", "errores_red": "errores_red",
}
SKIP_DECISIONS = {"skip", "source_status_only", "manual_review"}
EMPTY_EVALUATIONS = {"no_calls_found", "only_expired_calls"}


def _timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        t = value
    elif isinstance(value, str):
        try:
            t = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    # No inventar una zona para fechas legacy sin offset.
    if t.tzinfo is None or t.utcoffset() is None:
        return None
    return t.astimezone(timezone.utc)


def _iso(value: Any) -> str | None:
    t = _timestamp(value)
    return t.isoformat() if t else None


def _count(x: Any) -> int | None:
    # Null/ausente no equivale a cero. Booleanos tampoco son contadores.
    return x if type(x) is int and x >= 0 else None


def _id(x: Any) -> int | None:
    return x if type(x) is int and x > 0 else None


def _text(x: Any) -> str | None:
    return x if isinstance(x, str) and x.strip() else None


def _age(value: Any, now: datetime) -> float | None:
    t = _timestamp(value)
    if not t or t > now + timedelta(minutes=5):
        return None
    return round(max(0.0, (now - t).total_seconds() / 3600), 1)


def _safe_run(row: dict) -> dict:
    # ejecutado_en era DEFAULT NOW() al insertar resumen; no es un inicio real.
    inicio = _iso(row.get("started_at"))
    fin = _iso(row.get("finished_at"))
    registro = _iso(row.get("ejecutado_en"))
    # La migración histórica copió ejecutado_en a started_at sin finished_at.
    # En ese caso sólo se conoce el momento de registro del resumen.
    if not fin and inicio is not None and inicio == registro:
        inicio = None
    marca = fin or registro or inicio
    tipo = ("fin_corrida" if fin else "registro_corrida" if registro
            else "inicio_corrida" if inicio else None)
    return {
        "id": _id(row.get("id")), "inicio": inicio, "fin": fin,
        "registro": registro, "marca": marca, "tipo_marca": tipo,
        "estado": _text(row.get("status")), "modo": _text(row.get("run_mode")),
        "duracion_segundos": _count(row.get("duracion_segundos")),
    }


def classify_report(report: dict, *, batch: bool = False) -> dict:
    """Contadores explícitos, sin elevar un cero o un legado incompleto a verde."""
    counts = {k: _count(report.get(v)) for k, v in COUNT_FIELDS.items()}
    # PrecisionReport serializa errores_red=0 por defecto. Los adaptadores
    # de lote no lo miden: el cero no prueba ausencia de fallas de red.
    # Sólo un marcador explícito habilita un cero; un positivo explícito
    # sí es evidencia de error y nunca debe ocultarse.
    if batch and report.get("errores_red_medidos") is not True and counts["errores_red"] == 0:
        counts["errores_red"] = None
    found, saved, refreshed, err, net = counts.values()
    positive = any(n is not None and n > 0 for n in (found, saved, refreshed))
    persisted = any(n is not None and n > 0 for n in (saved, refreshed))
    has_error = any(n is not None and n > 0 for n in (err, net))
    complete = all(n is not None for n in counts.values())
    core_complete = all(n is not None for n in (found, saved, refreshed, err))
    if has_error:
        status = "parcial" if positive else "error"
    elif batch and core_complete and net is None and persisted and found > 0:
        status = "persistencia_red_no_medida"
    elif complete and persisted and found > 0:
        status = "positivo"  # persistencia reportada, sin errores registrados
    elif complete and persisted:
        status = "incompleto"  # guardadas/actualizadas con cero encontradas: inconsistente
    elif (complete or (batch and core_complete)) and found > 0 and not persisted:
        status = "sin_persistencia"
    elif (complete or (batch and core_complete)) and found == saved == refreshed == err == 0:
        status = "sin_resultados"  # NO confirma que la fuente carezca de avisos
    elif any(n is not None for n in counts.values()):
        status = "incompleto"
    else:
        status = "sin_telemetria"
    return {"estado": status, **counts}


def _source_eval(row: dict, now: datetime) -> dict:
    marca = _iso(row.get("evaluated_at"))
    return {
        "fecha": marca, "edad_horas": _age(marca, now),
        "decision": _text(row.get("decision")), "disponibilidad": _text(row.get("availability")),
        "http": _count(row.get("http_status")), "llamados": _text(row.get("open_calls_status")),
        "extractor": _text(row.get("recommended_extractor")), "reintento": _text(row.get("retry_policy")),
        # El evaluador puede marcar availability/http sintéticos por bypass.
        # No interpretar una evaluación como telemetría de persistencia.
    }


def _summarize(history: list[dict], now: datetime, *, conditional: str | None = None) -> dict:
    latest = history[0] if history else None
    success = next((h for h in history if h["estado"] in {"positivo", "persistencia_red_no_medida"}), None)
    age = _age(latest.get("marca"), now) if latest else None
    return {
        "estado": latest["estado"] if latest else "sin_telemetria",
        "ultimo_intento": latest,
        "ultimo_exito": success,
        "edad_horas": age,
        "registro_antiguo": age is not None and age > FRESH_HOURS,
        "observaciones_en_ventana": len(history),
        "historial": history[:HISTORY_PER_ROW],
        "nota": conditional,
    }


def build_health_snapshot(
    runs: list[dict], catalog: list[dict], evaluations: list[dict], *,
    now: datetime | None = None, limit: int = 20,
    catalog_available: bool = True, evaluations_available: bool = True,
) -> dict:
    """Conservar ámbito y antigüedad de los reportes, sin atribuir lotes a IDs."""
    now = now or datetime.now(timezone.utc)
    safe_runs = [_safe_run(r) for r in runs]
    # La consulta viene ordenada DESC; conservarlo, sobre todo en filas sin fecha.
    sources = {}
    by_name: dict[str, list[int]] = defaultdict(list)
    for item in catalog:
        sid, name = _id(item.get("id")), _text(item.get("nombre"))
        if sid is None or name is None or sid in sources:
            continue
        sources[sid] = {
            "id": sid, "nombre": name, "sector": _text(item.get("sector")),
            "catalogo_estado": _text(item.get("status")),
            "catalogo_tipo": _text(item.get("kind")),
        }
        by_name[name].append(sid)
    evals = {}
    for row in evaluations:
        sid = _id(row.get("institucion_id"))
        if sid is not None and sid not in evals:
            evals[sid] = _source_eval(row, now)
    # Batches conservan ámbito propio; la otra telemetría va a un ID explícito
    # si lo hay y existe, o al nombre EXACTO único, marcado como nominal.
    source_history: dict[int, list[dict]] = defaultdict(list)
    group_history: dict[str, list[dict]] = defaultdict(list)
    for raw, run in zip(runs, safe_runs):
        detail = raw.get("detalle")
        reports = detail.get("reports") if isinstance(detail, dict) else None
        run["reportes"] = len(reports) if isinstance(reports, dict) else None
        if not isinstance(reports, dict):
            continue
        for name, report in reports.items():
            if not isinstance(name, str) or not name.strip() or not isinstance(report, dict):
                continue
            explicit = _id(report.get("institucion_id"))
            entry = {
                "nombre_reporte": name,
                "run_id": run["id"], "marca": run["marca"], "tipo_marca": run["tipo_marca"],
                "estado_corrida": run["estado"], **classify_report(report, batch=name in EXPECTED_BATCHES),
            }
            if name in EXPECTED_BATCHES:
                entry["atribucion"] = "lote"
                group_history[name].append(entry)
                continue
            ids = by_name.get(name, [])
            # Un ID explícito discrepante no se rescata por nombre.
            if explicit is not None:
                target = explicit if explicit in sources else None
                entry["atribucion"] = "id_explicito" if target is not None else "id_no_catalogado"
            elif len(ids) == 1:
                target = ids[0]
                entry["atribucion"] = "nombre_literal"
            else:
                target = None
                entry["atribucion"] = "nombre_ambiguo" if ids else "sin_atribuir"
            if target is not None:
                source_history[target].append(entry)
            else:
                # No agrupar identidades explícitas distintas por un nombre igual.
                group_key = f"{name} · ID {explicit}" if explicit is not None else name
                group_history[group_key].append(entry)

    modules = [
        {"nombre": name, "ambito": "lote_configurado",
         **_summarize(group_history.get(name, []), now, conditional=CONDITIONAL.get(name))}
        for name in EXPECTED_BATCHES
    ]
    modules.extend({
        "nombre": name, "ambito": "otro_reporte_no_atribuido", **_summarize(history, now)
    } for name, history in sorted(group_history.items()) if name not in EXPECTED_BATCHES)
    source_rows = []
    for sid, base in sources.items():
        history = source_history.get(sid, [])
        row = {**base, **_summarize(history, now), "evaluacion": evals.get(sid)}
        ev = row["evaluacion"] or {}
        if not history and ev.get("decision") in SKIP_DECISIONS:
            row["estado"] = "evaluacion_sin_extraccion"
        # "no_calls_found" es una señal del evaluador, no evidencia de una
        # ejecución exitosa. Exponerla sólo como anotación separada.
        row["evaluacion_sin_llamados"] = ev.get("llamados") in EMPTY_EVALUATIONS
        source_rows.append(row)
    return {
        "generado_en": now.isoformat(), "limite_corridas": limit,
        "corridas_en_ventana": len(safe_runs),
        "desde": next((r["marca"] for r in reversed(safe_runs) if r["marca"]), None),
        "hasta": next((r["marca"] for r in safe_runs if r["marca"]), None),
        "umbral_registro_antiguo_horas": FRESH_HOURS,
        "catalogo_disponible": catalog_available,
        "evaluaciones_disponibles": evaluations_available,
        "extractores_dinamicos": list(DYNAMIC_CLASSES),
        "corridas": safe_runs,
        "modulos": modules,
        "fuentes": source_rows,
        "conteo_modulos": dict(Counter(r["estado"] for r in modules)),
        "conteo_fuentes": dict(Counter(r["estado"] for r in source_rows)),
    }
