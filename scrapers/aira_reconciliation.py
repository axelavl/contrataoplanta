"""Conciliación SOLO DE LECTURA de ofertas Integra/Aira.

Una URL ausente no demuestra un cierre. Incluso una respuesta 200 puede ser
incompleta o antigua. No se modifica activa, estado, fecha_cierre ni la BD
desde este módulo. La integración conserva la ingesta y deja la revisión de
ausentes explícita para una fase posterior.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping
from urllib.parse import urlsplit
import re

INTEGRA_ID = 132
AIRA_HOSTS = frozenset({"login.airavirtual.com", "jobs.airavirtual.com"})
AIRA_BOARDS = (
    "jardines_infantiles_integra",
    "oficinas_regionales_integra",
    "casa_central_integra",
)
MAX_FEED_AGE = timedelta(hours=48)
MAX_CLOCK_SKEW = timedelta(minutes=10)

# El INSERT legado de db.database escribe url_original, no url_oferta.
# La API pública lee COALESCE(url_oferta, url_original). No replicar el
# filtro URL ILIKE de marcar_ofertas_cerradas: ignora url_oferta NULL,
# admite coincidencias de dominio dentro de otros hosts/queries y no
# reconoce las variantes de URL. Primero acotar por FK, luego validar URL.
ACTIVE_INTEGRA_SQL = """
    SELECT id, institucion_id, url_oferta, url_original
    FROM ofertas
    WHERE institucion_id = :iid
      AND COALESCE(activa, TRUE) = TRUE
"""


def postula_key(url: Any) -> str | None:
    """Token de ficha Aira, conservando mayúsculas y excluyendo hosts espurios."""
    if not isinstance(url, str) or not url.strip():
        return None
    url = url.strip()
    if url.startswith("/postula/"):
        url = "https://jobs.airavirtual.com" + url
    try:
        parsed = urlsplit(url)
        if (parsed.scheme != "https" or parsed.netloc.lower() not in AIRA_HOSTS
                or parsed.username is not None or parsed.password is not None):
            return None
    except ValueError:
        return None
    match = re.fullmatch(r"/postula/([A-Za-z0-9_-]+)/?", parsed.path)
    return match.group(1) if match else None


def parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    # No inventar una zona horaria para metadatos ambiguos.
    if result.tzinfo is None or result.utcoffset() is None:
        return None
    return result.astimezone(timezone.utc)


@dataclass(frozen=True)
class BoardSnapshot:
    board: str
    offers: tuple[dict[str, Any], ...]
    keys: frozenset[str]
    updated_at: datetime | None = None
    error: str | None = None

    def freshness_issue(self, now: datetime) -> str | None:
        if self.error:
            return self.error
        if self.updated_at is None:
            return "sin_timestamp_con_zona"
        age = now - self.updated_at
        if age < -MAX_CLOCK_SKEW:
            return "timestamp_futuro"
        if age > MAX_FEED_AGE:
            return "feed_antiguo"
        return None


def failed_snapshot(board: str, error: str) -> BoardSnapshot:
    return BoardSnapshot(board, (), frozenset(), error=error)


def parse_board_snapshot(board: str, payload: Any) -> BoardSnapshot:
    """Distingue un offers=[] explícito de formato ausente o datos inválidos."""
    if not isinstance(payload, dict) or not isinstance(payload.get("offers"), list):
        return failed_snapshot(board, "formato_invalido")
    updated_at = parse_timestamp(payload.get("updated_at"))
    rows = []
    keys = set()
    malformed = False
    for item in payload["offers"]:
        if not isinstance(item, dict):
            malformed = True
            continue
        key = postula_key(item.get("link"))
        name = item.get("name")
        if key is None or not isinstance(name, str) or not name.strip():
            malformed = True
            continue
        rows.append(item)
        keys.add(key)
    return BoardSnapshot(board, tuple(rows), frozenset(keys), updated_at,
                         "ofertas_invalidas" if malformed else None)


def snapshot_report(snapshots: Iterable[BoardSnapshot], *,
                    now: datetime, filtered: bool = False,
                    fallback: bool = False) -> dict[str, Any]:
    """Informe de integridad. La frescura es un umbral conservador, no prueba."""
    by_board = {s.board: s for s in snapshots}
    issues = {}
    details = {}
    keys = set()
    complete = True
    for board in AIRA_BOARDS:
        s = by_board.get(board)
        if s is None:
            complete = False
            issues[board] = "sin_snapshot"
            details[board] = {"ofertas": None, "updated_at": None}
            continue
        keys.update(s.keys)
        details[board] = {
            "ofertas": len(s.keys),
            "updated_at": s.updated_at.isoformat() if s.updated_at else None,
        }
        if s.error:
            complete = False
        if issue := s.freshness_issue(now):
            issues[board] = issue
    blockers = []
    if not complete:
        blockers.append("snapshot_incompleto")
    if issues:
        blockers.append("feeds_no_confiables")
    if fallback:
        blockers.append("render_fallback")
    if filtered:
        blockers.append("corrida_limitada_o_filtrada")
    if not keys:
        blockers.append("union_vacia")
    return {
        "tableros": details,
        "incidencias": issues,
        "bloqueos": blockers,
        "completo_estructural": complete,
        "confiable_para_revision": not blockers,
        "keys": frozenset(keys),
    }


def compare_active_rows(rows: Iterable[Mapping[str, Any]],
                        report: Mapping[str, Any]) -> dict[str, Any]:
    """Identifica ausentes observados, no cerrados; conserva filas ambiguas.

    Un segundo campo poblado con URL ajena o token diferente requiere inspección
    manual. El token se comparte entre los subdominios Aira conocidos para no
    confundir una variante de host con desaparición de una ficha.
    """
    exact = {}
    ambiguous = []
    legacy_only = 0
    for row in rows:
        if row.get("institucion_id") != INTEGRA_ID:
            continue
        public_url = row.get("url_oferta")
        original_url = row.get("url_original")
        urls = [u for u in (public_url, original_url) if u]
        keys = [postula_key(u) for u in urls]
        if not any(keys):
            continue
        if None in keys or len(set(keys)) != 1:
            ambiguous.append(row["id"])
            continue
        if not public_url and postula_key(original_url):
            legacy_only += 1
        exact[row["id"]] = keys[0]

    complete = bool(report["completo_estructural"])
    seen = report["keys"]
    absent = sorted(row_id for row_id, key in exact.items() if key not in seen)
    matches = set(exact.values()) & seen
    # Si falta un tablero, no se sabe qué URLs están ausentes de la unión.
    return {
        "activas_aira": len(exact),
        "url_original_sin_url_oferta": legacy_only,
        "ambiguas_ids": sorted(ambiguous),
        "coincidentes": sum(key in seen for key in exact.values()),
        "feed_sin_fila_activa": len(seen - matches),
        "ausentes_observadas": len(absent) if complete else None,
        "ausentes_observadas_ids": absent if complete else [],
        "candidatas_revision_ids": absent if report["confiable_para_revision"] else [],
        "cierre_automatico": False,
    }
