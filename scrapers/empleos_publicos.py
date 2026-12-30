from __future__ import annotations

"""
EmpleoEstado.cl — Scraper de empleospublicos.cl (Servicio Civil). Versión 2.

Mejoras de esta versión respecto de la v1 (mismas convenciones que
trabajando.py v2 y carabineros.py v3 de esta sesión):

  1. MODO STANDALONE: si los módulos del proyecto (scrapers.base) no están
     disponibles, el archivo corre suelto con shims mínimos, en dry-run o
     export. Permite probarlo en cualquier máquina sin la infraestructura.
  2. ESQUEMA ESTÁNDAR: nuevo flag --export que genera CSV/JSON con las
     mismas 18 columnas homologadas del resto de las fuentes: id_externo,
     fuente_id, institucion_nombre, sector, cargo, area_profesional,
     tipo_cargo, nivel, region, ciudad, renta_bruta_min, renta_bruta_max,
     renta_texto, fecha_publicacion, fecha_cierre, url_original,
     descripcion, requisitos_texto. La ruta a BD del proyecto NO cambia.
  3. SEGURIDAD TLS: antes el conector usaba ssl=False (sin verificación de
     certificados, vulnerable a MITM). Ahora verifica por defecto; el flag
     --no-verify-ssl restaura el comportamiento anterior si algún proxy
     corporativo lo exige.
  4. CLI homologado: --dry-run, --verbose, --max, --delay, --export.
  5. renta_texto: se conserva el texto original de la renta además de los
     montos parseados.

FUENTE DE DATOS (actualizado jun-2026): el portal se reescribió como SPA y el
listado HTML en /pub/convocatorias/convocatorias.aspx dejó de existir (ahora ese
.aspx responde error y redirige al home). Las convocatorias se obtienen desde la
API JSON interna que consume el front nuevo: GET {API_URL}?page&pageSize, que
devuelve {"total": N, "data": [...]}. La ficha por aviso (convpostularavisoTrabajo
.aspx?i=) se sigue visitando para descripción/correo; OJO: esa ficha también se
rediseñó, por lo que los selectores de _parsear_detalle requieren actualización
(la oferta igual se persiste completa con los datos estructurados de la API).
Los métodos de parsing HTML del listado viejo (_parsear_listado, _parsear_tarjeta,
_detectar_siguiente_pagina, paginación __doPostBack) quedan sin uso.
"""

import argparse
import asyncio
import hashlib
import json
import re
import sys
import time
from collections.abc import Iterable
from dataclasses import dataclass
from html import unescape as html_unescape
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urljoin, urlparse

import aiohttp
from bs4 import BeautifulSoup
from bs4.element import NavigableString, Tag

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# ── Integración con el proyecto (con fallback standalone) ───────────────────
try:
    from scrapers.base import (
        LegacyBaseScraper as BaseScraper,
        clean_text,
        normalize_key,
        normalize_region,
        normalize_tipo_contrato,
        parse_date,
        parse_renta,
        truncate,
    )
    STANDALONE = False
except ImportError:
    STANDALONE = True
    import itertools
    import logging
    import unicodedata

    def clean_text(t: Any) -> str:
        return re.sub(r"\s+", " ", str(t or "")).strip()

    def normalize_key(t: Any) -> str:
        s = clean_text(t).lower()
        s = unicodedata.normalize("NFD", s)
        return "".join(ch for ch in s if unicodedata.category(ch) != "Mn")

    def truncate(t: Any, n: int) -> str | None:
        s = clean_text(t)
        return s[:n] if s else None

    def normalize_region(t: Any) -> str | None:
        s = clean_text(t)
        if not s:
            return None
        return re.sub(r"^regi[oó]n\s+(?:de(?:l)?\s+)?", "", s, flags=re.I).strip() or None

    def normalize_tipo_contrato(t: Any) -> str | None:
        k = normalize_key(t)
        if not k:
            return None
        if "codigo del trabajo" in k:
            return "Código del Trabajo"
        if re.search(r"\bcontrata\b", k):
            return "Contrata"
        if "honorario" in k:
            return "Honorarios"
        if "planta" in k:
            return "Planta"
        if "reemplazo" in k or "suplencia" in k:
            return "Reemplazo"
        return clean_text(t)[:50] or None

    def parse_date(t: Any) -> date | None:
        s = clean_text(t)
        for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%Y-%m-%d"):
            try:
                return datetime.strptime(s, fmt).date()
            except ValueError:
                continue
        return None

    def parse_renta(t: Any) -> tuple[int | None, int | None, str | None]:
        s = clean_text(t)
        if not s:
            return None, None, None
        montos = []
        for m in re.findall(r"\$\s*([\d.]{5,12})", s):
            try:
                montos.append(int(m.replace(".", "")))
            except ValueError:
                continue
        grado = None
        if g := re.search(r"grado\s+(\d{1,2})\b", s, re.I):
            grado = g.group(1)
        if not montos:
            return None, None, grado
        return min(montos), (max(montos) if len(montos) > 1 else None), grado

    class BaseScraper:  # shim mínimo de LegacyBaseScraper
        def __init__(self, nombre: str, instituciones=None, dry_run=False,
                     delay=0.3, timeout=20, max_results=None) -> None:
            self.nombre = nombre
            self.instituciones = instituciones or []
            self.dry_run = dry_run
            self.delay = delay
            self.timeout = timeout
            self.max_results = max_results
            self.stats = {"nuevas": 0, "actualizadas": 0, "errores": 0,
                          "encontradas": 0}
            self.user_agents = itertools.cycle([
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36",
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/124.0 Safari/537.36",
            ])
            self.logger = logging.getLogger(nombre)
            if not self.logger.handlers:
                h = logging.StreamHandler()
                h.setFormatter(logging.Formatter(
                    "%(asctime)s [%(levelname)s] %(name)s - %(message)s"))
                self.logger.addHandler(h)
            self.logger.setLevel(logging.INFO)
            self.logger.propagate = False

        def match_institucion_id(self, nombre: Any) -> int | None:
            k = normalize_key(nombre)
            if not k:
                return None
            for inst in self.instituciones:
                if normalize_key(inst.get("nombre")) and \
                        normalize_key(inst.get("nombre")) in k:
                    return inst.get("id")
            return None

        def normalize_offer(self, raw: dict[str, Any]) -> dict[str, Any]:
            return raw

        def run(self) -> dict[str, Any]:
            self.logger.warning(
                "Modo STANDALONE (sin scrapers.base): solo dry-run/export, "
                "no se escribe en BD.")
            crudas = self.fetch_ofertas()
            self.stats["encontradas"] = len(crudas)
            for raw in crudas:
                oferta = self.parse_oferta(raw)
                if oferta and self.dry_run:
                    print(f"  [EP] {clean_text(oferta.get('cargo'))[:60]:60} | "
                          f"{clean_text(oferta.get('institucion_nombre'))[:40]}")
            return dict(self.stats)


BASE_URL = "https://www.empleospublicos.cl"
LIST_URL = f"{BASE_URL}/pub/convocatorias/convocatorias.aspx"
LIST_CARD_SELECTOR = "div.caja.row.primerEmpleo, div.caja.row"
# El portal se reescribió (jun-2026): el listado HTML en convocatorias.aspx dejó
# de existir (ese .aspx ahora devuelve error y redirige al home SPA). Las
# convocatorias se sirven desde esta API JSON interna que consume el front nuevo.
# Formato: {"total": N, "data": [ {Cargo, Institución / Entidad, Ministerio,
# Región, Ciudad, Renta Bruta, Fecha Inicio, Fecha Cierre Convocatoria,
# Tipo de Vacante, Cargo Profesional, Nº de Vacantes, url, EstadoInferencia} ]}.
API_BASE = "https://empleospublicos.cl"
API_URL = f"{API_BASE}/apiConvocatorias.ashx"
API_PAGE_SIZE = 200
DETAIL_LINK_SELECTOR = (
    'a.btnverficha[href], '
    'a[href*="convpostularavisoTrabajo"][href], '
    'a[href*="convFicha"][href]'
)
BUTTON_TEXTS = {
    "ver bases",
    "postula en linea",
}
BADGE_TEXTS = {
    "solo difusion",
    "solo difusion interna",
}
BAD_CARGO_TEXTS = BUTTON_TEXTS | BADGE_TEXTS
HEADING_TAGS = ("h2", "h3", "h4", "strong")

# Helper compartido para detectar pasos de postulación por palabras clave
# (mismo criterio que el resto de scrapers vía enrich).
try:
    from extraction.text_sections import extraer_pasos_postulacion
except Exception:  # pragma: no cover
    extraer_pasos_postulacion = None  # type: ignore[assignment]
# Tier CRITICAL: la fuente más densa del país. Damos margen de timeout (la
# Servicio Civil suele ser lenta en horario peak) y un reintento extra.
DEFAULT_TIMEOUT = 20
DEFAULT_MAX_ATTEMPTS = 4

FUENTE_ID = 1  # id de empleospublicos.cl como fuente agregadora
SECTOR_DEFAULT = "Gobierno Central / Servicio Civil"

# empleospublicos.cl es un PORTAL DE EMPLEOS: se confía en que sus registros son
# vacantes reales. Por eso, en vez de un allowlist estrecho de estados "abiertos"
# (que descartaba avisos con estados válidos no listados — p. ej. "en evaluación",
# "recepción", "prórroga" — y además cortaba la paginación antes de tiempo), se
# usa un DENYLIST por substring: sólo se descartan los estados claramente
# CERRADOS/terminales. Cualquier otro estado (incl. desconocido o vacío) se
# CONSERVA; su vigencia real la resuelve la fecha de cierre + OFFER_STATUS_SQL.
# Los términos están normalizados (minúsculas, sin tildes) como normalize_key.
_ESTADOS_CERRADOS_EP = (
    "cerrad", "finaliz", "vencid", "desiert", "anulad", "adjudicad",
    "expirad", "suspendid", "concluid", "eliminad", "rechazad", "no vigente",
)

CAMPOS_EXPORT = ["id_externo", "fuente_id", "institucion_nombre", "sector", "cargo",
                 "area_profesional", "tipo_cargo", "nivel", "region", "ciudad",
                 "renta_bruta_min", "renta_bruta_max", "renta_texto",
                 "fecha_publicacion", "fecha_cierre", "url_original",
                 "descripcion", "requisitos_texto"]


@dataclass(slots=True)
class PageRequest:
    method: str
    url: str
    data: dict[str, str] | None = None

    def signature(self) -> tuple[str, str, tuple[tuple[str, str], ...]]:
        payload = tuple(sorted((self.data or {}).items()))
        return self.method.upper(), self.url, payload


class AsyncRateLimiter:
    def __init__(self, delay: float) -> None:
        self.delay = max(delay, 0)
        self._lock = asyncio.Lock()
        self._next_slot = 0.0

    async def wait(self) -> None:
        # Reservar el slot con el lock, pero dormir fuera de él
        # Así los workers concurrentes se turnan sin bloquearse entre sí
        async with self._lock:
            now = asyncio.get_running_loop().time()
            self._next_slot = max(self._next_slot, now) + self.delay
            sleep_time = self._next_slot - now - self.delay
        if sleep_time > 0:
            await asyncio.sleep(sleep_time)


def _proxy_cl_configurado() -> str | None:
    """URL del proxy residencial chileno si está configurada (PROXY_CL)."""
    try:
        from config import config as _cfg
        valor = (_cfg.PROXY_CL or "").strip()
    except Exception:
        import os
        valor = os.getenv("PROXY_CL", "").strip()
    return valor or None


#: Las fichas de ofertas ya guardadas se vuelven a leer una vez por semana
#: (escalonado por hash de URL), no en cada corrida: la ficha casi no cambia
#: y, si el portal obliga a salir por proxy, cada ficha cuesta tráfico pagado.
DIAS_REFRESCO_FICHA = 7


class EmpleosPublicosScraper(BaseScraper):
    """Scraper principal para convocatorias activas de empleospublicos.cl."""

    def __init__(
        self,
        instituciones: list[dict[str, Any]] | None = None,
        dry_run: bool = False,
        max_results: int | None = None,
        strict_institution_match: bool = False,
        delay: float = 0.3,
        verify_ssl: bool = True,
        verbose: bool = False,
    ) -> None:
        self.strict_institution_match = strict_institution_match
        self.verify_ssl = verify_ssl
        self.verbose = verbose
        super().__init__(
            nombre="scraper.empleos_publicos",
            instituciones=instituciones,
            dry_run=dry_run,
            delay=delay,
            timeout=DEFAULT_TIMEOUT,
            max_results=max_results,
        )
        self.scope_url_patterns = [
            "https://www.empleospublicos.cl/%",
            "https://empleospublicos.cl/%",
            "http://www.empleospublicos.cl/%",
            "http://empleospublicos.cl/%",
        ]
        self._rate_limiter = AsyncRateLimiter(self.delay)
        # 30 detalles concurrentes: empíricamente la API soporta ese paralelismo
        # sin throttle agresivo. El semáforo evita saturar el servidor.
        self._detail_semaphore = asyncio.Semaphore(30)
        # Respaldo por proxy residencial chileno (PROXY_CL) ante bloqueo por IP:
        # el portal ya geobloqueó runners de datacenter (ver run_all.py). Se
        # parte SIN proxy y solo si el portal devuelve 403 se activa para el
        # resto de la corrida: si el servidor no está bloqueado, no se paga
        # tráfico de proxy.
        self._proxy_cl = _proxy_cl_configurado()
        self._usar_proxy = False
        self.stats.setdefault("detalles_omitidos", 0)
        # Filas en esquema estándar acumuladas durante el run (para --export)
        self.filas_estandar: list[dict[str, Any]] = []

    def fetch_ofertas(self) -> list[dict[str, Any]]:
        return asyncio.run(self._fetch_ofertas_async())

    def parse_oferta(self, raw: dict[str, Any]) -> dict[str, Any] | None:
        raw = dict(raw)
        raw["region"] = self._region_ep(raw.get("region"), raw.get("ciudad"))
        raw["institucion_id"] = raw.get("institucion_id") or self.match_institucion_id(
            raw.get("institucion_nombre")
        )
        if self.strict_institution_match and not raw.get("institucion_id"):
            self.logger.warning(
                "evento=skip_oferta_sin_match scraper=%s institucion=%s cargo=%s",
                self.nombre,
                raw.get("institucion_nombre"),
                raw.get("cargo"),
            )
            return None
        # Acumular la versión homologada al esquema estándar (no afecta BD)
        self.filas_estandar.append(self.a_esquema_estandar(raw))
        return self.normalize_offer(raw)

    @staticmethod
    def _region_ep(region, ciudad=None):
        """Preferir la región explícita; si no hay, comuna verificada exacta."""
        from normalization.regiones_chile import region_chile, region_por_comuna
        return region_chile(region) or normalize_region(region) or region_por_comuna(ciudad)

    # ── Homologación al esquema estándar de la sesión ───────────────────────
    @staticmethod
    def _nivel(cargo: str | None) -> str:
        c = normalize_key(cargo)
        if any(w in c for w in ("director", "jefe", "jefa", "jefatura",
                                "gerente", "subdirector", "seremi")):
            return "Directivo"
        if any(w in c for w in ("tecnico", "auxiliar", "administrativo",
                                "conductor", "chofer", "secretari",
                                "operador", "vigilante")):
            return "Técnico"
        return "Profesional"

    def a_esquema_estandar(self, o: dict[str, Any]) -> dict[str, Any]:
        """Mapea la oferta interna a las 18 columnas homologadas."""
        return {
            "id_externo": o.get("id_externo"),
            "fuente_id": FUENTE_ID,
            "institucion_nombre": o.get("institucion_nombre"),
            "sector": SECTOR_DEFAULT,
            "cargo": o.get("cargo"),
            "area_profesional": o.get("area_profesional"),
            "tipo_cargo": o.get("tipo_contrato") or "Contrata",
            "nivel": self._nivel(o.get("cargo")),
            "region": o.get("region"),
            "ciudad": o.get("ciudad"),
            "renta_bruta_min": o.get("renta_bruta_min"),
            "renta_bruta_max": o.get("renta_bruta_max"),
            "renta_texto": o.get("renta_texto"),
            "fecha_publicacion": o.get("fecha_publicacion"),
            "fecha_cierre": o.get("fecha_cierre"),
            "url_original": o.get("url_oferta"),
            "descripcion": truncate(o.get("descripcion"), 2000),
            "requisitos_texto": truncate(o.get("requisitos"), 2000),
        }

    def exportar(self, prefijo: str) -> None:
        import csv
        import json
        serializable = []
        for fila in self.filas_estandar:
            f = dict(fila)
            for k in ("fecha_publicacion", "fecha_cierre"):
                if isinstance(f.get(k), date):
                    f[k] = f[k].isoformat()
            serializable.append({k: f.get(k) for k in CAMPOS_EXPORT})
        Path(prefijo + ".json").write_text(
            json.dumps(serializable, ensure_ascii=False, indent=2),
            encoding="utf-8")
        with open(prefijo + ".csv", "w", encoding="utf-8-sig", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=CAMPOS_EXPORT)
            w.writeheader()
            w.writerows(serializable)
        self.logger.info(
            "evento=export scraper=%s archivos=%s.json/%s.csv filas=%s",
            self.nombre, prefijo, prefijo, len(serializable))

    async def _fetch_ofertas_async(self) -> list[dict[str, Any]]:
        timeout = aiohttp.ClientTimeout(total=self.timeout)
        # ssl: True verifica certificados (default seguro). El flag
        # --no-verify-ssl permite restaurar el comportamiento antiguo
        # (ssl=False) si un proxy corporativo intercepta TLS.
        connector = aiohttp.TCPConnector(
            limit=10, limit_per_host=10,
            ssl=None if self.verify_ssl else False,
        )
        headers = {
            "Accept": "application/json, text/javascript, */*; q=0.9",
            "Accept-Language": "es-CL,es;q=0.9,en;q=0.8",
            "Referer": f"{API_BASE}/",
        }

        ofertas: list[dict[str, Any]] = []
        urls_vistas: set[str] = set()

        async with aiohttp.ClientSession(timeout=timeout, connector=connector, headers=headers) as session:
            pagina = 1
            total_api: int | None = None
            while True:
                if self.max_results and len(ofertas) >= self.max_results:
                    break

                page_url = f"{API_URL}?page={pagina}&pageSize={API_PAGE_SIZE}"
                self.logger.info(
                    "evento=pagina_inicio scraper=%s pagina=%s url=%s",
                    self.nombre,
                    pagina,
                    API_URL,
                )
                texto = await self._request_text(
                    session, PageRequest(method="GET", url=page_url)
                )
                try:
                    payload = json.loads(texto)
                except (json.JSONDecodeError, ValueError) as exc:
                    # La API dejó de responder JSON (probable cambio del portal).
                    # Cortamos; el resumen found=0 dispara la alerta de fuente caída.
                    self.logger.warning(
                        "evento=api_respuesta_no_json scraper=%s pagina=%s len=%s error=%s",
                        self.nombre,
                        pagina,
                        len(texto or ""),
                        exc,
                    )
                    break

                registros = payload.get("data") or []
                if total_api is None:
                    total_api = payload.get("total")
                if not registros:
                    self.logger.info(
                        "evento=pagina_vacia scraper=%s pagina=%s",
                        self.nombre,
                        pagina,
                    )
                    break

                nuevos_en_pagina = 0
                for registro in registros:
                    oferta = self._oferta_desde_api(registro)
                    if not oferta:
                        continue
                    if oferta["url_oferta"] in urls_vistas:
                        continue
                    urls_vistas.add(oferta["url_oferta"])
                    ofertas.append(oferta)
                    nuevos_en_pagina += 1
                    if self.max_results and len(ofertas) >= self.max_results:
                        break

                # Cortes de paginación: página incompleta, total cubierto, o sin
                # avances (defensa anti-bucle si la API ignora el parámetro page).
                if len(registros) < API_PAGE_SIZE:
                    break
                if total_api and len(ofertas) >= total_api:
                    break
                if nuevos_en_pagina == 0:
                    break
                pagina += 1

            self.logger.info(
                "evento=listado_completo scraper=%s paginas=%s ofertas=%s total_api=%s",
                self.nombre,
                pagina,
                len(ofertas),
                total_api,
            )

            ofertas = ofertas[: self.max_results] if self.max_results else ofertas
            # Solo se descarga la ficha de ofertas nuevas (o las que toca
            # refrescar hoy). Las demás conservan descripción y requisitos ya
            # guardados: el upsert hace COALESCE con lo existente.
            vigentes = self._urls_con_ficha_vigente([o["url_oferta"] for o in ofertas])
            a_enriquecer = [o for o in ofertas if o["url_oferta"] not in vigentes]
            sin_ficha = [o for o in ofertas if o["url_oferta"] in vigentes]
            self.stats["detalles_omitidos"] = len(sin_ficha)
            self.logger.info(
                "evento=fichas scraper=%s a_descargar=%s omitidas=%s proxy=%s",
                self.nombre, len(a_enriquecer), len(sin_ficha), self._usar_proxy,
            )
            enriched = await self._enriquecer_ofertas(session, a_enriquecer)
            return enriched + sin_ficha

    def _oferta_desde_api(self, registro: dict[str, Any]) -> dict[str, Any] | None:
        """Mapea un registro de ``apiConvocatorias.ashx`` al esquema interno.

        La API entrega datos estructurados (cargo, institución, región, renta,
        fechas, tipo de vacante, estamento, vacantes) que antes había que extraer
        de la ficha. La descripción y el correo NO vienen en la API: se completan
        después en ``_enriquecer_con_detalle`` desde la ficha del aviso (``url``).
        """
        estado = normalize_key(registro.get("EstadoInferencia"))
        # Denylist: sólo se descartan estados claramente cerrados; el resto se
        # conserva (ver nota en _ESTADOS_CERRADOS_EP). Antes era un allowlist
        # estrecho que botaba avisos válidos y cortaba la paginación temprano.
        if estado and any(term in estado for term in _ESTADOS_CERRADOS_EP):
            return None

        url = clean_text(registro.get("url"))
        if not url:
            return None
        url = urljoin(API_BASE, url)

        cargo = truncate(html_unescape(clean_text(registro.get("Cargo"))), 500)
        if not cargo:
            return None

        jerarquia = self._jerarquia_institucion_api(registro)
        inst_id, inst_nombre = self._resolver_institucion(jerarquia)
        tipo = normalize_tipo_contrato(registro.get("Tipo de Vacante"))
        renta_min = self._parse_renta_api(registro.get("Renta Bruta"))
        area = truncate(html_unescape(clean_text(registro.get("Área de Trabajo"))), 200)
        ciudad = truncate(html_unescape(clean_text(registro.get("Ciudad"))), 120)

        return {
            "id_externo": self._extraer_id_externo(url),
            "cargo": cargo,
            "institucion_nombre": truncate(inst_nombre or jerarquia, 300),
            "institucion_id": inst_id,
            "descripcion": None,
            "requisitos": None,
            "tipo_contrato": tipo,
            "region": self._region_ep(registro.get("Región"), ciudad),
            "ciudad": ciudad,
            "renta_bruta_min": renta_min,
            "renta_bruta_max": None,
            "renta_texto": self._renta_texto_api(renta_min),
            "grado_eus": None,
            "jornada": None,
            "area_profesional": area or self._inferir_area_profesional(cargo),
            "fecha_publicacion": self._parse_fecha_api(registro.get("Fecha Inicio")),
            "fecha_cierre": self._parse_fecha_api(registro.get("Fecha Cierre Convocatoria")),
            "url_oferta": url,
            "url_bases": url,
            "estado": "activo",
            "numero_vacantes": self._solo_entero(registro.get("Nº de Vacantes")),
            "calidad_juridica": tipo,
            "estamento": truncate(
                html_unescape(clean_text(registro.get("Cargo Profesional"))), 60
            ),
            # Si la jerarquía baja a un establecimiento más específico que la
            # institución resuelta (hospital, CRS, jardín), ese es el lugar de
            # desempeño real. La ficha puede refinarlo después.
            "lugar_desempenio": truncate(
                self._lugar_desde_jerarquia(jerarquia, inst_nombre), 200
            ) or None,
        }

    @staticmethod
    def _jerarquia_institucion_api(registro: dict[str, Any]) -> str | None:
        """Arma 'Ministerio / Institución / Entidad' para resolver el organismo
        empleador contra el catálogo (``_resolver_institucion``)."""
        partes = [
            clean_text(html_unescape(str(registro.get("Ministerio") or ""))),
            clean_text(html_unescape(str(registro.get("Institución / Entidad") or ""))),
        ]
        partes = [p for p in partes if p]
        return " / ".join(partes) or None

    @staticmethod
    def _parse_fecha_api(valor: Any) -> date | None:
        """'12/06/2026 0:00:00' → date(2026, 6, 12)."""
        s = clean_text(valor)
        if not s:
            return None
        return parse_date(s.split(" ")[0])

    @staticmethod
    def _parse_renta_api(valor: Any) -> int | None:
        """'1.872.393,00' o '1872393,00' → 1872393 (ignora decimales/separadores)."""
        s = clean_text(valor)
        if not s:
            return None
        entero = re.sub(r"[^\d]", "", s.split(",")[0])
        if not entero:
            return None
        monto = int(entero)
        return monto if monto > 0 else None

    @staticmethod
    def _renta_texto_api(monto: int | None) -> str | None:
        if not monto:
            return None
        return "$" + f"{monto:,}".replace(",", ".")

    async def _enriquecer_ofertas(
        self,
        session: aiohttp.ClientSession,
        ofertas: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        async def worker(oferta: dict[str, Any]) -> dict[str, Any]:
            async with self._detail_semaphore:
                try:
                    return await self._enriquecer_con_detalle(session, oferta)
                except Exception as exc:  # pragma: no cover - defensa runtime
                    self.logger.exception(
                        "evento=detalle_error scraper=%s url=%s error=%s",
                        self.nombre,
                        oferta.get("url_oferta"),
                        exc,
                    )
                    self.stats["errores"] += 1
                    return oferta

        tasks = [asyncio.create_task(worker(oferta)) for oferta in ofertas]
        resultados: list[dict[str, Any]] = []
        for task in asyncio.as_completed(tasks):
            resultados.append(await task)
        return resultados

    def _kwargs_proxy(self) -> dict[str, Any]:
        if not self._usar_proxy:
            return {}
        # El proxy residencial intercepta TLS: igual que config.aplicar_proxy
        # (requests) se desactiva la verificación SOLO en este tramo.
        return {"proxy": self._proxy_cl, "ssl": False}

    def _activar_proxy(self, url: str) -> bool:
        """Activa el proxy chileno ante el primer 403. True si se activó."""
        if self._usar_proxy or not self._proxy_cl:
            if not self._proxy_cl and not getattr(self, "_aviso_sin_proxy", False):
                self._aviso_sin_proxy = True
                self.logger.error(
                    "evento=bloqueo_ip scraper=%s url=%s detalle=%s",
                    self.nombre, url,
                    "el portal responde 403 a esta IP y PROXY_CL no está configurado",
                )
            return False
        self._usar_proxy = True
        self.logger.warning(
            "evento=proxy_activado scraper=%s motivo=403 url=%s", self.nombre, url)
        return True

    def _urls_con_ficha_vigente(self, urls: list[str]) -> set[str]:
        """URLs ya guardadas con ficha leída que NO toca refrescar hoy.

        Cada oferta conocida se relee una vez cada DIAS_REFRESCO_FICHA días,
        repartidas por hash de URL para no concentrar el trabajo en un día.
        Ante cualquier error de DB (dry-run sin base, standalone) devuelve
        vacío: se leen todas las fichas, como antes."""
        if not urls:
            return set()
        try:
            conn = self.get_connection()
        except Exception:
            return set()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT url_oferta FROM ofertas
                    WHERE url_oferta = ANY(%s)
                      AND descripcion IS NOT NULL
                      AND requisitos IS NOT NULL
                    """,
                    (urls,),
                )
                conocidas = {fila[0] for fila in cur.fetchall()}
        except Exception as exc:
            self.logger.warning("evento=ficha_cache_error scraper=%s error=%s", self.nombre, exc)
            return set()
        finally:
            try:
                conn.close()
            except Exception:
                pass
        hoy = date.today().toordinal() % DIAS_REFRESCO_FICHA
        return {u for u in conocidas
                if int(hashlib.sha1(u.encode()).hexdigest(), 16) % DIAS_REFRESCO_FICHA != hoy}

    async def _request_text(
        self,
        session: aiohttp.ClientSession,
        request: PageRequest,
    ) -> str:
        texto, _ = await self._request_text_y_url(session, request)
        return texto

    async def _request_text_y_url(
        self,
        session: aiohttp.ClientSession,
        request: PageRequest,
    ) -> tuple[str, str]:
        """Como ``_request_text`` pero devuelve además la URL FINAL tras seguir
        redirects. Los avisos pizarrón pueden redirigir al portal de empleo
        propio de la institución (p.ej. junji.myfront.cl) y el parser necesita
        saberlo para no leer esa página como si fuera una ficha del portal."""
        last_error: Exception | None = None
        # 4 intentos (1 + 3 retries) con backoff exponencial corto. Antes
        # eran 3 intentos lo que hacía que ofertas se perdieran cuando el
        # Servicio Civil tarda en responder en horario peak.
        for attempt in range(1, DEFAULT_MAX_ATTEMPTS + 1):
            try:
                await self._rate_limiter.wait()
                headers = {
                    "User-Agent": next(self.user_agents),
                    "Cache-Control": "no-cache",
                }
                async with session.request(
                    request.method.upper(),
                    request.url,
                    data=request.data,
                    headers=headers,
                    allow_redirects=True,
                    **self._kwargs_proxy(),
                ) as response:
                    # 404/410 son terminales: no reintentamos.
                    if response.status in {404, 410}:
                        response.raise_for_status()
                    # 403 del portal = bloqueo por IP: si hay proxy chileno,
                    # se activa y se reintenta de inmediato (usa 1 de los 4 intentos).
                    if response.status == 403 and self._activar_proxy(request.url):
                        continue
                    if response.status in {403, 429, 500, 502, 503, 504}:
                        response.raise_for_status()
                    texto = await response.text(encoding="utf-8", errors="ignore")
                    return texto, str(response.url)
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                last_error = exc
                if attempt >= DEFAULT_MAX_ATTEMPTS:
                    break
                backoff = min(8, 2 ** (attempt - 1))
                self.logger.warning(
                    "evento=request_retry scraper=%s url=%s intento=%s espera=%s error=%s",
                    self.nombre,
                    request.url,
                    attempt,
                    backoff,
                    exc,
                )
                await asyncio.sleep(backoff)
        if last_error is not None:
            raise last_error
        raise aiohttp.ClientError(f"Request fallido tras {DEFAULT_MAX_ATTEMPTS} intentos: {request.url}")

    def _parsear_listado(self, html: str) -> list[dict[str, Any]]:
        soup = BeautifulSoup(html, "html.parser")
        ofertas: list[dict[str, Any]] = []
        urls_vistas: set[str] = set()

        for tarjeta in soup.select(LIST_CARD_SELECTOR):
            try:
                oferta = self._parsear_tarjeta(tarjeta)
            except Exception as exc:  # pragma: no cover - defensa runtime
                self.logger.warning(
                    "evento=tarjeta_error scraper=%s error=%s",
                    self.nombre,
                    exc,
                )
                continue
            if not oferta:
                continue
            if oferta["url_oferta"] in urls_vistas:
                continue
            urls_vistas.add(oferta["url_oferta"])
            ofertas.append(oferta)
        return ofertas

    def _parsear_tarjeta(self, tarjeta: Tag) -> dict[str, Any] | None:
        titulo_el = tarjeta.select_one("div#bx_titulos")
        cargo = clean_text(titulo_el.get_text(" ", strip=True) if titulo_el else "")

        # Si el div principal tiene un badge ("Solo Difusión") en vez del cargo real,
        # buscamos el título en otros elementos de la tarjeta.
        if self._es_cargo_basura(cargo):
            cargo = self._extraer_cargo_alternativo(tarjeta)
            if self._es_cargo_basura(cargo):
                return None

        link = self._seleccionar_link_detalle(tarjeta)
        if not link:
            return None

        detail_url = urljoin(LIST_URL, link.get("href", ""))
        resumen = tarjeta.select_one("div#bx_resumen")
        institucion = None
        descripcion = None
        plazos_texto = None

        if resumen:
            institucion_el = resumen.find("strong")
            plazos_el = resumen.find("em")
            institucion = self._limpiar_jerarquia_institucion(
                clean_text(institucion_el.get_text(" ", strip=True) if institucion_el else "")
            )
            plazos_texto = clean_text(plazos_el.get_text(" ", strip=True) if plazos_el else "")
            descripcion = self._extraer_resumen_sin_campos(resumen)

        fecha_publicacion, fecha_cierre = self._extraer_rango_fechas(
            plazos_texto or clean_text(tarjeta.get_text(" ", strip=True))
        )

        return {
            "id_externo": self._extraer_id_externo(detail_url),
            "cargo": truncate(cargo, 500),
            "institucion_nombre": truncate(institucion, 300),
            "descripcion": descripcion or None,
            "requisitos": None,
            "tipo_contrato": None,
            "region": None,
            "ciudad": None,
            "renta_bruta_min": None,
            "renta_bruta_max": None,
            "renta_texto": None,
            "grado_eus": None,
            "jornada": None,
            "area_profesional": self._inferir_area_profesional(cargo),
            "fecha_publicacion": fecha_publicacion,
            "fecha_cierre": fecha_cierre,
            "url_oferta": detail_url,
            "url_bases": None,
            "estado": "activo",
        }

    async def _resolver_url_directa(
        self,
        session: aiohttp.ClientSession,
        url: str | None,
    ) -> str | None:
        """HEAD request para resolver redirects y obtener la URL directa."""
        if not url:
            return url
        try:
            await self._rate_limiter.wait()
            async with session.head(
                url,
                allow_redirects=True,
                headers={"User-Agent": next(self.user_agents)},
                timeout=aiohttp.ClientTimeout(total=10),
                **self._kwargs_proxy(),
            ) as resp:
                final = str(resp.url)
                if resp.status < 400 and final != url:
                    self.logger.debug("url_bases redirect: %s → %s", url, final)
                    return final
        except (aiohttp.ClientError, asyncio.TimeoutError):
            pass
        return url

    async def _enriquecer_con_detalle(
        self,
        session: aiohttp.ClientSession,
        oferta: dict[str, Any],
    ) -> dict[str, Any]:
        html, url_final = await self._request_text_y_url(
            session,
            PageRequest(method="GET", url=oferta["url_oferta"]),
        )
        soup = BeautifulSoup(html, "html.parser")

        # Aviso con postulación en portal externo (junji.myfront.cl, hiring
        # room de la institución, etc.): esa página NO es una ficha del portal
        # y parsearla con los selectores de empleospublicos mezclaba datos de
        # otra página. Va por un extractor propio, conservador.
        if not self._es_url_del_portal(url_final):
            return self._parsear_detalle_externo(soup, oferta, url_final)

        # La ficha redirigió al home del SPA (aviso caído o URL vieja): no hay
        # nada que parsear, y el heading-map sobre el home mezclaría cargos e
        # instituciones de OTROS avisos. Conservamos los datos de la API.
        if self._es_home_del_portal(url_final, oferta["url_oferta"]):
            resultado = dict(oferta)
            self._anexar_como_postular(
                resultado, self._componer_como_postular(BeautifulSoup("", "html.parser"))
            )
            return resultado

        iframe = soup.select_one('iframe#ifFicha[src], iframe[src*="avisopizarronficha.aspx"][src]')
        if iframe and iframe.get("src"):
            iframe_url = urljoin(oferta["url_oferta"], iframe["src"])
            html = await self._request_text(session, PageRequest(method="GET", url=iframe_url))
            soup = BeautifulSoup(html, "html.parser")

        resultado = self._parsear_detalle(soup, oferta)
        resultado["url_bases"] = await self._resolver_url_directa(
            session, resultado.get("url_bases"),
        )
        return resultado

    @staticmethod
    def _es_url_del_portal(url: str | None) -> bool:
        host = (urlparse(url or "").netloc or "").lower()
        return not host or host == "empleospublicos.cl" or host.endswith(".empleospublicos.cl")

    @staticmethod
    def _es_home_del_portal(url_final: str, url_pedida: str) -> bool:
        """True si pedimos una ficha (URL con path/query) y terminamos en el
        home del SPA — el patrón de redirect del portal reescrito (jun-2026)
        cuando el aviso ya no existe."""
        final = urlparse(url_final or "")
        pedida = urlparse(url_pedida or "")
        return (
            not final.path.strip("/")
            and not final.query
            and bool(pedida.path.strip("/") or pedida.query)
        )

    def _parsear_detalle(self, soup: BeautifulSoup, oferta: dict[str, Any]) -> dict[str, Any]:
        resultado = dict(oferta)
        metadata = self._extraer_metadata_detalle(soup)

        resultado["cargo"] = truncate(
            metadata.get("cargo") or resultado.get("cargo"),
            500,
        )
        resultado["institucion_nombre"] = truncate(
            metadata.get("institucion_nombre") or resultado.get("institucion_nombre"),
            300,
        )
        resultado["tipo_contrato"] = (
            metadata.get("tipo_contrato")
            or self._extraer_tipo_desde_texto(metadata.get("condiciones"))
            or resultado.get("tipo_contrato")
        )
        resultado["ciudad"] = metadata.get("ciudad") or resultado.get("ciudad")
        resultado["region"] = self._region_ep(
            metadata.get("region") or resultado.get("region"), resultado.get("ciudad"))
        resultado["jornada"] = metadata.get("jornada") or self._extraer_jornada(
            metadata.get("condiciones")
        )
        resultado["area_profesional"] = (
            metadata.get("area_profesional")
            or resultado.get("area_profesional")
            or self._inferir_area_profesional(resultado.get("cargo"))
        )
        # Datos estructurados nuevos (empleospublicos los expone en la ficha).
        # La ficha tiene prioridad, pero conservamos el dato de la API como
        # fallback cuando la ficha no lo trae (antes se sobreescribía con None).
        resultado["numero_vacantes"] = metadata.get("numero_vacantes") or resultado.get("numero_vacantes")
        resultado["calidad_juridica"] = metadata.get("calidad_juridica") or resultado.get("calidad_juridica")
        resultado["estamento"] = metadata.get("estamento") or resultado.get("estamento")
        resultado["lugar_desempenio"] = metadata.get("lugar_desempenio") or resultado.get("lugar_desempenio")

        descripcion = self._componer_descripcion(soup) or self._texto_modulos_ficha(
            soup, ("descripcion del cargo", "perfil de la funcion", "objetivo")
        )
        if descripcion:
            resultado["descripcion"] = descripcion

        requisitos = self._componer_requisitos(soup) or self._texto_modulos_ficha(
            soup, ("vacantes/requisitos", "requisitos", "perfil de la funcion")
        )
        if requisitos:
            resultado["requisitos"] = requisitos

        # Correo de contacto de la ficha nueva (#lblCorreoPostulaZonaAzul:
        # "Mail de contacto: x@y"). Habilita el filtro "Postular por correo"
        # sin depender del extractor downstream sobre la descripción.
        correo, correo_es_postulacion = self._correo_ficha(soup)
        if correo:
            # El correo de la ficha es de CONTACTO salvo que el rótulo diga que es
            # para postular. Así no se etiqueta "Postular por correo" un mail que
            # el aviso publica como de consultas/contacto.
            if correo_es_postulacion:
                resultado["email_postulacion"] = resultado.get("email_postulacion") or correo
            else:
                resultado["email_consultas"] = resultado.get("email_consultas") or correo

        # "Cómo postular": detecta pasos en el texto de la ficha o deja la
        # instrucción genérica del portal. Se anexa en líneas propias para que
        # el front lo clasifique como su propia sección.
        como_postular = self._componer_como_postular(soup, correo=correo)
        self._anexar_como_postular(resultado, como_postular)

        renta_texto = self._extraer_renta_texto(soup, metadata)
        renta_min, renta_max, grado_eus = parse_renta(renta_texto)
        if renta_min is None:
            # El sitio suele publicar la renta SIN "$" en #lblRenta
            # (ej: "1.770.239"); parse_renta exige el signo y la pierde.
            renta_min = self._monto_sin_simbolo(
                self._texto_seccion_sin_heading(soup.select_one("#lblRenta")))
        if renta_texto:
            # Conservar el texto original de la renta (homologación de sesión)
            resultado["renta_texto"] = truncate(renta_texto, 300)
        if renta_min is not None:
            resultado["renta_bruta_min"] = renta_min
            resultado["renta_bruta_max"] = renta_max
        if grado_eus:
            resultado["grado_eus"] = grado_eus

        fecha_publicacion, fecha_cierre = self._extraer_fechas_desde_calendario(soup)
        if fecha_publicacion:
            resultado["fecha_publicacion"] = fecha_publicacion
        if fecha_cierre:
            resultado["fecha_cierre"] = fecha_cierre

        resultado["url_bases"] = (
            self._extraer_url_bases(soup, resultado["url_oferta"])
            or resultado.get("url_bases")
        )
        inst_id, inst_nombre = self._resolver_institucion(
            metadata.get("institucion_jerarquia") or resultado.get("institucion_nombre")
        )
        api_inst_id = resultado.get("institucion_id")
        if not api_inst_id:
            resultado["institucion_id"] = inst_id
            if inst_nombre:
                resultado["institucion_nombre"] = truncate(inst_nombre, 300)
        elif inst_id == api_inst_id and inst_nombre:
            resultado["institucion_nombre"] = truncate(inst_nombre, 300)
        elif inst_id and inst_id != api_inst_id:
            # La ficha resolvió una institución DISTINTA a la de la API (pasa
            # cuando el detalle redirige a otra página): la API manda.
            self.logger.info(
                "evento=institucion_ficha_descartada scraper=%s api=%s ficha=%s url=%s",
                self.nombre, api_inst_id, inst_id, resultado.get("url_oferta"),
            )
        if not resultado.get("lugar_desempenio"):
            # La ficha no trae campo "Lugar de desempeño" explícito, pero la
            # jerarquía puede bajar a un establecimiento más específico que la
            # institución resuelta (hospital, CRS, jardín): ese es el lugar.
            resultado["lugar_desempenio"] = truncate(
                self._lugar_desde_jerarquia(
                    metadata.get("institucion_jerarquia"),
                    resultado.get("institucion_nombre"),
                ),
                200,
            ) or None
        return resultado

    def _anexar_como_postular(
        self, resultado: dict[str, Any], como_postular: str | None
    ) -> None:
        """Anexa el bloque "Cómo postular" a la descripción reservándole
        espacio: se recorta PRIMERO la descripción base, así la sección siempre
        llega completa al front aunque la ficha traiga funciones muy largas
        (de lo contrario el truncado final la cortaba por el extremo)."""
        if not como_postular:
            return
        base = resultado.get("descripcion") or ""
        low = base.lower()
        if "cómo postular" in low or "como postular" in low:
            return
        sep = "\n\n" if base else ""
        margen = 2000 - len(como_postular) - len(sep)
        if margen <= 0:
            resultado["descripcion"] = como_postular[:2000]
        else:
            base_cap = truncate(base, margen) if base else ""
            resultado["descripcion"] = base_cap + sep + como_postular

    # ── Avisos con postulación en portal externo (myfront/hirefront, etc.) ──

    _RE_VACANTES_EXTERNO = re.compile(
        r"\bvacantes?\b\s*:?\s*(\d{1,3})\b|\b(\d{1,3})\s+vacantes?\b", re.IGNORECASE
    )
    _RE_ESTAMENTO_EXTERNO = re.compile(
        r"\bestamento\s+(profesional|t[eé]cnico|administrativo|auxiliar|"
        r"directivo|fiscalizador|jefatura)\b",
        re.IGNORECASE,
    )
    _RE_CORREO_CONSULTAS = re.compile(
        r"correos?\s+(?:de\s+)?(?:consultas?|contacto|postulaci[oó]n(?:es)?)\s*:?\s*"
        r"([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})",
        re.IGNORECASE,
    )

    def _parsear_detalle_externo(
        self,
        soup: BeautifulSoup,
        oferta: dict[str, Any],
        url_final: str,
    ) -> dict[str, Any]:
        """Extrae datos cuando el aviso redirige al portal de empleo propio de
        la institución (p.ej. junji.myfront.cl). Esa página no tiene los
        selectores del portal, así que se lee de forma conservadora: JSON-LD
        JobPosting si existe + regex sobre el texto. NUNCA pisa la institución
        que ya resolvió la API (leer encabezados de una página ajena era lo que
        producía avisos atribuidos a otra institución)."""
        resultado = dict(oferta)
        # El botón "Postular" del front usa url_bases cuando la oferta no es
        # postulable en el portal: apuntarla directo al portal externo evita
        # un redirect y sobrevive aunque el aviso salga de empleospublicos.
        resultado["url_bases"] = url_final

        job = self._jobposting_desde_jsonld(soup)
        descripcion = None
        if job:
            descripcion = self._html_a_texto(job.get("description"))
            if not resultado.get("jornada"):
                empleo = normalize_key(job.get("employmentType"))
                if "full" in empleo or "completa" in empleo:
                    resultado["jornada"] = "jornada completa"
                elif "part" in empleo or "parcial" in empleo:
                    resultado["jornada"] = "media jornada"
            if not resultado.get("fecha_cierre"):
                cierre = parse_date(clean_text(job.get("validThrough"))[:10])
                if cierre:
                    resultado["fecha_cierre"] = cierre
            if not resultado.get("institucion_id"):
                organizacion = job.get("hiringOrganization")
                if isinstance(organizacion, dict):
                    organizacion = organizacion.get("name")
                inst_id = self.match_institucion_id(clean_text(organizacion))
                if inst_id:
                    resultado["institucion_id"] = inst_id
                    resultado["institucion_nombre"] = truncate(
                        clean_text(organizacion), 300
                    )
            if not resultado.get("lugar_desempenio"):
                resultado["lugar_desempenio"] = truncate(
                    self._direccion_desde_jsonld(job), 300
                ) or None

        if not descripcion:
            descripcion = self._texto_bajo_encabezado(soup, "descripcion")

        texto_pagina = clean_text(soup.get_text(" ", strip=True))

        if not resultado.get("numero_vacantes"):
            m = self._RE_VACANTES_EXTERNO.search(texto_pagina)
            if m:
                resultado["numero_vacantes"] = int(m.group(1) or m.group(2))
        if not resultado.get("estamento"):
            m = self._RE_ESTAMENTO_EXTERNO.search(descripcion or texto_pagina)
            if m:
                resultado["estamento"] = truncate(m.group(1).capitalize(), 60)
        if not resultado.get("jornada"):
            resultado["jornada"] = self._extraer_jornada(descripcion or texto_pagina)

        # Renta/grado sólo desde la descripción (el resto de la página ajena
        # puede traer cifras que no son remuneración).
        renta_min, renta_max, grado_eus = parse_renta(descripcion or "")
        if renta_min and not resultado.get("renta_bruta_min"):
            resultado["renta_bruta_min"] = renta_min
            resultado["renta_bruta_max"] = renta_max
        if grado_eus and not resultado.get("grado_eus"):
            resultado["grado_eus"] = grado_eus

        correo = None
        m = self._RE_CORREO_CONSULTAS.search(descripcion or "") or (
            self._RE_CORREO_CONSULTAS.search(texto_pagina)
        )
        if m:
            correo = truncate(m.group(1), 200)
            resultado["email_consultas"] = resultado.get("email_consultas") or correo

        if descripcion:
            resultado["descripcion"] = descripcion
        self._anexar_como_postular(resultado, self._como_postular_externo(correo))
        return resultado

    def _como_postular_externo(self, correo: str | None) -> str:
        """Instrucción genérica cuando la postulación NO es en empleospublicos:
        decir "portal de Empleos Públicos" aquí mandaba al usuario al lugar
        equivocado."""
        pasos = [
            "Postula en línea en el portal de postulación de la institución "
            "con el botón “Postular”, dentro del plazo de la convocatoria."
        ]
        if correo:
            pasos.append(f"Ante dudas o consultas, escribe a {correo}.")
        return "Cómo postular:\n" + "\n".join(f"- {p}" for p in pasos)

    def _jobposting_desde_jsonld(self, soup: BeautifulSoup) -> dict[str, Any] | None:
        """Primer bloque JSON-LD con @type JobPosting (los portales de empleo
        tipo myfront/hiringroom lo publican para SEO — es la fuente más
        confiable en una página cuyo HTML no controlamos)."""
        for script in soup.select('script[type="application/ld+json"]'):
            crudo = script.string or script.get_text(" ", strip=True)
            if not crudo:
                continue
            try:
                data = json.loads(crudo)
            except (ValueError, TypeError):
                continue
            pila: list[Any] = [data]
            while pila:
                item = pila.pop()
                if isinstance(item, list):
                    pila.extend(item)
                    continue
                if not isinstance(item, dict):
                    continue
                if normalize_key(item.get("@type")) == "jobposting":
                    return item
                pila.extend(v for v in item.values() if isinstance(v, (dict, list)))
        return None

    @staticmethod
    def _direccion_desde_jsonld(job: dict[str, Any]) -> str | None:
        lugar = job.get("jobLocation")
        if isinstance(lugar, list):
            lugar = lugar[0] if lugar else None
        if not isinstance(lugar, dict):
            return None
        direccion = lugar.get("address")
        if isinstance(direccion, str):
            return clean_text(direccion) or None
        if not isinstance(direccion, dict):
            return None
        partes = [
            clean_text(direccion.get("streetAddress")),
            clean_text(direccion.get("addressLocality")),
        ]
        return ", ".join(p for p in partes if p) or None

    @staticmethod
    def _html_a_texto(html: Any) -> str | None:
        """Descripción JSON-LD (viene como HTML embebido) → texto plano
        conservando saltos de línea entre párrafos."""
        if not html:
            return None
        texto = BeautifulSoup(html_unescape(str(html)), "html.parser").get_text(
            "\n", strip=True
        )
        texto = re.sub(r"[ \t]+", " ", texto)
        texto = re.sub(r"\n{3,}", "\n\n", texto).strip()
        return texto or None

    def _texto_bajo_encabezado(self, soup: BeautifulSoup, clave: str) -> str | None:
        """Texto que sigue a un encabezado cuyo texto normalizado es ``clave``
        (p.ej. "Descripción" en las páginas myfront)."""
        for heading in soup.find_all(HEADING_TAGS):
            if normalize_key(heading.get_text(" ", strip=True)) == clave:
                texto = self._extraer_texto_despues_de_heading(heading)
                if texto:
                    return texto
        return None

    def _detectar_siguiente_pagina(self, html: str, current_url: str) -> PageRequest | None:
        soup = BeautifulSoup(html, "html.parser")

        rel_next = soup.select_one('a[rel="next"][href]')
        if rel_next:
            return PageRequest(method="GET", url=urljoin(current_url, rel_next["href"]))

        _NEXT_TEXTS = {"siguiente", "proxima", "next", "sig", "adelante"}

        for anchor in soup.select(".pagination a[href], .pager a[href], .navPagina a[href], a[href]"):
            text = clean_text(anchor.get_text(" ", strip=True)).lower().rstrip(".")
            href = anchor.get("href", "")
            onclick = anchor.get("onclick", "")

            # Texto exacto o parcial de "siguiente"
            is_next_text = text in _NEXT_TEXTS or text in {">", ">>"} or any(
                t in text for t in _NEXT_TEXTS
            )

            if is_next_text and href and "__doPostBack" not in href:
                return PageRequest(method="GET", url=urljoin(current_url, href))

            payload = onclick or href
            if "__doPostBack" in payload and (is_next_text or text.isdigit()):
                request = self._construir_postback_request(soup, current_url, payload)
                if request:
                    return request
        return None

    def _construir_postback_request(
        self,
        soup: BeautifulSoup,
        current_url: str,
        payload: str,
    ) -> PageRequest | None:
        match = re.search(r"__doPostBack\('([^']*)','([^']*)'\)", payload)
        if not match:
            return None
        event_target, event_argument = match.groups()
        form = soup.find("form")
        if not form:
            return None

        data: dict[str, str] = {}
        for input_el in form.select("input[name]"):
            input_type = (input_el.get("type") or "").lower()
            if input_type not in {"hidden", ""}:
                continue
            data[input_el["name"]] = input_el.get("value", "")

        data["__EVENTTARGET"] = event_target
        data["__EVENTARGUMENT"] = event_argument
        action = form.get("action") or current_url
        return PageRequest(method="POST", url=urljoin(current_url, action), data=data)

    def _seleccionar_link_detalle(self, tarjeta: Tag) -> Tag | None:
        candidatos = tarjeta.select(DETAIL_LINK_SELECTOR)
        if candidatos:
            for link in candidatos:
                texto = clean_text(link.get_text(" ", strip=True)).lower()
                href = link.get("href", "")
                if "convpostularavisoTrabajo" in href or texto == "ver bases":
                    return link
            return candidatos[0]
        # Fallback: cualquier link al dominio dentro de la tarjeta
        for anchor in tarjeta.select("a[href]"):
            href = str(anchor.get("href", ""))
            if "empleospublicos.cl" in href or (href.startswith("/") and len(href) > 1):
                return anchor
        return None

    def _extraer_cargo_alternativo(self, tarjeta: Tag) -> str:
        """Intenta extraer el cargo real cuando div#bx_titulos contiene un badge en vez del título."""
        for selector in ("h2", "h3", "h4", ".card-title", "b"):
            for el in tarjeta.select(selector):
                text = clean_text(el.get_text(" ", strip=True))
                if text and not self._es_cargo_basura(text):
                    return text
        return ""

    def _extraer_resumen_sin_campos(self, resumen: Tag) -> str:
        cloned = BeautifulSoup(str(resumen), "html.parser")
        node = cloned.find()
        if not node:
            return ""
        for selector in ("strong", "em"):
            for child in node.select(selector):
                child.decompose()
        return clean_text(node.get_text(" ", strip=True))

    @staticmethod
    def _limpiar_jerarquia_institucion(texto: str | None) -> str | None:
        """Cuando el campo institución muestra una jerarquía separada por '/'
        (ej: 'Ministerio de Salud / Servicio de Salud X /'), devuelve el segmento
        más a la derecha, que es la entidad empleadora real."""
        if not texto:
            return None
        partes = [p.strip() for p in texto.split("/") if p.strip()]
        return partes[-1] if partes else None

    # Unidades organizacionales que NO identifican por sí solas a la
    # institución empleadora ("Dirección Regional de Magallanes" puede ser de
    # JUNJI, de Reinserción Juvenil, de Aduanas...). Sobre estos segmentos solo
    # se acepta match EXACTO contra el catálogo (que sí tiene aliases con
    # sigla, p.ej. "Dirección Regional de Magallanes SNRSJ"); el matching
    # difuso/substring los cruzaba de institución: el aviso de JUNJI
    # "... / Dirección Regional de Magallanes" terminaba atribuido al Servicio
    # Nacional de Reinserción Social Juvenil por su alias regional.
    _RE_UNIDAD_TERRITORIAL = re.compile(
        r"^(?:sub)?direccion\s+(?:regional|provincial|zonal|metropolitana)\b"
        r"|^oficina\s+(?:regional|provincial)\b"
        r"|^departamento\s+provincial\b"
        r"|^secretaria\s+regional\b"
        r"|^seremi\b"
        r"|^coordinacion\s+(?:regional|provincial)\b"
    )

    @classmethod
    def _es_unidad_territorial(cls, segmento: str | None) -> bool:
        return bool(cls._RE_UNIDAD_TERRITORIAL.match(normalize_key(segmento)))

    def _match_institucion_exacta(self, nombre: str | None) -> int | None:
        """Match por igualdad de clave normalizada (nombre, sigla o alias),
        sin substring ni fuzzy."""
        clave = normalize_key(nombre)
        if not clave:
            return None
        lookup = getattr(self, "_institucion_lookup", None)
        if isinstance(lookup, dict):
            return lookup.get("exact", {}).get(clave)
        # Modo standalone (shim sin lookup precalculado).
        catalogo = getattr(self, "instituciones", None) or getattr(
            self, "_instituciones", None
        ) or []
        for inst in catalogo:
            candidatos = {inst.get("nombre"), inst.get("sigla"), *(inst.get("aliases") or [])}
            if any(normalize_key(c) == clave for c in candidatos if c):
                return inst.get("id")
        return None

    @staticmethod
    def _lugar_desde_jerarquia(
        jerarquia: str | None, inst_nombre: str | None
    ) -> str | None:
        """Lugar de desempeño implícito en la jerarquía del aviso.

        Cuando la jerarquía baja a una entidad MÁS específica que la
        institución resuelta — "Ministerio de Salud / Servicio de Salud
        Metropolitano Sur Oriente / Complejo Hospitalario San José de Maipo"
        con el catálogo conociendo solo al Servicio — ese último segmento es
        el establecimiento donde de verdad se desempeña el cargo. Sin esto se
        perdía: la oferta quedaba atribuida al Servicio y sin lugar. Devuelve
        None si la institución resuelta YA es el segmento más específico (no
        hay nivel extra que rescatar).
        """
        texto = clean_text(jerarquia)
        if not texto:
            return None
        segmentos = [p.strip() for p in texto.split("/") if p.strip()]
        if len(segmentos) < 2:
            return None
        ultimo = segmentos[-1]
        if inst_nombre and normalize_key(ultimo) == normalize_key(inst_nombre):
            return None
        return ultimo

    def _resolver_institucion(self, jerarquia: str | None) -> tuple[int | None, str | None]:
        """Resuelve (institucion_id, institucion_nombre) desde la jerarquía del
        aviso ("Ministerio de Salud / Servicio de Salud X / Hospital Y").

        Prueba los segmentos del más específico al más general y se queda con el
        primero que matchee el catálogo (los hospitales/CRS no suelen estar, pero
        el Servicio de Salud sí). Los segmentos de unidad territorial genérica
        ("Dirección Regional de X") solo matchean por igualdad exacta — ver
        ``_RE_UNIDAD_TERRITORIAL``. Si nada matchea, devuelve como nombre el
        segmento "Servicio de Salud" cuando existe, para no dejarlo sin organismo.
        """
        texto = clean_text(jerarquia)
        if not texto:
            return None, None
        segmentos = [p.strip() for p in texto.split("/") if p.strip()]
        if not segmentos:
            return None, None
        for seg in reversed(segmentos):
            if self._es_unidad_territorial(seg):
                iid = self._match_institucion_exacta(seg)
                if iid:
                    return iid, seg
                continue
            iid = self.match_institucion_id(seg)
            if iid:
                return iid, seg
        servicio = next(
            (sg for sg in segmentos if "servicio de salud" in normalize_key(sg)), None
        )
        if servicio:
            return None, servicio
        # Como nombre de respaldo, preferir el segmento más específico que no
        # sea una unidad territorial genérica.
        identificable = next(
            (sg for sg in reversed(segmentos) if not self._es_unidad_territorial(sg)),
            None,
        )
        return None, identificable or segmentos[-1]

    @staticmethod
    def _solo_entero(valor: Any) -> int | None:
        """Extrae el primer entero de un texto, p.ej. '2 vacantes' → 2."""
        txt = clean_text(valor) or ""
        m = re.search(r"\d+", txt)
        return int(m.group()) if m else None

    def _extraer_metadata_detalle(self, soup: BeautifulSoup) -> dict[str, Any]:
        meta_container = soup.select_one("#lblAvisoTrabajoDatos")
        meta = self._extraer_mapa_encabezados(meta_container)
        # Fallback: el portal migró de la ficha en iframe (#lblAvisoTrabajoDatos)
        # a render inline por encabezados ("Institución", "Renta Bruta",
        # "Condiciones", "Tipo de Vacante", ...). Si el contenedor viejo no aporta
        # la institución, mapeamos por encabezados de TODA la página.
        if not meta.get("institucion"):
            meta = {**self._extraer_mapa_encabezados(soup), **meta}
        condiciones = (
            self._texto_seccion_sin_heading(soup.select_one("#lblCondiciones"))
            or clean_text(meta.get("condiciones"))
            or None
        )
        return {
            "cargo": clean_text(meta.get("convocatoria") or meta.get("cargo")) or None,
            "institucion_nombre": self._limpiar_jerarquia_institucion(
                clean_text(meta.get("institucion") or meta.get("institucion / entidad"))
            ) or None,
            "institucion_jerarquia": clean_text(
                meta.get("institucion") or meta.get("institucion / entidad")
            ) or None,
            "area_profesional": clean_text(meta.get("area de trabajo")) or None,
            "tipo_contrato": normalize_tipo_contrato(meta.get("tipo de vacante")),
            "region": normalize_region(meta.get("region")),
            "ciudad": clean_text(meta.get("ciudad")) or None,
            "jornada": clean_text(meta.get("jornada")) or None,
            "condiciones": condiciones or None,
            "numero_vacantes": self._solo_entero(
                meta.get("numero de vacantes") or meta.get("n° de vacantes")
                or meta.get("vacantes") or meta.get("cupos") or meta.get("numero de cupos")
            ),
            "calidad_juridica": clean_text(meta.get("calidad juridica") or meta.get("calidad")) or None,
            "estamento": clean_text(meta.get("estamento")) or None,
            "lugar_desempenio": clean_text(
                meta.get("lugar de desempeno") or meta.get("lugar de desempeño")
                or meta.get("lugar de trabajo") or meta.get("lugar")
            ) or None,
        }

    def _texto_modulos_ficha(
        self, soup: BeautifulSoup, claves: tuple[str, ...]
    ) -> str | None:
        """Texto de los módulos de la ficha reescrita (jun-2026) cuyo encabezado
        coincide con alguna clave. El portal nuevo organiza la ficha en bloques
        ``.detail-template__module`` (un ``.detail-template__module-head`` + uno o
        más ``.detail-template__subsection``) en vez de los ``#lbl*`` antiguos."""
        partes: list[str] = []
        for modulo in soup.select(".detail-template__module"):
            head_el = modulo.select_one(".detail-template__module-head")
            head = normalize_key(head_el.get_text(" ", strip=True) if head_el else "")
            if not head or not any(clave in head for clave in claves):
                continue
            for sub in modulo.select(".detail-template__subsection"):
                texto = clean_text(sub.get_text(" ", strip=True))
                if texto and normalize_key(texto) != head:
                    partes.append(texto)
        # Dedup conservando orden (subsections a veces repiten el encabezado).
        texto = "\n\n".join(dict.fromkeys(partes))
        return texto or None

    def _correo_ficha(self, soup: BeautifulSoup) -> tuple[str | None, bool]:
        """Correo de la ficha (``#lblCorreoPostulaZonaAzul``: 'Mail de contacto:
        correo@dominio') y si es de POSTULACIÓN.

        En empleospublicos.cl se postula EN LÍNEA (botón "Postular"), así que el
        correo publicado es casi siempre de CONTACTO/consultas, no el canal de
        postulación. Sólo lo tratamos como de postulación si el rótulo lo dice
        explícitamente ("postular"/"enviar/remitir postulación") y NO menciona
        contacto/consultas. Devuelve (correo, es_postulacion)."""
        for sel in ("#lblCorreoPostulaZonaAzul", "[id*='Correo']", "[id*='correo']"):
            el = soup.select_one(sel)
            if not el:
                continue
            texto = el.get_text(" ", strip=True)
            m = re.search(
                r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", texto,
            )
            if m:
                low = texto.lower()
                es_postulacion = bool(
                    re.search(r"(?:enviar|remitir|para)\s+(?:la\s+)?postulaci",
                              low)
                ) and not re.search(r"contacto|consulta|dudas", low)
                return truncate(m.group(0), 200), es_postulacion
        return None, False

    def _componer_como_postular(
        self, soup: BeautifulSoup, correo: str | None = None,
    ) -> str | None:
        """Arma el bloque "Cómo postular" para la ficha del portal.

        1) Si la institución escribió instrucciones (módulo "Cómo postular" /
           "Postulación" / "Instrucciones", o el texto libre de la ficha),
           detecta los pasos por palabras clave (helper compartido).
        2) Si no hay pasos explícitos, deja una instrucción genérica pero exacta
           para el portal: postular en línea antes del cierre. Así la sección
           nunca queda vacía para los avisos de empleospublicos.cl.
        """
        fuentes = [
            self._texto_modulos_ficha(
                soup,
                ("como postular", "postulacion", "forma de postulacion",
                 "instrucciones", "proceso de postulacion"),
            ),
            self._texto_seccion_sin_heading(soup.select_one("#lblTexto")),
            self._texto_seccion_sin_heading(soup.select_one("#lblCondiciones")),
        ]
        texto = "\n".join(t for t in fuentes if t)
        pasos: list[str] = []
        if extraer_pasos_postulacion is not None and texto:
            pasos = extraer_pasos_postulacion(texto)
        if not pasos:
            pasos = [
                "Postula en línea en el portal de Empleos Públicos con el botón "
                "“Postular”, dentro del plazo de la convocatoria."
            ]
            if correo:
                pasos.append(f"Ante dudas o consultas, escribe a {correo}.")
        return "Cómo postular:\n" + "\n".join(f"- {p}" for p in pasos)

    def _componer_descripcion(self, soup: BeautifulSoup) -> str | None:
        # La ficha estándar de concurso agrupa Objetivo/Funciones dentro de
        # #lblFunciones; los "avisos de trabajo" (convpostularavisoTrabajo.aspx)
        # los publican como encabezados h3 sueltos bajo "Descripción del Cargo".
        funciones = self._extraer_mapa_encabezados(soup.select_one("#lblFunciones"))
        objetivo = funciones.get("objetivo del cargo") or self._texto_bajo_encabezado(
            soup, "objetivo del cargo")
        funcs = funciones.get("funciones del cargo") or self._texto_bajo_encabezado(
            soup, "funciones del cargo")
        bloques = [
            ("Objetivo del cargo", objetivo),
            ("Funciones del cargo", funcs),
        ]
        return self._unir_bloques(bloques)

    def _componer_requisitos(self, soup: BeautifulSoup) -> str | None:
        # La ficha estándar de concurso usa #lbl*; los "avisos de trabajo"
        # (convpostularavisoTrabajo.aspx, municipales) usan #article* con la misma
        # información. Se aceptan ambos para no perder Formación/Experiencia/etc.
        # Competencias: solo los nombres, sin las definiciones completas
        competencias = self._extraer_nombres_competencias(
            soup.select_one("#lblCompetencias, #articleCompetencias"))
        bloques = [
            ("Formacion educacional", self._truncar_seccion(
                self._texto_seccion_sin_heading(
                    soup.select_one("#lblFormacion, #articleFormacion")), 800
            )),
            ("Especializacion y capacitacion", self._truncar_seccion(
                self._texto_seccion_sin_heading(
                    soup.select_one("#lblEspecializaciones, #articleEspecializaciones")), 400
            )),
            ("Experiencia", self._truncar_seccion(
                self._texto_seccion_sin_heading(
                    soup.select_one("#lblExperiencias, #articleExperiencias")), 500
            )),
            ("Competencias requeridas", competencias),
            # Excluidos intencionalmente:
            # - "Requisitos generales": boilerplate legal idéntico en todos los cargos
            # - "Criterios": tabla del proceso evaluativo (etapas, puntajes, comisión)
        ]
        return self._unir_bloques(bloques)

    def _extraer_nombres_competencias(self, node: Tag | None) -> str | None:
        """Extrae solo los nombres de las competencias, sin sus definiciones."""
        if not node:
            return None
        nombres: list[str] = []
        for tag in node.find_all(HEADING_TAGS):
            name = clean_text(tag.get_text(" ", strip=True))
            # Los nombres de competencias son cortos; ignorar headings de sección
            if name and len(name) < 80 and normalize_key(name) not in {"competencias", "definicion"}:
                nombres.append(name)
        if nombres:
            return ", ".join(nombres)
        # Fallback: texto truncado si no hay headings
        return self._truncar_seccion(self._texto_seccion_sin_heading(node), 300)

    def _truncar_seccion(self, text: str | None, max_chars: int) -> str | None:
        """Trunca texto al límite indicado, cortando en punto o espacio."""
        if not text:
            return None
        text = clean_text(text)
        if len(text) <= max_chars:
            return text
        # Intentar cortar en el último punto dentro del límite
        candidato = text[:max_chars]
        ultimo_punto = candidato.rfind(".")
        if ultimo_punto > max_chars * 0.5:
            return text[: ultimo_punto + 1]
        return candidato.rstrip() + "…"

    def _extraer_fechas_desde_calendario(
        self,
        soup: BeautifulSoup,
    ) -> tuple[Any | None, Any | None]:
        for table in soup.select("table"):
            table_text = normalize_key(table.get_text(" ", strip=True))
            if "postulacion" not in table_text and "difusion" not in table_text:
                continue
            for row in table.select("tr"):
                cells = row.find_all(("td", "th"))
                if len(cells) < 2:
                    continue
                label = normalize_key(cells[0].get_text(" ", strip=True))
                value = clean_text(cells[1].get_text(" ", strip=True))
                if "postulacion" in label or "difusion" in label:
                    return self._extraer_rango_fechas(value)
        return None, None

    def _extraer_renta_texto(self, soup: BeautifulSoup, metadata: dict[str, Any]) -> str:
        partes = [
            self._texto_seccion_sin_heading(soup.select_one("#lblRenta")),
            metadata.get("condiciones"),
            self._texto_seccion_sin_heading(soup.select_one("#lblTexto")),
        ]
        return " | ".join(part for part in partes if part)

    # Hints (en orden de relevancia) para identificar el link a las "bases"
    # del concurso. Antes la heurística era "primer anchor con .pdf O texto
    # 'bases'", lo que terminaba devolviendo PDFs de privacidad o footer
    # genérico cuando aparecían antes en el DOM. Ahora priorizamos por hint
    # y caemos al .pdf solo como último recurso.
    _BASES_HINT_TOKENS: tuple[str, ...] = (
        "bases",
        "bases del concurso",
        "bases administrativas",
        "tdr",
        "termino de referencia",
        "términos de referencia",
        "perfil",
        "convocatoria",
    )
    _BASES_NEGATIVE_TOKENS: frozenset[str] = frozenset(
        {"privacidad", "privacy", "cookies", "aviso legal", "terminos de uso", "términos de uso"}
    )

    # PDF oficial de bases en el repositorio del portal. empleospublicos publica
    # las bases (resumidas o completas) como un PDF servido desde
    # `/Repositoriof/PDFConcursos.../...pdf`, p.ej.:
    #   /Repositoriof/PDFConcursosResumidos/OtrosEmpleos/Concurso_OtrosEmpleos_141142_23062026_18111.pdf
    # La ficha lo expone como botón de descarga, pero el enlace puede venir en un
    # `href`, un `onclick`, un `iframe`/`embed` o una variable de script, así que
    # lo buscamos sobre el HTML completo (no sólo en los `<a href>`). Acepta el
    # path relativo o absoluto; `urljoin` lo resuelve contra la ficha.
    _RE_PDF_BASES_REPO: re.Pattern[str] = re.compile(
        r"""(?:https?://[^"'\s<>()]+)?/Repositoriof/[^"'\s<>()]+?\.pdf""",
        re.IGNORECASE,
    )

    def _extraer_pdf_bases_repositorio(
        self, soup: BeautifulSoup, fallback_url: str
    ) -> str | None:
        """Devuelve el PDF oficial de bases del repositorio si está en la ficha.

        Escanea el HTML completo (href, onclick, iframe/embed, scripts) por el
        path canónico ``/Repositoriof/...pdf``. Devuelve None si no aparece.
        """
        html = str(soup)
        match = self._RE_PDF_BASES_REPO.search(html)
        if not match:
            return None
        href = match.group(0).replace("&amp;", "&").strip()
        return urljoin(fallback_url, href)

    def _extraer_url_bases(self, soup: BeautifulSoup, fallback_url: str) -> str | None:
        # Prioridad 0: PDF oficial de bases en el repositorio del portal. Es el
        # documento que el usuario realmente quiere ("Ver/Descargar bases"); va
        # antes que cualquier heurística de anchors.
        repo_pdf = self._extraer_pdf_bases_repositorio(soup, fallback_url)
        if repo_pdf:
            return repo_pdf
        anchors = soup.select("a[href]")
        # Pase 1: matchear por hint, en el orden definido. Devolvemos el
        # PRIMER hint que aparezca en el DOM para cada nivel de prioridad.
        for hint in self._BASES_HINT_TOKENS:
            for anchor in anchors:
                href = anchor.get("href", "")
                text = clean_text(anchor.get_text(" ", strip=True)).lower()
                href_low = href.lower()
                if any(neg in text or neg in href_low for neg in self._BASES_NEGATIVE_TOKENS):
                    continue
                if hint in text or hint in href_low:
                    return urljoin(fallback_url, href)
        # Pase 2: fallback al primer .pdf que NO sea privacidad/legales.
        for anchor in anchors:
            href = anchor.get("href", "")
            href_low = href.lower()
            if ".pdf" not in href_low:
                continue
            text = clean_text(anchor.get_text(" ", strip=True)).lower()
            if any(neg in text or neg in href_low for neg in self._BASES_NEGATIVE_TOKENS):
                continue
            return urljoin(fallback_url, href)
        # Sin enlace real a bases: devolver None en vez de la URL de la oferta
        # (que terminaba guardada como "...aspx#contenido", un enlace muerto).
        return None

    def _extraer_mapa_encabezados(self, container: Tag | None) -> dict[str, str]:
        if not container:
            return {}
        resultado: dict[str, str] = {}
        for heading in container.find_all(HEADING_TAGS):
            clave = normalize_key(heading.get_text(" ", strip=True))
            if not clave:
                continue
            valor = self._extraer_texto_despues_de_heading(heading)
            if valor:
                resultado[clave] = valor
        return resultado

    def _extraer_texto_despues_de_heading(self, heading: Tag) -> str:
        partes: list[str] = []
        for sibling in heading.next_siblings:
            if isinstance(sibling, Tag):
                if sibling.name in HEADING_TAGS:
                    break
                nested_heading = sibling.find(HEADING_TAGS)
                if nested_heading:
                    break
            if isinstance(sibling, NavigableString):
                text = clean_text(str(sibling))
            else:
                text = clean_text(sibling.get_text(" ", strip=True))
            if text:
                partes.append(text)
        return clean_text(" ".join(partes))

    def _texto_seccion_sin_heading(self, node: Tag | None) -> str:
        """Texto de una sección, descartando solo el heading principal.

        Antes se usaba _extraer_mapa_encabezados, que trata <strong> como
        heading y corta la lectura en cada uno: si los títulos profesionales
        están formateados con <strong> (o hay sub-headings como
        "Especialización y/o Capacitación" dentro de #lblFormacion), la lista
        quedaba truncada. Ahora se extrae todo el texto del nodo y se
        descarta solo el primer heading de sección (el título "Formación
        Educacional", "Experiencia sector público", etc.).
        """
        if not node:
            return ""
        full = clean_text(node.get_text(" ", strip=True))
        if not full:
            return ""
        first_heading = node.find(("h2", "h3", "h4"))
        if first_heading:
            heading_text = clean_text(first_heading.get_text(" ", strip=True))
            if heading_text and full.startswith(heading_text):
                full = clean_text(full[len(heading_text):])
        return full

    def _extraer_rango_fechas(self, text: str | None) -> tuple[Any | None, Any | None]:
        content = clean_text(text)
        if not content:
            return None, None

        match = re.search(
            r"(\d{1,2}[/-]\d{1,2}[/-]\d{4})\s*(?:-|–|—|a)\s*(\d{1,2}[/-]\d{1,2}[/-]\d{4})",
            content,
        )
        if match:
            return parse_date(match.group(1)), parse_date(match.group(2))

        fechas = re.findall(r"\d{1,2}[/-]\d{1,2}[/-]\d{4}", content)
        if len(fechas) >= 2:
            return parse_date(fechas[0]), parse_date(fechas[-1])
        if len(fechas) == 1:
            unica = parse_date(fechas[0])
            return unica, unica
        return None, None

    def _unir_bloques(self, bloques: Iterable[tuple[str, str | None]]) -> str | None:
        partes: list[str] = []
        for etiqueta, valor in bloques:
            texto = clean_text(valor)
            if texto:
                partes.append(f"{etiqueta}: {texto}")
        if not partes:
            return None
        return "\n\n".join(partes)

    def _es_cargo_basura(self, cargo: str | None) -> bool:
        value = clean_text(cargo).lower()
        return not value or value in BAD_CARGO_TEXTS

    def _extraer_tipo_desde_texto(self, text: str | None) -> str | None:
        key = normalize_key(text)
        if not key:
            return None
        if "reemplazo" in key or "suplencia" in key:
            return "reemplazo"
        return normalize_tipo_contrato(key)

    def _extraer_jornada(self, text: str | None) -> str | None:
        content = clean_text(text)
        if not content:
            return None
        match = re.search(r"\b(\d{1,2})\s*horas\b", content, re.IGNORECASE)
        if match:
            return f"{match.group(1)} horas"
        if "jornada completa" in normalize_key(content):
            return "jornada completa"
        return None

    def _inferir_area_profesional(self, cargo: str | None) -> str | None:
        """Respaldo cuando el portal no informa el área: clasificador común
        (antes: mapa propio con "administracion" por defecto)."""
        from classification.area_profesional import clasificar_area
        return clasificar_area(cargo)

    @staticmethod
    def _monto_sin_simbolo(texto: str | None) -> int | None:
        """Monto en pesos publicado sin '$' (ej: '1.770.239' en #lblRenta)."""
        if not texto:
            return None
        m = re.search(r"\b(\d{1,3}(?:\.\d{3}){1,3})\b", texto)
        if not m:
            return None
        try:
            valor = int(m.group(1).replace(".", ""))
            # filtro de sanidad: rentas plausibles en CLP
            return valor if 100_000 <= valor <= 30_000_000 else None
        except ValueError:
            return None

    def _extraer_id_externo(self, url: str) -> str | None:
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        if query.get("i"):
            return query["i"][0]
        return None


def load_instituciones(path: str | Path | None = None) -> list[dict[str, Any]]:
    if path is None:
        path = Path(__file__).resolve().parents[1] / "repositorio_instituciones_publicas_chile.json"
    path = Path(path)
    if not path.exists():
        return []
    data = json_load(path)
    instituciones = data.get("instituciones") if isinstance(data, dict) else data
    return instituciones or []


def json_load(path: Path) -> Any:
    import json

    return json.loads(path.read_text(encoding="utf-8-sig"))


def ejecutar(
    dry_run: bool = False,
    max_results: int | None = None,
    instituciones: list[dict[str, Any]] | None = None,
    strict_institution_match: bool = False,
    delay: float = 0.3,
    verify_ssl: bool = True,
    verbose: bool = False,
    export: str | None = None,
) -> dict[str, Any]:
    scraper = EmpleosPublicosScraper(
        instituciones=instituciones or load_instituciones(),
        dry_run=dry_run,
        max_results=max_results,
        strict_institution_match=strict_institution_match,
        delay=delay,
        verify_ssl=verify_ssl,
        verbose=verbose,
    )
    resultado = scraper.run()
    if export and scraper.filas_estandar:
        scraper.exportar(export)
    return resultado


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Scraper de empleospublicos.cl")
    parser.add_argument("--dry-run", action="store_true", help="No guarda en PostgreSQL")
    parser.add_argument("--verbose", "-v", action="store_true")
    parser.add_argument("--max", type=int, default=None, help="Limite de ofertas a procesar")
    parser.add_argument("--delay", type=float, default=0.3,
                        help="Pausa mínima entre requests (default 0.3s)")
    parser.add_argument("--export", default=None, metavar="PREFIJO",
                        help="Exportar además a PREFIJO.json/.csv en esquema estándar")
    parser.add_argument("--no-verify-ssl", action="store_true",
                        help="Desactiva la verificación de certificados TLS "
                             "(comportamiento antiguo; usar solo tras proxys que interceptan TLS)")
    parser.add_argument(
        "--json",
        dest="json_path",
        default=None,
        help="Ruta alternativa del repositorio de instituciones",
    )
    args = parser.parse_args()

    started = time.time()
    result = ejecutar(
        dry_run=args.dry_run,
        max_results=args.max,
        instituciones=load_instituciones(args.json_path),
        delay=args.delay,
        verify_ssl=not args.no_verify_ssl,
        verbose=args.verbose,
        export=args.export,
    )
    print(result)
    print(f"Duracion total: {round(time.time() - started, 2)}s")
