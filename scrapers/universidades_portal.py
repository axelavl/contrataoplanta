"""
EmpleoEstado.cl — Scraper de concursos de universidades con PORTAL PROPIO
(no WordPress, no Trabajando). Patrón estándar de sesión, config-driven.

MODOS (verificados 06/2026):
  unap_sispartime  Portal SISPARTIME de la U. Arturo Prat. La página
        llamado.php lista TODOS los llamados con sus campos en texto plano,
        en filas DOM independientes:
          Cargo : ... Código : ... Tipo Llamado : ... Facultad o Unidad : ...
          Área : ... Sede : ... Jornada : ... Fecha Inicio : ... Fecha Fin : ...
        Más enlace "Perfil" (PDF descriptor) y "Postule aquí". Es el caso más
        rico: cargo, código (id estable), sede (→ ciudad/región), jornada
        (no implica vínculo contractual), fecha de inicio y fin (→ publicación y cierre).

  ufro_tabla  Portal de Concursos de la U. de La Frontera. La vista
        ver_tipo_administrativo.php trae una tabla (Código, Descripción,
        Link, Tipo, Estado). Hoy responde "No hay Ofertas Laborales
        Disponibles" (tabla vacía); el parser está listo para cuando publiquen.
        Las vistas Académicos/Post-Doctoral se cargan por JS (menús '#') y no
        se pudieron verificar sin navegador → declaradas, no construidas.

Sector = "Educación Superior". Renta: estos portales no publican monto →
renta_* en null. Vigencia: UNAP filtra por Fecha Fin; UFRO por la columna
Estado / presencia.

Uso:
    python scrapers/universidades_portal.py --dry-run --verbose
    python scrapers/universidades_portal.py --dry-run --solo unap --export salida
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import random
import re
import sys
import time
import unicodedata
from collections import Counter
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urljoin, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup

# ── Integración con el proyecto (con fallback standalone) ───────────────────
sys.path.insert(0, str(Path(__file__).parent.parent))
try:
    from config import config
    from db.database import (
        SessionLocal,
        generar_id_estable,
        limpiar_texto,
        marcar_ofertas_cerradas,
        normalizar_area,
        normalizar_region,
        registrar_log,
        upsert_oferta,
    )
    STANDALONE = False
except ImportError:
    STANDALONE = True

    class _Cfg:
        LOG_DIR = "logs"
        LOG_LEVEL = "INFO"
        USER_AGENTS = [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        ]

    config = _Cfg()  # type: ignore[assignment]
    SessionLocal = None  # type: ignore[assignment]

    def generar_id_estable(*partes: Any) -> str:  # type: ignore[misc]
        import hashlib
        return hashlib.sha1("||".join(str(p) for p in partes).encode()).hexdigest()[:24]

    def limpiar_texto(t: str | None) -> str:  # type: ignore[misc]
        return re.sub(r"\s+", " ", t or "").strip()

    def normalizar_area(cargo: str) -> str | None:  # type: ignore[misc]
        return None

    def normalizar_region(r: str) -> str | None:  # type: ignore[misc]
        return (r or "").strip() or None

    def marcar_ofertas_cerradas(*a: Any, **k: Any) -> int:  # type: ignore[misc]
        return 0

    def registrar_log(*a: Any, **k: Any) -> None:  # type: ignore[misc]
        return None

    def upsert_oferta(*a: Any, **k: Any) -> tuple[bool, bool]:  # type: ignore[misc]
        return False, False

LOG_DIR = Path(config.LOG_DIR)
LOG_DIR.mkdir(parents=True, exist_ok=True)

logger = logging.getLogger("scraper.universidades_portal")
logger.setLevel(getattr(logging, config.LOG_LEVEL))
if not logger.handlers:
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s - %(message)s")
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    fh = logging.FileHandler(LOG_DIR / "universidades_portal.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(sh)
    logger.addHandler(fh)
logger.propagate = False

HTTP_TIMEOUT = 25
MAX_RETRIES = 3
SECTOR = "Educación Superior"

# Sede UNAP → (ciudad, región)
_SEDE_UNAP = {
    "iquique": ("Iquique", "Tarapacá"),
    "arica": ("Arica", "Arica y Parinacota"),
    "antofagasta": ("Antofagasta", "Antofagasta"),
    "santiago": ("Santiago", "Metropolitana de Santiago"),
    "victoria": ("Victoria", "La Araucanía"),
}

CAMPOS_EXPORT = ["id_externo", "fuente_id", "institucion_nombre", "sector", "cargo",
                 "area_profesional", "tipo_cargo", "nivel", "region", "ciudad",
                 "renta_bruta_min", "renta_bruta_max", "renta_texto",
                 "fecha_publicacion", "fecha_cierre", "url_original",
                 "descripcion", "requisitos_texto", "url_bases", "jornada",
                 "numero_vacantes", "codigo_oficial_unap"]

FUENTES: list[dict[str, Any]] = [
    {"clave": "unap", "id": 251, "nombre": "Universidad Arturo Prat",
     "sigla": "UNAP", "region": "Tarapacá", "ciudad": "Iquique",
     "modo": "unap_sispartime",
     "url": "http://portal.unap.cl/kb/dewey/app/sispartime/llamado.php"},
    {"clave": "ufro", "id": 246, "nombre": "Universidad de La Frontera",
     "sigla": "UFRO", "region": "La Araucanía", "ciudad": "Temuco",
     "modo": "ufro_tabla",
     "url": "https://extranet.ufro.cl/concursos/ver_tipo_administrativo.php",
     "base": "https://extranet.ufro.cl/concursos/"},
     # Portal por POST: la vista carga con POST cod_concar=1/2/3 (Administrativos/
     # Académicos/Post-Doctoral); cada concurso abre sus cargos (Vacantes, Fecha
     # Término) y cada cargo su ficha (Descripción, Requisitos) también por POST.
]


# ── HTTP ─────────────────────────────────────────────────────────────────────
def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update({
        "User-Agent": random.choice(config.USER_AGENTS),
        "Accept": "text/html,*/*;q=0.8",
        "Accept-Language": "es-CL,es;q=0.9",
    })
    return s


def _get(session: requests.Session, url: str) -> requests.Response | None:
    for intento in range(1, MAX_RETRIES + 1):
        try:
            r = session.get(url, timeout=HTTP_TIMEOUT, allow_redirects=True)
            if r.status_code >= 400:
                logger.info("  HTTP %s en %s", r.status_code, url[:75])
                return None
            r.encoding = r.encoding or "utf-8"
            return r
        except requests.RequestException as exc:
            if intento == MAX_RETRIES:
                logger.info("  Fallo %s: %s", url[:70], type(exc).__name__)
                return None
            time.sleep(2 ** intento)
    return None


def _post(session: requests.Session, url: str, data: dict) -> requests.Response | None:
    """POST con reintentos (el portal UFRO carga cada vista/ficha por POST)."""
    for intento in range(1, MAX_RETRIES + 1):
        try:
            r = session.post(url, data=data, timeout=HTTP_TIMEOUT, allow_redirects=True)
            if r.status_code >= 400:
                logger.info("  HTTP %s (POST) en %s", r.status_code, url[:75])
                return None
            return r
        except requests.RequestException as exc:
            if intento == MAX_RETRIES:
                logger.info("  Fallo POST %s: %s", url[:70], type(exc).__name__)
                return None
            time.sleep(2 ** intento)
    return None


# ── Utilidades de parseo (puras) ─────────────────────────────────────────────
def _fecha_dmy(s: str) -> date | None:
    if m := re.search(r"(\d{1,2})[/-](\d{1,2})[/-](\d{4})", s or ""):
        try:
            return date(int(m.group(3)), int(m.group(2)), int(m.group(1)))
        except ValueError:
            return None
    return None


def _nivel(cargo: str) -> str:
    c = (cargo or "").lower()
    if any(w in c for w in ("jefatura", "jefe", "jefa", "director", "decano",
                            "vicerrector", "coordinador")):
        return "Directivo"
    if any(w in c for w in ("docente", "académic", "academic", "profesor",
                            "profesional", "ingenier", "analista")):
        return "Profesional"
    if any(w in c for w in ("técnic", "tecnic", "administrativ", "auxiliar",
                            "asistente", "secretari", "operador")):
        return "Técnico"
    return "Profesional"


# ── Modo UNAP (SISPARTIME) ───────────────────────────────────────────────────
_CAMPOS_UNAP = ("Cargo", "Código", "Tipo Llamado", "Facultad o Unidad",
                "Área", "Sede", "Jornada", "Fecha Inicio", "Fecha Fin")
_UNAP_INDICE = "/kb/dewey/app/sispartime/llamado.php"
_UNAP_PERFILES = "/kb/dewey/app/sispartime/presentacion/Docs_perfiles/"
_UNAP_MAX_BYTES = 12 * 1024 * 1024


def _url_unap(base: str, href: str, *, perfil: bool = False,
               postulacion: bool = False) -> str | None:
    """Sólo enlaces explícitos del portal legado o de su canal de postulación.

    UNAP publica estas páginas en HTTP; no se inventa HTTPS ni se sigue un
    salto a otro host. No aceptar javascript, anexos externos ni navegación.
    """
    try:
        raw = urljoin(base, href)
        p = urlsplit(raw)
        if (p.scheme not in ("http", "https") or p.username is not None
                or p.password is not None or p.port is not None
                or re.search(r"[\x00-\x20\\]", raw) or p.query or p.fragment):
            return None
        ruta = unquote(p.path)
        if "\\" in ruta or any(x in (".", "..") for x in ruta.split("/")):
            return None
        if postulacion:
            if p.hostname != "trabajo.unap.cl" or ruta not in ("", "/"):
                return None
        elif p.hostname != "portal.unap.cl":
            return None
        elif perfil:
            if not (ruta.startswith(_UNAP_PERFILES)
                    and re.fullmatch(r"[^/]+\.pdf", ruta[len(_UNAP_PERFILES):], re.I)):
                return None
        elif ruta != _UNAP_INDICE:
            return None
        return urlunsplit((p.scheme, p.hostname, p.path, "", ""))
    except ValueError:
        return None


def _clave_unap(valor):
    plano = unicodedata.normalize("NFKD", str(valor or "")).casefold()
    return " ".join("".join(
        c if c.isalnum() else " " for c in plano
        if not unicodedata.combining(c)).split())


def parsear_unap(html: str | bytes, fuente: dict) -> list[dict]:
    """Cada ficha es una fila exterior con columnas de datos y acciones.

    No emparejar PDFs por orden global ni por coincidencia parcial del
    código. Si falta o es ambiguo el perfil de una ficha, se conserva None.
    """
    soup = BeautifulSoup(html, "html.parser")
    por_codigo: dict[str, dict] = {}
    ambiguos = set()
    for fila in soup.select("div.row"):
        datos = fila.find("div", class_="col-sm-10", recursive=False)
        if datos is None:
            continue
        campos = {}
        for etiqueta in datos.find_all("strong"):
            nombre = limpiar_texto(etiqueta.get_text(" ", strip=True)).rstrip(":")
            if nombre not in _CAMPOS_UNAP:
                continue
            celda = etiqueta.parent
            valor = celda.find_next_sibling("div")
            if valor is not None:
                campos[nombre] = limpiar_texto(valor.get_text(" ", strip=True)).lstrip(":").strip()
        codigo = campos.get("Código", "")
        cargo = campos.get("Cargo", "")
        if not cargo or not re.fullmatch(r"\d{3,12}", codigo):
            continue
        inicio = _fecha_dmy(campos.get("Fecha Inicio", ""))
        fin = _fecha_dmy(campos.get("Fecha Fin", ""))
        if not inicio or not fin or inicio > fin:
            continue
        if _clave_unap(campos.get("Tipo Llamado")) != "externo":
            continue

        perfiles, postulaciones = set(), set()
        acciones = fila.find("div", class_="col-sm-2", recursive=False)
        for a in acciones.find_all("a", href=True) if acciones is not None else []:
            texto = _clave_unap(a.get_text(" ", strip=True))
            if texto == "perfil":
                if u := _url_unap(fuente["url"], a["href"], perfil=True):
                    perfiles.add(u)
            elif texto == "postule aqui":
                if u := _url_unap(fuente["url"], a["href"], postulacion=True):
                    postulaciones.add(u)
        # El llamado público debe tener un canal oficial visible; el índice
        # no se trata como un formulario de postulación.
        if len(postulaciones) != 1:
            continue
        item = {
            "cargo": cargo,
            "codigo": codigo,
            "tipo_llamado": campos["Tipo Llamado"],
            "unidad": campos.get("Facultad o Unidad"),
            "area": campos.get("Área"),
            "sede": campos.get("Sede"),
            "jornada": campos.get("Jornada"),
            "fecha_inicio": inicio,
            "fecha_fin": fin,
            "perfil": next(iter(perfiles)) if len(perfiles) == 1 else None,
            "postulacion": next(iter(postulaciones)),
        }
        if codigo in por_codigo and por_codigo[codigo] != item:
            ambiguos.add(codigo)
        por_codigo.setdefault(codigo, item)
    items = [it for codigo, it in por_codigo.items() if codigo not in ambiguos]

    # Llave difusa actual de BD: institución + cargo + región + cierre. Los
    # perfiles distintos 3655 y 3656 comparten «Académico/A» y fecha; el código
    # oficial permite que no colapsen. Sólo se distingue cuando hay homónimos.
    claves = Counter((_clave_unap(it["cargo"]),
                      _SEDE_UNAP.get(_clave_unap(it["sede"]), (None, None))[1],
                      it["fecha_fin"]) for it in items)
    for it in items:
        clave = (_clave_unap(it["cargo"]),
                 _SEDE_UNAP.get(_clave_unap(it["sede"]), (None, None))[1],
                 it["fecha_fin"])
        it["homonimo"] = claves[clave] > 1
    return items


def _construir_unap(it: dict, fuente: dict) -> dict:
    fuente_id = int(fuente["id"])
    nombre = fuente["nombre"]
    cargo = limpiar_texto(it["cargo"])
    if cargo.isupper():
        cargo = cargo.title()
    codigo = it["codigo"]
    cargo_area = cargo
    if it.get("homonimo"):
        cargo += f" (Código {codigo})"
    sede = _clave_unap(it.get("sede"))
    ciudad, region = _SEDE_UNAP.get(sede, (it.get("sede") or None, None))
    # La página no declara id=3671 ni ficha /3671. El fragmento de texto
    # estándar apunta al código que SÍ aparece visible en el listado.
    url = fuente["url"].split("#", 1)[0] + "#:~:text=" + quote(codigo, safe="")
    perfil_url = it.get("perfil")
    desc_partes = [f"Código: {codigo}"]
    for etiqueta, campo in (("Tipo de llamado", "tipo_llamado"),
                            ("Unidad", "unidad"), ("Área", "area"),
                            ("Jornada", "jornada")):
        if it.get(campo):
            desc_partes.append(f"{etiqueta}: {it[campo]}")
    desc_partes.append("Canal oficial de postulación: " + it["postulacion"])
    jornada = it.get("jornada")
    # Jornada Completa / Media Jornada / Por Horas no prueban contrato.
    tipo = {"honorarios": "Honorarios", "contrata": "Contrata",
            "planta": "Planta"}.get(_clave_unap(jornada))
    vac = re.search(r"\(\s*(\d+)\s+vacantes?\s*\)", cargo_area, re.I)

    return {
        "id_externo": generar_id_estable(fuente_id, nombre, codigo),
        "fuente_id": fuente_id,
        "institucion_id": fuente_id,
        "url_original": url,
        "cargo": cargo[:500],
        "descripcion": limpiar_texto(" | ".join(desc_partes))[:2000],
        "institucion_nombre": nombre,
        "sector": SECTOR,
        "area_profesional": normalizar_area(cargo_area),
        "tipo_cargo": tipo,
        "nivel": _nivel(cargo_area),
        "region": (normalizar_region(region) or region) if region else None,
        "ciudad": ciudad,
        "jornada": jornada if not tipo else None,
        "numero_vacantes": int(vac[1]) if vac and int(vac[1]) > 0 else None,
        "renta_bruta_min": None,
        "renta_bruta_max": None,
        "renta_texto": None,
        "fecha_publicacion": it["fecha_inicio"],
        "fecha_cierre": it["fecha_fin"],
        "requisitos_texto": None,
        "url_bases": perfil_url,
        "codigo_oficial_unap": codigo,
    }


def _get_unap(session, url: str, *, perfil: bool = False):
    """GET acotado a ruta/host oficial, incluyendo cada redirect, con límite."""
    for salto in range(4):
        if not _url_unap(url, url, perfil=perfil):
            return None
        try:
            with session.get(url, timeout=HTTP_TIMEOUT, allow_redirects=False,
                             stream=True) as r:
                if r.status_code in (301, 302, 303, 307, 308):
                    destino = r.headers.get("Location")
                    if not destino or salto == 3:
                        return None
                    siguiente = urljoin(url, destino)
                    if not _url_unap(url, siguiente, perfil=perfil):
                        return None
                    # No sustituir un perfil por otro PDF del mismo directorio.
                    anterior, nueva = urlsplit(url), urlsplit(siguiente)
                    if (unquote(anterior.path) != unquote(nueva.path)
                            or (anterior.scheme == "https" and nueva.scheme != "https")):
                        return None
                    url = siguiente
                    continue
                if r.status_code != 200:
                    return None
                declarado = r.headers.get("Content-Length", "")
                if declarado.isdigit() and int(declarado) > _UNAP_MAX_BYTES:
                    return None
                partes, total = [], 0
                for parte in r.iter_content(chunk_size=65536):
                    total += len(parte)
                    if total > _UNAP_MAX_BYTES:
                        return None
                    partes.append(parte)
                return b"".join(partes), r.encoding
        except (requests.RequestException, ValueError):
            return None
    return None


def _enriquecer_unap(oferta, session):
    """Lee perfil vinculado a esta fila sin confiar en un PDF/redirect externo."""
    if not oferta.get("url_bases"):
        return
    try:
        from scrapers.enrich import enriquecer_oferta, extraer_texto_pdf
        respuesta = _get_unap(session, oferta["url_bases"], perfil=True)
        if not respuesta:
            return
        texto = extraer_texto_pdf(respuesta[0])
        if not texto:
            return
        # El descriptor puede hablar de contrato de terceros, fechas de
        # contratación o correos de consulta. El listado manda en esos campos.
        protegidos = {k: oferta.get(k) for k in (
            "fecha_publicacion", "fecha_cierre", "url_original", "url_bases",
            "tipo_cargo", "jornada", "email_postulacion")}
        enriquecida = dict(oferta)
        enriquecer_oferta(enriquecida, texto_detalle=texto, descargar_pdfs=False)
        enriquecida.update(protegidos)
        oferta.update(enriquecida)
    except Exception:
        logger.warning("No se pudo enriquecer descriptor UNAP %s", oferta.get("codigo_oficial_unap"))


# ── Modo UFRO (portal por POST) ──────────────────────────────────────────────
# El "VER" de cada fila es javascript:ver_consulta('806','CON0806', …). De ahí
# salen los identificadores que hay que POSTear para abrir el nivel siguiente.
_RE_VER_CONSULTA = re.compile(r"ver_consulta\(([^)]*)\)", re.I)


def _args_ver_consulta(href: str | None) -> list[str]:
    m = _RE_VER_CONSULTA.search(href or "")
    if not m:
        return []
    return [a.strip().strip("'\"") for a in m.group(1).split(",") if a.strip()]


def _tabla_ufro(html: Any) -> tuple[list[str], list[tuple[list[str], list[str]]]]:
    """(encabezados_lower, filas) de la primera <table> del portal. Cada fila es
    (celdas_texto, args_de_ver_consulta). Acepta bytes (autodetecta charset)."""
    soup = BeautifulSoup(html, "html.parser")
    tabla = soup.find("table")
    if not tabla or not tabla.find("tr"):
        return [], []
    heads = [limpiar_texto(c.get_text()).lower()
             for c in tabla.find("tr").find_all(["th", "td"])]
    filas = []
    for fila in tabla.find_all("tr")[1:]:
        celdas = fila.find_all("td")
        if not celdas:
            continue
        txt = [limpiar_texto(c.get_text(" ", strip=True)) for c in celdas]
        a = fila.find("a", href=True)
        filas.append((txt, _args_ver_consulta(a["href"]) if a else []))
    return heads, filas


def _idx_col(heads: list[str], *claves: str) -> int | None:
    for i, e in enumerate(heads):
        if any(k in e for k in claves):
            return i
    return None


def parsear_ufro_concursos(html: Any) -> list[dict]:
    """Nivel 1 (ver_tipo_administrativo.php): concursos con código, descripción,
    tipo, estado y (cod_concur, id_concur) para abrir sus cargos."""
    heads, filas = _tabla_ufro(html)
    i_cod, i_desc = _idx_col(heads, "codig", "código"), _idx_col(heads, "descrip", "cargo")
    i_tipo, i_estado = _idx_col(heads, "tipo"), _idx_col(heads, "estado")
    out = []
    for txt, args in filas:
        def cel(i):
            return txt[i] if i is not None and i < len(txt) else None
        desc = cel(i_desc)
        if not desc or len(args) < 2:
            continue
        out.append({"codigo": cel(i_cod), "descripcion": desc, "tipo": cel(i_tipo),
                    "estado": cel(i_estado), "cod_concur": args[0], "id_concur": args[1]})
    return out


def parsear_ufro_cargos(html: Any) -> list[dict]:
    """Nivel 2 (ver_cargos_concurso.php): cargos con nombre, vacantes, fecha de
    inicio y término, y los 4 ids para abrir la ficha de postulación."""
    heads, filas = _tabla_ufro(html)
    i_cod, i_nom = _idx_col(heads, "codig", "código"), _idx_col(heads, "nombre", "cargo")
    i_vac = _idx_col(heads, "vacante")
    i_ini, i_ter = _idx_col(heads, "inicio"), _idx_col(heads, "término", "termino", "cierre")
    out = []
    for txt, args in filas:
        def cel(i):
            return txt[i] if i is not None and i < len(txt) else None
        nombre = cel(i_nom)
        if not nombre:
            continue
        vac = None
        if (vt := cel(i_vac)) and (mv := re.search(r"\d+", vt)):
            vac = int(mv.group(0))
        out.append({
            "codigo": cel(i_cod), "nombre": nombre, "vacantes": vac,
            "fecha_inicio": _fecha_dmy(cel(i_ini) or ""),
            "fecha_termino": _fecha_dmy(cel(i_ter) or ""),
            "cod_concar": args[0] if len(args) > 0 else None,
            "cod_concur": args[1] if len(args) > 1 else None,
            "id_concar": args[2] if len(args) > 2 else None,
            "id_concur": args[3] if len(args) > 3 else None,
        })
    return out


# Etiquetas de la ficha de detalle UFRO (ver captura). Se extrae el valor entre
# una etiqueta y la siguiente. "Requisitos Específicos" va ANTES que "Requisitos"
# en el lookahead para que el corte de "Requisitos" se detenga en ella.
_UFRO_SIG_CAMPO = (
    r"(?=\s*(?:Cargo|Descripci[oó]n|Vacantes|Fecha\s*T[eé]rmino|Estado|"
    r"Requisitos\s*Espec[ií]ficos|Requisitos|Preguntas|Responder)\s*:|$)"
)


def _campo_ufro(texto: str, etiqueta: str) -> str | None:
    m = re.search(etiqueta + r"\s*:\s*(.+?)" + _UFRO_SIG_CAMPO, texto,
                  re.I | re.S)
    return limpiar_texto(m.group(1)) if m else None


def parsear_ufro_detalle(html: str) -> dict:
    """Extrae los campos de la ficha del concurso: Cargo, Descripción,
    Vacantes, Fecha Término, Estado, Requisitos y Requisitos Específicos."""
    soup = BeautifulSoup(html, "html.parser")
    texto = limpiar_texto(soup.get_text(" ", strip=True))
    d: dict[str, Any] = {}
    if v := _campo_ufro(texto, r"Cargo"):
        d["cargo"] = v
    if v := _campo_ufro(texto, r"Descripci[oó]n"):
        d["descripcion"] = v
    if v := _campo_ufro(texto, r"Vacantes"):
        if mv := re.search(r"\d+", v):
            d["vacantes"] = int(mv.group(0))
    if v := _campo_ufro(texto, r"Fecha\s*T[eé]rmino"):
        if f := _fecha_dmy(v):
            d["fecha_cierre"] = f
    if v := _campo_ufro(texto, r"Estado"):
        d["estado"] = v
    partes_req = []
    if v := _campo_ufro(texto, r"Requisitos"):
        partes_req.append(v)
    if v := _campo_ufro(texto, r"Requisitos\s*Espec[ií]ficos"):
        partes_req.append("Requisitos específicos: " + v)
    if partes_req:
        d["requisitos"] = limpiar_texto(" | ".join(partes_req))[:2000]
    return d


def _construir_ufro_cargo(fuente: dict, concurso: dict, cargo: dict,
                          detalle: dict, tipo_concurso: str) -> dict:
    """Arma la oferta desde el concurso (nivel 1) + cargo (nivel 2) + ficha
    (nivel 3). El cierre y vacantes vienen del nivel 2; requisitos/descripción
    del nivel 3."""
    fuente_id = int(fuente["id"])
    nombre = fuente["nombre"]
    cargo_txt = limpiar_texto(
        cargo.get("nombre") or detalle.get("cargo") or concurso.get("descripcion") or "")[:500]
    estado = concurso.get("estado") or detalle.get("estado")
    cod_concur = concurso.get("id_concur") or concurso.get("codigo") or ""
    cod_cargo = cargo.get("codigo") or cargo.get("id_concar") or ""
    fecha_cierre = cargo.get("fecha_termino") or detalle.get("fecha_cierre")
    vacantes = cargo.get("vacantes") or detalle.get("vacantes")

    desc_partes = []
    if detalle.get("descripcion"):
        desc_partes.append(detalle["descripcion"])
    if tipo_concurso:
        desc_partes.append(f"Tipo de concurso: {tipo_concurso}")
    if concurso.get("codigo"):
        desc_partes.append(f"Código: {concurso['codigo']}")
    if vacantes:
        desc_partes.append(f"Vacantes: {vacantes}")
    if estado:
        desc_partes.append(f"Estado: {estado}")
    descripcion = limpiar_texto(" | ".join(desc_partes)) or None

    # URL estable por cargo (el portal es POST; usamos un fragmento con los ids).
    url = f"{fuente.get('url')}#{cod_concur}-{cod_cargo}"

    return {
        "id_externo": generar_id_estable(fuente_id, nombre, cargo_txt,
                                         f"{cod_concur}-{cod_cargo}" or cargo_txt),
        "fuente_id": fuente_id,
        "url_original": url,
        "cargo": cargo_txt,
        "descripcion": descripcion[:2000] if descripcion else None,
        "institucion_nombre": nombre,
        "sector": SECTOR,
        "area_profesional": normalizar_area(cargo_txt),
        "tipo_cargo": "Concurso Universitario",
        "nivel": _nivel(cargo_txt),
        "region": normalizar_region(fuente["region"]) or fuente["region"],
        "ciudad": fuente.get("ciudad"),
        "renta_bruta_min": None,
        "renta_bruta_max": None,
        "renta_texto": None,
        "fecha_publicacion": cargo.get("fecha_inicio") or date.today(),
        "fecha_cierre": fecha_cierre,
        "requisitos_texto": detalle.get("requisitos"),
        "numero_vacantes": vacantes,
        "url_bases": None,
        "_estado": estado,
    }


# ── Procesamiento por fuente ─────────────────────────────────────────────────
def _enriquecer(oferta: dict, texto: str | None, session) -> None:
    """Completa lo que el parseo del portal no trae, minando el texto del detalle
    y el PDF de perfil/bases (url_bases): requisitos, funciones, correo, salario y
    fecha de cierre. Sólo rellena campos vacíos. Reduce la revisión manual."""
    try:
        from scrapers.enrich import enriquecer_oferta
        pdf = oferta.get("url_bases")
        pdf_urls = [pdf] if (pdf and str(pdf).lower().endswith(".pdf")) else None
        enriquecer_oferta(oferta, texto_html=texto or None,
                          pdf_urls=pdf_urls, session=session)
    except Exception:
        pass


def _procesar_unap(fuente: dict, session, incluir_cerrados: bool) -> list[dict]:
    respuesta = _get_unap(session, fuente["url"])
    if not respuesta:
        logger.warning("  Sin acceso a %s", fuente["url"])
        return []
    contenido, encoding = respuesta
    # El servidor declara ISO-8859-1; si no hay charset, BS usa sus heurísticas
    # sobre bytes (HTML con meta puede indicar su propia codificación).
    try:
        html = contenido.decode(encoding, errors="replace") if encoding else contenido
    except LookupError:
        html = contenido
    hoy = datetime.now(ZoneInfo("America/Santiago")).date()
    ofertas, omitidas = [], 0
    for it in parsear_unap(html, fuente):
        if it["fecha_inicio"] > hoy or (it["fecha_fin"] < hoy and not incluir_cerrados):
            omitidas += 1
            continue
        o = _construir_unap(it, fuente)
        _enriquecer_unap(o, session)
        ofertas.append(o)
    logger.info("  → %d vigentes (%d omitidas por plazo)", len(ofertas), omitidas)
    return ofertas

_UFRO_ESTADO_CERRADO = re.compile(r"cerrad|finaliz|vencid|no\s+vigente", re.I)


# Vistas del portal por POST: cod_concar 1=Administrativos, 2=Académicos,
# 3=Post-Doctoral. El campo del form es Formulario1[cod_concar].
_UFRO_TIPOS = (("1", "Administrativo"), ("2", "Académico"), ("3", "Post-Doctoral"))


def _procesar_ufro(fuente: dict, session, incluir_cerrados: bool) -> list[dict]:
    """Portal UFRO por POST: recorre las 3 vistas (Administrativos/Académicos/
    Post-Doctoral); por cada concurso abre sus cargos (Vacantes, Fecha Término) y
    por cada cargo su ficha (Descripción, Requisitos). Todo vía POST."""
    hoy = date.today()
    base = fuente.get("base") or "https://extranet.ufro.cl/concursos/"
    tipo_url = urljoin(base, "ver_tipo_administrativo.php")
    cargos_url = urljoin(base, "ver_cargos_concurso.php")
    ficha_url = urljoin(base, "ver_postulacion_cargo.php")
    ofertas, omitidas, vistos = [], 0, set()

    for cod_tipo, etiqueta in _UFRO_TIPOS:
        r = _post(session, tipo_url, {"Formulario1[cod_concar]": cod_tipo})
        concursos = parsear_ufro_concursos(r.content) if r is not None else []
        if not concursos:
            continue
        logger.info("  %s: %d concursos", etiqueta, len(concursos))
        for c in concursos:
            if not incluir_cerrados and c.get("estado") and \
                    _UFRO_ESTADO_CERRADO.search(c["estado"]):
                omitidas += 1
                continue
            time.sleep(0.5)
            rc = _post(session, cargos_url, {
                "Formulario[cod_concur]": c["cod_concur"],
                "Formulario[id_concur]": c["id_concur"]})
            cargos = parsear_ufro_cargos(rc.content) if rc is not None else []
            # Sin desglose de cargos: la oferta es el concurso mismo.
            if not cargos:
                cargos = [{"nombre": c["descripcion"], "codigo": c.get("codigo"),
                           "vacantes": None, "fecha_inicio": None, "fecha_termino": None,
                           "cod_concar": None, "cod_concur": c["cod_concur"],
                           "id_concar": None, "id_concur": c["id_concur"]}]
            for cg in cargos:
                detalle: dict = {}
                if cg.get("cod_concar"):
                    time.sleep(0.5)
                    rd = _post(session, ficha_url, {
                        "Formulario[cod_concar]": cg["cod_concar"],
                        "Formulario[cod_concur]": cg["cod_concur"],
                        "Formulario[id_concar]": cg["id_concar"],
                        "Formulario[id_concur]": cg["id_concur"]})
                    if rd is not None:
                        detalle = parsear_ufro_detalle(rd.content)
                o = _construir_ufro_cargo(fuente, c, cg, detalle, etiqueta)
                if not o["cargo"] or o["id_externo"] in vistos:
                    continue
                vistos.add(o["id_externo"])
                if not incluir_cerrados and o.get("_estado") and \
                        _UFRO_ESTADO_CERRADO.search(o["_estado"]):
                    omitidas += 1
                    continue
                _texto = " ".join(filter(None, [o.get("descripcion"),
                                                o.get("requisitos_texto")]))
                _enriquecer(o, _texto or None, session)
                if o["fecha_cierre"] and o["fecha_cierre"] < hoy and not incluir_cerrados:
                    omitidas += 1
                    continue
                o.pop("_estado", None)
                ofertas.append(o)
    logger.info("  → %d vigentes (%d omitidas por estado/plazo)",
                len(ofertas), omitidas)
    return ofertas


def _procesar(fuente: dict, session, incluir_cerrados: bool) -> list[dict]:
    logger.info("─── %s [%s] ───", fuente["nombre"], fuente["modo"])
    if fuente["modo"] == "unap_sispartime":
        return _procesar_unap(fuente, session, incluir_cerrados)
    return _procesar_ufro(fuente, session, incluir_cerrados)


# ── Persistencia / export ────────────────────────────────────────────────────
def _exportar(ofertas, prefijo):
    ser = []
    for o in ofertas:
        f = {k: o.get(k) for k in CAMPOS_EXPORT}
        for k in ("fecha_publicacion", "fecha_cierre"):
            if isinstance(f[k], date):
                f[k] = f[k].isoformat()
        ser.append(f)
    Path(prefijo + ".json").write_text(
        json.dumps(ser, ensure_ascii=False, indent=2), encoding="utf-8")
    with open(prefijo + ".csv", "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=CAMPOS_EXPORT)
        w.writeheader()
        w.writerows(ser)
    logger.info("Exportado: %s.json / %s.csv (%d ofertas)", prefijo, prefijo, len(ser))


def ejecutar(dry_run=False, verbose=False, max_results=None, solo=None,
             incluir_cerrados=False, export=None) -> dict:
    inicio = time.time()
    logger.info("=" * 60)
    logger.info("INICIO - Scraper universidades (portal propio)%s",
                " (standalone)" if STANDALONE else "")
    logger.info("=" * 60)
    if STANDALONE and not dry_run:
        logger.warning("Sin módulos del proyecto: forzando --dry-run")
        dry_run = True

    fuentes = [f for f in FUENTES if not solo or f["clave"] == solo]
    session = _session()
    agg = {"nuevas": 0, "actualizadas": 0, "cerradas": 0, "errores": 0,
           "encontradas": 0}
    todas = []

    for fuente in fuentes:
        db = SessionLocal() if (SessionLocal and not dry_run) else None
        urls_activas = []
        f_stats = {"nuevas": 0, "actualizadas": 0, "cerradas": 0, "errores": 0}
        try:
            ofertas = _procesar(fuente, session, incluir_cerrados)
            if max_results:
                ofertas = ofertas[:max_results]
            agg["encontradas"] += len(ofertas)
            todas.extend(ofertas)
            for datos in ofertas:
                urls_activas.append(datos["url_original"])
                if verbose or dry_run:
                    print(f"  [{fuente['sigla']:6}] {datos['cargo'][:46]:46} | "
                          f"{datos['ciudad'][:12] if datos['ciudad'] else '':12} | "
                          f"{(datos.get('tipo_cargo') or '')[:11]:11} | cierre: {datos['fecha_cierre']}")
                if dry_run or db is None:
                    continue
                try:
                    nueva, act = upsert_oferta(db, datos)
                    if nueva:
                        f_stats["nuevas"] += 1
                    elif act:
                        f_stats["actualizadas"] += 1
                except Exception as exc:
                    f_stats["errores"] += 1
                    db.rollback()
                    logger.exception("  Error upsert: %s", exc)
            # UNAP cambia identidad de URL: dedup legado puede conservar el
            # indice antiguo pese a recaptura. No cerrar esas filas por ausencia.
            if db is not None and urls_activas and fuente["modo"] != "unap_sispartime":
                f_stats["cerradas"] = marcar_ofertas_cerradas(
                    db, int(fuente["id"]), sorted(set(urls_activas)))
        except Exception as exc:
            f_stats["errores"] += 1
            if db is not None:
                db.rollback()
            logger.exception("  Error fuente %s: %s", fuente["clave"], exc)
        finally:
            if db is not None:
                try:
                    db.rollback()
                    registrar_log(db, int(fuente["id"]),
                                  "OK" if f_stats["errores"] == 0 else "PARCIAL",
                                  ofertas_nuevas=f_stats["nuevas"],
                                  ofertas_actualizadas=f_stats["actualizadas"],
                                  ofertas_cerradas=f_stats["cerradas"],
                                  paginas=0, duracion=time.time() - inicio)
                except Exception:
                    logger.exception("  No se pudo registrar log")
                db.close()
        for k in f_stats:
            agg[k] += f_stats[k]

    if export and todas:
        _exportar(todas, export)

    dur = time.time() - inicio
    logger.info("RESUMEN universidades portal: fuentes=%d encontradas=%d "
                "nuevas=%d err=%d (%.1fs)", len(fuentes), agg["encontradas"],
                agg["nuevas"], agg["errores"], dur)
    agg["duracion_seg"] = round(dur, 2)
    agg["status"] = "OK" if agg["errores"] == 0 else "PARCIAL"
    return agg


if __name__ == "__main__":
    import os
    os.makedirs(config.LOG_DIR, exist_ok=True)
    p = argparse.ArgumentParser(
        description="Scraper concursos de universidades con portal propio")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--verbose", "-v", action="store_true")
    p.add_argument("--max", type=int, default=None, help="Tope por fuente")
    p.add_argument("--solo", default=None, choices=[f["clave"] for f in FUENTES])
    p.add_argument("--incluir-cerrados", action="store_true")
    p.add_argument("--export", default=None, metavar="PREFIJO")
    a = p.parse_args()
    ejecutar(dry_run=a.dry_run, verbose=a.verbose, max_results=a.max, solo=a.solo,
             incluir_cerrados=a.incluir_cerrados, export=a.export)
