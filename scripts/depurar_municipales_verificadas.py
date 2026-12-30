#!/usr/bin/env python3
"""Depuración manual y acotada de 12 concursos municipales verificados.

Por defecto: diagnóstico SOLO LECTURA. No forma parte de run_all ni de ninguna
automatización. Cada fila y su PDF oficial están fijados en EVIDENCIAS.

1. Revisar personalmente si hay prórrogas, rectificaciones o reaperturas en
   los canales oficiales (un PDF antiguo intacto no descarta un aviso nuevo).
2. Ejecutar: python scripts/depurar_municipales_verificadas.py
3. Revisar el JSON, las filas y token. Sólo si hay autorización explícita:
   python scripts/depurar_municipales_verificadas.py --apply \
       --fuentes-revisadas --confirmar TOKEN

Apply verifica otra vez fuentes, filas y token, bloquea las doce filas por ID
y aplica una única transacción. Ante conflicto, no realiza bajas parciales.
No borra filas, no reactiva ninguna y no cambia otros avisos sin fecha.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from dataclasses import asdict, dataclass
from datetime import date, datetime
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from zoneinfo import ZoneInfo

# Evidencia comprobada 29-12-2026 21:07 Chile en los PDF institucionales y
# el API público. Se usan fechas de recepción/postulación, no fechas de
# evaluación, publicación o finalización. En 42080 hay dos horas/fechas
# BNE contradictorias (24 y 27 dic); se usa el plazo MÁS TARDÍO, 27 dic.
# 42079 y 42081 cierran 31 dic y quedan explícitamente fuera de esta lista.
# Los cuatro PDF de Viña/Los Ángeles representan avisos anteriores, aunque
# el portal muestre publicación 28 dic; el PDF verifica la fecha real.
@dataclass(frozen=True)
class Evidence:
    id: int
    cargo: str
    institucion: str
    url_oferta: str
    url_bases: str
    fecha_cierre: date
    sha256: str


EVIDENCIAS = (
    Evidence(42088, "Profesional de las Ciencias Sociales", "Municipalidad de Renca",
             "https://renca.cl/proceso-de-seleccion-profesional-de-las-ciencias-sociales/",
             "https://renca.cl/wp-content/uploads/2026/10/SECP-PPQB26.pdf",
             date.fromisoformat("2026-11-06"), "0c4d1c5b38a5c11f2f9909abdb2ed100f07b1ee3541cafb09bf1b3b51641c613"),
    Evidence(42087, "Gestor/a Social", "Municipalidad de Renca",
             "https://renca.cl/proceso-de-seleccion-gestor-a-social-2/",
             "https://renca.cl/wp-content/uploads/2026/11/DI-GS-AYUN226.pdf",
             date.fromisoformat("2026-11-17"), "dffe3c519338320009adcc0797bf1d9c0ace3d89c750bd0dbfa498e6efa7590e"),
    Evidence(42086, "Chofer (Reemplazo – Suplencia)", "Municipalidad de Renca",
             "https://renca.cl/proceso-de-seleccion-chofer-reemplazo-suplencia/",
             "https://renca.cl/wp-content/uploads/2026/11/DOE-AUXC26.pdf",
             date.fromisoformat("2026-11-17"), "15a844e9f1883d86cace703be4f2dbd485f793ea46bb14bca148bcd54ea705fe"),
    Evidence(42085, "Monitor/a Programa Vínculos", "Municipalidad de Renca",
             "https://renca.cl/proceso-de-seleccion-monitor-a-programa-vinculos/",
             "https://renca.cl/wp-content/uploads/2026/12/DI-PMMC26.pdf",
             date.fromisoformat("2026-12-07"), "5bbd2bf4587f61fe2ad5df86565bb1c4940870d5304a7231de5d9d8be2784901"),
    Evidence(42084, "Trabajador/a Social", "Municipalidad de Renca",
             "https://renca.cl/proceso-de-seleccion-trabajador-a-social-4/",
             "https://renca.cl/wp-content/uploads/2026/12/DI-CETS26.pdf",
             date.fromisoformat("2026-12-22"), "74a36ff6321004f6970240053e04f6a58a9e3f183845c34460c71c11c6dea494"),
    Evidence(42083, "Asistentes de Cuidado Servicio de Atención Domiciliaria PRLAC", "Municipalidad de Renca",
             "https://renca.cl/proceso-de-seleccion-asistentes-de-cuidado-servicio-de-atencion-domiciliaria-prlac-2/",
             "https://renca.cl/wp-content/uploads/2026/12/DI-ACSD-PRLAC326.pdf",
             date.fromisoformat("2026-12-23"), "2ae65aeef093b459515c98f2ad12ec2cdcabb26af1e90f7dc10cf11aa94698a2"),
    Evidence(42082, "Trabajador/a Social", "Municipalidad de Renca",
             "https://renca.cl/proceso-de-seleccion-trabajador-a-social-5/",
             "https://renca.cl/wp-content/uploads/2026/12/SP-TRSCAV26.pdf",
             date.fromisoformat("2026-12-23"), "4161c732e5f82edfb081cf862d846d86ddf2b247d2d62abcea08d053e3dcc717"),
    Evidence(42080, "Ejecutivo/a de empresas", "Municipalidad de Renca",
             "https://renca.cl/proceso-de-seleccion-ejecutivo-a-de-empresas/",
             "https://renca.cl/wp-content/uploads/2026/12/DI-EDE26.pdf",
             date.fromisoformat("2026-12-27"), "789e953a14bd81135c93e60cf7a4a35e36db9e1ba8413157d999905313ae6355"),
    Evidence(24064, "Oferta Laboral Sp Patrullero Inspector Act", "Municipalidad de Viña del Mar",
             "https://www.munivina.cl/wp-content/uploads/2026/11/OFERTA-LABORAL_SP_Patrullero-Inspector-ACT.pdf",
             "https://www.munivina.cl/wp-content/uploads/2026/11/OFERTA-LABORAL_SP_Patrullero-Inspector-ACT.pdf",
             date.fromisoformat("2026-11-25"), "74c7a1eb9b962cec99749349a8819b0edb19e2812a40ce1020541600b8ae08c3"),
    Evidence(24065, "Oferta Laboral Sp Piloto Dron Act", "Municipalidad de Viña del Mar",
             "https://www.munivina.cl/wp-content/uploads/2026/11/OFERTA-LABORAL_SP_Piloto-dron-ACT.pdf",
             "https://www.munivina.cl/wp-content/uploads/2026/11/OFERTA-LABORAL_SP_Piloto-dron-ACT.pdf",
             date.fromisoformat("2026-11-25"), "b117a2a57a77e6ea3e3f1f140af6c437c7411fc0b81f2e8033bee59efdeb761d"),
    Evidence(29354, "Auxiliar Paramedico 44 Hras 1", "Municipalidad de Los Ángeles",
             "https://www.losangeles.cl/wp-content/uploads/2026/12/aviso-auxiliar-paramedico-44-hras-1.pdf",
             "https://www.losangeles.cl/wp-content/uploads/2026/12/aviso-auxiliar-paramedico-44-hras-1.pdf",
             date.fromisoformat("2026-12-09"), "74b7c7eccc815b4b04f5a90d864f93b48c0615abf9be3eb6c6aee1e87e6e3f3c"),
    Evidence(29077, "Tns 44 Hrs Cesfam Entre Rios", "Municipalidad de Los Ángeles",
             "https://www.losangeles.cl/wp-content/uploads/2026/12/bases-tns-44-hrs-cesfam-entre-rios.pdf",
             "https://www.losangeles.cl/wp-content/uploads/2026/12/bases-tns-44-hrs-cesfam-entre-rios.pdf",
             date.fromisoformat("2026-12-10"), "f8ce0aea9c1c10d3d326f66dba7a20e7a8f660d81fc5818c7338cab2127dc6a8"),
)
PROTEGIDAS = frozenset({42079, 42081})
HOSTS = frozenset({"renca.cl", "www.munivina.cl", "www.losangeles.cl"})
MAX_BYTES = 8 * 1024 * 1024
CLOSED = frozenset({"cerrada", "cerrado", "cerrada_manual", "vencido",
                    "finalizada", "closed", "expired"})
ROW_FIELDS = (
    "id", "cargo", "institucion_nombre", "institucion_id", "sector",
    "url_oferta", "url_original", "url_bases", "fecha_cierre",
    "fecha_inicio", "fecha_publicacion", "activa", "estado",
)

# El API lee COALESCE(url_oferta, url_original) y para las bases
# COALESCE(url_bases, url_original, url_oferta). Se exige que cada campo
# de URL de oferta POBLADO coincida exactamente; no sólo el valor visible.
UPDATE_SQL = """
    UPDATE ofertas
       SET fecha_cierre = %s,
           activa = FALSE,
           actualizada_en = CURRENT_TIMESTAMP,
           fecha_cierre_detectada = COALESCE(fecha_cierre_detectada, CURRENT_TIMESTAMP)
     WHERE id = %s
       AND institucion_nombre = %s
       AND sector = 'Municipalidad'
       AND cargo = %s
       AND (url_oferta IS NULL OR url_oferta = %s)
       AND (url_original IS NULL OR url_original = %s)
       AND COALESCE(url_oferta, url_original) = %s
       AND COALESCE(url_bases, url_original, url_oferta) = %s
       AND (fecha_cierre IS NULL OR fecha_cierre = %s)
       AND (fecha_inicio IS NULL OR fecha_inicio <= %s)
       AND activa = TRUE
"""


class CleanupBlocked(Exception):
    def __init__(self, motivo: str, report: dict):
        super().__init__(motivo)
        self.report = report


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def descargar(url: str) -> bytes:
    """Únicamente GET a las URLs oficiales fijas, sin seguir redirecciones."""
    p = urlsplit(url)
    if p.scheme != "https" or p.netloc not in HOSTS:
        raise ValueError("URL no permitida")
    request = Request(url, headers={"User-Agent": "ContrataOPlanta-source-audit/1.0"})
    with build_opener(_NoRedirect()).open(request, timeout=20) as response:
        if response.status != 200 or response.geturl() != url:
            raise ValueError("Fuente redirigida o no disponible")
        content = response.read(MAX_BYTES + 1)
    if len(content) > MAX_BYTES:
        raise ValueError("Fuente demasiado grande")
    return content


class _PDFLinks(HTMLParser):
    def __init__(self, base: str):
        super().__init__()
        self.base = base
        self.pdfs: set[str] = set()

    def handle_starttag(self, tag, attrs):
        for k, v in attrs:
            if k in ("href", "src") and v:
                full = urljoin(self.base, v)
                if urlsplit(full).path.lower().endswith(".pdf"):
                    self.pdfs.add(full)


def verificar_fuente(e: Evidence, *, fetch=None) -> str:
    """Comprueba que las bases no cambiaron desde la revisión de sus plazos.

    Renca: la ficha debe seguir anunciando exactamente el PDF revisado, no
    otro PDF adicional (posible rectificación). Para ofertas enlazadas a PDF
    directo se exige hash idéntico, pero la revisión humana de otras
    publicaciones/prórrogas sigue siendo imprescindible.
    """
    fetch = fetch or descargar
    try:
        if e.url_oferta != e.url_bases:
            page = fetch(e.url_oferta)
            parser = _PDFLinks(e.url_oferta)
            parser.feed(page.decode("utf-8", errors="replace"))
            if parser.pdfs != {e.url_bases}:
                return "bases_en_ficha_distintas"
        pdf = fetch(e.url_bases)
        if not pdf.startswith(b"%PDF-"):
            return "respuesta_no_pdf"
        if hashlib.sha256(pdf).hexdigest() != e.sha256:
            return "pdf_modificado"
    except Exception:
        # No imprimir URL de conexión, cabeceras, secretos ni texto remoto.
        return "fuente_no_verificable"
    return "ok"


def _fecha(x) -> date | None:
    if x is None:
        return None
    if isinstance(x, date) and not isinstance(x, datetime):
        return x
    return date.fromisoformat(str(x))


def evaluar(e: Evidence, row: dict | None, fuente: str, hoy: date) -> str:
    """Cada cambio depende de ID, identidad exacta, evidencia y plazo pasado."""
    if e.id in PROTEGIDAS:
        return "id_protegido"
    if e.fecha_cierre >= hoy:
        return "plazo_no_vencido"
    if fuente != "ok":
        return fuente
    if row is None:
        return "fila_ausente"
    if (row["id"] != e.id or row["institucion_nombre"] != e.institucion
            or row["sector"] != "Municipalidad" or row["cargo"] != e.cargo):
        return "identidad_distinta"
    urls = (row["url_oferta"], row["url_original"])
    if e.url_oferta not in urls or any(u is not None and u != e.url_oferta for u in urls):
        return "url_oferta_distinta"
    # COALESCE (no usar 'or': cadena vacía no es NULL en Postgres).
    bases = next((u for u in (row["url_bases"], row["url_original"], row["url_oferta"])
                  if u is not None), None)
    if bases != e.url_bases:
        return "url_bases_distinta"
    try:
        cierre = _fecha(row["fecha_cierre"])
        inicio = _fecha(row["fecha_inicio"])
        publicacion = _fecha(row["fecha_publicacion"])
    except (ValueError, TypeError):
        return "fecha_db_invalida"
    if cierre not in (None, e.fecha_cierre):
        return "fecha_cierre_distinta"
    if ((inicio is not None and inicio > e.fecha_cierre)
            or (publicacion is not None and publicacion > hoy)):
        return "periodo_actual_distinto"
    if row["activa"] is False:
        return "ya_inactiva"
    if row["activa"] is not True:
        return "estado_ambiguo"
    if str(row["estado"] or "").lower() in CLOSED:
        return "ya_cerrada"
    return "candidata"


def _read_rows(conn, *, lock: bool) -> dict[int, dict]:
    ids = sorted(e.id for e in EVIDENCIAS)
    if len(ids) != 12 or len(set(ids)) != 12 or PROTEGIDAS.intersection(ids):
        raise RuntimeError("Manifiesto inesperado")
    # Marcadores fijos parametrizados, nunca interpolar datos de usuarios.
    q = (
        "SELECT " + ", ".join(ROW_FIELDS) + " FROM ofertas "
        "WHERE id IN (" + ", ".join(["%s"] * len(ids)) + ") ORDER BY id"
    )
    if lock:
        q += " FOR UPDATE"
    with conn.cursor() as cur:
        cur.execute(q, tuple(ids))
        return {r[0]: dict(zip(ROW_FIELDS, r)) for r in cur.fetchall()}


def planificar(rows: dict[int, dict], fuentes: dict[int, str], hoy: date) -> dict:
    items = []
    for e in EVIDENCIAS:
        row = rows.get(e.id)
        caso = evaluar(e, row, fuentes.get(e.id, "fuente_no_verificable"), hoy)
        items.append({"evidencia": asdict(e), "actual": row, "resultado": caso})
    candidatas = [i["evidencia"]["id"] for i in items if i["resultado"] == "candidata"]
    ya = [i["evidencia"]["id"] for i in items
          if i["resultado"] in ("ya_inactiva", "ya_cerrada")]
    bloqueadas = [i["evidencia"]["id"] for i in items
                  if i["resultado"] not in ("candidata", "ya_inactiva", "ya_cerrada")]
    # El token vincula evidencia exacta y la imagen leída de las filas. No
    # contiene credenciales, no sustituye autorización humana de fuentes.
    token = hashlib.sha256(json.dumps(items, sort_keys=True, ensure_ascii=False,
                                      default=str).encode("utf-8")).hexdigest()
    return {
        "modo": "diagnostico",
        "candidatas": candidatas,
        "ya_inactivas_o_cerradas": ya,
        "bloqueadas": bloqueadas,
        "protegidas": sorted(PROTEGIDAS),
        "aplicable": not bloqueadas,
        "token": token if not bloqueadas else None,
        "filas": items,
        "modificadas": [],
    }


def _hoy_chile() -> date:
    return datetime.now(ZoneInfo("America/Santiago")).date()


def ejecutar(conn, *, apply: bool = False, confirmar: str | None = None,
             fuentes_revisadas: bool = False, hoy: date | None = None,
             verificar=None) -> dict:
    """Diagnóstico por defecto; aplica todo o nada después de la revisión."""
    if apply and (not confirmar or not fuentes_revisadas):
        raise ValueError("Apply requiere --confirmar TOKEN y --fuentes-revisadas")
    # Verificar fuentes antes de adquirir locks. Una nueva prórroga publicada
    # con URL diferente exige rehacer el manifiesto y repetir la revisión.
    verificar = verificar or verificar_fuente
    hoy = hoy or _hoy_chile()
    try:
        if conn.autocommit:
            raise RuntimeError("Se requiere una conexión transaccional")
        fuentes = {e.id: verificar(e) for e in EVIDENCIAS}
        rows = _read_rows(conn, lock=apply)
        report = planificar(rows, fuentes, hoy)
        if not apply:
            conn.rollback()
            return report
        report["modo"] = "apply"
        if report["bloqueadas"]:
            raise CleanupBlocked("Hay filas o fuentes que requieren revisar de nuevo", report)
        # Re-ejecutar tras un apply exitoso no vuelve a tocar ni reabrir filas,
        # aunque el token de la corrida inicial ya no describa filas activas.
        if not report["candidatas"]:
            conn.rollback()
            return report
        if confirmar != report["token"]:
            raise CleanupBlocked("El plan cambió desde el diagnóstico; vuelve a revisarlo", report)
        ids = set(report["candidatas"])
        with conn.cursor() as cur:
            for e in EVIDENCIAS:
                if e.id not in ids:
                    continue
                cur.execute(UPDATE_SQL, (
                    e.fecha_cierre, e.id, e.institucion, e.cargo,
                    e.url_oferta, e.url_oferta, e.url_oferta, e.url_bases,
                    e.fecha_cierre, e.fecha_cierre,
                ))
                if cur.rowcount != 1:
                    raise CleanupBlocked("La guarda SQL no coincide; no se aplicó ninguna fila", report)
        conn.commit()
        report["modificadas"] = sorted(ids)
        return report
    except Exception:
        conn.rollback()
        raise


def _connect(*, readonly: bool):
    # Import diferido: ejecutar tests o --help no requiere secretos ni BD.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    import psycopg2
    from db.config import DB_CONFIG
    conn = psycopg2.connect(**DB_CONFIG)
    conn.set_session(readonly=readonly, autocommit=False)
    return conn


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--apply", action="store_true", help="Aplica el plan exacto revisado")
    p.add_argument("--confirmar", metavar="TOKEN", help="Token del diagnóstico sin bloqueos")
    p.add_argument("--fuentes-revisadas", action="store_true",
                   help="Confirmo que revisé las fuentes oficiales actuales, extensiones y reaperturas")
    a = p.parse_args(argv)
    if a.apply and (not a.confirmar or not a.fuentes_revisadas):
        p.error("--apply exige --confirmar TOKEN y --fuentes-revisadas")
    conn = _connect(readonly=not a.apply)
    try:
        try:
            result = ejecutar(conn, apply=a.apply, confirmar=a.confirmar,
                             fuentes_revisadas=a.fuentes_revisadas)
        except CleanupBlocked as exc:
            result = exc.report
            result["error"] = str(exc)
            print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
            return 2
        print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
        return 0 if result["aplicable"] else 2
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
