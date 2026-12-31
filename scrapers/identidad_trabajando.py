"""Identidad conservadora de avisos Trabajando.cl, compartida por los tres writers.

No normaliza URLs de otros ATS ni realiza fusiones/migraciones históricas.
"""
from __future__ import annotations

import hashlib
import re
import unicodedata
from dataclasses import dataclass
from urllib.parse import unquote, urlsplit


def _fold(value):
    txt = unicodedata.normalize("NFKD", str(value or "")).casefold()
    return " ".join("".join(c if c.isalnum() else " " for c in txt if not unicodedata.combining(c)).split())


@dataclass(frozen=True)
class Identidad:
    aviso: str
    shard: str
    empresa: str | None = None


def identidad(url) -> Identidad | None:
    try:
        p = urlsplit(str(url or ""))
        host = (p.hostname or "").lower()
        if (p.scheme not in ("https", "http") or p.username or p.password
                or p.port not in (None, 80, 443)):
            return None
        if host in ("www.trabajando.cl", "trabajando.cl"):
            m = re.fullmatch(r"/trabajo-empleo/([^/]+)/trabajo/([0-9]+)-[^/]+/?", p.path, re.I)
            if not m:
                return None
            empresa = _fold(unquote(m[1]))
            return Identidad(m[2], "publico", empresa) if empresa else None
        if not re.fullmatch(r"[a-z0-9-]+\.trabajando\.cl", host):
            return None
        m = re.fullmatch(r"/trabajo/([0-9]+)-[^/]+/?", p.path, re.I)
        return Identidad(m[1], host) if m else None
    except ValueError:
        return None


def _shard_catalogo(url):
    try:
        host = (urlsplit(str(url or "")).hostname or "").lower()
        return host if re.fullmatch(r"[a-z0-9-]+\.trabajando\.cl", host) and host != "www.trabajando.cl" else None
    except ValueError:
        return None


def equivalentes(a, b, *, nombre, portal) -> bool:
    if a is None or b is None or a.aviso != b.aviso:
        return False
    if a.shard == b.shard:
        return a.empresa == b.empresa
    if "publico" not in (a.shard, b.shard):
        return False  # ID numérico no global entre subportales distintos.
    pub, marca = (a, b) if a.shard == "publico" else (b, a)
    # Exigir alias de empresa de la URL pública y subdominio oficial del
    # catálogo de LA MISMA institución, no solo nombre parecido.
    return pub.empresa == _fold(nombre) and marca.shard == _shard_catalogo(portal)


@dataclass(frozen=True)
class Alias:
    id: int
    url_hash: str | None
    url_original: str | None
    url_oferta: str | None


def _candidatos(execute, iid, ident):
    # Índice por institución; el ILIKE de id sólo prefiltra, luego Python
    # comprueba patrones de URL, shard, empresa y perfiles.
    return execute("""
        SELECT o.id, o.url_hash, o.url_original, o.url_oferta, o.cargo,
               o.region, o.fecha_cierre, o.descripcion, i.nombre, i.url_empleo
        FROM ofertas o JOIN instituciones i ON i.id = o.institucion_id
        WHERE o.institucion_id = :iid
          AND (o.url_original ILIKE :pat OR o.url_oferta ILIKE :pat)
        """, {"iid": iid, "pat": f"%/trabajo/{ident.aviso}-%"}).fetchall()


def mismo_cargo(a, b):
    return bool(_fold(a) and _fold(a) == _fold(b))


def _fecha(value):
    return str(value)[:10] if value else ""


class IdentidadOcupada(RuntimeError):
    """Otro writer está reconciliando el mismo aviso: no insertar ni cerrar."""


def _intentar_lock(execute, iid, ident):
    llave = int.from_bytes(hashlib.sha256(f"trabajando:{iid}:{ident.aviso}".encode()).digest()[:8], "big", signed=True)
    row = execute("SELECT pg_try_advisory_xact_lock(:lock)", {"lock": llave}).fetchone()
    if not row or row[0] is not True:
        raise IdentidadOcupada(f"Identidad ATS en curso (institución {iid}, aviso {ident.aviso})")


def resolver_aliases(execute, iid, url, cargo, region=None, fecha_cierre=None):
    """Lista de aliases verificados en orden de preferencia; caller en transacción.

    execute acepta SQL :param y devuelve un cursor/resultado. El lock por
    institución+ID serializa el chequeo+inserción entre los tres writers.
    No toca filas, no cambia URL/hash ni borra duplicados históricos.
    """
    ident = identidad(url)
    if not iid or not ident or not _fold(cargo):
        return []
    _intentar_lock(execute, iid, ident)
    candidatos = []
    for row in _candidatos(execute, iid, ident):
        oid, h, original, oferta, titulo, reg, cierre, desc, nombre, portal = row
        if (_fold(titulo) != _fold(cargo)
                or (reg and region and _fold(reg) != _fold(region))
                or (cierre and fecha_cierre and _fecha(cierre) != _fecha(fecha_cierre))):
            continue
        ids = [identidad(u) for u in (original, oferta) if u]
        if not any(equivalentes(ident, x, nombre=nombre, portal=portal) for x in ids):
            continue
        # Si existen duplicados históricos, refrescar primero el portal
        # institucional y el contenido más informativo; no cerrar los otros.
        branded = any(x and x.shard == _shard_catalogo(portal) for x in ids)
        candidatos.append((not branded, -len(desc or ""), oid, Alias(oid, h, original, oferta)))
    return [x[-1] for x in sorted(candidatos, key=lambda x: x[:3])]


def refrescar_alias(execute, alias, datos):
    """Refrescar la fila existente, sin perder identificadores/URLs ni texto rico."""
    execute("""
        UPDATE ofertas SET
            descripcion = CASE WHEN LENGTH(COALESCE(:descripcion, '')) >
                LENGTH(COALESCE(descripcion, '')) THEN :descripcion ELSE descripcion END,
            requisitos_texto = CASE WHEN LENGTH(COALESCE(:requisitos, '')) >
                LENGTH(COALESCE(requisitos_texto, '')) THEN :requisitos ELSE requisitos_texto END,
            url_bases = COALESCE(NULLIF(url_bases, ''), NULLIF(:bases, '')),
            fecha_publicacion = COALESCE(fecha_publicacion, :publicacion),
            fecha_cierre = COALESCE(:cierre, fecha_cierre),
            renta_bruta_min = COALESCE(:renta_min, renta_bruta_min),
            renta_bruta_max = COALESCE(:renta_max, renta_bruta_max),
            area_profesional = COALESCE(NULLIF(area_profesional, ''), NULLIF(:area, '')),
            tipo_cargo = COALESCE(NULLIF(tipo_cargo, ''), NULLIF(:tipo_cargo, '')),
            tipo_contrato = COALESCE(NULLIF(tipo_contrato, ''), NULLIF(:tipo_contrato, '')),
            grado_eus = COALESCE(grado_eus, CAST(:grado AS TEXT)),
            nivel = COALESCE(NULLIF(nivel, ''), NULLIF(:nivel, '')),
            ciudad = COALESCE(NULLIF(ciudad, ''), NULLIF(:ciudad, '')),
            region = COALESCE(NULLIF(region, ''), NULLIF(:region, '')),
            numero_vacantes = COALESCE(numero_vacantes, :vacantes),
            horas_semanales = COALESCE(horas_semanales, :horas),
            email_postulacion = COALESCE(NULLIF(email_postulacion, ''), NULLIF(:email, '')),
            activa = (:estado = 'activo'), estado = :estado, actualizada_en = NOW(),
            fecha_actualizado = NOW(), ultima_vista_en = NOW()
        WHERE id = :oid
        """, {"oid": alias.id, "descripcion": datos.get("descripcion"),
              "requisitos": datos.get("requisitos_texto") or datos.get("requisitos"),
              "bases": datos.get("url_bases"), "publicacion": datos.get("fecha_publicacion"),
              "cierre": datos.get("fecha_cierre"), "renta_min": datos.get("renta_bruta_min"),
              "renta_max": datos.get("renta_bruta_max"),
              "area": datos.get("area_profesional"), "tipo_cargo": datos.get("tipo_cargo"),
              "tipo_contrato": datos.get("tipo_contrato"), "grado": datos.get("grado_eus"),
              "nivel": datos.get("nivel"), "ciudad": datos.get("ciudad"), "region": datos.get("region"),
              "vacantes": datos.get("numero_vacantes"), "horas": datos.get("horas_semanales"),
              "email": datos.get("email_postulacion"), "estado": datos.get("estado") or "activo"})


def adaptador_cursor(cursor):
    """Mismo SQL nombrado del adaptador SQLAlchemy, sin interpolar valores."""
    def execute(sql, params):
        # Psycopg2 utiliza pyformat; los parámetros son siempre enlazados.
        cursor.execute(re.sub(r":([a-z_]+)\b", r"%(\1)s", sql), params)
        return cursor
    return execute


def hashes_aliases_vistos(execute, iid, urls):
    """Conserva aliases que corresponden a IDs vistos al cerrar por ausencia."""
    resultado = set()
    if not iid:
        return resultado
    identidades = [identidad(u) for u in urls]
    for ident in dict.fromkeys(x for x in identidades if x):
        # Si otro writer sigue trabajando, el caller omite el cierre entero.
        _intentar_lock(execute, iid, ident)
        for row in _candidatos(execute, iid, ident):
            _, h, original, oferta, _, _, _, _, nombre, portal = row
            if h and any(equivalentes(ident, identidad(u), nombre=nombre, portal=portal)
                         for u in (original, oferta)):
                resultado.add(h)
    return resultado
