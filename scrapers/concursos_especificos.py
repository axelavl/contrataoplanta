"""Extractores de concursos específicos. GET públicos, sin baja por ausencia.

python -m scrapers.concursos_especificos --dry-run --ids 312,141,550
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import quote, urljoin, urlsplit
from zoneinfo import ZoneInfo

import requests
from bs4 import BeautifulSoup

from classification.area_profesional import clasificar_area
from scrapers.municipios_pdf import _fecha

log = logging.getLogger(__name__)
CHILE = ZoneInfo("America/Santiago")
FUENTES = {
    312: ("Municipalidad de San Pedro de Atacama", "Municipalidad", "Antofagasta",
          "San Pedro de Atacama", "https://concursos.saludspa.cl/convocatorias/"),
    141: ("1er Tribunal Ambiental (Antofagasta)", "Judicial", "Antofagasta",
          "Antofagasta", "https://1ta.cl/wp-json/wp/v2/posts?search=concurso&per_page=20"
          "&_fields=id,link,title,date"),
    550: ("Municipalidad de Cunco", "Municipalidad", "La Araucanía",
          "Cunco", "https://www.municunco.cl/noticias/"),
}
IDS = frozenset(FUENTES)
MAX_DETALLES = 12
MAX_REDIRECTS = 3
MAX_RESPONSE_BYTES = 12 * 1024 * 1024
_HOSTS = (
    frozenset({"concursos.saludspa.cl"}),
    frozenset({"1ta.cl", "www.1ta.cl"}),
    frozenset({"municunco.cl", "www.municunco.cl"}),
)
_FECHA_ES = r"\d{1,2}\s+de\s+(?:enero|febrero|marzo|abril|mayo|junio|julio|agosto|septiembre|octubre|noviembre|diciembre)\s+de(?:l)?\s+\d{4}"
_HORA = r"\d{1,2}:\d{2}"
_NO_AVISO = re.compile(
    r"\b(?:resultados?|admisibles?|inadmisibles?|seleccionados?|pasant[ií]as?|"
    r"subvenciones?|dibujos?|cuentos?|ferias?|licitaci[oó]n|suspendid[oa]s?)\b", re.I)


def _texto(nodo):
    return nodo.get_text(" ", strip=True) if nodo else ""


def _url(base, enlace, host, ruta):
    try:
        p = urlsplit(urljoin(base, enlace or ""))
        hosts = next((grupo for grupo in _HOSTS if host in grupo), frozenset())
        if (p.scheme == "https" and p.hostname in hosts
                and p.username is None and p.password is None and p.port in (None, 443)
                and re.fullmatch(ruta, p.path, re.I)):
            return f"https://{p.hostname}{p.path}"
    except ValueError:
        pass
    return None


def _limite(fecha, hora):
    try:
        h, m = map(int, hora.split(":"))
        return datetime(fecha.year, fecha.month, fecha.day, h, m, tzinfo=CHILE)
    except (ValueError, AttributeError):
        return None


def _abierto(inicio, cierre, ahora):
    # Las fuentes expresan precisión de minutos; se acepta todo el minuto final.
    return bool(inicio and cierre and inicio <= ahora.replace(second=0, microsecond=0) <= cierre)


def _fecha_hora_dmy(s):
    try:
        return datetime.strptime(s, "%d-%m-%Y %H:%M").replace(tzinfo=CHILE)
    except ValueError:
        return None


def _oferta(iid, cargo, url, bases, inicio, cierre, descripcion, *,
            vacantes=None, tipo=None, horas=None, renta=None, email=None, modalidad=None,
            area_cargo=None):
    nombre, sector, region, ciudad, _ = FUENTES[iid]
    # La BD conserva DATE; el límite horario original queda en el detalle
    # y se usa para el filtro de captura.
    return {
        "id_externo": hashlib.sha1(f"{iid}|{url}".encode()).hexdigest()[:20],
        "fuente_id": iid, "institucion_id": iid, "institucion_nombre": nombre,
        "sector": sector, "region": region, "ciudad": ciudad,
        "cargo": cargo, "url_original": url, "url_bases": bases,
        "descripcion": f"{descripcion} | Cierre de postulaciones: {cierre:%d-%m-%Y %H:%M} (hora de Chile).",
        "area_profesional": clasificar_area(area_cargo or cargo, None),
        "tipo_cargo": tipo, "nivel": None, "modalidad": modalidad,
        "horas_semanales": horas, "jornada": None, "numero_vacantes": vacantes,
        "fecha_publicacion": inicio.date(), "fecha_cierre": cierre.date(),
        "renta_bruta_min": renta, "renta_bruta_max": renta, "renta_texto": None,
        "email_postulacion": email, "email_consultas": None,
        "requisitos_texto": None,
    }


def enlaces_sanpedro(html):
    soup = BeautifulSoup(html, "html.parser")
    base = FUENTES[312][-1]
    return list(dict.fromkeys(url for a in soup.select("main a[href]")
               if (url := _url(base, a["href"], "concursos.saludspa.cl",
                               r"/convocatoria/[\w-]+/"))))


def parse_sanpedro(html, url, ahora):
    soup = BeautifulSoup(html, "html.parser")
    if not soup.select_one("main .encabezado-pagina .insignia.abierta"):
        return []
    plazo = next((c for c in soup.select("main .tarjeta")
                  if _texto(c.find("h3")).casefold() == "plazo de postulación"), None)
    datos = re.findall(r"\d{2}-\d{2}-\d{4} \d{2}:\d{2}", _texto(plazo))
    if len(datos) != 2:
        return []
    inicio, cierre = map(_fecha_hora_dmy, datos)
    if not _abierto(inicio, cierre, ahora):
        return []
    root = urlsplit(url).path.rstrip("/")
    bases = next((u for a in soup.select("main .tarjeta-bases a[href]")
                  if (u := _url(url, a["href"], "concursos.saludspa.cl",
                                re.escape(root) + r"/archivo/bases/"))), None)
    if not bases:
        return []
    titulo = _texto(soup.select_one("main h1"))
    # Ley 19.378: titular con contrato indefinido no equivale necesariamente
    # a planta administrativa ni a Código del Trabajo. Conservar la etiqueta
    # oficial en descripción; el enum actual no tiene titular APS.
    ofertas = {}
    for a in soup.select("main a.cargo-item[href]"):
        ficha = _url(url, a["href"], "concursos.saludspa.cl",
                     re.escape(root) + r"/cargo/[\w-]+/")
        codigo = _texto(a.select_one(".codigo")).split("·")[0].strip()
        cargo = _texto(a.find("h3"))
        m = re.fullmatch(r"(.+?)\s*·\s*(\d+)\s*h\s*·\s*(\d+)\s*cargos?",
                         _texto(a.select_one(".datos")), re.I)
        if not (ficha and codigo and cargo and m and
                urlsplit(ficha).path.rstrip("/").rsplit("/", 1)[-1] == codigo):
            continue
        establecimiento, horas, vacantes = m[1], int(m[2]), int(m[3])
        if not (0 < horas <= 48 and vacantes > 0):
            continue
        # Códigos y establecimientos distintos NO son duplicados en el
        # dedup de BD institución+cargo+región+cierre.
        nombre = f"{cargo} — {establecimiento} ({codigo})"
        ofertas[ficha] = _oferta(
            312, nombre, ficha, bases, inicio, cierre,
            f"{titulo}. Código {codigo}. {establecimiento}. {horas} horas semanales; "
            f"{vacantes} vacante(s). Postulación en el portal oficial.",
            vacantes=vacantes, horas=horas, area_cargo=cargo)
    return list(ofertas.values())


def listado_tribunal(posts):
    vistos = set()
    for post in posts if isinstance(posts, list) else []:
        if not isinstance(post, dict):
            continue
        titulo = _texto(BeautifulSoup(post.get("title", {}).get("rendered", ""), "html.parser"))
        if _NO_AVISO.search(titulo) or not re.search(r"\bconcursos?\s+p[úu]blicos?\b", titulo, re.I):
            continue
        url = _url(FUENTES[141][-1], post.get("link"), "1ta.cl", r"/[\w%-]+/")
        try:
            fecha = datetime.fromisoformat(post["date"]).replace(tzinfo=CHILE)
        except (KeyError, ValueError, TypeError):
            continue
        if url and url not in vistos:
            vistos.add(url)
            yield url, fecha


def bases_tribunal(html, url):
    soup = BeautifulSoup(html, "html.parser")
    return list(dict.fromkeys(u for a in soup.select("a[href]")
                if re.search(r"\bbases\s+concurso\b", _texto(a), re.I)
                and not _NO_AVISO.search(_texto(a))
                and (u := _url(url, a["href"], "1ta.cl",
                               r"/wp-content/uploads/\d{4}/\d{2}/[^/]+\.pdf"))
                and re.search(r"/bases[-_ ]concurso", urlsplit(u).path, re.I)))


def parse_tribunal(texto, url, publicacion, ahora):
    plano = " ".join(texto.split())
    cabecera = re.search(r"CONCURSO P[ÚU]BLICO\s+(.{3,160}?)\s+I\.\s*DESCRIPCI[ÓO]N DEL CARGO", plano, re.I)
    if not cabecera or not re.search(r"Primer Tribunal Ambiental en (?:Lugar de desempeño\s*:\s*)?Antofagasta", plano, re.I):
        return None
    cierres = set(re.findall(rf"postulaciones se recibir[áa]n hasta las\s+({_HORA})\s+horas?\s+del?\s+({_FECHA_ES})",
                            plano, re.I))
    if len(cierres) != 1:
        return None
    hora, f = cierres.pop()
    cierre = _limite(_fecha(f), hora)
    if not _abierto(publicacion, cierre, ahora):
        return None
    cargo = cabecera[1].title()
    vac = re.search(r"\bVacantes\s*:\s*(\d+)", plano, re.I)
    horas = re.search(r"(\d+)\s+horas semanales", plano, re.I)
    renta = re.search(r"Renta bruta(?:\s+(?:aproximada de|mensual(?: de)?))?\s*\$\s*([\d.]+)", plano, re.I)
    # Únicamente la casilla explícita de envío de antecedentes. Un correo
    # de consultas o contacto institucional no es canal de postulación.
    correos = {m.casefold() for m in re.findall(
        r"\b(?:enviar|remitir)\s+los\s+antecedentes[^.]{0,180}?"
        r"\b(?:a\s+la\s+casilla|al\s+correo(?:\s+electr[oó]nico)?)\s*:?\s*"
        r"([\w.+-]+@1ta\.cl)\b", plano, re.I)}
    email = next(iter(correos)) if len(correos) == 1 else None
    desc = f"Concurso público del Primer Tribunal Ambiental para {cargo}. Lugar de desempeño: Antofagasta."
    if horas:
        desc += f" {horas[1]} horas semanales."
    if renta:
        desc += " Renta bruta aproximada $" + renta[1].rstrip(".") + "."
    return _oferta(141, cargo, url, url, publicacion, cierre, desc,
                   vacantes=int(vac[1]) if vac else None,
                   tipo="codigo_trabajo" if re.search(r"Código del Trabajo", plano, re.I) else None,
                   horas=int(horas[1]) if horas else None,
                   renta=int(renta[1].replace(".", "")) if renta else None,
                   email=email,
                   modalidad="Híbrida" if re.search(r"modalidad híbrida", plano, re.I) else None)


def enlaces_cunco(html):
    soup = BeautifulSoup(html, "html.parser")
    return list(dict.fromkeys(u for a in soup.select("a[href]")
                if (h := a.select_one(".noticias-bloque-in h3"))
                and re.search(r"\bconcurso\s+p[úu]blico\b", _texto(h), re.I)
                and not _NO_AVISO.search(_texto(h))
                and (u := _url(FUENTES[550][-1], a["href"], "municunco.cl", r"/noticias/[\w%-]+/?"))))


def parse_cunco(html, url, ahora):
    soup = BeautifulSoup(html, "html.parser")
    cuerpo = soup.select_one("section.the_post .contenido")
    if not cuerpo:
        return []
    titulo = _texto(cuerpo.find("h2"))
    texto = _texto(cuerpo)
    if (_NO_AVISO.search(titulo) or not re.search(r"concurso público", titulo, re.I)
            or not re.search(r"(?:Municipalidad|Departamento de Salud Municipal) de Cunco", texto, re.I)):
        return []
    m = re.search(rf"convocatoria comienza el\s+({_FECHA_ES})\s+y el plazo para presentar antecedentes finalizará el\s+({_FECHA_ES}),?\s+a las\s+({_HORA})\s+horas",
                  texto, re.I)
    if not m:
        return []
    inicio = _limite(_fecha(m[1]), "00:00")
    cierre = _limite(_fecha(m[2]), m[3])
    if not _abierto(inicio, cierre, ahora):
        return []
    heading = next((h for h in cuerpo.select("h3") if _texto(h).casefold() == "cargos disponibles"), None)
    if not heading:
        return []
    perfiles = []
    for nodo in heading.next_siblings:
        if getattr(nodo, "name", None) == "h3":
            break
        if getattr(nodo, "name", None) not in ("ul", "ol"):
            continue
        for li in nodo.find_all("li", recursive=False):
            etiqueta = _texto(li.find("strong"))
            cantidad = re.fullmatch(r".+?:\s*(\d+)\s+vacantes?\.?", _texto(li), re.I)
            if etiqueta.endswith(":") and cantidad and int(cantidad[1]) > 0:
                perfiles.append((etiqueta, int(cantidad[1])))
    if not perfiles:
        return []
    heading = next((h for h in cuerpo.select("h3") if _texto(h).casefold() == "bases del concurso"), None)
    posibles = []
    if heading:
        for nodo in heading.next_siblings:
            if getattr(nodo, "name", None) == "h3":
                break
            if not getattr(nodo, "name", None):
                continue
            for a in nodo.select("a[href]"):
                if re.search(r"\b(?:decreto|anexo|formulario|resultados?)\b", _texto(a), re.I):
                    continue
                if u := _url(url, a["href"], "municunco.cl", r"/wp-content/uploads/\d{4}/\d{2}/[^/]+\.pdf"):
                    posibles.append(u)
    bases = posibles[0] if len(set(posibles)) == 1 else url
    horas = re.search(r"jornada de (\d+) horas semanales", texto, re.I)
    tipo = "honorarios" if re.search(r"modalidad de honorarios", texto, re.I) else None
    salida = {}
    for etiqueta, vacantes in perfiles:
        cargo = etiqueta.rstrip(":").strip() + " — Concurso público"
        # No inventar páginas: URL oficial con fragmento de texto exacto.
        ficha = url.rstrip("/") + "/#:~:text=" + quote(etiqueta, safe="")
        desc = f"{titulo}. {vacantes} vacante(s)."
        if horas:
            desc += f" Jornada de {horas[1]} horas semanales."
        if tipo:
            desc += " Honorarios."
        if re.search(r"entregarse de manera presencial", texto, re.I):
            desc += " Postulación presencial en Oficina de Partes; revisar bases."
        salida[ficha] = _oferta(550, cargo, ficha, bases, inicio, cierre, desc,
                                vacantes=vacantes, tipo=tipo,
                                horas=int(horas[1]) if horas else None)
    return list(salida.values())


@dataclass(frozen=True)
class Respuesta:
    content: bytes
    encoding: str | None = None

    @property
    def text(self):
        try:
            return self.content.decode(self.encoding or "utf-8", errors="replace")
        except LookupError:
            return self.content.decode("utf-8", errors="replace")

    def json(self):
        return json.loads(self.content)


def _host_seguro(url, permitidos):
    try:
        p = urlsplit(url)
        if (p.scheme == "https" and p.hostname in permitidos
                and p.username is None and p.password is None
                and p.port in (None, 443)
                and not re.search(r"[\x00-\x20\\]", url)):
            return p.hostname
    except ValueError:
        pass
    raise ValueError("URL no permitida para esta fuente")


def _get(session, url):
    # Comprobar CADA salto antes de emitir GET. requests seguiría redirects
    # a otro host (incluida la red privada del runtime) sin este control.
    try:
        inicial = urlsplit(url).hostname
    except ValueError:
        raise ValueError("URL inicial inválida") from None
    permitidos = next((grupo for grupo in _HOSTS if inicial in grupo), frozenset())
    for salto in range(MAX_REDIRECTS + 1):
        _host_seguro(url, permitidos)
        with session.get(url, timeout=25, allow_redirects=False, stream=True) as r:
            if r.status_code in (301, 302, 303, 307, 308):
                if salto >= MAX_REDIRECTS or not r.headers.get("Location"):
                    raise ValueError("Demasiadas redirecciones o destino ausente")
                destino = urljoin(url, r.headers["Location"])
                _host_seguro(destino, permitidos)
                url = destino
                continue
            r.raise_for_status()
            if not 200 <= r.status_code < 300:
                raise ValueError("Respuesta HTTP no válida")
            # Limitar tanto tamaño anunciado como bytes descomprimidos.
            longitud = r.headers.get("Content-Length", "")
            if longitud.isdigit() and int(longitud) > MAX_RESPONSE_BYTES:
                raise ValueError("Respuesta supera el tamaño máximo")
            partes, total = [], 0
            for parte in r.iter_content(chunk_size=65536):
                total += len(parte)
                if total > MAX_RESPONSE_BYTES:
                    raise ValueError("Respuesta supera el tamaño máximo")
                partes.append(parte)
            return Respuesta(b"".join(partes), r.encoding)
    raise ValueError("Demasiadas redirecciones")

def _pdf_texto(contenido):
    if not contenido.startswith(b"%PDF-"):
        return ""
    from scrapers.bases_pdf import leer_pdf
    texto, metodo = leer_pdf(contenido, allow_ocr=False, max_paginas=24)
    return texto if metodo == "texto" else ""


def capturar(iid, session, ahora, delay=1.0, errores=None):
    errores = errores if errores is not None else []

    def detalle(url):
        try:
            return _get(session, url)
        except (requests.RequestException, ValueError) as exc:
            errores.append(url)
            log.warning("No se pudo leer %s: %s", url, type(exc).__name__)
            return None
    base = FUENTES[iid][-1]
    entrada = _get(session, base)
    if iid == 312:
        enlaces, parser = enlaces_sanpedro(entrada.text), parse_sanpedro
    elif iid == 550:
        enlaces, parser = enlaces_cunco(entrada.text), parse_cunco
    else:
        salida, vistos = [], set()
        for url, publicacion in list(listado_tribunal(entrada.json()))[:MAX_DETALLES]:
            if (ahora - publicacion).days > 120 or publicacion > ahora:
                continue
            time.sleep(delay)
            pagina = detalle(url)
            if pagina is None:
                continue
            for bases in bases_tribunal(pagina.text, url)[:MAX_DETALLES]:
                if bases in vistos:
                    continue
                vistos.add(bases)
                time.sleep(delay)
                doc = detalle(bases)
                if doc is None:
                    continue
                if oferta := parse_tribunal(_pdf_texto(doc.content), bases, publicacion, ahora):
                    salida.append(oferta)
        return salida
    salida = []
    for url in enlaces[:MAX_DETALLES]:
        time.sleep(delay)
        pagina = detalle(url)
        if pagina is not None:
            salida.extend(parser(pagina.text, url, ahora))
    return salida


def ejecutar(dry_run=False, ids=None, delay=1.0, *, ahora=None, export=None):
    """Entrada de run_all, sin BD en dry-run; sin cierre por ausencia."""
    objetivo = IDS if ids is None else IDS.intersection(ids)
    ahora = ahora or datetime.now(CHILE)
    stats = dict(encontradas=0, nuevas=0, actualizadas=0, cerradas=0, errores=0)
    datos = []
    with requests.Session() as session:
        session.headers.update({"User-Agent": "Mozilla/5.0",
                                "Accept-Language": "es-CL,es;q=0.9"})
        for iid in sorted(objetivo):
            try:
                errores_detalle = []
                ofertas = capturar(iid, session, ahora, delay, errores_detalle)
                stats["errores"] += len(errores_detalle)
                stats["encontradas"] += len(ofertas)
                datos.extend(ofertas)
                if not dry_run:
                    from db.database import SessionLocal, upsert_oferta
                    with SessionLocal() as db:
                        for oferta in ofertas:
                            try:
                                nueva, actualizada = upsert_oferta(db, oferta)
                                stats["nuevas"] += int(nueva)
                                stats["actualizadas"] += int(actualizada)
                            except Exception:
                                db.rollback()
                                stats["errores"] += 1
                                log.exception("Error al guardar %s", oferta["id_externo"])
            except Exception:
                stats["errores"] += 1
                log.exception("Error en fuente %s", iid)
    if dry_run:
        print(json.dumps(datos, ensure_ascii=False, default=str, indent=2))
    if export:
        from pathlib import Path
        Path(export).write_text(json.dumps(datos, ensure_ascii=False, default=str, indent=2),
                                encoding="utf-8")
    return stats


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--ids", type=lambda s: {int(i) for i in s.split(",")}, default=None)
    p.add_argument("--delay", type=float, default=1.0)
    p.add_argument("--export")
    a = p.parse_args()
    print(ejecutar(dry_run=a.dry_run, ids=a.ids, delay=a.delay, export=a.export))
