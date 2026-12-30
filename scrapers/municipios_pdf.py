"""Extracción conservadora de avisos municipales con capa de texto.

No extrapola años desde la fecha de rastreo, ni usa fechas de contratación,
entrevistas o resultados como cierre. Ante señales discordantes se conserva
la incertidumbre. No interpreta PDFs escaneados (OCR sigue siendo competencia
del lector de bases específico).
"""
from __future__ import annotations

import re
from datetime import date

_MESES = {m: i for i, m in enumerate(
    ("enero febrero marzo abril mayo junio julio agosto septiembre octubre "
     "noviembre diciembre").split(), 1)}
_MESES["setiembre"] = 9
_MES = "|".join(_MESES)
# Acepta los formatos de calendarios reales, incluso “5 febrero de 2027”.
_FECHA = rf"(?:\d{{1,2}}\s+(?:de\s+)?(?:{_MES})\s+(?:de(?:l)?\s+)?\d{{4}}|\d{{1,2}}[/-]\d{{1,2}}[/-]\d{{4}})"
_FECHA_RE = re.compile(_FECHA, re.I)
_RANGO = re.compile(rf"({_FECHA})\s+(?:al|hasta(?:\s+el)?)\s+({_FECHA})", re.I)
# El primer día puede venir sin mes/año cuando comparte el mes del cierre.
_RANGO_MES = re.compile(rf"(?:del?\s+)?\d{{1,2}}\s+al\s+({_FECHA})", re.I)
_HASTA = re.compile(
    rf"\bhasta\s+(?:las?\s+\d{{1,2}}[:.]\d{{2}}\s*(?:hrs?\.?|horas?)?\s*)?"
    rf"(?:(?:el|del)\s+)?(?:d[ií]a\s+)?({_FECHA})", re.I)
_RECEPCION = r"recepci[oó]n\s+de\s+(?:antecedentes|postulaciones?|documentos)"
_CONTRATO = re.compile(
    r"\b(?:vigencia|duraci[oó]n|renovaci[oó]n|renovable|contrataci[oó]n|contrato\s+(?:por|hasta))\b", re.I)
_CIERRE_LABEL = re.compile(
    rf"^\s*(?:fecha\s+(?:de\s+)?)?(?:cierre|t[eé]rmino)\s+(?:de\s+)?(?:la\s+)?{_RECEPCION}\b"
    r"\s*[.:\-]*\s*(?:(?:lunes|martes|mi[eé]rcoles|jueves|viernes|s[aá]bado|domingo)\s+)?", re.I)
_PUBLICACION_LABEL = re.compile(r"^\s*fecha\s+de\s+publicaci[oó]n\b\s*[.:\-]*\s*", re.I)
_RECEPCION_LABEL = re.compile(rf"^\s*{_RECEPCION}\b\s*:?\s*", re.I)


def _fecha(texto: str) -> date | None:
    try:
        if m := re.fullmatch(r"(\d{1,2})[/-](\d{1,2})[/-](\d{4})", texto.strip()):
            return date(int(m[3]), int(m[2]), int(m[1]))
        m = re.fullmatch(rf"(\d{{1,2}})\s+(?:de\s+)?({_MES})\s+(?:de(?:l)?\s+)?(\d{{4}})",
                         texto.strip(), re.I)
        return date(int(m[3]), _MESES[m[2].lower()], int(m[1])) if m else None
    except ValueError:
        return None


def _fechas(texto: str) -> list[date]:
    return [f for m in _FECHA_RE.finditer(texto) if (f := _fecha(m.group(0))) is not None]


def _unica(fechas: set[date]) -> date | None:
    return next(iter(fechas)) if len(fechas) == 1 else None


def extraer_fechas(texto: str) -> dict[str, date]:
    """Solo fechas ligadas a postulación y publicación explícitas."""
    lineas = [re.sub(r"\s+", " ", l).strip() for l in texto.splitlines() if l.strip()]
    plano = " ".join(lineas)
    cierres: set[date] = set()
    inicios: set[date] = set()
    publicaciones: set[date] = set()

    def agregar_rango(m: re.Match) -> None:
        a, b = _fecha(m[1]), _fecha(m[2])
        if a and b and a <= b:
            inicios.add(a)
            cierres.add(b)

    # Encabezado identificable de mes/año: permite “09 de diciembre” en el
    # renglón explícito de cierre si el propio aviso dice “Diciembre 2026”
    # arriba. No se deduce el año por URL ni fecha del scraper.
    encabezados = set(re.findall(rf"^\s*({_MES})\s+(\d{{4}})\s*\.?\s*$",
                                 "\n".join(lineas[:12]), re.I | re.M))
    for i, linea in enumerate(lineas):
        if m := _CIERRE_LABEL.match(linea):
            resto = linea[m.end():]
            # Fechas en la misma fila; si el año quedó en la línea siguiente,
            # se incorpora exclusivamente ese año, nunca una etapa vecina.
            if i + 1 < len(lineas) and re.fullmatch(r"\d{4}\.?", lineas[i+1]):
                resto = f"{resto} {lineas[i+1].rstrip('.')}"
            fs = _fechas(resto)
            if len(fs) == 1:
                cierres.add(fs[0])
            elif not fs:
                d = re.match(rf"(\d{{1,2}})\s+(?:de\s+)?({_MES})(?=[,.;\s]|$)",
                             resto, re.I)
                if d:
                    anios = {int(a) for mes, a in encabezados if mes.lower() == d[2].lower()}
                    if len(anios) == 1:
                        try:
                            cierres.add(date(next(iter(anios)), _MESES[d[2].lower()], int(d[1])))
                        except ValueError:
                            pass
        if m := _PUBLICACION_LABEL.match(linea):
            fs = _fechas(linea[m.end():])
            if len(fs) == 1:
                publicaciones.add(fs[0])
        if m := _RECEPCION_LABEL.match(linea):
            resto = linea[m.end():]
            if i + 1 < len(lineas) and re.fullmatch(r"\d{4}\.?", lineas[i+1]):
                resto = f"{resto} {lineas[i+1].rstrip('.')}"
            if r := _RANGO.search(resto):
                agregar_rango(r)
            elif r := _RANGO_MES.search(resto):
                if f := _fecha(r[1]):
                    cierres.add(f)
            # Tablas PDF que extraen primero la celda de fechas y después el
            # nombre de etapa (DIRDESAM): solo un rango contiguo y etiqueta sola.
            elif not resto and i > 0 and (r := _RANGO.match(lineas[i-1])):
                agregar_rango(r)

    # Rango claramente asociado a recepción, incluso en un párrafo aplanado.
    rx = re.compile(rf"\b(?:{_RECEPCION}|postulaciones)\s*:?\s*(?:del?\s+|desde\s+el\s+)?"
                    rf"({_FECHA})\s+al\s+({_FECHA})", re.I)
    for m in rx.finditer(plano):
        agregar_rango(m)
    rx_mes = re.compile(rf"\b(?:{_RECEPCION}|postulaciones)\s*:?\s*{_RANGO_MES.pattern}", re.I)
    for m in rx_mes.finditer(plano):
        if f := _fecha(m[1]):
            cierres.add(f)

    # Instrucciones de presentación, no cualquier “hasta el”. La evidencia
    # debe estar ligada a remitir documentación o recibir postulaciones.
    instrucciones = re.compile(
        r"\b(?:enviar|remitir|enviarse|enviad[oa]s?)\b.{0,95}?"
        r"(?:antecedentes|documentaci[oó]n|documentos|postulaciones?)\b.{0,110}?"
        r"(?=\bhasta\b)|"
        r"\b(?:postulaciones?\s+(?:se\s+)?(?:reciben|recibir[aá]n)|"
        r"(?:la\s+)?recepci[oó]n\s+se\s+extender[aá])\b.{0,120}?(?=\bhasta\b)", re.I)
    for m in instrucciones.finditer(plano):
        if _CONTRATO.search(m.group(0)) or re.search(
                r"\b(?:entrevistas?|resultados?|resoluci[oó]n)\b", m.group(0), re.I):
            continue
        if h := _HASTA.match(plano, m.end()):
            if f := _fecha(h[1]):
                cierres.add(f)

    datos = {}
    if f := _unica(cierres):
        datos["fecha_cierre"] = f
        if (a := _unica(inicios)) and a <= f:
            datos["fecha_inicio"] = a
    if f := _unica(publicaciones):
        datos["fecha_publicacion"] = f
    return datos



# Renca publica el cronograma de postulación como tabla de dos columnas.
# pdfplumber a veces entrelaza columna de fecha y etiqueta:
# "22 al 31 de DICIEMBRE de\nDifusión y Plazo de Postulación\n2026".
_RENCA_FILA = re.compile(r"^difusi[oó]n\s+y\s+plazo\s+de\s+(?:la\s+)?postulaci[oó]n\b\s*:?\s*", re.I)
_RENCA_RANGO = re.compile(
    rf"^(?:(?:desde\s+el|del)\s+)?(\d{{1,2}})"
    rf"(?:\s+(?:de\s+)?({_MES})(?:\s+(?:de(?:l)?\s+)?(\d{{4}}))?)?"
    rf"\s+al\s+({_FECHA})\s*\.?$", re.I)
_RENCA_HASTA = re.compile(
    rf"\bhasta\s+(?:(?:las?\s+\d{{1,2}}(?:\s*:\s*\d{{2}})?\s*:?\s*"
    rf"(?:horas?|hrs?\.?)?\s*[,;]?\s*(?:del|el)?\s*)|(?:el\s+)?)"
    rf"({_FECHA})(?!\d)", re.I)
_RENCA_MECANISMO = re.compile(r"^mecanismo\s+de\s+postulaci[oó]n\s*:?\s*$", re.I)
_RENCA_FIN_MECANISMO = re.compile(
    r"^(?:los/as\s+postulantes\s+deben\s+presentar|consideraciones\s+generales|"
    r"documentos\s+requeridos|requisitos\s+de\s+postulaci[oó]n)\b", re.I)


def _rango_renca(texto: str) -> tuple[date | None, date] | None:
    """El año de cierre debe estar explícito en la fila; no usa fecha de captura."""
    texto = texto.strip()
    if m := _RANGO.fullmatch(texto.rstrip(".")):
        inicio, cierre = _fecha(m[1]), _fecha(m[2])
        return (inicio, cierre) if inicio and cierre and inicio <= cierre else None
    if m := _RENCA_RANGO.fullmatch(texto):
        cierre = _fecha(m[4])
        if cierre is None:
            return None
        # Un rango como “29 de octubre al 6 de noviembre 2026” comparte año
        # explícito. Si el mes inicial cruza hacia el año anterior, desconocido.
        mes = _MESES[m[2].lower()] if m[2] else cierre.month
        anio = int(m[3]) if m[3] else cierre.year
        try:
            inicio = date(anio, mes, int(m[1]))
        except ValueError:
            inicio = None
        if inicio and inicio > cierre:
            inicio = None
        return (inicio, cierre)
    return None


def extraer_fechas_renca(texto: str) -> dict[str, date]:
    """Calendario y canales de postulación de las bases de Renca.

    No se confunde la fecha de evaluación/finalización con el cierre. Cuando
    existen vías alternativas, el cierre del aviso es el último día en que
    se puede postular por alguna de ellas. Fechas discordantes entre la tabla
    y los canales, o una vía sin plazo verificable, quedan indeterminadas.
    """
    # pypdf puede partir palabras por el espaciado interno del PDF.
    texto = re.sub(r"\b(?:anteced\s+entes|antecedente\s+s)\b", "antecedentes", texto, flags=re.I)
    texto = re.sub(r"\bcor\s+reo\b", "correo", texto, flags=re.I)
    texto = re.sub(r"\bhor\s+as\b", "horas", texto, flags=re.I)
    lineas = [re.sub(r"\s+", " ", l).strip() for l in texto.splitlines() if l.strip()]
    rangos: set[tuple[date | None, date]] = set()
    for i, linea in enumerate(lineas):
        m = _RENCA_FILA.match(linea)
        if not m:
            continue
        resto = linea[m.end():].strip()
        # Si está a la izquierda, las fechas de la misma fila se imprimen
        # justo antes de la etiqueta, no en la siguiente etapa de selección.
        candidatos = [resto] if resto else ([lineas[i - 1]] if i else [])
        if i + 1 < len(lineas) and re.fullmatch(r"\d{4}\.?", lineas[i + 1]):
            candidatos = [c + " " + lineas[i + 1].rstrip(".") for c in candidatos] + candidatos
        if not resto and i + 1 < len(lineas):
            candidatos.append(lineas[i + 1])
            if i + 2 < len(lineas) and re.fullmatch(r"\d{4}\.?", lineas[i + 2]):
                candidatos.append(f"{lineas[i + 1]} {lineas[i + 2].rstrip('.')}")
        for candidato in candidatos:
            rango = _rango_renca(candidato)
            if rango:
                rangos.add(rango)
                break

    cierres = {cierre for _, cierre in rangos}
    if len(cierres) > 1:
        return {}
    cierre_tabla = _unica(cierres)

    # Solo buscar fechas de postulación dentro del bloque de mecanismos.
    canales: list[date] = []
    incompleto = False
    for i, linea in enumerate(lineas):
        if not _RENCA_MECANISMO.fullmatch(linea):
            continue
        bloque = []
        for siguiente in lineas[i + 1:i + 45]:
            if _RENCA_FIN_MECANISMO.match(siguiente):
                break
            bloque.append(siguiente)
        tramos = re.split(r"(?m)^\d{1,2}\.\s*-?\s*", "\n".join(bloque))
        for j, tramo in enumerate(tramos):
            plano = " ".join(tramo.split())
            medio = (re.search(
                r"\bpresentar\s+(?:(?:sus|los)\s+)?antecedentes\b.{0,100}?\bcorreo\b",
                plano, re.I) or re.search(
                r"\b(?:hacerlos?\s+llegar|presentar\s+(?:(?:sus|los)\s+)?antecedentes)"
                r"\b.{0,100}?\boficina\s+de\s+partes\b", plano, re.I))
            if not medio:
                if j > 0 and plano:
                    incompleto = True
                continue
            fechas = {f for m in _RENCA_HASTA.finditer(plano[medio.start():])
                      if (f := _fecha(m[1])) is not None}
            # Una vía puede exigir dos envíos (correo + Bolsa Nacional de
            # Empleo); si sus fechas difieren, no asumir el plazo más largo.
            if len(fechas) == 1:
                canales.append(next(iter(fechas)))
            else:
                incompleto = True

    if incompleto:
        return {}
    cierre_canales = max(canales) if canales else None
    if cierre_tabla and cierre_canales and cierre_tabla != cierre_canales:
        return {}
    cierre = cierre_tabla or cierre_canales
    if not cierre:
        return {}
    datos = {"fecha_cierre": cierre}
    inicios = {inicio for inicio, _ in rangos if inicio is not None}
    if (inicio := _unica(inicios)) and inicio <= cierre:
        datos["fecha_inicio"] = inicio
    return datos


def extraer_cargo(texto: str) -> dict[str, str | int]:
    """Nombre y vacantes cuando están declarados como tales, no suposiciones."""
    lineas = [re.sub(r"\s+", " ", l).strip() for l in texto.splitlines() if l.strip()]
    for i, linea in enumerate(lineas[:30]):
        if re.fullmatch(r"nombre\s+(?:d?el\s+)?cargo\s*:?", linea, re.I) and i + 1 < len(lineas):
            return {"cargo": lineas[i+1].strip(" .:")}
        if re.match(r"^(?:\d+[.)]\s*)?cargo\s+vacante\s*:", linea, re.I) and i + 1 < len(lineas):
            if m := re.fullmatch(r"(\d{1,2})\s+(.{4,95}?)\s*:?", lineas[i+1]):
                return {"cargo": m[2].strip(" .:"), "numero_vacantes": int(m[1])}
        if m := re.fullmatch(r"se\s+requiere\s+(\d{1,2})\s+(.{4,90}?)\s*[,.;]?", linea, re.I):
            return {"cargo": m[2].strip(" ,.;:"), "numero_vacantes": int(m[1])}
        if m := re.fullmatch(r"bases\s+selecci[oó]n\s+de\s+antecedentes\s+(\d{1,2})\s+cargo", linea, re.I):
            if i + 1 < len(lineas):
                return {"cargo": lineas[i+1].strip(" .:"), "numero_vacantes": int(m[1])}
        if m := re.fullmatch(r"proveer\s+el\s+cargo\s+de\s+(.{4,95})", linea, re.I):
            cargo = m[1]
            if i + 1 < len(lineas) and re.fullmatch(r"municipal\s+de\s+.{3,40}", lineas[i+1], re.I):
                cargo += " " + lineas[i+1]
            return {"cargo": cargo.strip(" .:")}
    return {}
