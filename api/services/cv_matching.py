"""Perfil desde un CV y afinidad con las ofertas vigentes.

Qué hace
--------
1. Lee un CV (PDF o DOCX) EN MEMORIA y extrae un perfil: área(s), títulos,
   años de experiencia, cargos previos, capacitaciones, región y palabras.
2. Ordena ofertas por afinidad con ese perfil y explica SIEMPRE por qué calza
   cada una (y qué le falta).

Decisiones de diseño
--------------------
* Sin almacenar: todo trabaja sobre bytes en memoria; el CV no se escribe en
  la base ni se registra en logs. Procesarlo sí es tratamiento de datos
  personales (ley 21.719): el endpoint exige consentimiento explícito.
* Sin porcentaje falso: se entrega una banda (alta/media/baja) y la lista de
  coincidencias y reparos, no un "87 %" que sugiere una precisión inexistente.
* Solo reglas: predecible, depurable y sin costo por consulta (no llama a un
  LLM). Si más adelante se agregan embeddings, se suman como otra señal en
  `afinidad` sin rehacer el resto.
"""
from __future__ import annotations

import io
import re
import unicodedata
import zipfile
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Iterable
from xml.etree import ElementTree

from classification import funciones as FUN
from classification import profesiones as PROF

MAX_BYTES_CV = 5 * 1024 * 1024        # un CV real pesa mucho menos
MAX_PAGINAS_PDF = 10
MAX_CHARS_CV = 60_000
# Tope del XML descomprimido de un DOCX (defensa ante "zip bombs").
MAX_BYTES_DOCX_XML = 20 * 1024 * 1024


class CVInvalido(ValueError):
    """El archivo no se pudo leer como CV (formato, tamaño o contenido)."""


# ── Taxonomía de áreas (raíces normalizadas: sin tildes ni ñ) ────────────────
_AREAS_RAW: dict[str, tuple[str, ...]] = {
    "Salud": ("enfermer", "medic", "kinesiolog", "matron", "odontolog",
              "nutricion", "tecnologo medico", "farmac", "psicolog", "tens",
              "paramedic", "obstetr", "fonoaudiolog", "terapeuta ocupacional",
              "salud publica", "epidemiolog"),
    # "educacion" a secas NO dispara el área: aparece en la fórmula legal
    # "institución de educación reconocida" de casi cualquier oferta.
    "Educación": ("profesor", "docente", "pedagog", "academic", "educador",
                  "parvular", "curriculum", "didactic", "escolar"),
    "Ingeniería y Construcción": ("ingenier", "constructor", "arquitect",
                                  "obras", "topograf", "electric", "mecanic",
                                  "industrial", "prevencion de riesgos"),
    "Informática": ("informatic", "computacion", "software", "desarrollador",
                    "programador", "sistemas", "analista de datos",
                    "ciberseguridad", "redes", "soporte ti", "telematic"),
    "Administración y Finanzas": ("administracion", "contador", "contabilidad",
                                  "finanzas", "auditor", "presupuest",
                                  "adquisicion", "abastecimiento", "tesorer",
                                  "recursos humanos", "gestion de personas"),
    "Jurídica": ("abogad", "derecho", "juridic", "fiscal", "legal", "notarial"),
    "Social y Comunitaria": ("trabajador social", "trabajo social",
                             "asistente social", "sociolog", "comunitari",
                             "desarrollo social"),
    "Comunicaciones": ("periodis", "comunicacion", "publicidad", "disenador",
                       "diseno grafico", "audiovisual", "marketing"),
}

_REGIONES = (
    "Arica y Parinacota", "Tarapacá", "Antofagasta", "Atacama", "Coquimbo",
    "Valparaíso", "Metropolitana", "O'Higgins", "Maule", "Ñuble",
    "Biobío", "La Araucanía", "Los Ríos", "Los Lagos", "Aysén", "Magallanes",
)
_CIUDAD_REGION = {
    "santiago": "Metropolitana", "providencia": "Metropolitana",
    "nunoa": "Metropolitana", "las condes": "Metropolitana",
    "maipu": "Metropolitana", "puente alto": "Metropolitana",
    "la florida": "Metropolitana",
    "valparaiso": "Valparaíso", "vina del mar": "Valparaíso",
    "quilpue": "Valparaíso", "san antonio": "Valparaíso",
    "concepcion": "Biobío", "talcahuano": "Biobío", "los angeles": "Biobío",
    "temuco": "La Araucanía", "valdivia": "Los Ríos", "osorno": "Los Lagos",
    "puerto montt": "Los Lagos", "coyhaique": "Aysén",
    "punta arenas": "Magallanes", "iquique": "Tarapacá",
    "arica": "Arica y Parinacota", "antofagasta": "Antofagasta",
    "calama": "Antofagasta", "san pedro de atacama": "Antofagasta", "copiapo": "Atacama", "la serena": "Coquimbo",
    "coquimbo": "Coquimbo", "rancagua": "O'Higgins", "talca": "Maule",
    "curico": "Maule", "chillan": "Ñuble",
}

_RE_ANIOS = re.compile(
    r"(\d{1,2})\s*\+?\s*(?:a[nñ]os?|years?)\s+de\s+"
    r"(?:experiencia|ejercicio|trayectoria)", re.I)
# Cargo con el rango de fechas al FINAL de la línea (formato de CV muy común):
# "Profesional de Desarrollo Organizacional 04/2022 - 10/2023".
_RE_CARGO_LINEA = re.compile(
    r"^\s*(?P<cargo>[^\n]{5,90}?)\s+(?:\d{1,2}/)?(?:19|20)\d{2}\s*[-–—]\s*"
    r"(?:(?:\d{1,2}/)?(?:19|20)\d{2}|presente|actualidad|hoy|a la fecha)\s*$",
    re.I | re.M)
_RE_SECCION_EDUCACION = re.compile(
    r"^\s*(?:educaci[oó]n|formaci[oó]n(?: acad[eé]mica)?|estudios|antecedentes acad[eé]micos)\s*:?\s*$",
    re.I | re.M)
# Encabezados de sección típicos de un CV (no cualquier línea en mayúsculas:
# "UNIVERSIDAD DE CHILE" no cierra la sección EDUCACIÓN).
_RE_SECCION = re.compile(
    r"^\s*(?:experiencia|especializaci|habilidades|competencias|sistemas|software|"
    r"herramientas|idiomas|cursos|capacitaci|certificaci|publicaciones|otras actividades|"
    r"proyectos|referencias|perfil|resumen|logros|voluntariado|intereses)[^\n]{0,40}$",
    re.I | re.M)
_RE_ANIO_FINAL = re.compile(r"\s*[(\[]?\b(?:19|20)\d{2}\b[)\]]?\s*$")
_RE_TITULO = re.compile(
    r"\b(t[ií]tulo\s+(?:profesional\s+)?(?:de\s+)?|licenciad[oa]\s+en\s+|"
    r"ingenier[oa]\s+(?:civil\s+)?(?:en\s+)?|profesor[a]?\s+de\s+|"
    r"m[aá]ster\s+en\s+|mag[ií]ster\s+en\s+|doctor[a]?\s+en\s+|"
    r"t[eé]cnico\s+(?:de\s+nivel\s+superior\s+)?(?:en\s+)?)"
    r"([A-ZÁÉÍÓÚÑ][^\n.,;]{3,60})", re.I)
_RE_CARGO_PREVIO = re.compile(
    r"(?:19|20)\d{2}\s*[-–—aA]\s*(?:(?:19|20)\d{2}|actualidad|presente|hoy)"
    r"\s*[:.\-–]\s*([^,\n;|]{4,60})", re.I)
_RE_CAPACITACION = re.compile(
    r"((?:diplomad[oa]|diploma|curso|capacitaci[oó]n|certificaci[oó]n|certificad[oa]|"
    r"post[ií]tulo|especializaci[oó]n)s?\s+"
    r"(?:universitarios?\s+)?(?:de\s+formaci[oó]n\s+)?(?:en|de|sobre)\s+"
    r"[^\n.;,|]{4,70})", re.I)
# "3 años de experiencia", "1 a 5 años de experiencia" (→ 1),
# "experiencia mínima de 3 años", "desde 3 años de experiencia".
_RE_ANIOS_EXIGIDOS = (
    re.compile(r"(\d{1,2})\s*(?:a\s*\d{1,2}\s*)?anos?(?:\s+de)?\s+(?:experiencia|ejercicio)"),
    re.compile(r"experiencia\s*:?\s+(?:\w+\s+){0,5}?(?:de\s+)?(\d{1,2})\s*anos?"),
)
_RE_ESPECIALIDAD = re.compile(
    r"(?:con\s+)?especialidad(?:es)?\s+(?:en\s+)?((?:[a-z]+\s?){1,4}?)(?=\s+o\s|\s+y\s|,|\(|\.|$)")
_RE_VENTANA_FORMACION = re.compile(r"titul|carrera|formacion|estudios|profesion|egresad")
_RE_VENTANA_CURSOS = re.compile(
    r"capacitaci|especializaci|cursos?\b|diplomad|postitulo|post-titulo|magister|deseable")
_RE_FIN_FRASE = re.compile(r"[a-z]{5,}\.\s")
_RE_UNIVERSIDAD = re.compile(
    r"(?:universidad|instituto profesional|centro de formacion tecnica|liceo|colegio|escuela)"
    r"(?:\s+\w+){0,4}")
_RE_TOKEN = re.compile(r"[a-z]{5,}")
_VACIAS = {"de", "del", "la", "las", "el", "los", "en", "y", "e", "o", "u", "a", "al",
           "para", "con", "por", "sobre", "uso", "su", "sus"}
#: Frases que aparecen en casi cualquier aviso del Estado: no prueban nada.
_BIGRAMAS_GENERICOS = {
    "politicas publicas", "entidades publicas", "sector publico", "servicios publicos",
    "administracion publica", "gestion publica", "instituciones publicas",
    "organismos publicos", "estado chile", "educacion superior",
}


def _bigramas(texto_norm: str) -> set[str]:
    """Pares de palabras con contenido consecutivas ("control gestion")."""
    palabras = [w for w in re.findall(r"[a-z]{3,}", texto_norm) if w not in _VACIAS]
    return {f"{a} {b}" for a, b in zip(palabras, palabras[1:])} - _BIGRAMAS_GENERICOS


_RE_CARGO_TECNICO = re.compile(
    r"\btecnic[oa]s?\b|\badministrativ[oa]s?\b|\bauxiliar\w*|\basistente\b|"
    r"\bgrado (?:1[5-9]|2\d)\b")
_RE_CARGO_PROFESIONAL = re.compile(r"\bprofesional\b|\bjef\w*|\bencargad\w*|\banalista\b|\bcoordinador\w*")

_PALABRAS_RUIDO = {
    "para", "como", "esta", "este", "desde", "hasta", "entre", "sobre", "otros",
    "curriculum", "vitae", "chile", "email", "correo", "telefono", "celular",
    "direccion", "nombre", "fecha", "experiencia", "laboral", "laborales",
    "educacion", "estudios", "referencias", "actualidad", "presente",
    "profesional", "profesionales", "titulo", "grado", "institucion",
    "superior", "reconocida", "reconocido", "vigente", "legislacion",
    "validado", "cargo", "cargos", "universidad", "universitaria", "cumplir",
    "deseable", "conocimiento", "conocimientos", "manejo", "nivel", "anos",
    "region", "comuna", "servicio", "publico", "publica", "chilena",
    "chileno", "gobierno", "trabajo", "funciones", "area", "unidad",
    "departamento", "contrata", "planta", "honorarios", "jornada", "completa",
    "regional", "nacional", "comunal", "municipal", "programa", "apoyo",
    "encargado", "encargada", "asistente", "profesionales",
    # genéricos de avisos y CV que no dicen nada del calce
    "tecnico", "tecnica", "tecnicos", "clinica", "clinico", "horas", "turno",
    "reemplazo", "reemplazos", "datos", "diurno", "servicios", "santiago",
    "metropolitana", "instituto", "curso", "cursos", "diplomado", "certificado",
    "manejo", "usuario", "office", "excel", "equipo", "trabajar", "personas",
    "mayor", "menor", "minimo", "minima", "excluyente", "requisito", "requisitos",
    "titulo", "licenciado", "licenciada", "ingeniero", "ingeniera",
}
# Nombres de lugares tampoco son coincidencias de perfil.
_PALABRAS_RUIDO |= {w for r in (
    "arica parinacota tarapaca antofagasta atacama coquimbo valparaiso "
    "ohiggins higgins maule nuble biobio araucania lagos aysen magallanes "
    "providencia nunoa condes maipu puente florida vina quilpue antonio "
    "concepcion talcahuano angeles temuco valdivia osorno puerto montt "
    "coyhaique punta arenas iquique calama copiapo serena rancagua talca "
    "curico chillan granja pintana renca colina").split() for w in [r]}


_RE_DIACRITICOS = re.compile(r"[\u0300-\u036f]")
_RE_ESPACIOS = re.compile(r"\s+")


def _norm(s: str | None) -> str:
    """Minúsculas, sin tildes ni ñ (ñ → n), espacios colapsados.

    Con regex en vez de recorrer carácter a carácter: se llama sobre los
    requisitos de miles de ofertas por request y era el 80 % del tiempo."""
    s = _RE_DIACRITICOS.sub("", unicodedata.normalize("NFD", (s or "").lower()))
    return _RE_ESPACIOS.sub(" ", s).strip()


_AREAS = {area: tuple(_norm(c) for c in claves)
          for area, claves in _AREAS_RAW.items()}


def _tokens(texto_norm: str) -> set[str]:
    return {w for w in _RE_TOKEN.findall(texto_norm) if w not in _PALABRAS_RUIDO}


# ── Lectura del CV (en memoria) ──────────────────────────────────────────────
def _leer_pdf(datos: bytes) -> str:
    import pdfplumber
    partes: list[str] = []
    try:
        with pdfplumber.open(io.BytesIO(datos)) as pdf:
            for pagina in pdf.pages[:MAX_PAGINAS_PDF]:
                partes.append(pagina.extract_text() or "")
    except Exception as exc:
        raise CVInvalido("No pudimos leer el PDF.") from exc
    return "\n".join(partes)


def _leer_docx(datos: bytes) -> str:
    """Texto de word/document.xml sin dependencias extra (python-docx)."""
    try:
        with zipfile.ZipFile(io.BytesIO(datos)) as z:
            info = z.getinfo("word/document.xml")
            if info.file_size > MAX_BYTES_DOCX_XML:
                raise CVInvalido("El documento es demasiado grande.")
            xml = z.read(info)
    except CVInvalido:
        raise
    except Exception as exc:
        raise CVInvalido("No pudimos leer el DOCX.") from exc
    try:
        raiz = ElementTree.fromstring(xml)
    except ElementTree.ParseError as exc:
        raise CVInvalido("No pudimos leer el DOCX.") from exc
    ns = "{http://schemas.openxmlformats.org/wordprocessingml/2006/main}"
    parrafos = []
    for p in raiz.iter(f"{ns}p"):
        parrafos.append("".join(t.text or "" for t in p.iter(f"{ns}t")))
    return "\n".join(parrafos)


def leer_cv(datos: bytes) -> str:
    """Extrae el texto de un CV PDF o DOCX según su firma (no su extensión)."""
    if not datos:
        raise CVInvalido("El archivo está vacío.")
    if len(datos) > MAX_BYTES_CV:
        raise CVInvalido("El archivo supera los 5 MB.")
    if datos[:5] == b"%PDF-":
        texto = _leer_pdf(datos)
    elif datos[:4] == b"PK\x03\x04":
        texto = _leer_docx(datos)
    else:
        raise CVInvalido("Formato no soportado: sube un PDF o un DOCX.")
    texto = texto[:MAX_CHARS_CV]
    if len(texto.strip()) < 80:
        raise CVInvalido(
            "No encontramos texto en el archivo. Si es un PDF escaneado "
            "(una imagen), expórtalo desde Word o Google Docs y vuelve a subirlo.")
    return texto


# ── Perfil ───────────────────────────────────────────────────────────────────
@dataclass
class Perfil:
    profesiones: list[str] = field(default_factory=list)   # claves de classification.profesiones
    funciones: list[str] = field(default_factory=list)     # claves de classification.funciones
    areas: list[str] = field(default_factory=list)
    titulos: list[str] = field(default_factory=list)
    anios_experiencia: int | None = None
    fuente_experiencia: str | None = None  # intervalos / declaración, no acreditación
    credenciales: set[str] = field(default_factory=set)  # solo señales explícitas de formación
    titulacion_pendiente: bool = False
    nivel: str | None = None
    region: str | None = None
    cargos_previos: list[str] = field(default_factory=list)
    capacitaciones: list[str] = field(default_factory=list)
    palabras: set[str] = field(default_factory=set)
    texto_norm: str = ""

    def a_dict(self) -> dict[str, Any]:
        """Lo que se devuelve al usuario (sin texto ni bolsa de palabras)."""
        return {
            "profesiones": [PROF.POR_CLAVE[c].etiqueta for c in self.profesiones],
            "funciones": [FUN.POR_CLAVE[c].etiqueta for c in self.funciones],
            "areas": self.areas,
            "titulos": self.titulos,
            "anios_experiencia": self.anios_experiencia,
            "fuente_experiencia": self.fuente_experiencia,
            "nivel": self.nivel,
            "region": self.region,
            "cargos_previos": self.cargos_previos[:4],
            "capacitaciones": self.capacitaciones[:6],
        }


def _detectar_areas(t: str) -> list[str]:
    puntajes = {a: sum(t.count(c) for c in claves) for a, claves in _AREAS.items()}
    return [a for a, n in sorted(puntajes.items(), key=lambda x: -x[1]) if n][:3]


# Primero el contexto de residencia, nunca una ciudad de un empleo o estudio.
_RE_RESIDENCIA = re.compile(r"\b(?:domicilio|residencia(?: actual)?|direccion|vivo en|resido en|ubicacion actual)\s*:?\s*")
_RE_NACIONAL = re.compile(r"\b(?:nacional|todo (?:el )?chile|todo el pais|cualquier region)\b")
_RE_UBICACION_TRABAJO = re.compile(r"\b(?:experiencia|trabaj|emple|empresa|hospital|cesfam|jardin infantil|municipalidad|universidad|instituto|estudios|formacion)\w*")
_RE_FECHA = r"(?:(?P<{m}>0?[1-9]|1[0-2])[/.-])?(?P<{y}>19\d{{2}}|20\d{{2}})"
_RE_INTERVALO = re.compile(
    r"\b" + _RE_FECHA.format(m="m1", y="y1") + r"\s*(?:[-–—]|a|hasta)\s*"
    r"(?:" + _RE_FECHA.format(m="m2", y="y2") +
    r"|(?P<actual>actualidad|presente|hoy|a la fecha|la fecha))\b", re.I)
_MESES = {m: i for i, m in enumerate(("enero", "febrero", "marzo", "abril", "mayo", "junio",
           "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"), 1)}
_RE_MES_NOMBRE = re.compile(r"\b(" + "|".join(_MESES) + r")(?: de)?\s+(19\d{2}|20\d{2})\b")
_RE_ESTUDIO = re.compile(
    r"\b(?:estudios?|[eé]studi|universidad|liceo|ense[nñ]anza|curso|diplomad|"
    r"mag[ií]ster|m[aá]ster|doctorado|carrera|formaci[oó]n|educaci[oó]n|"
    r"colegio|certificaci[oó]n|licenciatura|bachiller|egresad|estudiant)\w*", re.I)
_RE_NO_TITULO = re.compile(
    r"\b(?:sin titulo(?: profesional)?|titulo pendiente|no titulad[oa]|"
    r"en proceso de titulacion|por titularse|estudiante de|egresad[oa] de)\b")
_RE_SECCION_TRABAJO = re.compile(
    r"^(?:experiencia(?: laboral| profesional)?|historial laboral|trayectoria(?: laboral| profesional)?|empleos anteriores|antecedentes laborales)\s*:?\s*$")
_RE_OTRA_SECCION = re.compile(
    r"^(?:educacion|formacion(?: academica)?|estudios|antecedentes academicos|"
    r"especializaciones?|habilidades|competencias|idiomas|cursos|capacitaciones?|"
    r"certificaciones?|publicaciones|otras actividades|proyectos|referencias|"
    r"perfil|resumen|logros|voluntariado|intereses)\s*:?\s*$")


def _secciones(texto: str):
    """Líneas con sección, sin colapsar los saltos usados para distinguir datos."""
    seccion = "encabezado"
    for linea in texto.splitlines():
        limpia = _norm(linea.strip(" •-–—"))
        if _RE_SECCION_TRABAJO.fullmatch(limpia):
            seccion = "trabajo"
            continue
        if _RE_OTRA_SECCION.fullmatch(limpia):
            seccion = "otra"
            continue
        yield seccion, linea


def _region_linea(linea: str) -> str | None:
    t = _norm(linea)
    if _RE_NACIONAL.search(t):
        return "Nacional"
    # La ciudad compuesta tiene prioridad sobre una parte homónima: San
    # Pedro de Atacama no está en Atacama.
    candidatos = [(m.start(), -len(c), region) for c, region in _CIUDAD_REGION.items()
                  if (m := re.search(rf"\b{re.escape(c)}\b", t))]
    candidatos += [(m.start(), -len(_norm(r)), r) for r in _REGIONES
                   if (m := re.search(rf"\b{re.escape(_norm(r))}\b", t))]
    regiones = []
    fin = -1
    for ini, longitud, region in sorted(candidatos):
        if ini >= fin:
            regiones.append(region)
            fin = ini - longitud
    unicas = set(regiones)
    return next(iter(unicas)) if len(unicas) == 1 else None


def _detectar_region(texto: str) -> str | None:
    encabezado = []
    explicitas = []
    for seccion, linea in _secciones(texto):
        t = _norm(linea)
        if seccion != "encabezado":
            continue
        if _RE_INTERVALO.search(t):
            break
        if m := _RE_RESIDENCIA.search(t):
            if region := _region_linea(t[m.end():]):
                explicitas.append(region)
        elif (len(encabezado) < 10 and len(t) <= 100
              and not _RE_UBICACION_TRABAJO.search(t)
              and not PROF.principal(t)):
            if region := _region_linea(t):
                encabezado.append(region)
    unicas = set(explicitas or encabezado)
    return next(iter(unicas)) if len(unicas) == 1 else None


def _experiencia(texto: str, hoy: date | None = None) -> tuple[int | None, str | None]:
    """Suma la unión de periodos laborales, no el lapso desde el primer año.
    Fechas solo con año se toman al inicio del año (estimación, no prueba).
    Declaraciones expresas se usan solo si no hay intervalos interpretables."""
    hoy = hoy or date.today()
    ahora = hoy.year * 12 + hoy.month - 1
    intervalos = []
    anterior = ""
    for seccion, linea in _secciones(texto):
        t = _norm(linea)
        t = _RE_MES_NOMBRE.sub(lambda m: f"{_MESES[m[1]]}/{m[2]}", t)
        m = _RE_INTERVALO.search(t)
        if seccion == "otra":
            anterior = ""
            continue
        if not m:
            anterior = t
            continue
        contexto = (t[:m.start()] + " " + t[m.end():]).strip(" :|,.-()")
        # Fuera de Experiencia, hace falta un cargo/actividad reconocible en
        # la línea; se acepta universidad como empleador cuando hay cargo.
        laboral = bool(PROF.principal(contexto) or FUN.del_cargo(contexto) or
                       re.search(r"\b(?:analista|profesional|jef\w*|asistente|auxiliar|"
                                 r"encargad\w*|coordinador\w*|trabaj\w*|operador\w*|"
                                 r"vendedor\w*|practicante|asesor\w*)\b", contexto))
        if seccion != "trabajo" and (not laboral or
                (_RE_ESTUDIO.search(contexto) and
                 not re.search(r"\b(?:analista|profesional|asistente|auxiliar|"
                               r"encargad\w*|trabaj\w*|profesor\w* de|docente|"
                               r"ingenier\w* de|abogad\w* (?:asesor|asociad|litigant)\w*|"
                               r"enfermer\w* clinic\w*)\b", contexto))):
            anterior = ""
            continue
        if (_RE_ESTUDIO.search(contexto) and not laboral) or (
                not contexto and _RE_ESTUDIO.search(anterior)):
            anterior = ""
            continue
        inicio = int(m["y1"]) * 12 + int(m["m1"] or 1) - 1
        fin = ahora if m["actual"] else int(m["y2"]) * 12 + int(m["m2"] or 1) - 1
        if inicio <= fin <= ahora and 0 < fin - inicio <= 50 * 12:
            intervalos.append((inicio, fin))
        anterior = ""
    if intervalos:
        acumulado = 0
        ini, fin = sorted(intervalos)[0]
        for a, b in sorted(intervalos)[1:]:
            if a <= fin:
                fin = max(fin, b)
            else:
                acumulado += fin - ini
                ini, fin = a, b
        acumulado += fin - ini
        if acumulado <= 50 * 12:
            return acumulado // 12, "intervalos"
    # No convertir "se requieren 5 años" ni una negación en experiencia.
    for seccion, linea in _secciones(texto):
        if seccion == "otra":
            continue
        t = _norm(linea)
        if not re.search(r"\b(?:no|sin|requiere[n]?|exige[n]?|minimo|deseable)\b", t):
            if m := _RE_ANIOS.search(linea):
                n = int(m.group(1))
                if 0 < n <= 50:
                    return n, "declaracion"
    return None, None


def _detectar_anios(texto: str, hoy: date | None = None) -> int | None:
    return _experiencia(texto, hoy)[0]


def _unicos(valores: Iterable[str], minimo: int, tope: int) -> list[str]:
    salida: list[str] = []
    vistos: list[str] = []
    for v in valores:
        v = re.sub(r"\s+", " ", v).strip(" .,;:-–")
        clave = _norm(v)
        if len(v) < minimo or any(clave in x or x in clave for x in vistos):
            continue
        salida.append(v)
        vistos.append(clave)
        if len(salida) >= tope:
            break
    return salida


def _detectar_profesiones(texto: str, titulos: list[str],
                          cargos: list[str]) -> list[str]:
    """Profesiones del postulante. Se toma la PRIMERA profesión de cada
    título, cargo previo y línea del encabezado: así "Enfermera supervisora
    de TENS" cuenta como enfermera, no como TENS. Si nada calza, se usa lo
    que aparezca en el resto del CV."""
    # Encabezado: primeras líneas, sin las de experiencia fechada.
    lineas = [l for l in texto.splitlines()
              if l.strip() and not re.search(r"(?:19|20)\d{2}", l)][:3]

    def _de(frases: Iterable[str]) -> list[str]:
        claves: list[str] = []
        for frase in frases:
            c = PROF.principal(_norm(frase))
            if c and c not in claves:
                claves.append(c)
        return claves

    # El título manda: una ingeniera comercial que trabajó de administrativa
    # sigue siendo ingeniera comercial (lo afín se cubre por `campo`).
    claves = _de([*titulos, *lineas]) or _de(cargos) or PROF.todas(_norm(texto))[:2]
    return claves[:3]


def _titulos_de_educacion(texto: str) -> list[str]:
    """Líneas de la sección EDUCACIÓN que nombran una profesión
    ("Administrador Público 2022", "Psicóloga, U. de Chile")."""
    m = _RE_SECCION_EDUCACION.search(texto)
    if not m:
        return []
    resto = texto[m.end():]
    fin = _RE_SECCION.search(resto)
    bloque = resto[: fin.start()] if fin else resto[:1500]
    titulos = []
    for linea in bloque.splitlines():
        linea = linea.strip()
        if 4 <= len(linea) <= 90 and PROF.principal(_norm(linea)):
            titulos.append(_RE_ANIO_FINAL.sub("", linea))
    return titulos


def _titulos_por_patron(texto: str) -> list[str]:
    """`_RE_TITULO` sin falsos positivos del tipo "para optar al título de
    Investigador Policial" (la carrera de otros, no la del postulante)."""
    salida = []
    for m in _RE_TITULO.finditer(texto):
        previo = texto[max(0, m.start() - 20):m.start()].lower()
        if "optar" in previo:
            continue
        salida.append(_RE_ANIO_FINAL.sub("", m.group(1) + m.group(2)))
    return salida


# Diferencias de título que el catálogo amplio agrupa por área. Son señales
# de texto, no equivalencias legales. El resto del catálogo sigue funcionando
# como señal de afinidad para no cambiar clasificadores de ofertas.
_TITULOS_DISTINTOS = {
    "administrador_publico": r"\badministra(?:cion|dor[ae]?s?) public[ao]s?\b",
    "ingeniero_comercial": r"\bingenier(?:ia|[oa]s?) comercial(?:es)?\b",
    "administracion_empresas": r"\b(?:ingenier(?:ia|[oa]s?) en )?administracion de empresas\b",
    "control_gestion": r"\bingenier(?:ia|[oa]s?) (?:en )?control de gestion\b",
    "industrial_minas": r"\bingenier(?:ia|[oa]s?) civil industrial (?:en|de|mencion) minas\b",
}
_RE_ACADEMICO = re.compile(r"\b(?:academic[oa]s?|docentes?|profesor[ae]?s?)\b")
_RE_GATE = re.compile(r"\b(?:registro|inscripcion|inscrit[oa]|eunacom|licencia de conducir|"
                      r"licencia clase|certificaci[oó]n|acreditaci[oó]n|habilitaci[oó]n|"
                      r"postitulo|doctorado|magister|master|especialidad|mencion)\b")
_RE_EXCLUSION = re.compile(
    r"\b(?:no (?:se )?(?:acepta[n]?|admite[n]?|considera[n]?|permit[e]n?)|"
    r"no pueden postular|no podran postular|(?<!no )(?<!no se )(?:se )?excluye[n]?)\s+(?:a\s+)?")


def _claves_formacion(texto: str) -> set[str]:
    t = _norm(texto)
    precisas = {c for c, patron in _TITULOS_DISTINTOS.items() if re.search(patron, t)}
    familias = set(PROF.todas(t))
    if precisas & (_TITULOS_DISTINTOS.keys() - {"industrial_minas"}):
        familias.discard("administracion")
    if "industrial_minas" in precisas and not re.search(r"\bingenier(?:ia|[oa]s?) civil industrial\b(?! (?:en|de|mencion) minas)", t):
        familias.discard("ing_industrial")
    # "Control de gestión" (función) y "administración" a secas no prueban
    # que la persona sea Administrador Público o Ingeniero Comercial.
    return familias | precisas


def _credenciales(texto: str, titulos: list[str]) -> set[str]:
    propias = set()
    for seccion, linea in _secciones(texto):
        t = _norm(linea)
        if seccion != "encabezado" or _RE_INTERVALO.search(t):
            break
        if _RE_NO_TITULO.search(t):
            continue
        if seccion == "encabezado" and not _RE_INTERVALO.search(t):
            # Solo primer título de una línea de encabezado, no profesiones
            # de equipos que supervisa ni frases sobre funciones.
            if not re.search(r"\b(?:experiencia|equipo|supervis|gestion de|trabaj|busco|"
                             r"interes|apoyo|funciones|especialista en)\w*", t):
                c = PROF.principal(t)
                k = _claves_formacion(t)
                if c and c in k:
                    propias.add(c)
                elif c in {"administracion", "ing_industrial"}:
                    propias |= k & _TITULOS_DISTINTOS.keys()
    for titulo in titulos:
        if not _RE_NO_TITULO.search(_norm(titulo)):
            propias |= _claves_formacion(titulo)
    return propias


# Estas familias agrupan títulos/niveles que pueden no ser equivalentes.
_FAMILIAS_AMPLIAS = {"administracion", "informatica", "ing_civil", "ing_electrico",
                     "ambiental", "agronomo", "biologia", "laboratorio", "contador",
                     "profesor", "periodista", "sociologo"}
_RE_FORMACION_CONCRETA = re.compile(r"\b(?:titul\w*|carreras?|formacion academica|formacion profesional|estudios formales)\b")


def _formacion_concreta(req: str) -> set[str]:
    # La ventana de relevancia amplia no es evidencia suficiente de título.
    # Solo frases/líneas explícitas (las listas largas se mantienen como señal
    # temática para ranking, no como equivalencia).
    salida = set()
    for frase in re.split(r"[.;\n]", req):
        if _RE_FORMACION_CONCRETA.search(frase) and not _RE_EXCLUSION.search(frase):
            salida |= _claves_formacion(frase)
    return salida - _FAMILIAS_AMPLIAS


def perfil_desde_texto(texto: str, hoy: date | None = None) -> Perfil:
    t = _norm(texto)
    # No convertir cargos de empleadores ni formación de terceros en títulos.
    cabecera = []
    for seccion, linea in _secciones(texto):
        if seccion != "encabezado" or _RE_INTERVALO.search(_norm(linea)):
            break
        cabecera.append(linea)
    titulos = _unicos([*_titulos_de_educacion(texto),
                      *_titulos_por_patron("\n".join(cabecera))], 8, 4)
    titulos = [v for v in titulos if not _RE_NO_TITULO.search(_norm(v))]
    laborales = "\n".join(linea for seccion, linea in _secciones(texto)
                          if seccion != "otra" and
                          not (_RE_ESTUDIO.search(linea) and
                               not _RE_CARGO_PREVIO.search(linea) and
                               not _RE_CARGO_LINEA.search(linea)))
    cargos = _unicos([*(m.group(1) for m in _RE_CARGO_PREVIO.finditer(laborales)),
                      *(m.group("cargo") for m in _RE_CARGO_LINEA.finditer(laborales))], 5, 8)
    anos, fuente = _experiencia(texto, hoy)
    pendientes = bool(_RE_NO_TITULO.search(_norm("\n".join(cabecera + [linea for seccion, linea in _secciones(texto) if seccion == "otra"]))))
    profesiones = _detectar_profesiones(texto, titulos, cargos)
    areas = list(dict.fromkeys(PROF.POR_CLAVE[c].area for c in profesiones)) \
        or _detectar_areas(t)
    return Perfil(
        profesiones=profesiones,
        funciones=FUN.del_cv(t),
        areas=areas[:3],
        titulos=titulos,
        anios_experiencia=anos,
        fuente_experiencia=fuente,
        credenciales=_credenciales(texto, titulos),
        titulacion_pendiente=pendientes,
        nivel=PROF.POR_CLAVE[profesiones[0]].nivel if profesiones else None,
        region=_detectar_region(texto),
        cargos_previos=cargos,
        capacitaciones=_unicos((_RE_ANIO_FINAL.sub("", m.group(1))
                                for m in _RE_CAPACITACION.finditer(texto)), 10, 10),
        palabras=_tokens(t),
        texto_norm=t,
    )


def perfil_desde_archivo(datos: bytes) -> Perfil:
    """Bytes del CV → Perfil. No persiste nada."""
    return perfil_desde_texto(leer_cv(datos))


# ── Afinidad ─────────────────────────────────────────────────────────────────
@dataclass
class Resultado:
    oferta: dict[str, Any]
    puntaje: int
    banda: str                       # "alta" | "media" | "baja"
    razones: list[str] = field(default_factory=list)
    reparos: list[str] = field(default_factory=list)
    #: Hubo al menos una señal de fondo (profesión, cargo previo o palabras
    #: del cargo). Región y experiencia solas no bastan para sugerir.
    nucleo: bool = False


def _ventanas(req: str, patron: re.Pattern) -> str:
    """Fragmentos de `req` que siguen a cada coincidencia de `patron`
    (hasta fin de frase o 260 caracteres)."""
    partes = []
    for m in patron.finditer(req):
        ini = m.start()
        fin = ini + 260
        if f := _RE_FIN_FRASE.search(req, ini, fin):
            fin = f.end()
        partes.append(req[ini:fin])
    return " ".join(partes)


def _formacion_exigida(req: str) -> str:
    """Fragmentos de los requisitos que hablan de título/carrera/formación."""
    partes = []
    for m in _RE_VENTANA_FORMACION.finditer(req):
        ini = m.start()
        fin = ini + 260
        if f := _RE_FIN_FRASE.search(req, ini, fin):
            fin = f.end()
        partes.append(req[ini:fin])
    return " ".join(partes)


def _anios_exigidos(req: str) -> int | None:
    numeros = {"un": "1", "uno": "1", "dos": "2", "tres": "3", "cuatro": "4",
               "cinco": "5", "seis": "6", "siete": "7", "ocho": "8", "nueve": "9", "diez": "10"}
    req = re.sub(r"\b(" + "|".join(numeros) + r")(?=\s+anos?\b)", lambda m: numeros[m[1]], req)
    for patron in _RE_ANIOS_EXIGIDOS:
        if m := patron.search(req):
            v = int(m.group(1))
            if 0 < v <= 30:
                return v
    return None


@dataclass(frozen=True)
class _AnalisisOferta:
    profs_cargo: tuple[str, ...]
    profs_req: tuple[str, ...]
    anios_exigidos: int | None
    especialidades: tuple[str, ...]
    funciones_cargo: tuple[str, ...] = ()
    tokens_cursos: frozenset[str] = frozenset()
    formaciones: frozenset[str] = frozenset()
    formaciones_concretas: frozenset[str] = frozenset()
    excluidas: frozenset[str] = frozenset()
    habilitantes: bool = False
    academico: bool = False


#: Lo que no depende del CV se calcula una vez por oferta. Clave: id + hash
#: del texto (si el scraper actualiza la oferta, cambia el hash). Solo se
#: guardan tuplas cortas, nunca el texto: ~200 B por oferta.
_CACHE_OFERTAS: OrderedDict[tuple, _AnalisisOferta] = OrderedDict()
_CACHE_MAX = 20_000


def _analizar_oferta(oferta: dict[str, Any], cargo: str, req: str, req_lineas: str = "") -> _AnalisisOferta:
    clave = (oferta.get("id"), hash(cargo), hash(req), hash(req_lineas))
    if (hit := _CACHE_OFERTAS.get(clave)) is not None:
        _CACHE_OFERTAS.move_to_end(clave)
        return hit
    formacion = _formacion_exigida(req)
    fragmentos = re.split(r"[.;\n]|(?=\bno (?:se )?(?:acepta|admite|considera|permite))", req)
    excluidas = frozenset(c for frase in fragmentos if (m := _RE_EXCLUSION.search(frase))
                           for c in _claves_formacion(frase[m.end():]))
    a = _AnalisisOferta(
        profs_cargo=tuple(PROF.todas(cargo)),
        profs_req=tuple(PROF.todas(formacion)) if req else (),
        formaciones=frozenset(_claves_formacion(formacion) - excluidas),
        formaciones_concretas=frozenset(_formacion_concreta(req_lineas or req) - excluidas),
        excluidas=excluidas,
        habilitantes=bool(_RE_GATE.search(req)),
        academico=bool(_RE_ACADEMICO.search(cargo)),
        anios_exigidos=_anios_exigidos(req) if req else None,
        especialidades=tuple(e.strip() for e in _RE_ESPECIALIDAD.findall(req) if e.strip()),
        funciones_cargo=tuple(FUN.del_cargo(cargo)),
        tokens_cursos=frozenset(_bigramas(_ventanas(req, _RE_VENTANA_CURSOS))) if req else frozenset(),
    )
    _CACHE_OFERTAS[clave] = a
    if len(_CACHE_OFERTAS) > _CACHE_MAX:
        _CACHE_OFERTAS.popitem(last=False)
    return a


def _etiquetas(claves: Iterable[str]) -> str:
    return ", ".join(PROF.POR_CLAVE[c].etiqueta for c in claves)


def afinidad(perfil: Perfil, oferta: dict[str, Any]) -> Resultado:
    """Puntúa una oferta contra el perfil y explica el porqué."""
    razones: list[str] = []
    reparos: list[str] = []
    puntaje = 0
    nucleo = False
    solo_afin = False
    evidencia_alta = False
    limite_media = False

    cargo = _norm(oferta.get("cargo"))
    req_lineas = "\n".join(_norm(l) for l in (oferta.get("requisitos") or "").splitlines())[:4000]
    req = _norm(req_lineas)
    tokens_cargo = _tokens(cargo)

    # 1) Profesión: la señal principal. Se busca en el cargo y en lo que las
    #    bases dicen de título/carrera. (No se usa ofertas.area_profesional:
    #    viene mal clasificado en muchas ofertas.)
    analisis = _analizar_oferta(oferta, cargo, req, req_lineas)
    profs_cargo = analisis.profs_cargo
    profs_of = list(dict.fromkeys(analisis.profs_cargo + analisis.profs_req))
    propias = set(perfil.profesiones)
    propias_formacion = perfil.credenciales
    if analisis.excluidas & propias_formacion:
        return Resultado(oferta, 0, "baja", reparos=["Los requisitos excluyen la formación que menciona tu CV"])
    # La docencia escolar requiere evidencia de pedagogía; un grado de otra
    # disciplina por sí solo no demuestra experiencia o idoneidad académica.
    docencia = "profesor" in propias_formacion or any(_RE_ACADEMICO.search(_norm(c)) for c in perfil.cargos_previos)
    if analisis.academico and not docencia:
        return Resultado(oferta, 0, "baja", reparos=["No vemos formación docente ni experiencia académica en tu CV"])
    # Cuando los requisitos mencionan titulaciones precisas de gestión, no
    # equiparar el grupo amplio del catálogo con un título concreto.
    gestion_exigida = analisis.formaciones & (_TITULOS_DISTINTOS.keys() - {"industrial_minas"})
    if ("industrial_minas" in analisis.formaciones_concretas and
            not (analisis.formaciones_concretas & propias_formacion)):
        limite_media = True
        reparos.append("Los requisitos mencionan Ingeniería Civil Industrial en Minas; verifica esa especialización en las bases")
    if gestion_exigida and not (analisis.formaciones & propias_formacion):
        if (gestion_exigida & analisis.formaciones_concretas and
                not re.search(r"\b(?:afin(?:es)?|equivalente[s]?|relacionad[oa]s?|otras carreras)\b", req)
                and re.search(r"(?<!no )\bexcluyente\b", req) and propias_formacion):
            return Resultado(oferta, 0, "baja", reparos=["Mencionan un título específico excluyente distinto al de tu CV"])
        limite_media = True
        reparos.append("Revisa el título específico solicitado; pertenecer al área de gestión no prueba equivalencia")
    if perfil.titulacion_pendiente:
        limite_media = True
        reparos.append("El CV menciona estudios o titulación pendiente; verifica el título habilitante")
    # Si el CARGO nombra una profesión de campo regulado (salud, educación,
    # derecho, social) que el postulante no tiene, no hay calce posible por
    # más que las bases mencionen otras carreras ("Psicólogo/a de
    # Reclutamiento" no es para un administrador público).
    regulada_ajena = [c for c in profs_cargo
                      if PROF.POR_CLAVE[c].campo in PROF.CAMPOS_ESTRICTOS and c not in propias]
    if regulada_ajena and propias:
        profs_of = [c for c in profs_of if c in propias] or profs_of
    if regulada_ajena and propias and not set(profs_of) & propias:
        reparos.append(f"El cargo es para {_etiquetas(regulada_ajena[:1])}")
        return Resultado(oferta=oferta, puntaje=0, banda="baja",
                         razones=razones, reparos=reparos, nucleo=False)
    if propias and profs_of:
        exactas = [c for c in profs_of if c in propias]
        if exactas:
            nucleo = True
            if exactas[0] in profs_cargo:
                puntaje += 60
                razones.append(f"El cargo menciona tu perfil profesional ({_etiquetas(exactas[:1])})")
            else:
                puntaje += 50
                razones.append(f"Los requisitos mencionan un área relacionada con tu perfil ({_etiquetas(exactas[:1])})")
            evidencia_alta = bool(analisis.formaciones_concretas & propias_formacion) and not perfil.titulacion_pendiente
        else:
            afines = [c for c in profs_of
                      if PROF.POR_CLAVE[c].campo not in PROF.CAMPOS_ESTRICTOS
                      and any(PROF.POR_CLAVE[c].campo == PROF.POR_CLAVE[p].campo
                              and PROF.puede_ejercer(p, c) for p in propias)]
            if afines:
                nucleo = True
                solo_afin = True
                puntaje += 30
                razones.append(f"Cargo afín a tu formación ({_etiquetas(afines[:1])})")
            else:
                reparos.append(f"Piden otra formación: {_etiquetas(profs_of[:2])}")

    # 1b) Área de trabajo: muchas ofertas no piden una profesión sino una
    #     función ("Analista de Datos", "Unidad de Personal"). Si el CV muestra
    #     experiencia en esa función, es señal de fondo — salvo que la oferta
    #     pida OTRA profesión que el postulante no tiene.
    otra_profesion = bool(propias and profs_of and not nucleo)
    funciones = [f for f in analisis.funciones_cargo if f in perfil.funciones]
    if funciones and not otra_profesion:
        nucleo = True
        puntaje += 35
        razones.append(f"El cargo es de tu área de trabajo ({FUN.POR_CLAVE[funciones[0]].etiqueta})")

    # 2) Cargo ya ejercido: evidencia directa de idoneidad.
    for previo in perfil.cargos_previos:
        previo_n = _norm(previo)
        comunes = tokens_cargo & _tokens(previo_n)
        misma_area = bool(set(FUN.del_cargo(previo_n)) & set(analisis.funciones_cargo))
        if (len(comunes) >= 2 or misma_area) and (nucleo or not profs_of):
            nucleo = True
            puntaje += 15
            razones.append(f"Ya te desempeñaste como {previo}")
            break

    # 3) Palabras del cargo presentes en el CV (sin lugares ni genéricos).
    solapa = tokens_cargo & perfil.palabras
    if solapa and (nucleo or (not profs_of and len(solapa) >= 2)):
        nucleo = True
        puntaje += min(10, 5 * len(solapa))
        razones.append("Tu CV menciona: " + ", ".join(sorted(solapa)[:3]))

    # 4) Región.
    region_of = oferta.get("region")
    if perfil.region and region_of and _norm(perfil.region) != "nacional" and _norm(region_of) != "nacional":
        if perfil.region == _region_linea(region_of):
            puntaje += 15
            razones.append(f"Está en tu región ({region_of})")
        else:
            puntaje -= 5
            reparos.append(f"Se ubica en {region_of}")

    if req:
        # 5) Cursos y certificaciones del CV que las bases mencionan.
        # Solo contra lo que las bases dicen de cursos/capacitación, y por
        # frase ("control de gestión", "gestión de proyectos"), no por palabra
        # suelta: "públicas" o "gestión" calzaban con casi cualquier aviso.
        cursos = [c for c in perfil.capacitaciones
                  if _bigramas(_norm(c)) & analisis.tokens_cursos]
        if cursos:
            puntaje += min(10, 5 * len(cursos))
            razones.append("Los requisitos mencionan cursos de tu CV: " + "; ".join(cursos[:2]))
        # 6) Experiencia exigida.
        exigidos = analisis.anios_exigidos
        if exigidos:
            plural = "s" if exigidos > 1 else ""
            limite_media = True  # duración general no prueba experiencia específica/certificada
            if perfil.anios_experiencia is None:
                reparos.append(f"Piden {exigidos} año{plural} de experiencia "
                               "(no pudimos deducirla de tu CV)")
            elif perfil.anios_experiencia < exigidos:
                puntaje -= 10
                reparos.append(f"Piden {exigidos} año{plural} de experiencia y "
                               f"detectamos ~{perfil.anios_experiencia}")
            else:
                puntaje += 10
                fuente = "declarados" if perfil.fuente_experiencia == "declaracion" else "estimados"
                razones.append(f"El CV indica {perfil.anios_experiencia} años generales {fuente}; contrasta los {exigidos} año{plural} solicitados con las bases")
        # 7) Especialidad exigida (p. ej. médicos) que el CV no muestra.
        especialidades = analisis.especialidades
        if especialidades:
            limite_media = True
        if especialidades and not any(
                e.split()[-1] in perfil.texto_norm and "especiali" in perfil.texto_norm
                for e in especialidades):
            puntaje -= 15
            reparos.append("Exigen especialidad en " + " o ".join(especialidades[:3])
                           + "; no la vemos en tu CV")
        if analisis.habilitantes:
            limite_media = True
            reparos.append("Verifica en las bases los registros, licencias, especialidades o acreditaciones solicitadas")
    else:
        limite_media = True
        reparos.append("La oferta no publica requisitos en texto; revisa las bases")

    # Cargo de nivel técnico/administrativo para un perfil profesional:
    # se muestra (puede interesar) pero baja y se avisa.
    if perfil.nivel == "Profesional" and _RE_CARGO_TECNICO.search(cargo) \
            and not _RE_CARGO_PROFESIONAL.search(cargo) \
            and not any(PROF.POR_CLAVE[c].nivel == "Profesional" for c in profs_cargo):
        puntaje -= 25
        solo_afin = True
        reparos.append("Es un cargo de nivel técnico o administrativo")

    banda = "alta" if puntaje >= 70 else "media" if puntaje >= 45 else "baja"
    if banda == "alta" and (solo_afin or limite_media or not evidencia_alta):
        banda = "media"
        if not evidencia_alta:
            reparos.append("No pudimos contrastar un título o requisito concreto de tu CV con los requisitos")
    return Resultado(oferta=oferta, puntaje=puntaje, banda=banda,
                     razones=razones, reparos=reparos, nucleo=nucleo)


def rankear(perfil: Perfil, ofertas: Iterable[dict[str, Any]],
            top: int = 30, minimo: int = 30) -> list[Resultado]:
    """Ofertas ordenadas por afinidad; descarta las que no alcanzan `minimo`
    o no tienen ninguna señal de fondo."""
    res = [r for r in (afinidad(perfil, o) for o in ofertas)
           if r.nucleo and r.puntaje >= minimo]
    res.sort(key=lambda r: ({"alta": 0, "media": 1, "baja": 2}[r.banda], -r.puntaje,
                            str(r.oferta.get("fecha_cierre") or "9999")))
    return res[:top]
