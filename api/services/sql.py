"""Builders de SQL y constantes para consultas de ofertas.

Extraído de `api/main.py`. Pure string-building — no ejecuta SQL,
sólo devuelve strings y listas de parámetros que el caller pasa a
`execute_fetch_*` de `api/services/db.py`.

Contenido:

- `OFFER_STATUS_SQL`: expresión CASE que normaliza el estado de una
  oferta (``active`` / ``closing_today`` / ``upcoming`` / ``closed`` /
  ``unknown``) desde columnas legadas heterogéneas.
- `ACTIVE_OFFER_SQL`: filtro `WHERE` para ofertas vigentes
  (active + closing_today).
- `STATUS_LEGACY_MAP`: traducción del estado canónico a los valores
  legacy en español que el frontend aún consume.
- `ofertas_base_sql()` y `ofertas_select_sql()`: `FROM` + `SELECT` de
  ofertas enriquecidas con la tabla `instituciones`.
- `build_ofertas_filters(...)`: construye el `WHERE` + params list
  para los filtros del buscador.
"""
from __future__ import annotations

import re
from typing import Any


OFFER_STATUS_SQL = (
    "CASE "
    "WHEN COALESCE(o.activa, TRUE) = FALSE THEN 'closed' "
    "WHEN LOWER(COALESCE(NULLIF(o.estado, ''), '')) IN "
    "('cerrada', 'cerrado', 'cerrada_manual', 'vencido', 'finalizada', 'closed', 'expired') THEN 'closed' "
    "WHEN COALESCE(o.fecha_inicio, o.fecha_publicacion) IS NOT NULL "
    "  AND COALESCE(o.fecha_inicio, o.fecha_publicacion) > _HOY_CL THEN 'upcoming' "
    "WHEN o.fecha_cierre IS NOT NULL AND o.fecha_cierre < _HOY_CL THEN 'closed' "
    "WHEN o.fecha_cierre = _HOY_CL THEN 'closing_today' "
    "WHEN o.fecha_cierre IS NULL OR o.fecha_cierre > _HOY_CL THEN 'active' "
    "ELSE 'unknown' "
    "END"
    # "Hoy" se evalúa en hora de Chile, no en UTC. CURRENT_DATE en Railway
    # corre en UTC, lo que durante las últimas ~3-4h del día chileno
    # adelantaba el cambio de día y marcaba como 'closed' ofertas que para
    # el usuario cerraban "hoy" (y desincronizaba el conteo del backend con
    # el render del frontend). Fijamos la zona explícitamente.
).replace("_HOY_CL", "(NOW() AT TIME ZONE 'America/Santiago')::date")

ACTIVE_OFFER_SQL = f"{OFFER_STATUS_SQL} IN ('active', 'closing_today')"

STATUS_LEGACY_MAP = {
    "active": "activo",
    "closing_today": "activo",
    "upcoming": "proximo",
    "closed": "cerrado",
    "unknown": "desconocido",
}

# ── Sección "Destacadas" (ofertas que se publican en redes sociales) ─────────
#
# La pestaña pública "Destacadas" muestra, por defecto, SOLO las ofertas
# marcadas a mano (``o.destacada = TRUE``) desde el panel admin: las que el
# equipo realmente publica en Instagram / TikTok / LinkedIn. Así la sección
# queda 100% curada y honesta (lo que viste en redes está acá).
#
# Enganche automático OPCIONAL — APAGADO. Estaba en True, lo que hacía que la
# pestaña pública "Destacadas" mostrara CUALQUIER oferta con renta publicada
# (el criterio de abajo), aunque nadie la hubiera marcado a mano. Eso rompía la
# consistencia con el panel admin, que gestiona SOLO las marcadas (`destacada =
# TRUE`): en público aparecían "varias" y en el panel "ninguna". Con AUTO en
# False, la sección es 100% curada y público = panel. Para poblarla, marca
# ofertas con el ⭐ del panel (o busca por ID y destácala). Si algún día quieres
# reactivar el enganche automático, pon True y ajusta SÓLO la expresión de abajo.
DESTACADAS_AUTO = False
DESTACADAS_AUTO_SQL = "(o.renta_bruta_min IS NOT NULL OR o.renta_bruta_max IS NOT NULL)"


# ── Catálogo de criterios AUTOMÁTICOS de Destacadas ──────────────────────────
#
# El panel admin permite armar la lista de criterios (agregar/editar/eliminar),
# pero SIEMPRE eligiendo de este catálogo cerrado: NUNCA se acepta SQL arbitrario
# desde el cliente (sería inyección). Cada builder valida su valor y devuelve
# `(fragmento_sql, params)` o `None` si el valor es inválido (se descarta).
def _crit_con_renta(_v: Any) -> tuple[str, list[Any]] | None:
    return ("(o.renta_bruta_min IS NOT NULL OR o.renta_bruta_max IS NOT NULL)", [])


def _crit_renta_min(v: Any) -> tuple[str, list[Any]] | None:
    try:
        n = int(v)
    except (TypeError, ValueError):
        return None
    if n <= 0:
        return None
    return ("(COALESCE(o.renta_bruta_max, o.renta_bruta_min) >= %s)", [n])


def _crit_cierra_dias(v: Any) -> tuple[str, list[Any]] | None:
    try:
        n = int(v)
    except (TypeError, ValueError):
        return None
    if n < 0:
        return None
    return (
        "(o.fecha_cierre IS NOT NULL AND o.fecha_cierre <= "
        "(NOW() AT TIME ZONE 'America/Santiago')::date + make_interval(days => %s))",
        [n],
    )


def _crit_nuevas_horas(v: Any) -> tuple[str, list[Any]] | None:
    try:
        n = int(v)
    except (TypeError, ValueError):
        return None
    if n <= 0:
        return None
    return (
        # Primera detección: detectada_en/creada_en se fijan al INSERT y no se
        # tocan en re-scrapeos. fecha_scraped queda como fallback porque se
        # refresca en cada pasada — usarla primero marcaba como "nueva"
        # cualquier oferta vieja re-visitada por el scraper.
        "(COALESCE(o.detectada_en, o.creada_en, o.fecha_scraped, o.actualizada_en) "
        ">= NOW() - make_interval(hours => %s))",
        [n],
    )


def _crit_con_correo(_v: Any) -> tuple[str, list[Any]] | None:
    return ("(o.email_postulacion IS NOT NULL OR o.email_consultas IS NOT NULL)", [])


def _crit_sector(v: Any) -> tuple[str, list[Any]] | None:
    s = str(v or "").strip()
    if not s:
        return None
    return ("(COALESCE(i.sector, o.sector, i.tipo, '') ILIKE %s)", [f"%{s[:100]}%"])


def _crit_region(v: Any) -> tuple[str, list[Any]] | None:
    s = str(v or "").strip()
    if not s:
        return None
    return ("(COALESCE(o.region, i.region, '') ILIKE %s)", [f"%{s[:100]}%"])


#: tipo → metadata (label + tipo de valor para la UI) + builder. `valor`:
#: None = sin parámetro; "numero"/"texto" = pide un valor al admin.
DESTACADAS_CRITERIOS_CATALOGO: dict[str, dict[str, Any]] = {
    "con_renta":    {"label": "Tiene renta publicada",            "valor": None,     "build": _crit_con_renta},
    "renta_min":    {"label": "Renta bruta desde (CLP)",          "valor": "numero", "build": _crit_renta_min},
    "cierra_dias":  {"label": "Cierra dentro de (días)",          "valor": "numero", "build": _crit_cierra_dias},
    "nuevas_horas": {"label": "Publicadas en últimas (horas)",    "valor": "numero", "build": _crit_nuevas_horas},
    "con_correo":   {"label": "Tiene correo de postulación",      "valor": None,     "build": _crit_con_correo},
    "sector":       {"label": "Sector contiene",                  "valor": "texto",  "build": _crit_sector},
    "region":       {"label": "Región contiene",                  "valor": "texto",  "build": _crit_region},
}


def catalogo_criterios_destacadas() -> list[dict[str, Any]]:
    """Lista serializable del catálogo (para que el panel arme el editor)."""
    return [
        {"tipo": k, "label": v["label"], "valor": v["valor"]}
        for k, v in DESTACADAS_CRITERIOS_CATALOGO.items()
    ]


def build_destacadas_auto_sql(
    criterios: list[dict[str, Any]] | None, modo: str = "any"
) -> tuple[str | None, list[Any]]:
    """De una lista ``[{tipo, valor}]`` arma ``(sql, params)`` combinando los
    criterios válidos con OR (``modo='any'``) o AND (``modo='all'``). Ignora
    entradas desconocidas o con valor inválido. Si no queda ninguno, devuelve
    ``(None, [])`` para que el caller use el criterio por defecto."""
    frags: list[str] = []
    params: list[Any] = []
    for c in (criterios or []):
        if not isinstance(c, dict):
            continue
        entry = DESTACADAS_CRITERIOS_CATALOGO.get(str(c.get("tipo", "")))
        if not entry:
            continue
        built = entry["build"](c.get("valor"))
        if not built:
            continue
        sql, ps = built
        frags.append(sql)
        params.extend(ps)
    if not frags:
        return (None, [])
    joiner = " AND " if str(modo).lower() == "all" else " OR "
    return ("(" + joiner.join(frags) + ")", params)


def _destacadas_where(
    auto: bool = DESTACADAS_AUTO,
    criterios: list[dict[str, Any]] | None = None,
    modo: str = "any",
) -> tuple[str, list[Any]]:
    """Cláusula WHERE + params para la sección 'Destacadas'.

    Siempre incluye las marcadas a mano (`destacada = TRUE`). Si `auto`, además
    OR-ea el conjunto de criterios automáticos configurados desde el panel; si no
    hay criterios válidos, cae al criterio legacy (`DESTACADAS_AUTO_SQL`).
    """
    manual = "COALESCE(o.destacada, FALSE) = TRUE"
    if not auto:
        return (manual, [])
    auto_sql, params = build_destacadas_auto_sql(criterios, modo)
    if auto_sql is None:
        auto_sql = DESTACADAS_AUTO_SQL
    return (f"({manual} OR {auto_sql})", params)

# Normalización sin extensiones: permite que búsquedas como "contraloria" o
# "educacion" encuentren instituciones/cargos con tildes. Se usa translate()
# para no depender de la extensión PostgreSQL unaccent en producción.
_ACCENT_FROM = "ÁÀÂÄÃÅáàâäãåÉÈÊËéèêëÍÌÎÏíìîïÓÒÔÖÕóòôöõÚÙÛÜúùûüÑñÇç"
_ACCENT_TO = "AAAAAAaaaaaaEEEEeeeeIIIIiiiiOOOOOoooooUUUUuuuuNnCc"


def _norm_sql(expr: str) -> str:
    """SQL expression lower/trim/sin tildes para comparaciones LIKE."""
    return f"lower(translate(({expr})::text, '{_ACCENT_FROM}', '{_ACCENT_TO}'))"


def _norm_like(value: str) -> str:
    """Normaliza el término en Python para usarlo con _norm_sql(... ) LIKE %s."""
    src = str.maketrans(_ACCENT_FROM, _ACCENT_TO)
    return f"%{value.translate(src).lower()}%"


_SEARCH_STOPWORDS = {
    "de", "del", "la", "el", "los", "las", "y", "e", "o", "u", "en", "para",
    "por", "con", "a", "un", "una", "al", "que",
}


def _query_roots(q: str) -> list[str]:
    """Raíces SIN TILDES de cada palabra de la búsqueda, para matching
    accent-insensitive y morfológico: "administracion"≈"administración",
    "ingeniero"≈"ingeniera"≈"ingeniería". Recorta ~1/4 de la cola (flexión de
    género/derivación) con mínimo de 4 caracteres. Ignora palabras vacías."""
    src = str.maketrans(_ACCENT_FROM, _ACCENT_TO)
    out: list[str] = []
    for w in q.split():
        fw = re.sub(r"[^a-z0-9]", "", w.translate(src).lower())
        if len(fw) < 3 or fw in _SEARCH_STOPWORDS:
            continue
        out.append(fw if len(fw) <= 4 else fw[: max(4, len(fw) - (len(fw) // 4 + 1))])
    return out


def _clean_institution_sql(expr: str) -> str:
    """Elimina sufijos/segmentos visibles tipo '— Personal Civil' del nombre.

    Se aplica sólo al nombre mostrado/buscado; no cambia IDs ni datos persistidos.
    Cubre variantes: 'Armada - Personal Civil', 'Armada, Personal Civil',
    'Carabineros Personal Civil' y espacios duplicados resultantes.
    """
    without_marker = (
        "regexp_replace("
        f"({expr})::text, "
        "'\\s*[,;:/|—–-]?\\s*personal\\s+civil\\s*', "
        "' ', 'gi')"
    )
    collapsed = f"regexp_replace({without_marker}, '\\s{{2,}}', ' ', 'g')"
    return f"NULLIF(TRIM({collapsed}), '')"


def ofertas_base_sql() -> str:
    return """
    FROM ofertas o
    LEFT JOIN instituciones i ON i.id = o.institucion_id
    """


def ofertas_select_sql(*, truncate_text: bool = False) -> str:
    institucion_visible = _clean_institution_sql(
        "COALESCE(NULLIF(TRIM(o.institucion_nombre), ''), i.nombre, 'Sin institución')"
    )
    desc_col = "LEFT(COALESCE(o.descripcion, ''), 300)" if truncate_text else "COALESCE(o.descripcion, '')"
    req_col = "LEFT(COALESCE(o.requisitos, o.requisitos_texto, ''), 300)" if truncate_text else "COALESCE(o.requisitos, o.requisitos_texto, '')"
    return f"""
    SELECT
        o.id,
        o.institucion_id,
        COALESCE({institucion_visible}, 'Sin institución') AS institucion,
        COALESCE(i.sigla, i.nombre_corto) AS sigla,
        COALESCE(o.cargo, 'Sin cargo') AS cargo,
        {desc_col} AS descripcion,
        {req_col} AS requisitos,
        COALESCE(NULLIF(o.tipo_contrato, ''), NULLIF(o.tipo_cargo, '')) AS tipo_contrato,
        COALESCE(o.region, i.region) AS region,
        o.ciudad,
        COALESCE(i.sector, o.sector, i.tipo) AS sector,
        o.renta_bruta_min,
        o.renta_bruta_max,
        o.renta_texto,
        o.renta_tipo,
        o.grado_eus,
        o.renta_regional,
        COALESCE(
            o.jornada,
            CASE
                WHEN o.horas_semanales IS NOT NULL THEN o.horas_semanales::text || ' hrs / semana'
                ELSE NULL
            END
        ) AS jornada,
        o.area_profesional,
        o.fecha_publicacion,
        o.fecha_inicio,
        o.fecha_cierre,
        COALESCE(o.url_oferta, o.url_original) AS url_oferta,
        COALESCE(o.url_bases, o.url_original, o.url_oferta) AS url_bases,
        o.url_oferta_valida,
        o.url_bases_valida,
        o.url_valida_chequeada_en,
        o.email_postulacion,
        o.email_consultas,
        o.numero_vacantes,
        o.calidad_juridica,
        o.estamento,
        o.lugar_desempenio,
        COALESCE(o.destacada, FALSE) AS destacada,
        {OFFER_STATUS_SQL} AS estado,
        COALESCE(o.detectada_en, o.creada_en, o.fecha_scraped) AS detectada_en,
        COALESCE(o.fecha_scraped, o.detectada_en, o.actualizada_en, o.creada_en) AS fecha_scraped,
        COALESCE(o.fecha_actualizado, o.actualizada_en, o.creada_en) AS fecha_actualizado,
        i.plataforma_empleo AS plataforma,
        i.url_empleo AS institucion_url_empleo
    """


def _normalizar_ids(valor: Any) -> list[int]:
    """Acepta int, lista de ints o CSV ('12,34') y devuelve [12, 34].

    Ignora valores no numéricos en silencio. Soporta el filtro
    multi-institución sin romper el contrato anterior (un solo id).
    """
    if valor is None:
        return []
    crudos: list[Any]
    if isinstance(valor, (list, tuple, set)):
        crudos = list(valor)
    elif isinstance(valor, str):
        crudos = valor.split(",")
    else:
        crudos = [valor]
    ids: list[int] = []
    for item in crudos:
        try:
            ids.append(int(str(item).strip()))
        except (TypeError, ValueError):
            continue
    # Dedup preservando orden.
    return list(dict.fromkeys(ids))


# Lexemas por familia profesional. Debe mantenerse en sintonía con
# `FAMILIAS` de web/integracion/profesiones.js (mismas raíces, en ASCII;
# el match usa unaccent() así que no hace falta duplicar variantes con tilde).
FAMILIAS_ROOTS: dict[str, list[str]] = {
    "salud": ["enfermer", "matron", "kinesi", "medic", "tens", "nutricion",
              "clinic", "paramedic", "odontolog", "tecnologo medic", "salud"],
    "educacion": ["profesor", "educador", "parvul", "docente", "pedag",
                  "asistente de la educacion"],
    "juridico": ["abogad", "fiscalizador", "procurador", "juridic", "litig",
                 "legal", "derecho"],
    "ingenieria": ["ingenier", "obra", "proyecto", "construccion"],
    "admin": ["administrativ", "analista", "recursos humanos", "rrhh",
              "secretari", "gestion", "vinculacion"],
    "psicosocial": ["psicolog", "trabajador social", "trabajadora social",
                    "asistente social", "psicosocial"],
    "finanzas": ["contad", "auditor", "tributari", "financ", "finanz",
                 "contabil", "presupuest"],
    "ti": ["informatic", "desarrollador", "programador", "sistemas",
           "soporte ti", "ciberseg", "datos"],
}


def build_cargo_relevance(q: str) -> tuple[str, list[Any]]:
    """Fragmento de ORDER BY (con sus parámetros) para priorizar por relevancia
    cuando hay búsqueda, en gradiente por dónde matchea:
      0 = el CARGO contiene la FRASE completa ("Administrador Público"),
      1 = el CARGO contiene TODAS las raíces (aunque no sea frase exacta),
      2 = matcheó fuera del cargo (institución / requisitos / descripción).
    Así los títulos exactos van primero y los avisos que sólo PIDEN el título en
    los requisitos quedan debajo (visibles, pero sin desplazar a los mejores).
    Accent-insensitive vía `_norm_sql`. El `cargo` es el de la CTE `base`.

    Devuelve ('<expr>, ', [params]).
    """
    expr = _norm_sql("cargo")
    params: list[Any] = [_norm_like(q)]
    roots = _query_roots(q)
    if roots:
        cargo_all = " AND ".join(f"{expr} LIKE %s" for _ in roots)
        params.extend(f"%{r}%" for r in roots)
        return (f"CASE WHEN {expr} LIKE %s THEN 0 "
                f"WHEN {cargo_all} THEN 1 ELSE 2 END, ", params)
    return (f"CASE WHEN {expr} LIKE %s THEN 0 ELSE 2 END, ", params)


# ── Sin experiencia laboral previa ───────────────────────────────────────
# No confundir "deseable" con un requisito habilitante. Las expresiones son
# deliberadamente acotadas: la ausencia de texto no equivale a 0 años y el
# filtro sólo orienta; no certifica el cumplimiento del resto de las bases.
# ARE de PostgreSQL (\m/\M delimitan palabras); sin unaccent ni translate.
_EXPERIENCIA = r"\mexperiencia(?:\s+(?:laboral|profesional|previa|general|espec[ií]fica|comprobable)){0,3}\M"
_DURACION = r"\m(?:[1-9][0-9]*|un[oa]?|dos|tres|cuatro|cinco|seis|siete|ocho|nueve|diez)\s+(?:a[ñn]os?|mes(?:es)?)\M"
_EXP_NO_EXIGIDA = (
    r"(?:\msin\s+experiencia\M"
    r"|\mno\s+(?:se\s+)?(?:requiere[n]?|exige[n]?|solicita[n]?|necesita[n]?)\s+experiencia\M"
    rf"|{_EXPERIENCIA}\s*(?::\s*)?no\s+(?:requerida|exigida|excluyente|necesaria|obligatoria|ser[aá]\s+requisito)\M"
    r"|\mexperiencia\s*(?::\s*)?deseable\M|\mdeseable\s+experiencia\M"
    rf"|{_EXPERIENCIA}\s*(?::\s*)?(?:de\s+)?0\s*(?:a[ñn]os?|mes(?:es)?|a\s+\d+\s+a[ñn]os?)\M"
    rf"|\m0\s+(?:a[ñn]os?|mes(?:es)?)\s+(?:de\s+)?{_EXPERIENCIA}"
    rf"|{_EXPERIENCIA}[^.;,\r\n•]{{0,50}}{_DURACION}\s*\(?\s*no\s+(?:excluyente|obligatoria)\M"
    rf"|{_DURACION}\s+(?:de\s+)?{_EXPERIENCIA}\s*\(?\s*no\s+(?:excluyente|obligatoria)\M)"
)
# Separar cláusulas (y encabezados adyacentes de experiencia cuando el scraper
# aplanó la ficha). No basta con vetar "2 años" en la oferta: puede pertenecer
# a una capacitación deseable, expresarse como alternativa, o ser otra cosa.
_EXP_SEPARADOR = r"[.;,\r\n•]+|\s+(?:pero|sin\s+embargo|no\s+obstante)\s+|\s+(?=\mexperiencia\s+(?:requerida|deseable|obligatoria|excluyente)\s*:)"
_EXP_ALTERNATIVA = (
    r"(?:\mcon\s+o\s+sin\s+experiencia\M|\m(?:o|y/o)\s+(?:reci[eé]n\s+(?:egresad[oa]s?|titulad[oa]s?)\s+)?sin\s+experiencia\M"
    r"|\m(?:o|y/o)\s+reci[eé]n\s+(?:egresad[oa]s?|titulad[oa]s?)\M"
    r"|\m(?:o|y/o)\s+no\s+(?:se\s+)?(?:requiere[n]?|exige[n]?)\s+experiencia\M"
    r"|\msin\s+experiencia\M[^.;,\r\n•]{0,50}\s+o\s+"
    r"|\m0\s*(?:a|[-–])\s*\d+\s*(?:a[ñn]os?|mes(?:es)?)\M)"
)
_EXP_HARD = (
    # La exigencia explícita vence una mención meramente deseable incluso si
    # están en la misma cláusula. Negaciones directas no son exigencias.
    rf"(?:(?<!\mno\s{{1,8}})(?<!\mno\s{{1,8}}se\s{{1,8}})\m(?:se\s+)?(?:requiere[n]?|exige[n]?)\s+(?:contar\s+con\s+)?(?:{_DURACION}\s+(?:de\s+)?)?{_EXPERIENCIA}"
    rf"|\m(?:debe[n]?|deber[aá]n?)\s+(?:acreditar|contar\s+con|tener)\s+(?:{_DURACION}\s+(?:de\s+)?)?{_EXPERIENCIA}"
    rf"|{_EXPERIENCIA}\s*(?::\s*)?(?:obligatoria|exigible|excluyente)\M"
    rf"|{_EXPERIENCIA}[^.;,\r\n•]{{0,65}}{_DURACION}\s*\(?\s*(?:obligatori[oa]|exigible|excluyente)\M"
    rf"|{_DURACION}\s+(?:de\s+)?{_EXPERIENCIA}\s*(?:m[ií]nim[ao]\s+)?\(?\s*(?:obligatori[oa]|exigible|excluyente)\M"
    r"|\m(?:no\s+(?:se\s+)?(?:acepta\w*|admite\w*|considera\w*|permite\w*|postular)|abstenerse)[^.;,\r\n•]{0,80}\msin\s+experiencia\M"
    r"|\msin\s+experiencia\M[^.;,\r\n•]{0,80}\mno\s+(?:se\s+)?(?:acepta\w*|admite\w*|considera\w*|puede[n]?\s+postular)\M)"
)
_EXP_MINIMO = (
    rf"(?:{_EXPERIENCIA}\s+(?:requerida|exigida)\s*:"
    rf"|{_EXPERIENCIA}\s*[:\-]?\s*(?:(?:m[ií]nim[ao]|al\s+menos|a\s+lo\s+menos|desde|de|comprobable|acreditable)\s+){{0,4}}{_DURACION}"
    rf"|{_DURACION}\s+(?:de\s+)?{_EXPERIENCIA})"
)
_EXP_NO_MINIMO = (
    # Una duración explícitamente opcional (deseable, no excluyente, hasta
    # un máximo o 0–N) no es un mínimo. La práctica profesional o beca
    # no se consideran años de experiencia laboral si no hay otra exigencia.
    rf"(?:{_EXP_NO_EXIGIDA}|{_EXP_ALTERNATIVA}"
    r"|\m(?:deseable|preferible|idealmente|se\s+valorar[aá])\M"
    r"|\mhasta\s+\d+\s*(?:a[ñn]os?|mes(?:es)?)\M)"
)


def _sin_experiencia_where() -> tuple[str, list[Any]]:
    """SQL parametrizado, sólo sobre filas con una señal positiva.

    Ambas columnas de requisitos importan aunque la primera no sea NULL.
    El CASE evita dividir en cláusulas toda la tabla para un filtro optativo.
    Si hay una contradicción en una cláusula distinta, vence la exigencia.
    Una alternativa sin experiencia expresamente indicada en la misma
    cláusula prevalece sobre la duración de la otra alternativa.
    """
    texto = "concat_ws(E'\\n', o.cargo, o.descripcion, o.requisitos, o.requisitos_texto)"
    sql = (
        # Evita ejecutar la regex de positivos sobre avisos que ni siquiera
        # mencionan experiencia (salvo el 0 estructurado).
        f"(CASE WHEN ({texto} ~* %s OR o.experiencia_anos = 0) THEN "
        f"CASE WHEN ({texto} ~* %s OR o.experiencia_anos = 0) "
        # Si consta antigüedad positiva estructurada, sólo la alternativa
        # explícita permite retener el resultado.
        f"AND (COALESCE(o.experiencia_anos, 0) <= 0 OR {texto} ~* %s) "
        "THEN NOT EXISTS ("
        f"SELECT 1 FROM regexp_split_to_table({texto}, %s, 'i') AS exp(clausula) "
        "WHERE (exp.clausula ~* %s AND exp.clausula !~* %s) "
        "OR (exp.clausula ~* %s AND exp.clausula !~* %s)"
        ") ELSE FALSE END ELSE FALSE END)"
    )
    return sql, ["experiencia", _EXP_NO_EXIGIDA, _EXP_ALTERNATIVA, _EXP_SEPARADOR,
                 _EXP_HARD, _EXP_ALTERNATIVA, _EXP_MINIMO, _EXP_NO_MINIMO]


def build_ofertas_filters(
    q: str | None = None,
    region: str | None = None,
    sector: str | None = None,
    tipo: str | None = None,
    institucion_id: int | str | list | None = None,
    area_profesional: str | None = None,
    profesion: str | None = None,
    nivel: str | None = None,
    renta_min: int | None = None,
    renta_max: int | None = None,
    ciudad: str | None = None,
    comunas: str | None = None,
    cierra_pronto: bool = False,
    nuevas: bool = False,
    solo_con_correo: bool = False,
    solo_destacadas: bool = False,
    sin_experiencia: bool = False,
    solo_activas: bool = True,
    closed_only: bool = False,
    excluir_empleos_publicos: bool = False,
    destacadas_auto: bool | None = None,
    destacadas_criterios: list[dict[str, Any]] | None = None,
    destacadas_modo: str = "any",
) -> tuple[str, list[Any]]:
    where: list[str] = []
    params: list[Any] = []

    if excluir_empleos_publicos:
        # Excluye las ofertas del portal intermediario empleospublicos.cl
        # (Servicio Civil). Se identifican por la URL de la oferta / original.
        # El patrón LIKE va como PARÁMETRO, nunca embebido en el SQL: psycopg2
        # usa "%" como marcador de placeholders, así que un "%" literal en la
        # cadena (p.ej. '%empleospublicos.cl%') rompe execute() con un error de
        # formato → 500. En parámetro, el "%" queda a salvo (igual que region).
        where.append(
            "(COALESCE(o.url_oferta, '') NOT ILIKE %s "
            "AND COALESCE(o.url_original, '') NOT ILIKE %s)"
        )
        params.extend(["%empleospublicos.cl%", "%empleospublicos.cl%"])

    if solo_activas:
        where.append(ACTIVE_OFFER_SQL)
    if closed_only:
        where.append(f"{OFFER_STATUS_SQL} = 'closed'")

    if solo_destacadas:
        # Pestaña "Destacadas": curaduría manual (+ criterios automáticos si el
        # toggle del panel lo enciende). `destacadas_auto` None → constante del
        # módulo. Los criterios y su modo (any/all) vienen de site_config.
        auto = DESTACADAS_AUTO if destacadas_auto is None else destacadas_auto
        dest_sql, dest_params = _destacadas_where(auto, destacadas_criterios, destacadas_modo)
        where.append(dest_sql)
        params.extend(dest_params)

    if solo_con_correo:
        # "Postular por correo": ofertas con email de contacto capturado en las
        # columnas nuevas, o con un correo presente en descripción/requisitos
        # (cubre filas anteriores a que el scraper repoblara las columnas).
        _email_re = r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}'
        where.append(
            "(o.email_postulacion IS NOT NULL OR o.email_consultas IS NOT NULL "
            "OR COALESCE(o.descripcion, '') ~* %s "
            "OR COALESCE(o.requisitos, o.requisitos_texto, '') ~* %s)"
        )
        params.extend([_email_re, _email_re])

    if q:
        # Búsqueda SIN TILDES y POR RAÍZ sobre CARGO + INSTITUCIÓN + ÁREA +
        # REQUISITOS + DESCRIPCIÓN. Requisitos/experiencia/funciones/objetivo del
        # cargo viven como texto libre dentro de requisitos(+texto)/descripción,
        # así que el match los cubre. Cada palabra se pliega (quita tildes) y se
        # recorta a su raíz; TODAS deben aparecer en el campo combinado. Con esto:
        #   - "administracion" rinde IGUAL que "administración" (tilde-insensible);
        #   - se abre la morfología: ingeniero/ingeniera/ingeniería, administrador/
        #     administradora/administración;
        #   - encuentra avisos que PIDEN un título aunque el cargo no lo nombre:
        #     "Administrador Público" suele estar en los requisitos/descripción, no
        #     en el título → antes esos avisos no aparecían. La precisión se
        #     mantiene porque se exige que TODAS las raíces estén presentes (AND),
        #     no una sola; y el orden por relevancia (build_cargo_relevance) sube
        #     primero los avisos cuyo CARGO contiene la frase/las raíces.
        # Todo el campo pasa por _norm_sql, así que la simetría con/sin tilde se
        # conserva también en requisitos/descripción.
        # Se concatenan AMBAS columnas de requisitos (no COALESCE): funciones,
        # experiencia y requisitos pueden vivir en `requisitos` O en
        # `requisitos_texto` según el scraper; con COALESCE se perdía una. La
        # descripción arrastra funciones/objetivo del cargo. Así el match cubre
        # título + institución + área + requisitos(+texto) + descripción.
        norm_busqueda = _norm_sql(
            "COALESCE(o.cargo, '') || ' ' || "
            "COALESCE(i.nombre, o.institucion_nombre, '') || ' ' || "
            "COALESCE(i.sigla, i.nombre_corto, '') || ' ' || "
            "COALESCE(o.area_profesional, '') || ' ' || "
            "COALESCE(o.requisitos, '') || ' ' || "
            "COALESCE(o.requisitos_texto, '') || ' ' || "
            "COALESCE(o.descripcion, '')"
        )
        roots = _query_roots(q)
        if roots:
            clauses = " AND ".join(f"{norm_busqueda} LIKE %s" for _ in roots)
            where.append("(" + clauses + ")")
            params.extend(f"%{r}%" for r in roots)
        else:
            # Query muy corto o solo stopwords: substring plegado simple.
            where.append(f"{norm_busqueda} LIKE %s")
            params.append(_norm_like(q))

    if region:
        where.append("COALESCE(o.region, i.region, '') ILIKE %s")
        params.append(f"%{region}%")

    if sector:
        where.append("COALESCE(i.sector, o.sector, i.tipo, '') ILIKE %s")
        params.append(f"%{sector}%")

    if tipo:
        tipos = [item.strip() for item in tipo.split(",") if item.strip()]
        if len(tipos) == 1:
            where.append("COALESCE(NULLIF(o.tipo_contrato, ''), NULLIF(o.tipo_cargo, '')) ILIKE %s")
            params.append(f"%{tipos[0]}%")
        elif tipos:
            clauses = []
            for item in tipos:
                clauses.append("COALESCE(NULLIF(o.tipo_contrato, ''), NULLIF(o.tipo_cargo, '')) ILIKE %s")
                params.append(f"%{item}%")
            where.append("(" + " OR ".join(clauses) + ")")

    ids_institucion = _normalizar_ids(institucion_id)
    if len(ids_institucion) == 1:
        where.append("o.institucion_id = %s")
        params.append(ids_institucion[0])
    elif ids_institucion:
        placeholders = ", ".join(["%s"] * len(ids_institucion))
        where.append(f"o.institucion_id IN ({placeholders})")
        params.extend(ids_institucion)

    if area_profesional:
        where.append("o.area_profesional ILIKE %s")
        params.append(f"%{area_profesional}%")

    # Familia profesional (chips del frontend). Expande a los lexemas de la
    # familia y matchea contra el cargo (accent-insensitive). El campo
    # o.area_profesional NO es confiable, por eso filtramos por cargo.
    if profesion:
        roots = FAMILIAS_ROOTS.get(profesion.strip().lower())
        if roots:
            # Sin unaccent (no está en producción): usamos translate() vía _norm_sql.
            norm_cargo = _norm_sql("COALESCE(o.cargo, '')")
            clauses = []
            for root in roots:
                clauses.append(f"{norm_cargo} LIKE %s")
                params.append(_norm_like(root))
            where.append("(" + " OR ".join(clauses) + ")")

    if nivel:
        # Nivel/estamento (Directivo, Profesional, Técnico, Administrativo...).
        # Acepta varios separados por coma. Tolerante a tildes SIN unaccent.
        niveles = [item.strip() for item in nivel.split(",") if item.strip()]
        norm_nivel = _norm_sql("COALESCE(o.nivel, '')")
        if niveles:
            clauses = []
            for item in niveles:
                clauses.append(f"{norm_nivel} LIKE %s")
                params.append(_norm_like(item))
            where.append("(" + " OR ".join(clauses) + ")")

    if renta_min is not None:
        where.append("(o.renta_bruta_min >= %s OR o.renta_bruta_max >= %s)")
        params.extend([renta_min, renta_min])

    if renta_max is not None:
        # La oferta cae dentro del rango si su piso de renta no supera el tope
        # pedido. Usamos COALESCE para no descartar ofertas que sólo publican máximo.
        where.append("COALESCE(o.renta_bruta_min, o.renta_bruta_max) <= %s")
        params.append(renta_max)

    if comunas:
        lista_comunas = [item.strip() for item in comunas.split(",") if item.strip()]
        if lista_comunas:
            clauses = []
            for item in lista_comunas:
                clauses.append("o.ciudad ILIKE %s")
                params.append(f"%{item}%")
            where.append("(" + " OR ".join(clauses) + ")")
    elif ciudad:
        where.append("o.ciudad ILIKE %s")
        params.append(f"%{ciudad}%")

    if cierra_pronto:
        # "Cierra pronto" = cierra hoy o mañana (issue #242). "Hoy" en hora de
        # Chile para ser consistente con OFFER_STATUS_SQL (ver nota allí).
        where.append(
            "o.fecha_cierre BETWEEN (NOW() AT TIME ZONE 'America/Santiago')::date "
            "AND (NOW() AT TIME ZONE 'America/Santiago')::date + INTERVAL '1 day'"
        )

    if nuevas:
        # "Nuevas" = DETECTADAS en las últimas 24 horas (issue #242).
        # detectada_en/creada_en se fijan al INSERT y no se tocan en
        # re-scrapeos; fecha_scraped se refresca en cada pasada, así que con
        # ella primero cualquier oferta vieja re-visitada contaba como nueva.
        where.append("COALESCE(o.detectada_en, o.creada_en, o.fecha_scraped, o.actualizada_en) >= NOW() - INTERVAL '24 hours'")

    if sin_experiencia:
        fragmento, exp_params = _sin_experiencia_where()
        where.append(fragmento)
        params.extend(exp_params)

    return (" WHERE " + " AND ".join(where)) if where else "", params
