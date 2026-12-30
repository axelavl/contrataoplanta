"""Regiones chilenas explícitas y comuna exacta desde el catálogo verificado.

No deduce una región desde nombres de unidades, sede del organismo ni por
similitud de ciudades. Un dato territorial ambiguo queda desconocido.
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path
import json
import re
import unicodedata


def _clave(texto):
    s = unicodedata.normalize("NFKD", str(texto or "")).encode("ascii", "ignore").decode().lower()
    # NFKD pierde la comilla curva; la recta se normaliza de forma equivalente.
    s = s.replace("'", "")
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


_ALIAS = {
    "arica": "Arica y Parinacota", "arica y parinacota": "Arica y Parinacota",
    "tarapaca": "Tarapacá", "antofagasta": "Antofagasta",
    "atacama": "Atacama", "coquimbo": "Coquimbo", "valparaiso": "Valparaíso",
    "metropolitana": "Metropolitana de Santiago", "metropolitana de santiago": "Metropolitana de Santiago",
    "rm": "Metropolitana de Santiago", "r m": "Metropolitana de Santiago", "santiago": "Metropolitana de Santiago",
    "ohiggins": "O'Higgins", "o higgins": "O'Higgins",
    "libertador general bernardo ohiggins": "O'Higgins",
    "libertador general bernardo o higgins": "O'Higgins",
    "lib gral bdo ohiggins": "O'Higgins", "lib gral bdo o higgins": "O'Higgins",
    "maule": "Maule", "nuble": "Ñuble", "biobio": "Biobío", "bio bio": "Biobío",
    "araucania": "La Araucanía", "la araucania": "La Araucanía",
    "los rios": "Los Ríos", "los lagos": "Los Lagos", "aysen": "Aysén",
    "aysen del general carlos ibanez del campo": "Aysén",
    "magallanes": "Magallanes", "magallanes y de la antartica chilena": "Magallanes",
    "magallanes y antartica chilena": "Magallanes",
}


def region_chile(texto):
    """Alias geográfico exacto. No convierte Nacional ni nombres de unidad."""
    raw = re.sub(r"\s*\([ivxl]+\)\s*$", "", str(texto or ""), flags=re.I)
    clave = re.sub(r"^region\s+(?:de la\s+|del\s+|de\s+)?", "", _clave(raw))
    return _ALIAS.get(clave)


@lru_cache(maxsize=1)
def _comunas_verificadas():
    ruta = Path(__file__).resolve().parents[1] / "repositorio_instituciones_publicas_chile.json"
    try:
        datos = json.loads(ruta.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return {}
    regiones = {}
    ambiguas = set()
    instituciones = datos.get("instituciones", []) if isinstance(datos, dict) else datos
    for item in instituciones:
        if (_clave(item.get("categoria")) != "municipalidad"
                or _clave(item.get("estado_verificacion")) != "verificado"):
            continue
        nombre = _clave(item.get("nombre"))
        if not nombre.startswith("municipalidad de "):
            continue
        comuna = nombre.removeprefix("municipalidad de ")
        region = region_chile(item.get("region"))
        if not comuna or not region:
            continue
        if comuna in regiones and regiones[comuna] != region:
            ambiguas.add(comuna)
        regiones[comuna] = region
    return {c: r for c, r in regiones.items() if c not in ambiguas}


def region_por_comuna(ciudad):
    """Solo coincidencia exacta con municipalidad verificada del catálogo."""
    return _comunas_verificadas().get(_clave(ciudad))
