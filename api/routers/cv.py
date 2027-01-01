"""`POST /api/cv/match`: sube tu CV y recibe ofertas vigentes afines.

El cuerpo multipart se limita antes de abrirlo y el archivo se mantiene en
memoria acotada durante el análisis. No se guarda en la base ni se escribe
su contenido en logs. Se exige consentimiento explícito antes de analizarlo.

Costo: solo reglas (api/services/cv_matching.py), sin LLM ni llamadas
externas. Rate limit propio para que nadie use el parser de PDF para cargar
el servidor.
"""
from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Request, Response
from starlette.datastructures import UploadFile
from starlette.formparsers import MultiPartParser, MultiPartException
from starlette.requests import ClientDisconnect
from python_multipart.exceptions import MultipartParseError
from starlette.concurrency import run_in_threadpool

from api.deps import check_public_rate_limit, client_ip
from api.services.cv_matching import (
    MAX_BYTES_CV,
    CVInvalido,
    perfil_desde_archivo,
    rankear,
)
from api.services.db import execute_fetch_all
from api.services.sql import ACTIVE_OFFER_SQL, ofertas_base_sql

logger = logging.getLogger("api.routers.cv")

router = APIRouter(tags=["cv"])

#: 5 CV cada 10 min por IP: de sobra para una persona que ajusta su CV.
CV_RATE_WINDOW = 600
CV_RATE_MAX = 5
#: Tope de ofertas a puntuar (todas las vigentes caben holgadamente).
MAX_OFERTAS = 8000
# 5 MiB de archivo + 64 KiB de delimitadores, cabeceras y consentimiento.
MAX_BYTES_CV_REQUEST = MAX_BYTES_CV + 64 * 1024
CV_RESPONSE_HEADERS = {"Cache-Control": "no-store, private"}

_SQL_OFERTAS = f"""
    SELECT
        o.id,
        COALESCE(o.cargo, '') AS cargo,
        COALESCE(NULLIF(TRIM(o.institucion_nombre), ''), i.nombre, '') AS institucion,
        o.area_profesional,
        o.nivel,
        COALESCE(o.region, i.region) AS region,
        LEFT(COALESCE(NULLIF(o.requisitos, ''), o.requisitos_texto, ''), 4000) AS requisitos,
        o.fecha_cierre,
        COALESCE(NULLIF(o.tipo_contrato, ''), NULLIF(o.tipo_cargo, '')) AS tipo_contrato,
        o.renta_bruta_min,
        o.renta_bruta_max
    {ofertas_base_sql()}
    WHERE {ACTIVE_OFFER_SQL}
    LIMIT {MAX_OFERTAS}
"""

_CAMPOS_SALIDA = ("id", "cargo", "institucion", "region", "fecha_cierre",
                  "tipo_contrato", "renta_bruta_min", "renta_bruta_max")


def _serializar(oferta: dict[str, Any]) -> dict[str, Any]:
    salida = {k: oferta.get(k) for k in _CAMPOS_SALIDA}
    if isinstance(salida["fecha_cierre"], (date, datetime)):
        salida["fecha_cierre"] = salida["fecha_cierre"].isoformat()
    return salida


class _MemoryCVParser(MultiPartParser):
    # El cuerpo completo ya fue acotado: ningún archivo puede superar este
    # umbral de spool. No cambiar el umbral global de Starlette.
    spool_max_size = MAX_BYTES_CV_REQUEST
    completo = False

    def on_end(self) -> None:
        self.completo = True

    def cerrar_archivos(self) -> None:
        # Starlette 1.3 cierra en algunos errores, pero no en toda cancelación
        # o excepción de python-multipart. Cierre idempotente de sus spools.
        for archivo in self._files_to_close_on_error:
            archivo.close()


def _error_cv(status: int, detail: str) -> HTTPException:
    return HTTPException(status, detail, headers=CV_RESPONSE_HEADERS)


async def _leer_carga_cv(request: Request) -> bytes:
    # Content-Length sólo permite rechazar temprano. El límite efectivo
    # cuenta los chunks ASGI incluso sin cabecera o con longitud incorrecta.
    length = request.headers.get("content-length")
    if length is not None:
        if not length.isascii() or not length.isdecimal():
            raise _error_cv(400, "Longitud de solicitud inválida.")
        if len(length) > 12 or int(length) > MAX_BYTES_CV_REQUEST:
            raise _error_cv(413, "La solicitud supera el límite de carga.")
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "multipart/form-data":
        raise _error_cv(415, "Sube un archivo PDF o Word mediante el formulario.")

    body = bytearray()
    try:
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_BYTES_CV_REQUEST:
                raise _error_cv(413, "La solicitud supera el límite de carga.")
            body.extend(chunk)

        # No entregar ni un byte al parser antes de comprobar el total.
        async def stream():
            for offset in range(0, len(body), 64 * 1024):
                yield bytes(body[offset:offset + 64 * 1024])

        parser = _MemoryCVParser(request.headers, stream(), max_files=1, max_fields=1, max_part_size=1024)
        try:
            form = await parser.parse()
            if not parser.completo:
                raise _error_cv(400, "Carga incompleta.")
            consentimiento = form.get("consentimiento", "")
            if not isinstance(consentimiento, str) or consentimiento.strip().lower() not in ("true", "1", "si", "sí", "on"):
                raise _error_cv(400, "Debes aceptar el procesamiento de tu CV para continuar.")
            archivo = form.get("archivo")
            if not isinstance(archivo, UploadFile):
                raise _error_cv(422, "Selecciona un archivo PDF o Word.")
            if archivo.size is None or archivo.size > MAX_BYTES_CV:
                raise _error_cv(422, "El archivo supera los 5 MB.")
            datos = await archivo.read(MAX_BYTES_CV + 1)
            if not datos or len(datos) > MAX_BYTES_CV:
                raise _error_cv(422, "El archivo está vacío o supera los 5 MB.")
            return datos
        except (MultiPartException, MultipartParseError, ValueError, OSError):
            raise _error_cv(400, "No pudimos leer el formulario de carga.") from None
        finally:
            parser.cerrar_archivos()
    except ClientDisconnect:
        raise _error_cv(400, "Carga interrumpida.") from None
    finally:
        body.clear()


@router.post("/api/cv/match", openapi_extra={
    "requestBody": {"required": True, "content": {"multipart/form-data": {"schema": {
        "type": "object", "required": ["archivo", "consentimiento"], "properties": {
            "archivo": {"type": "string", "format": "binary"},
            "consentimiento": {"type": "string"},
        }
    }}}}
})
async def match_cv(request: Request, response: Response) -> dict[str, Any]:
    response.headers.update(CV_RESPONSE_HEADERS)
    try:
        check_public_rate_limit(client_ip(request), "cv_match",
                                window_seg=CV_RATE_WINDOW, max_hits=CV_RATE_MAX)
    except HTTPException as exc:
        exc.headers = {**(exc.headers or {}), **CV_RESPONSE_HEADERS}
        raise
    datos = await _leer_carga_cv(request)
    try:
        perfil = await run_in_threadpool(perfil_desde_archivo, datos)
    except CVInvalido:
        raise _error_cv(422, "No pudimos leer el contenido del CV. Verifica que sea un PDF con texto seleccionable o un Word (.docx).") from None
    except Exception as exc:
        logger.warning("cv_match: análisis no disponible: %s", type(exc).__name__)
        raise _error_cv(503, "No pudimos analizar el CV. Intenta de nuevo.") from None
    finally:
        del datos

    try:
        ofertas = await run_in_threadpool(execute_fetch_all, _SQL_OFERTAS, [])
    except Exception as exc:
        logger.warning("cv_match: no se pudieron leer ofertas: %s", type(exc).__name__)
        raise _error_cv(503, "No pudimos consultar las ofertas. Intenta en unos minutos.") from None

    try:
        resultados = await run_in_threadpool(rankear, perfil, ofertas)
    except Exception as exc:
        logger.warning("cv_match: clasificación no disponible: %s", type(exc).__name__)
        raise _error_cv(503, "No pudimos comparar las ofertas. Intenta de nuevo.") from None
    # Solo métricas agregadas: nada del contenido del CV.
    logger.info("cv_match: %d ofertas evaluadas, %d sugeridas",
                len(ofertas), len(resultados))
    return {
        "perfil": perfil.a_dict(),
        "evaluadas": len(ofertas),
        "resultados": [
            {"oferta": _serializar(r.oferta), "banda": r.banda,
             "razones": r.razones, "reparos": r.reparos}
            for r in resultados
        ],
    }
