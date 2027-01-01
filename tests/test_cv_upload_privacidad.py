"""Carga CV: endpoint real aislado, sin BD, archivos ficticios."""
import io
import zipfile

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from starlette.datastructures import UploadFile

from api.routers import cv


@pytest.fixture
def setup(monkeypatch):
    app = FastAPI()
    app.include_router(cv.router)
    monkeypatch.setattr(cv, "check_public_rate_limit", lambda *a, **kw: None)
    monkeypatch.setattr(cv, "execute_fetch_all", lambda *a, **kw: [])
    return TestClient(app)


def _docx():
    data = io.BytesIO()
    xml = ('<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
           '<w:body><w:p><w:r><w:t>Administrador Público. Experiencia administrativa, '
           'planificación y gestión de personas. Título profesional, Universidad de Chile.'
           '</w:t></w:r></w:p></w:body></w:document>')
    with zipfile.ZipFile(data, 'w') as z:
        z.writestr('word/document.xml', xml)
        # ZIP sin comprimir: supera 1 MiB sin aumentar el texto interpretado.
        z.writestr('word/media/padding.txt', b'x' * 1_200_000)
    return data.getvalue()


def test_real_docx_in_memory_and_closed(setup, monkeypatch):
    files = []
    original = UploadFile.read
    async def spy(self, *args, **kwargs):
        files.append(self.file)
        assert self.file._rolled is False
        return await original(self, *args, **kwargs)
    monkeypatch.setattr(UploadFile, "read", spy)
    response = setup.post("/api/cv/match", data={"consentimiento": "true"},
                          files={"archivo": ("cv.docx", _docx())})
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store, private"
    assert response.json()["perfil"]
    assert files and all(file.closed for file in files)


def test_no_consent_and_extra_file_closed(setup, monkeypatch):
    handles = []
    original = cv._MemoryCVParser.cerrar_archivos
    def spy(self):
        handles.extend(self._files_to_close_on_error)
        original(self)
    monkeypatch.setattr(cv._MemoryCVParser, "cerrar_archivos", spy)
    monkeypatch.setattr(cv, "perfil_desde_archivo", lambda *_: pytest.fail("Sin consentimiento no debe analizarse"))
    response = setup.post("/api/cv/match", data={"consentimiento": "false"},
                          files={"archivo": ("cv.docx", _docx())})
    assert response.status_code == 400
    assert response.headers["cache-control"] == "no-store, private"
    assert handles and all(f.closed for f in handles)
    response = setup.post("/api/cv/match", data={"consentimiento": "true"},
                          files=[("archivo", ("a.docx", _docx())), ("archivo", ("b.docx", b"x"))])
    assert response.status_code == 400
    assert all(f.closed for f in handles)


@pytest.mark.parametrize("claimed", [None, "1", str(cv.MAX_BYTES_CV_REQUEST+1)])
def test_total_body_limit_before_parser(setup, monkeypatch, claimed):
    async def unexpected(*_):
        pytest.fail("El multipart excedido nunca debe llegar al parser")
    monkeypatch.setattr(cv._MemoryCVParser, "parse", unexpected)
    def stream():
        for i in range(6):
            yield b'x' * 1024 * 1024
    headers = {"content-type": "multipart/form-data; boundary=abc"}
    if claimed is not None:
        headers["content-length"] = claimed
    response = setup.post("/api/cv/match", content=stream(), headers=headers)
    assert response.status_code == 413
    assert response.headers["cache-control"] == "no-store, private"


def test_file_limit_and_rate_limit_first(setup, monkeypatch):
    response = setup.post("/api/cv/match", data={"consentimiento": "true"},
                          files={"archivo": ("a.pdf", b'x' * (cv.MAX_BYTES_CV + 1))})
    assert response.status_code == 422
    def limit(*a, **kw):
        raise HTTPException(429, "Límite")
    monkeypatch.setattr(cv, "check_public_rate_limit", limit)
    async def unexpected(*_):
        pytest.fail("No debe parsear después de límite de frecuencia")
    monkeypatch.setattr(cv._MemoryCVParser, "parse", unexpected)
    response = setup.post("/api/cv/match", data={"consentimiento": "true"},
                          files={"archivo": ("a.docx", _docx())})
    assert response.status_code == 429
    assert response.headers["cache-control"] == "no-store, private"


def test_multipart_incomplete(setup, monkeypatch):
    monkeypatch.setattr(cv, "perfil_desde_archivo", lambda *_: pytest.fail("Formulario truncado"))
    # Partes completas pero sin límite final.
    body = (b'--abc\r\nContent-Disposition: form-data; name="consentimiento"\r\n\r\ntrue\r\n'
            b'--abc\r\nContent-Disposition: form-data; name="archivo"; filename="a.pdf"\r\n\r\n%PDF-x\r\n--abc\r\n')
    response = setup.post("/api/cv/match", content=body, headers={"content-type": "multipart/form-data; boundary=abc"})
    assert response.status_code == 400
    assert response.headers["cache-control"] == "no-store, private"
