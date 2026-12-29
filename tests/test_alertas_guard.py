"""Regresión del interruptor de alertas y confirmación de correo.

No se conecta a Postgres ni se envían correos.
"""
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from api.routers import public


@pytest.fixture
def alta(monkeypatch):
    calls = []
    cursor = SimpleNamespace(
        execute=lambda sql, args: calls.append(("insert", args)),
        fetchone=lambda: {"verificada": False, "token_verificacion": "token"},
    )

    @contextmanager
    def get_cursor():
        yield SimpleNamespace(commit=lambda: calls.append(("commit",))), cursor

    monkeypatch.setattr(public, "execute_fetch_one", lambda *a: {"valor": "true"})
    monkeypatch.setattr(public, "_check_public_rate", lambda *a, **k: calls.append(("rate",)))
    monkeypatch.setattr(public, "validate_email", lambda email: email)
    monkeypatch.setattr(public, "mailcheck_validar", lambda email: {"valido": True})
    monkeypatch.setattr(public, "get_cursor", get_cursor)
    monkeypatch.setattr(public, "enviar_verificacion", lambda *a: calls.append(("send",)) or {"ok": True})
    monkeypatch.setenv("RESEND_API_KEY", "test-key")
    return calls, cursor


@pytest.mark.parametrize("value", [None, {"valor": "false"}, {"valor": "1"}, {"valor": True}, {}])
def test_alertas_apagadas_no_procesan_alta(alta, monkeypatch, value):
    calls, _ = alta
    monkeypatch.setattr(public, "execute_fetch_one", lambda *a: value)
    with pytest.raises(HTTPException) as exc:
        public.crear_alerta(None, public.AlertaPayload(email="test@example.invalid"))
    assert exc.value.status_code == 503
    assert calls == []


def test_config_caida_cierra_alta(alta, monkeypatch):
    calls, _ = alta

    def falla(*a):
        raise RuntimeError("sin DB")

    monkeypatch.setattr(public, "execute_fetch_one", falla)
    with pytest.raises(HTTPException) as exc:
        public.crear_alerta(None, public.AlertaPayload(email="test@example.invalid"))
    assert exc.value.status_code == 503
    assert calls == []


def test_sin_proveedor_no_registra_alta(alta, monkeypatch):
    calls, _ = alta
    monkeypatch.delenv("RESEND_API_KEY", raising=False)
    monkeypatch.delenv("EMAIL_API_KEY", raising=False)
    with pytest.raises(HTTPException) as exc:
        public.crear_alerta(None, public.AlertaPayload(email="test@example.invalid"))
    assert exc.value.status_code == 503
    assert calls == [("rate",)]


def test_proveedor_legacy_si_falta_clave_primaria(alta, monkeypatch):
    calls, _ = alta
    monkeypatch.delenv("RESEND_API_KEY", raising=False)
    monkeypatch.setenv("EMAIL_API_KEY", "legacy-key")
    response = public.crear_alerta(None, public.AlertaPayload(email="test@example.invalid"))
    assert response["verificada"] is False
    assert calls[-1] == ("send",)


@pytest.mark.parametrize("primary", ["", "   "])
def test_clave_primaria_vacia_no_activa_fallback_silencioso(alta, monkeypatch, primary):
    # El proveedor existente solo usa EMAIL_API_KEY cuando RESEND_API_KEY
    # no existe. No prometemos confirmar con una clave primaria vacía.
    calls, _ = alta
    monkeypatch.setenv("RESEND_API_KEY", primary)
    monkeypatch.setenv("EMAIL_API_KEY", "legacy-key")
    with pytest.raises(HTTPException) as exc:
        public.crear_alerta(None, public.AlertaPayload(email="test@example.invalid"))
    assert exc.value.status_code == 503
    assert calls == [("rate",)]


def test_alertas_encendidas_exigen_confirmacion(alta):
    calls, _ = alta
    response = public.crear_alerta(None, public.AlertaPayload(email="test@example.invalid"))
    assert response["verificada"] is False
    assert calls[1][0] == "insert"
    assert calls[1][1][-2] is False
    assert calls[1][1][-1]
    assert calls[-2:] == [("commit",), ("send",)]


def test_confirmada_no_reenvia(alta):
    calls, cursor = alta
    cursor.fetchone = lambda: {"verificada": True, "token_verificacion": None}
    response = public.crear_alerta(None, public.AlertaPayload(email="test@example.invalid"))
    assert response["verificada"] is True
    assert calls[-1] == ("commit",)


@pytest.mark.parametrize("raises", [False, True])
def test_envio_fallido_no_promete_confirmacion(alta, monkeypatch, raises):
    calls, _ = alta

    def falla(*a):
        if raises:
            raise RuntimeError("sin proveedor")
        return {"ok": False}

    monkeypatch.setattr(public, "enviar_verificacion", falla)
    with pytest.raises(HTTPException) as exc:
        public.crear_alerta(None, public.AlertaPayload(email="test@example.invalid"))
    assert exc.value.status_code == 503
    assert "No pudimos enviar" in exc.value.detail
    assert calls[1][1][-2] is False


def test_faq_coincide_con_json_ld_y_textos():
    web = Path(__file__).resolve().parents[1] / "web"
    faq = (web / "faq.html").read_text(encoding="utf-8")
    assert faq.count("procesamos temporalmente tu archivo con tu autorización") == 2
    assert "No recibe tu CV ni ejecuta" not in faq
    terms = (web / "terminos.html").read_text(encoding="utf-8")
    assert "cuando el formulario esté disponible" in terms
    assert "procesamos temporalmente tu archivo" in terms
    guide = (web / "guia-busqueda-empleo-publico.html").read_text(encoding="utf-8")
    assert "Mis favoritos" in guide and "hora de cierre" in guide
    assert "crea alertas por palabras clave" not in guide
    quiz = (web / "preparacion.html").read_text(encoding="utf-8")
    assert "preguntas de ejemplo" in quiz
    assert "preguntas que de verdad aparecen" not in quiz
