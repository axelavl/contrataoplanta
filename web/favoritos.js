// El backend vive en Railway. Cloudflare Pages NO proxea /api/* a un origen
// externo (las reglas 200 de _redirects solo aplican a rutas internas), así
// que apuntamos directo a Railway en producción — igual que app.js. En local
// usamos el uvicorn de :8000. Override con window.__API_BASE para staging/tests.
const RAILWAY_BACKEND = 'https://contrataoplanta-production.up.railway.app';
// Iconos SVG del botón "Comparar" (el glifo "⇆" no existe en Inter y se salía).
const CMP_SVG_SWAP = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="17 1 21 5 17 9"/><path d="M21 5H9a4 4 0 0 0-4 4"/><polyline points="7 23 3 19 7 15"/><path d="M3 19h12a4 4 0 0 0 4-4"/></svg>';
const CMP_SVG_CHECK = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="20 6 9 17 4 12"/></svg>';
const _hostLocal = (
  window.location.hostname === 'localhost' ||
  window.location.hostname === '' ||
  window.location.hostname === '127.0.0.1'
);
const _apiForzada = (typeof window.__API_BASE === 'string' ? window.__API_BASE.trim() : '');
const API_BASE = _apiForzada
  ? _apiForzada.replace(/\/+$/, '')
  : (_hostLocal ? 'http://localhost:8000' : RAILWAY_BACKEND);

const FAV_KEY = 'fav_contrataoplanta';

// ── Normalización de tipo de vínculo (catálogo unificado) ─────────
const TIPO_LABEL = {
  planta:'Planta', contrata:'Contrata', honorarios:'Honorarios',
  codigo_trabajo:'Código del Trabajo', reemplazo:'Reemplazo',
  otro:'Otro', no_informa:'No informa', sin_datos:'Sin datos',
};
const TIPO_CSS = {
  planta:'badge-planta', contrata:'badge-contrata', honorarios:'badge-honorarios',
  codigo_trabajo:'badge-codigo', reemplazo:'badge-otro', otro:'badge-otro',
  no_informa:'badge-sin-dato', sin_datos:'badge-sin-dato',
};
function tipoClaveNormalizada(v){
  if(v==null) return 'sin_datos';
  const s=String(v).trim(); if(!s) return 'sin_datos';
  const k=s.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g,'')
    .replace(/[^a-z0-9\s]/g,' ').replace(/\s+/g,' ').trim();
  if(!k) return 'sin_datos';
  if(k.includes('planta')) return 'planta';
  if(k.includes('contrata')) return 'contrata';
  if(k.includes('honorario')) return 'honorarios';
  if(k.includes('codigo') && k.includes('trabajo')) return 'codigo_trabajo';
  if(k.includes('reemplazo')||k.includes('suplencia')) return 'reemplazo';
  if(k.includes('no informa')||k.includes('no especifica')) return 'no_informa';
  if(k.includes('otro')) return 'otro';
  return 'otro';
}
function tipoEtiqueta(v){ return TIPO_LABEL[tipoClaveNormalizada(v)] || (v||'Sin datos'); }
function tipoClase(v){ return TIPO_CSS[tipoClaveNormalizada(v)] || 'badge-otro'; }

// ── Helpers ────────────────────────────────────────────────────────
function getFavs() {
  // try/catch: un valor corrupto en localStorage (escritura parcial, edición
  // manual, bug previo) haría que un JSON.parse crudo lance y rompa todo el
  // render de favoritos. Ante error, tratamos como lista vacía.
  try {
    const v = JSON.parse(localStorage.getItem(FAV_KEY) || '[]');
    return Array.isArray(v) ? v.filter(f => f && Number.isSafeInteger(Number(f.id)) && Number(f.id) > 0).map(f => ({ ...f, id: Number(f.id) })) : [];
  } catch {
    return [];
  }
}
function setFavs(favs) {
  localStorage.setItem(FAV_KEY, JSON.stringify(favs));
}

// Las fechas guardadas son referencias, no evidencia de vigencia.
function formatFecha(fechaStr) {
  if (typeof fechaStr !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(fechaStr)) return null;
  const [y, m, d] = fechaStr.split('-').map(Number);
  const fecha = new Date(Date.UTC(y, m - 1, d));
  if (fecha.getUTCFullYear() !== y || fecha.getUTCMonth() !== m - 1 || fecha.getUTCDate() !== d) return null;
  return new Intl.DateTimeFormat('es-CL', { timeZone: 'UTC', dateStyle: 'long' }).format(fecha);
}

const estadosValidos = ['active', 'closing_today', 'upcoming', 'closed', 'unknown'];
const estadoActual = o => estadosValidos.includes(o?.estado) ? o.estado : 'unknown';
const abierta = o => ['active', 'closing_today'].includes(estadoActual(o));
const diasApi = o => Number.isInteger(o?.dias_restantes) ? o.dias_restantes : null;
function plazoActual(o, fecha) {
  const dias = diasApi(o), estado = estadoActual(o);
  const shared = window.FichaOferta?.diasLabel?.(dias, fecha, estado);
  if (shared) return shared.txt;
  // Compatibilidad si el componente compartido no se cargó o es una versión
  // anterior: no convertir una fecha o el número de días en vigencia.
  const label = estado === 'closed' ? 'Postulaciones cerradas según el portal'
    : estado === 'upcoming' ? 'Próximamente'
    : estado === 'closing_today' ? 'Cierra hoy · confirma la hora en las bases'
    : estado === 'active' ? 'Disponible según el portal · confirma el plazo'
    : 'Estado no confirmado';
  return label + (fecha ? ' · Fecha de cierre informada: ' + fecha : '');
}
function urlSegura(s) {
  try { const u = new URL(s); return ['https:', 'http:'].includes(u.protocol) && !u.username && !u.password ? u.href : null; }
  catch { return null; }
}
function avisoUrl(o) { return o.url_oferta_valida === false ? null : urlSegura(o.url_oferta); }
function basesUrl(o) {
  const b = o.url_bases_valida === false ? null : urlSegura(o.url_bases);
  if (!b || b === urlSegura(o.url_oferta)) return null;
  const u = new URL(b);
  return ['empleospublicos.cl','www.empleospublicos.cl'].includes(u.hostname) && !u.search &&
    ['/', '/index.aspx'].includes(u.pathname.toLowerCase()) ? null : b;
}

// GET acotados: cuatro peticiones simultáneas y hasta 50 por tanda. Ninguna
// respuesta actualiza localStorage ni elimina favoritos, incluso 404 o 5xx.
const verificacion = new Map();
const MAX_POR_TANDA = 50;
let actualizando = false;
async function obtenerOferta(id) {
  if (!Number.isSafeInteger(id) || id <= 0) throw new Error('ID inválido');
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 10000);
  try {
    const res = await fetch(`${API_BASE}/api/ofertas/${id}`, { signal: controller.signal, cache: 'no-store' });
    if (!res.ok) throw new Error(String(res.status));
    const o = await res.json();
    if (!o || Number(o.id) !== id) throw new Error('Respuesta inválida');
    return o;
  } finally { clearTimeout(timeout); }
}
async function actualizarFavoritos() {
  if (actualizando) return;
  const favs = getFavs();
  const ids = [...new Set(favs.map(f => f.id))];
  if (!ids.length) return;
  const pendientes = ids.filter(id => !verificacion.has(id));
  if (!pendientes.length) { verificacion.clear(); renderFavs(); }
  const lote = (pendientes.length ? pendientes : ids).slice(0, MAX_POR_TANDA);
  actualizando = true;
  const btn = document.getElementById('fav-refresh');
  const msg = document.getElementById('fav-refresh-status');
  if (btn) btn.disabled = true;
  if (msg) msg.textContent = 'Consultando estado de las ofertas…';
  let next = 0;
  async function worker() {
    while (next < lote.length) {
      const id = lote[next++];
      const prev = verificacion.get(id);
      try {
        const o = await obtenerOferta(id);
        if (verificacion.get(id) === prev && getFavs().some(f => f.id === id)) verificacion.set(id, { o });
      } catch (e) {
        if (verificacion.get(id) === prev && getFavs().some(f => f.id === id)) verificacion.set(id, { error: e.message === '404' ? 'Aviso no encontrado en el portal' : 'Estado no disponible ahora' });
      }
    }
  }
  try { await Promise.all(Array.from({ length: Math.min(4,lote.length) }, worker)); }
  finally {
    actualizando = false;
    if (btn) btn.disabled = false;
    const quedan = getFavs().filter(f => !verificacion.has(f.id)).length;
    if (msg) msg.textContent = quedan ? `Quedan ${quedan} por consultar; puedes actualizar la siguiente tanda.` : 'Consulta terminada. Los estados no disponibles conservan su favorito.';
    renderFavs();
  }
}

function formatGuardado(isoStr) {
  const d = new Date(isoStr);
  return `Guardado el ${d.getDate()} de ${['ene','feb','mar','abr','may','jun','jul','ago','sep','oct','nov','dic'][d.getMonth()]}`;
}

function escHtml(s) {
  return String(s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');
}

// formatRichText vive en rich-text.js (window.formatRichText).

// ── Renderizar grid ────────────────────────────────────────────────
function renderFavs() {
  const favs = getFavs();
  document.getElementById('hero-count').textContent = favs.length;
  var _noun = document.getElementById('hero-noun');
  if (_noun) _noun.textContent = (favs.length === 1 ? 'oferta guardada' : 'ofertas guardadas');

  if (favs.length === 0) {
    document.getElementById('empty-state').style.display = 'block';
    document.getElementById('favs-grid').innerHTML = '';
    return;
  }
  document.getElementById('empty-state').style.display = 'none';

  document.getElementById('favs-grid').innerHTML = favs.map(f => {
    const latest = verificacion.get(f.id);
    const o = latest?.o;
    const dato = o || f;
    const estado = estadoActual(o);
    const dias = diasApi(o);
    const fecha = formatFecha(dato.fecha_cierre);
    const txt = latest?.error || plazoActual(o, o ? fecha : null);
    const cls = estado === 'closed' || estado === 'closing_today' || (estado === 'active' && dias != null && dias <= 2)
      ? 'urgente' : (estado === 'active' && dias != null && dias <= 7 ? 'pronto' : (estado === 'active' ? 'ok' : 'sin'));
    const cierreHtml = `<span class="fav-cierre fav-cierre--${cls}">${escHtml(txt)}</span>` +
      (!o && fecha ? `<div class="fav-guardado">Fecha guardada (sin revalidar): ${escHtml(fecha)}</div>` : '');

    return `
    <div class="fav-card" id="fav-card-${f.id}">
      <div class="fav-card-body">
        <div class="fav-card-kicker">${escHtml(dato.institucion || 'Institución pública')}</div>
        <div class="fav-card-cargo">${escHtml(dato.cargo || 'Cargo')}</div>
        <div class="fav-badges">
          ${dato.region ? `<span class="fav-badge fav-badge-region">🗺 ${escHtml(dato.region)}</span>` : ''}
        </div>
        ${cierreHtml}
        <div class="fav-guardado">${f.guardado_en ? formatGuardado(f.guardado_en) : ''}</div>
      </div>
      <div class="fav-card-actions">
        <button class="btn-fav-detail" type="button" data-fav-detalle="${f.id}">Ver detalle</button>
        <button class="cop-cmp-btn cop-cmp-btn--icon" type="button" data-fav-comparar="${f.id}" title="Comparar oferta" aria-label="Comparar oferta">${CMP_SVG_SWAP}</button>
        <button class="btn-fav-remove" type="button" title="Eliminar de favoritos" data-fav-remove="${f.id}">✕</button>
      </div>
    </div>`;
  }).join('');

  if (window.repintarComparar) window.repintarComparar();
}

function eliminarFav(id) {
  let favs = getFavs().filter(f => f.id !== id);
  setFavs(favs);
  verificacion.delete(id);
  renderFavs();
}

// ── Modal ──────────────────────────────────────────────────────────
// Punto de entrada: usa la ficha compartida (FichaOferta) si está cargada;
// si no (o si falla), cae al modal legacy de esta página.
let detalleGeneracion = 0;
async function abrirModal(ofertaId) {
  const token = ++detalleGeneracion;
  try {
    const o = await obtenerOferta(ofertaId);
    if (token !== detalleGeneracion || !getFavs().some(f => f.id === ofertaId)) return;
    verificacion.set(ofertaId, { o });
    renderFavs();
    if (typeof window.FichaOferta?.diasLabel === 'function') {
      try { return abrirFichaFav(o); }
      catch (e) { console.warn('[ficha fav] fallo, uso modal legacy'); }
    }
    return _abrirModalLegacy(o);
  } catch (err) {
    if (token !== detalleGeneracion || !getFavs().some(f => f.id === ofertaId)) return;
    verificacion.set(ofertaId, { error: err.message === '404' ? 'Aviso no encontrado en el portal' : 'Estado no disponible ahora' });
    renderFavs();
    const msg = document.getElementById('fav-refresh-status');
    if (msg) msg.textContent = 'No se pudo cargar el detalle. Tu favorito se conserva.';
  }
}

// Adapta el objeto de la API al esquema de FichaOferta (versión autónoma de
// esta página: solo usa helpers locales + window.richText).
function normalizarOfertaFav(o) {
  const sem = window.richText && window.richText.buildSemanticSections
    ? window.richText.buildSemanticSections({ descripcion: o.descripcion || '', requisitos: o.requisitos_texto || o.requisitos || '' })
    : null;
  const req = (sem && sem.requisitos) || {};
  const _correoOferta = window.extraerCorreoOferta
    ? window.extraerCorreoOferta((o.descripcion || '') + '\n' + (o.requisitos_texto || o.requisitos || ''))
    : null;
  const fmtRenta = (min, max, grado) => {
    if (min) { const f = (n) => '$' + Number(n).toLocaleString('es-CL'); return (max && max !== min) ? `${f(min)} – ${f(max)}` : f(min); }
    if (grado) return 'Grado ' + grado + ' EUS';
    return null;
  };
  let portal = null;
  try { if (o.url_oferta) portal = new URL(o.url_oferta).hostname.replace(/^www\./, ''); } catch (e) { /* noop */ }
  const dias = diasApi(o);
  return {
    id: o.id, estado: estadoActual(o),
    cargo: o.cargo || '', institucion: o.institucion || '', verificada: false,
    sector: o.sector || '', tipo: tipoEtiqueta(o.tipo_contrato) || '',
    region: o.region || '', comuna: o.ciudad || '', jornada: o.jornada || '',
    renta: fmtRenta(o.renta_bruta_min, o.renta_bruta_max, o.grado_eus),
    fechaPublicacion: o.fecha_publicacion ? formatFecha(o.fecha_publicacion) : null,
    fechaCierre: o.fecha_cierre ? formatFecha(o.fecha_cierre) : null,
    diasRestantes: dias,
    portal,
    portalUrl: avisoUrl(o),
    basesUrl: basesUrl(o),
    objetivo: (sem && sem.objetivo) || null,
    funciones: (sem && sem.funciones) || [],
    requisitos: {
      obligatorios: req.obligatorios || [], formacion: req.formacion || [], experiencia: req.experiencia || [],
      especialidades: req.especialidades || [], competencias: req.competencias || [], documentos: req.documentos || [], deseables: req.deseables || [],
    },
    condiciones: (sem && sem.condiciones) || [],
    comoPostular: (sem && sem.postulacion) || [],
    email: o.email_postulacion || o.email_consultas || (_correoOferta ? _correoOferta.email : null),
    emailLabel: o.email_postulacion ? 'Correo de postulación' : o.email_consultas ? 'Correo de consultas' : (_correoOferta ? _correoOferta.label : null),
    emailConsultas: o.email_consultas !== o.email_postulacion ? o.email_consultas : null,
    shareUrl: (o.id != null ? (location.origin + window.rutaOferta(o.id, o.cargo)) : (o.url_oferta || null)),
  };
}

function abrirFichaFav(o) {
  FichaOferta.abrir(normalizarOfertaFav(o), {
    guardada: getFavs().some((f) => f.id === o.id),
    onPostular: () => { const u = avisoUrl(o); if (u && abierta(o)) window.open(u, '_blank', 'noopener,noreferrer'); },
    onBases: () => { const u = basesUrl(o); if (u) window.open(u, '_blank', 'noopener,noreferrer'); },
    onGuardar: () => {
      toggleFavorito(o);
      if (!getFavs().some((f) => f.id === o.id)) {
        renderFavs();
        if (FichaOferta.cerrar) FichaOferta.cerrar();
      }
    },
    comparando: window.Comparador ? Comparador.has(o.id) : false,
    onComparar: () => {
      if (!window.Comparador) return false;
      const antes = Comparador.has(o.id);
      const ahora = Comparador.toggle(o.id);
      if (!antes && ahora === false) alert('Puedes comparar hasta ' + Comparador.MAX + ' ofertas');
      if (window.repintarComparar) window.repintarComparar();
      return ahora;
    },
  });
}

function _abrirModalLegacy(o) {
  const modal = document.getElementById('modal');
  modal.classList.add('open');
  document.body.style.overflow = 'hidden';

  // Reset
  const btnPostular = document.getElementById('modal-btn-postular');
  btnPostular.disabled = true;
  btnPostular.onclick = null;
  btnPostular.textContent = 'Enlace al aviso no disponible';
  document.getElementById('modal-btn-favorito').onclick = null;
  document.getElementById('modal-btn-compartir').onclick = null;
  document.getElementById('modal-kicker').textContent = '…';
  document.getElementById('modal-cargo').textContent = 'Cargando…';
  document.getElementById('modal-badges').innerHTML = '';
  document.getElementById('modal-renta').textContent = '…';
  document.getElementById('modal-tipo-contrato').textContent = '…';
  document.getElementById('modal-jornada').textContent = '…';
  document.getElementById('modal-cierre').textContent = '…';
  document.getElementById('modal-requisitos').innerHTML = '';
  document.getElementById('modal-descripcion').innerHTML = '';

  try {
    document.getElementById('modal-kicker').textContent =
      [o.institucion, o.sector].filter(Boolean).join(' · ').toUpperCase();
    document.getElementById('modal-cargo').textContent = o.cargo || '—';

    // Badges (reutiliza normalización centralizada)
    const tipoCls = tipoClase(o.tipo_contrato);
    const tipoLbl = tipoEtiqueta(o.tipo_contrato);
    const badgesHTML = [
      `<span class="badge ${tipoCls}">${escHtml(tipoLbl)}</span>`,
      o.region        ? `<span class="badge badge-region">🗺 ${escHtml(o.region)}${o.ciudad ? ' · ' + escHtml(o.ciudad) : ''}</span>` : '',
    ].filter(Boolean).join('');
    document.getElementById('modal-badges').innerHTML = badgesHTML;

    // Info grid
    const fmtRenta = (min, max) => {
      if (!min && !max) return 'Ver bases';
      const fmt = n => '$' + Number(n).toLocaleString('es-CL');
      return max && max !== min ? `${fmt(min)} – ${fmt(max)}` : fmt(min || max);
    };
    document.getElementById('modal-renta').textContent = fmtRenta(o.renta_bruta_min, o.renta_bruta_max);
    document.getElementById('modal-tipo-contrato').textContent = tipoLbl;
    document.getElementById('modal-jornada').textContent = o.jornada || '—';

    const cierreEl = document.getElementById('modal-cierre');
    const fecha = formatFecha(o.fecha_cierre);
    cierreEl.textContent = plazoActual(o, fecha);
    cierreEl.style.color = '';

    // Requisitos y descripción con formato enriquecido
    const reqHtml = formatRichText(o.requisitos_texto || o.requisitos || '');
    document.getElementById('modal-requisitos').innerHTML = reqHtml ||
      '<p>Ver bases del concurso para requisitos completos.</p>';

    const descHtml = formatRichText(o.descripcion || '');
    document.getElementById('modal-descripcion').innerHTML = descHtml || '<p>—</p>';

    // Botones
    const urlPostular = avisoUrl(o);
    btnPostular.disabled = !urlPostular;
    btnPostular.textContent = urlPostular ? (abierta(o) ? 'Ir al portal de postulación →' : 'Ver aviso oficial ↗') : 'Enlace al aviso no disponible';
    btnPostular.onclick = urlPostular ? () => window.open(urlPostular, '_blank', 'noopener,noreferrer') : null;

    // Favorito — en esta página siempre está guardado, se puede eliminar
    const btnFav = document.getElementById('modal-btn-favorito');
    const favs = getFavs();
    const yaGuardado = favs.some(f => f.id === o.id);
    btnFav.textContent = yaGuardado ? '♥ Guardado' : '♡ Guardar';
    btnFav.classList.toggle('btn-modal-sec--activo', yaGuardado);
    btnFav.onclick = () => {
      toggleFavorito(o);
      // Actualizar la tarjeta si fue eliminada
      if (!getFavs().some(f => f.id === o.id)) {
        cerrarModal(null, true);
        renderFavs();
      }
    };

    document.getElementById('modal-btn-compartir').onclick = () => compartirOferta(o);

  } catch (err) {
    document.getElementById('modal-cargo').textContent = 'No se pudo cargar el detalle.';
  }
}

function cerrarModal(e, force) {
  if (force || e?.target === document.getElementById('modal')) {
    detalleGeneracion++;
    document.getElementById('modal').classList.remove('open');
    document.body.style.overflow = '';
  }
}

function compartirOferta(oferta) {
  const url  = avisoUrl(oferta) || window.location.href;
  const titulo = oferta.cargo || 'Oferta laboral';
  const texto  = `${titulo} — ${oferta.institucion || 'Institución pública'}`;
  if (navigator.share) {
    navigator.share({ title: titulo, text: texto, url }).catch(() => {});
  } else {
    navigator.clipboard.writeText(url).then(() => {
      const btn = document.getElementById('modal-btn-compartir');
      const orig = btn.textContent;
      btn.textContent = '✓ Enlace copiado';
      setTimeout(() => btn.textContent = orig, 2000);
    }).catch(() => prompt('Copia este enlace:', url));
  }
}

function toggleFavorito(oferta) {
  let favs = getFavs();
  const idx = favs.findIndex(f => f.id === oferta.id);
  const btn = document.getElementById('modal-btn-favorito');
  if (idx >= 0) {
    favs.splice(idx, 1);
    btn.textContent = '♡ Guardar';
    btn.classList.remove('btn-modal-sec--activo');
  } else {
    favs.push({
      id: oferta.id,
      cargo: oferta.cargo,
      institucion: oferta.institucion,
      region: oferta.region,
      fecha_cierre: oferta.fecha_cierre,
      url_oferta: oferta.url_oferta,
      guardado_en: new Date().toISOString(),
    });
    btn.textContent = '♥ Guardado';
    btn.classList.add('btn-modal-sec--activo');
  }
  setFavs(favs);
}

// ── Init ───────────────────────────────────────────────────────────
document.addEventListener('keydown', e => { if (e.key === 'Escape') cerrarModal(null, true); });

// Handlers CSP-safe (la CSP bloquea onclick= inline): cerrar modal legacy.
document.getElementById('modal')?.addEventListener('click', (e) => cerrarModal(e));
document.getElementById('modal-close-btn')?.addEventListener('click', () => cerrarModal(null, true));

// Delegación de las tarjetas de favoritos (Ver detalle / comparar / eliminar).
document.getElementById('favs-grid')?.addEventListener('click', (e) => {
  const det = e.target.closest('[data-fav-detalle]');
  if (det) { abrirModal(parseInt(det.dataset.favDetalle, 10)); return; }
  const rem = e.target.closest('[data-fav-remove]');
  if (rem) { eliminarFav(parseInt(rem.dataset.favRemove, 10)); return; }
  const cmp = e.target.closest('[data-fav-comparar]');
  if (cmp && window.Comparador) {
    const id = parseInt(cmp.dataset.favComparar, 10);
    if (!Comparador.toggle(id) && Comparador.count() >= Comparador.MAX) {
      alert('Puedes comparar hasta ' + Comparador.MAX + ' ofertas');
    }
  }
});

// ── Comparador en favoritos ────────────────────────────────────────
if (window.Comparador) {
  const tray = document.createElement('div');
  tray.className = 'cop-cmp-tray';
  tray.innerHTML = '<span class="cop-cmp-tray-txt"><b id="cmp-tray-n">0</b> <span id="cmp-tray-lbl">ofertas seleccionadas</span></span>'
    + '<button class="cop-cmp-tray-go" type="button">Comparar</button>'
    + '<button class="cop-cmp-tray-clear" type="button">Quitar</button>';
  document.body.appendChild(tray);
  tray.querySelector('.cop-cmp-tray-go').onclick = () => Comparador.abrir();
  tray.querySelector('.cop-cmp-tray-clear').onclick = () => Comparador.limpiar();

  Comparador.config({
    fetchOferta: async (id) => obtenerOferta(Number(id)),
    normalizar: (raw) => normalizarOfertaFav(raw),
    onVerDetalles: (id) => abrirModal(id),
  });

  window.repintarComparar = () => {
    const n = Comparador.count();
    tray.classList.toggle('is-on', n > 0);
    const nEl = tray.querySelector('#cmp-tray-n');
    if (nEl) nEl.textContent = n;
    const lblEl = tray.querySelector('#cmp-tray-lbl');
    if (lblEl) lblEl.textContent = (n === 1 ? 'oferta seleccionada' : 'ofertas seleccionadas');
    document.querySelectorAll('.cop-cmp-btn[data-fav-comparar]').forEach((b) => {
      const on = Comparador.has(b.getAttribute('data-fav-comparar'));
      b.classList.toggle('is-on', on);
      b.innerHTML = on ? CMP_SVG_CHECK : CMP_SVG_SWAP;
      b.title = on ? 'Quitar de comparar' : 'Comparar oferta';
    });
  };
  Comparador.onChange(window.repintarComparar);
}

renderFavs();
document.getElementById('fav-refresh')?.addEventListener('click', actualizarFavoritos);
actualizarFavoritos();
window.addEventListener('pageshow', e => { if (e.persisted && !actualizando) { verificacion.clear(); renderFavs(); actualizarFavoritos(); } });
