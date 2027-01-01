// El backend vive en Railway. Cloudflare Pages NO proxea /api/* a un origen
// externo (las reglas 200 de _redirects solo aplican a rutas internas), así
// que apuntamos directo a Railway en producción — igual que app.js. En local
// usamos el uvicorn de :8000. Override con window.__API_BASE para staging/tests.
const RAILWAY_BACKEND = 'https://contrataoplanta-production.up.railway.app';
const _hostLocal = (
  window.location.hostname === 'localhost' ||
  window.location.hostname === '127.0.0.1' ||
  window.location.hostname === ''
);
const _apiForzada = (typeof window.__API_BASE === 'string' ? window.__API_BASE.trim() : '');
const API_BASE = _apiForzada
  ? _apiForzada.replace(/\/+$/, '')
  : (_hostLocal ? 'http://localhost:8000' : RAILWAY_BACKEND);

const state = { pagina: 1, q: '', region: '', tipo: '' };
let solicitudLista = 0, solicitudDetalle = 0;

function fmt(n) { return (n ?? 0).toLocaleString('es-CL'); }

function fmtFecha(s) {
  if (!s) return null;
  // Una fecha 'YYYY-MM-DD' pasada a new Date() se interpreta como medianoche
  // UTC, que en Chile (UTC-3/-4) cae el día anterior → la fecha se mostraba
  // corrida un día atrás. Forzamos medianoche LOCAL para fechas de sólo-día;
  // los timestamps con hora ya traen zona y se parsean tal cual.
  const str = String(s);
  const d = /^\d{4}-\d{2}-\d{2}$/.test(str) ? new Date(str + 'T00:00:00') : new Date(str);
  if (isNaN(d)) return s;
  return d.toLocaleDateString('es-CL', { day: 'numeric', month: 'short', year: 'numeric' });
}

function escHist(value) {
  return String(value ?? '').replace(/[&<>"']/g, ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
}
function idHist(value) {
  const n = typeof value === 'number' || (typeof value === 'string' && /^\d+$/.test(value)) ? Number(value) : NaN;
  return Number.isSafeInteger(n) && n > 0 ? n : null;
}
function urlHist(value, flag) {
  if (flag === false || typeof value !== 'string' || !/^https?:\/\//i.test(value.trim())) return null;
  try {
    const u = new URL(value.trim());
    if (!['https:', 'http:'].includes(u.protocol) || !u.hostname || u.username || u.password) return null;
    if (['www.empleospublicos.cl', 'empleospublicos.cl'].includes(u.hostname)
        && !u.search && ['/', '/index.aspx'].includes(u.pathname.toLowerCase())) return null;
    return u.href;
  } catch { return null; }
}
function linksHist(o) {
  const portalUrl = urlHist(o.url_oferta, o.url_oferta_valida);
  const bases = urlHist(o.url_bases, o.url_bases_valida);
  // La API puede usar url_original/oferta como fallback de bases: no duplicar
  // ni eludir un flag negativo al tratar ese mismo enlace como un PDF.
  const same = o.url_bases === o.url_oferta || (bases && bases === urlHist(o.url_oferta));
  return { portalUrl, basesUrl: same ? null : bases };
}
function estadoHist(o) {
  const e = String(o.estado || '').toLowerCase().trim();
  if (['active', 'closing_today', 'upcoming', 'closed', 'unknown'].includes(e)) return e;
  if (['cerrada', 'cerrado', 'cerrada_manual', 'vencido', 'finalizada', 'expired'].includes(e)) return 'closed';
  return 'unknown';
}
function renderCard(o) {
  const tipo = o.tipo_contrato || o.tipo_cargo;
  const estado = estadoHist(o);
  const estadoLabel = {closed:'Cerrada', active:'Vigente', closing_today:'Cierra hoy', upcoming:'Próxima', unknown:'Estado no informado'}[estado];
  const {portalUrl, basesUrl} = linksHist(o);
  const id = idHist(o.id);
  return `
    <div class="hist-card">
      <div>
        <div class="hist-cargo">${escHist(o.cargo || 'Sin cargo')}</div>
        <div class="hist-inst">${escHist(o.institucion || 'Sin institución')}</div>
        <div class="hist-meta">
          <span class="badge ${estado === 'closed' ? 'badge-cerrado' : 'badge-tipo'}">${estadoLabel}</span>
          ${tipo ? `<span class="badge badge-tipo">${escHist(tipo)}</span>` : ''}
          ${o.region ? `<span class="badge badge-region">${escHist(o.region)}</span>` : ''}
        </div>
      </div>
      <div class="hist-derecho">
        ${o.fecha_cierre ? `<span class="hist-fecha">Fecha de cierre: ${escHist(fmtFecha(o.fecha_cierre))}</span>` : ''}
        ${id ? `<button type="button" class="hist-link hist-detalle" data-id="${id}">Ver detalles</button>` : ''}
        ${portalUrl ? `<a href="${escHist(portalUrl)}" target="_blank" rel="noopener noreferrer" class="hist-link">Ver aviso oficial ↗</a>` : ''}
        ${!portalUrl && basesUrl ? `<a href="${escHist(basesUrl)}" target="_blank" rel="noopener noreferrer" class="hist-link">Ver bases ↗</a>` : ''}
      </div>
    </div>
  `;
}

function renderEsqueleto() {
  return Array(6).fill(0).map(() => `
    <div class="hist-card">
      <div>
        <span class="skeleton" style="height:16px;width:55%;margin-bottom:6px"></span>
        <span class="skeleton" style="height:12px;width:35%;margin-bottom:10px"></span>
        <span class="skeleton" style="height:10px;width:20%"></span>
      </div>
    </div>
  `).join('');
}

function renderPaginacion(total, paginas) {
  const el = document.getElementById('paginacion');
  if (paginas <= 1) { el.innerHTML = ''; return; }
  let html = '';
  const desde = Math.max(1, state.pagina - 2);
  const hasta = Math.min(paginas, state.pagina + 2);
  if (desde > 1) html += `<button class="pag-btn" type="button" data-pagina="1">1</button>`;
  if (desde > 2) html += `<span style="color:var(--texto3);padding:0 4px">…</span>`;
  for (let i = desde; i <= hasta; i++) {
    html += `<button class="pag-btn ${i === state.pagina ? 'activa' : ''}" type="button" data-pagina="${i}">${i}</button>`;
  }
  if (hasta < paginas - 1) html += `<span style="color:var(--texto3);padding:0 4px">…</span>`;
  if (hasta < paginas) html += `<button class="pag-btn" type="button" data-pagina="${paginas}">${paginas}</button>`;
  el.innerHTML = html;
}

function irPagina(p) {
  if (!idHist(p)) return;
  state.pagina = p;
  cargar();
  window.scrollTo({ top: 0, behavior: 'smooth' });
}

function buscar() {
  state.q = document.getElementById('f-q').value.trim();
  state.region = document.getElementById('f-region').value;
  state.tipo = document.getElementById('f-tipo').value;
  state.pagina = 1;
  cargar();
}

async function cargar() {
  const solicitud = ++solicitudLista;
  ++solicitudDetalle;
  document.getElementById('detalle-estado').textContent = '';
  window.FichaOferta?.cerrar?.();
  document.getElementById('lista').innerHTML = renderEsqueleto();
  document.getElementById('total-label').textContent = 'Cargando…';
  document.getElementById('paginacion').innerHTML = '';

  const pagina = state.pagina;
  const params = new URLSearchParams({ pagina, por_pagina: 50 });
  if (state.q) params.set('q', state.q);
  if (state.region) params.set('region', state.region);
  if (state.tipo) params.set('tipo', state.tipo);

  try {
    const res = await fetch(`${API_BASE}/api/historial?${params}`);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const d = await res.json();
    if (solicitud !== solicitudLista) return;

    // Contrato de historial: el servidor filtra y cuenta TODO el universo.
    // No volver a filtrar sólo esta página ni confundir un error con cero.
    const lista = d && d.historial;
    if (!Array.isArray(lista) || !Number.isSafeInteger(d.total) || d.total < 0 ||
        !Number.isSafeInteger(d.paginas) || d.paginas < 0 ||
        lista.some(o => !o || !idHist(o.id))) throw new Error('Respuesta de historial inválida');
    if (!lista.length && d.total > 0 && d.paginas > 0 && pagina > d.paginas) {
      state.pagina = d.paginas;
      return cargar();
    }
    if (!lista.length && d.total !== 0) throw new Error('Respuesta de historial inconsistente');
    if (d.total === 0) {
      if (lista.length) throw new Error('Respuesta de historial inconsistente');
      document.getElementById('lista').innerHTML = '<div class="estado-vacio">No se encontraron concursos cerrados con los filtros seleccionados.</div>';
      document.getElementById('total-label').textContent = '0 resultados';
      return;
    }

    document.getElementById('lista').innerHTML = lista.map(renderCard).join('');
    document.getElementById('total-label').textContent = `${fmt(d.total)} concurso${d.total !== 1 ? 's' : ''} en el historial`;
    renderPaginacion(d.total, d.paginas);
  } catch (e) {
    if (solicitud !== solicitudLista) return;
    document.getElementById('lista').innerHTML = '<div class="estado-vacio">No pudimos cargar el historial. <button type="button" class="hist-link" data-reintentar-lista>Reintentar</button></div>';
    document.getElementById('total-label').textContent = 'Historial no disponible';
  }
}

// Cargar regiones dinámicamente desde API DPA
(async function() {
  try {
    const resp = await fetch(`${API_BASE}/api/regiones`);
    if (!resp.ok) return;
    const regiones = await resp.json();
    const sel = document.getElementById('f-region');
    if (!sel) return;
    while (sel.options.length > 1) sel.remove(1);
    if (!Array.isArray(regiones)) return;
    regiones.filter(r => r && typeof r.nombre === 'string').forEach(r => {
      const opt = document.createElement('option');
      opt.value = r.nombre;
      opt.textContent = r.nombre;
      sel.appendChild(opt);
    });
  } catch {}
})();

// ── Integración: ficha de detalle + handlers CSP-safe ──────────────
// La CSP (script-src 'self', sin 'unsafe-inline') bloquea los onclick= inline,
// así que Filtrar, paginación y "Ver detalles" se enganchan por delegación.
function _capTipo(t) {
  t = String(t || '').trim();
  if (t.toLowerCase() === 'codigo_trabajo') return 'Código del Trabajo';
  return t ? t.charAt(0).toUpperCase() + t.slice(1) : '';
}
function correoHist(value) {
  return typeof value === 'string' && /^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$/.test(value.trim()) ? value.trim() : null;
}
function normalizarOfertaHist(o) {
  const id = idHist(o.id);
  const requisitos = o.requisitos || o.requisitos_texto || '';
  const sem = window.richText?.buildSemanticSections
    ? window.richText.buildSemanticSections({ descripcion: o.descripcion || '', requisitos })
    : null;
  const req = (sem && sem.requisitos) || {};
  const extraido = window.extraerCorreoOferta
    ? window.extraerCorreoOferta((o.descripcion || '') + '\n' + requisitos) : null;
  const postulacion = correoHist(o.email_postulacion);
  const consultas = correoHist(o.email_consultas);
  const email = postulacion || consultas || correoHist(extraido?.email);
  const fmtRenta = (min, max, grado) => {
    const f = n => '$' + Number(n).toLocaleString('es-CL');
    if (min > 0) return max > 0 && max !== min ? `${f(min)} – ${f(max)}` : f(min);
    if (max > 0) return 'Hasta ' + f(max);
    return grado ? 'Grado ' + grado + ' EUS' : null;
  };
  const {portalUrl, basesUrl} = linksHist(o);
  const portal = portalUrl ? new URL(portalUrl).hostname.replace(/^www\./, '') : null;
  const ruta = id ? (typeof window.rutaOferta === 'function' ? window.rutaOferta(id, o.cargo) : '/oferta/' + id) : null;
  return {
    id, estado: estadoHist(o),
    cargo: o.cargo || '', institucion: o.institucion || '', verificada: false,
    sector: o.sector || '', tipo: _capTipo(o.tipo_contrato || o.tipo_cargo),
    region: o.region || '', comuna: o.ciudad || '', jornada: o.jornada || '',
    renta: fmtRenta(o.renta_bruta_min, o.renta_bruta_max, o.grado_eus),
    rentaTipo: o.renta_tipo || null,
    rentaRegional: Array.isArray(o.renta_regional) ? o.renta_regional : null,
    fechaPublicacion: o.fecha_publicacion ? fmtFecha(o.fecha_publicacion) : null,
    fechaCierre: o.fecha_cierre ? fmtFecha(o.fecha_cierre) : null,
    diasRestantes: Number.isFinite(o.dias_restantes) ? o.dias_restantes : null,
    portal, portalUrl, basesUrl,
    objetivo: (sem && sem.objetivo) || null,
    funciones: (sem && sem.funciones) || [],
    requisitos: {
      obligatorios: req.obligatorios || [], formacion: req.formacion || [], experiencia: req.experiencia || [],
      especialidades: req.especialidades || [], competencias: req.competencias || [], documentos: req.documentos || [], deseables: req.deseables || [],
    },
    condiciones: (sem && sem.condiciones) || [],
    comoPostular: (sem && sem.postulacion) || [],
    email, emailLabel: postulacion ? 'Correo de postulación' : consultas ? 'Correo de consultas' : (email ? extraido?.label || 'Correo' : null),
    emailConsultas: consultas && consultas !== email ? consultas : null,
    numeroVacantes: o.numero_vacantes ?? null, calidadJuridica: o.calidad_juridica || null,
    estamento: o.estamento || null, lugarDesempenio: o.lugar_desempenio || null,
    shareUrl: ruta ? window.location.origin + ruta : portalUrl,
  };
}

function _favToggleHist(o) {
  try {
    const KEY = 'fav_contrataoplanta';
    let favs = JSON.parse(localStorage.getItem(KEY) || '[]');
    const i = favs.findIndex((f) => idHist(f.id) === idHist(o.id));
    if (i >= 0) favs.splice(i, 1);
    else favs.push({ id: o.id, cargo: o.cargo, institucion: o.institucion, region: o.region, fecha_cierre: o.fecha_cierre, url_oferta: linksHist(o).portalUrl, guardado_en: new Date().toISOString() });
    localStorage.setItem(KEY, JSON.stringify(favs));
  } catch (e) { /* noop */ }
}
function _favGuardadaHist(id) {
  try { return JSON.parse(localStorage.getItem('fav_contrataoplanta') || '[]').some((f) => idHist(f.id) === idHist(id)); }
  catch (e) { return false; }
}

async function abrirFichaHist(id) {
  id = idHist(id);
  if (!id) return;
  const solicitud = ++solicitudDetalle;
  const estado = document.getElementById('detalle-estado');
  estado.textContent = 'Cargando detalle…';
  window.FichaOferta?.cerrar?.();
  try {
    // Las tarjetas contienen extractos truncados; siempre cargar detalle real.
    const res = await fetch(`${API_BASE}/api/ofertas/${id}`);
    if (!res.ok) throw new Error(res.status === 404 ? '404' : 'detalle');
    const o = await res.json();
    if (solicitud !== solicitudDetalle) return;
    if (!o || idHist(o.id) !== id || !window.FichaOferta) throw new Error('detalle');
    const normalizada = normalizarOfertaHist(o);
    const abrir = u => { if (u) window.open(u, '_blank', 'noopener,noreferrer'); };
    window.FichaOferta.abrir(normalizada, {
      guardada: _favGuardadaHist(id),
      onPostular: () => abrir(normalizada.portalUrl),
      onBases: () => abrir(normalizada.basesUrl),
      onGuardar: () => _favToggleHist(o),
      comparando: window.Comparador ? window.Comparador.has(id) : false,
      onComparar: () => {
        if (!window.Comparador) return false;
        const antes = window.Comparador.has(id);
        const ahora = window.Comparador.toggle(id);
        if (!antes && ahora === false) alert('Puedes comparar hasta ' + window.Comparador.MAX + ' ofertas');
        return ahora;
      },
    });
    // Compatibilidad con la ficha compartida anterior: desde el archivo los
    // enlaces son sólo de consulta, no una invitación a postular.
    const apply = document.getElementById('cop-apply');
    if (apply) {
      apply.textContent = 'Ver aviso oficial ↗';
      apply.hidden = !normalizada.portalUrl;
      apply.disabled = !normalizada.portalUrl;
      apply.style.display = normalizada.portalUrl ? '' : 'none';
    }
    if (normalizada.estado === 'closed') {
      const plazo = document.getElementById('cop-plazo');
      const valor = document.getElementById('cop-plazo-v');
      if (plazo) plazo.className = 'cop-plazo is-closed';
      if (valor) valor.textContent = 'Postulaciones cerradas';
    }
    const portal = document.getElementById('cop-portal');
    if (portal) portal.textContent = normalizada.portal ? 'Consultar aviso original en ' + normalizada.portal : '';
    estado.textContent = '';
  } catch (e) {
    if (solicitud !== solicitudDetalle) return;
    estado.textContent = e.message === '404'
      ? 'Este aviso ya no está disponible en el historial.'
      : 'No pudimos cargar el detalle. Vuelve a seleccionar Ver detalles para reintentar.';
  }
}

document.getElementById('btn-filtrar')?.addEventListener('click', buscar);
// Los handlers inline (onchange/onkeydown) los bloquea la CSP (`script-src 'self'`
// sin unsafe-inline), así que los dropdowns no filtraban al cambiar. Se cablean acá.
document.getElementById('f-region')?.addEventListener('change', buscar);
document.getElementById('f-tipo')?.addEventListener('change', buscar);
document.getElementById('f-q')?.addEventListener('keydown', (e) => {
  if (e.key === 'Enter') buscar();
});
document.getElementById('lista')?.addEventListener('click', (e) => {
  if (e.target.closest('[data-reintentar-lista]')) { cargar(); return; }
  const b = e.target.closest('.hist-detalle');
  if (!b) return;
  abrirFichaHist(idHist(b.dataset.id));
});
document.getElementById('paginacion')?.addEventListener('click', (e) => {
  const b = e.target.closest('[data-pagina]');
  if (!b) return;
  irPagina(parseInt(b.dataset.pagina, 10));
});

cargar();
