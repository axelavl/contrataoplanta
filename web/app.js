// ═══════════════════════════════════════════════════════════════
// web/app.js — JavaScript principal del frontend de contrataoplanta
//
// Movido desde el <script> inline de web/index.html (que tenía ~3595
// líneas) por los siguientes motivos:
//
// 1. Caching: el HTML cambia a menudo (meta tags SSR, nuevos links),
//    mientras que este JS cambia rara vez. Archivo externo → cada uno
//    con su propio ETag y ciclo de cache.
// 2. Lectura y diffs: index.html baja de 4 297 a 703 líneas y los
//    cambios en la capa de presentación dejan de mezclarse con los
//    cambios en la lógica del cliente.
// 3. Paso previo a promover CSP de Report-Only a enforce. Sin este
//    corte, `script-src 'self'` rechazaría todo lo que había inline.
//    Pendiente para ese siguiente paso: sacar los 2 scripts chicos
//    del <head> (theme boot + js-nav), el <script> de Umami, el
//    bootstrap `_inject_offer_path_bootstrap` del backend, y los 31
//    `onclick=` inline del HTML.
//
// El archivo se carga con `<script src="app.js"></script>` SIN defer,
// para replicar el timing del <script> inline original (sync, antes
// de nav-mobile.js, sin esperar DOMContentLoaded).
// ═══════════════════════════════════════════════════════════════

// ═══════════════════════════════════════════════════════════════
// Bootstrap SSR de /oferta/{id}-{slug}
//
// Cuando el backend sirve esa ruta, inyecta un
//     <meta name="x-oferta-id" content="42">
// en el <head>. Al cargar app.js, leemos ese meta y replicamos lo que
// antes hacía el `<script>` inline de `_inject_offer_path_bootstrap`:
// setear `window.__OFERTA_PATH_ID__` + empujar `?oferta=42` a la URL
// para que el JS que abre el modal lo detecte via query string.
// ═══════════════════════════════════════════════════════════════
(function () {
  var m = document.querySelector('meta[name="x-oferta-id"]');
  if (!m) return;
  var id = parseInt(m.getAttribute('content') || '', 10);
  if (!id) return;
  window.__OFERTA_PATH_ID__ = id;
  try {
    var u = new URL(window.location.href);
    if (!u.searchParams.get('oferta')) {
      u.searchParams.set('oferta', String(id));
      history.replaceState(null, '', u.pathname + u.search + u.hash);
    }
  } catch (e) { /* IE antiguo, ignorar */ }
})();

// ═══════════════════════════════════════════════════════════════
// Fallback de rutaOferta / slugificarCargo (fuente real: shared-shell.js)
//
// shared-shell.js define estas globales, PERO se carga con `defer` mientras
// app.js y ficha-oferta.js no — y ambos las llaman al renderizar el detalle
// (configurarCompartir → urlDeepLinkOferta). Si shared-shell.js aún no corrió
// (o no cargó), `rutaOferta` quedaba `undefined` y el bare reference lanzaba
// `ReferenceError`, tumbando TODO el modal de detalle para cualquier oferta
// ("No se pudo obtener el detalle" al abrir un enlace compartido).
//
// Definimos un fallback IDÉNTICO (mismo slug que `_slugify` del backend, para
// no disparar el redirect 301) sólo si no existen. Si shared-shell.js corre
// después, sobrescribe con la misma lógica: no cambia el comportamiento.
// ═══════════════════════════════════════════════════════════════
(function () {
  if (typeof window.slugificarCargo !== 'function') {
    window.slugificarCargo = function (texto) {
      if (!texto) return '';
      return String(texto)
        .normalize('NFKD').replace(/[^\x00-\x7F]/g, '')
        .replace(/[^a-zA-Z0-9]+/g, '-')
        .replace(/^-+|-+$/g, '')
        .toLowerCase()
        .slice(0, 80)
        .replace(/-+$/, '');
    };
  }
  if (typeof window.rutaOferta !== 'function') {
    window.rutaOferta = function (id, cargo) {
      var slug = window.slugificarCargo(cargo);
      return '/oferta/' + id + (slug ? '-' + slug : '');
    };
  }
})();

// ═══════════════════════════════════════════════════════════════
// Dispatcher de clicks con `data-action`
//
// Reemplaza los 31 `onclick="funcion()"` inline que había en HTML y
// dentro de template strings de este mismo archivo. El CSP con
// `script-src 'self'` (sin `'unsafe-inline'`) bloquea event handlers
// inline — necesitamos rutearlos por JS.
//
// Cada botón tiene `data-action="slug"` y, si necesita argumentos,
// atributos adicionales (`data-filtro`, `data-vista`, etc). El
// `data-stop-propagation="true"` evita que el click suba a un
// contenedor con delegate propio (p.ej. la card de oferta).
//
// Las funciones concretas (`buscar`, `toggleFiltro`, `abrirModal`,
// etc.) están definidas más abajo en este mismo archivo; al tiempo
// del primer click, ya existen en el scope global.
// ═══════════════════════════════════════════════════════════════
document.addEventListener('click', function (e) {
  var el = e.target.closest('[data-action]');
  if (!el) return;
  if (el.getAttribute('data-stop-propagation') === 'true') {
    e.stopPropagation();
  }
  var action = el.getAttribute('data-action');
  switch (action) {
    case 'buscar':
      if (typeof buscar === 'function') buscar();
      break;
    case 'limpiar-renta':
      if (typeof limpiarRenta === 'function') limpiarRenta();
      break;
    case 'limpiar-renta-max':
      if (typeof limpiarRentaMax === 'function') limpiarRentaMax();
      break;
    case 'toggle-filtro':
      if (typeof toggleFiltro === 'function') {
        toggleFiltro(el, el.getAttribute('data-filtro') || '');
      }
      break;
    case 'set-vista-listado':
      if (typeof setVistaListado === 'function') {
        setVistaListado(el.getAttribute('data-listado') || '');
      }
      break;
    case 'set-vista':
      if (typeof setVista === 'function') {
        setVista(el.getAttribute('data-vista') || '');
      }
      break;
    case 'limpiar-filtros':
      if (typeof limpiarTodosLosFiltros === 'function') limpiarTodosLosFiltros();
      break;
    case 'toggle-compartir':
      if (typeof toggleCompartirBusqueda === 'function') toggleCompartirBusqueda(el);
      break;
    case 'cerrar-modal-overlay':
      // Sólo cerrar si el click fue directamente en el overlay (no en el
      // contenido del modal).
      if (e.target === el && typeof cerrarModal === 'function') cerrarModal(e);
      break;
    case 'cerrar-modal':
      if (typeof cerrarModal === 'function') cerrarModal(null, true);
      break;
    case 'cerrar-visor-bases':
      if (typeof cerrarVisorBases === 'function') cerrarVisorBases();
      break;
    case 'cerrar-qr':
      if (typeof cerrarQR === 'function') cerrarQR();
      break;
    case 'cerrar-ig':
      if (typeof cerrarIG === 'function') cerrarIG();
      break;
    case 'abrir-visor-bases': {
      var vbId = Number(el.getAttribute('data-oferta-id') || 0);
      if (vbId && typeof abrirVisorBasesPorId === 'function') abrirVisorBasesPorId(vbId);
      break;
    }
    case 'abrir-modal': {
      var amId = Number(el.getAttribute('data-oferta-id') || 0);
      if (amId && typeof abrirModal === 'function') abrirModal(amId);
      break;
    }
    case 'toggle-fav':
      if (typeof toggleFavCard === 'function') toggleFavCard(el);
      break;
    case 'toggle-comparar': {
      var cmpId = Number(el.getAttribute('data-oferta-id') || 0);
      if (cmpId && window.Comparador) {
        if (!window.Comparador.toggle(cmpId) && window.Comparador.count() >= window.Comparador.MAX) {
          (window.mostrarToast || window.alert)('Puedes comparar hasta ' + window.Comparador.MAX + ' ofertas');
        }
      }
      break;
    }
    case 'copiar-id': {
      // Copia el ID de la oferta al portapapeles (útil para buscarla en el
      // panel admin). Feedback breve en el propio chip, sin depender del toast.
      var copiaId = el.getAttribute('data-oferta-id') || '';
      if (!copiaId) break;
      var textoPrevio = el.textContent;
      var okCopia = function () {
        el.textContent = '✓ copiado';
        setTimeout(function () { el.textContent = textoPrevio; }, 1200);
      };
      try {
        if (navigator.clipboard && navigator.clipboard.writeText) {
          navigator.clipboard.writeText(copiaId).then(okCopia).catch(okCopia);
        } else {
          var ta = document.createElement('textarea');
          ta.value = copiaId; ta.style.position = 'fixed'; ta.style.opacity = '0';
          document.body.appendChild(ta); ta.focus(); ta.select();
          document.execCommand('copy'); document.body.removeChild(ta); okCopia();
        }
      } catch (_) { okCopia(); }
      break;
    }
    case 'set-orden-header':
      if (typeof setOrdenDesdeHeader === 'function') {
        setOrdenDesdeHeader(el.getAttribute('data-orden') || '');
      }
      break;
    case 'ir-pagina': {
      var page = Number(el.getAttribute('data-pagina') || 0);
      if (page && typeof irPagina === 'function') irPagina(page);
      break;
    }
    case 'abrir-input-pagina': {
      var mid = Number(el.getAttribute('data-mid') || 0);
      var max = Number(el.getAttribute('data-max') || 0);
      if (typeof abrirInputPagina === 'function') abrirInputPagina(el, mid, max);
      break;
    }
    case 'modal-list-expand': {
      // Toggle "Ver más / Ver menos" inline para listas truncadas del
      // modal. Alterna `data-expanded` en el <ul> destino y actualiza el
      // texto del botón. CSS controla la visibilidad de los .modal-list-item--truncated.
      var listTargetId = el.getAttribute('data-target') || '';
      var list = listTargetId ? document.getElementById(listTargetId) : null;
      if (!list) break;
      var expanded = list.getAttribute('data-expanded') === 'true';
      if (expanded) {
        list.removeAttribute('data-expanded');
        var hiddenCount = list.querySelectorAll('.modal-list-item--truncated').length;
        el.textContent = 'Ver ' + hiddenCount + ' más';
      } else {
        list.setAttribute('data-expanded', 'true');
        el.textContent = el.getAttribute('data-collapse-label') || 'Ver menos';
      }
      break;
    }
    case 'modal-objetivo-toggle': {
      // Alterna el clamp del párrafo "Objetivo del cargo" y actualiza el
      // texto/estado del botón. CSS controla el recorte vía `.is-clamped`.
      var parrafoObj = document.getElementById('modal-objetivo');
      if (!parrafoObj) break;
      var colapsadoObj = parrafoObj.classList.toggle('is-clamped');
      el.textContent = colapsadoObj ? 'Ver más' : (el.getAttribute('data-collapse-label') || 'Ver menos');
      el.setAttribute('aria-expanded', colapsadoObj ? 'false' : 'true');
      break;
    }
    case 'toggle-desc': {
      // Expande/contrae la descripción recortada de la tarjeta. La flecha
      // (chevron) rota y el clamp CSS se libera vía `.is-expanded`.
      var descWrap = el.closest('.oferta-desc-wrap');
      if (!descWrap) break;
      var descAbierta = descWrap.classList.toggle('is-expanded');
      el.setAttribute('aria-expanded', descAbierta ? 'true' : 'false');
      el.setAttribute('title', descAbierta ? 'Ver menos' : 'Ver más');
      break;
    }
    case 'noop':
      // Hace sólo stopPropagation (caso botón "bases no disponibles"
      // dentro de card, que evita que se dispare el click de la card).
      break;
    default:
      // Acción desconocida — ignorar silenciosamente; probablemente
      // un data-action nuevo sin handler aún.
      break;
  }
});

// ── "Ordenar por": abrir el menú al clickear cualquier parte del recuadro ──
// El <select> nativo sólo cubre el texto del valor; el label "Ordenar por:"
// y el chevron tienen pointer-events:none, así que clickearlos no abría el
// dropdown (sólo enfocaba el select). Delegamos en document: si el click cae
// dentro de .sort-wrap (y no sobre el propio select), abrimos el menú con
// showPicker() —fallback a focus en navegadores sin soporte—.
document.addEventListener('click', function (e) {
  const wrap = e.target.closest && e.target.closest('.sort-wrap');
  if (!wrap) return;
  const sel = wrap.querySelector('select');
  if (!sel || e.target === sel) return; // click directo en el select: nativo
  if (typeof sel.showPicker === 'function') {
    try { sel.showPicker(); return; } catch (_) { /* fuera de user-gesture, etc. */ }
  }
  sel.focus();
});

// ── Base URL de la API: una sola URL, sin cadena de fallbacks ─────────────
// Backend en Railway. El frontend vive en contrataoplanta.cl (y en
// estadoemplea.pages.dev de Cloudflare Pages), pero la API siempre se
// consume desde Railway: apuntar el fetch al dominio de marca daría
// ERR_NAME_NOT_RESOLVED / status 530.
//
// Overrides:
//   - window.__API_BASE: fuerza otra base (útil para staging/tests).
//   - localhost/file://: apunta al uvicorn local en :8000.
const RAILWAY_BACKEND = 'https://contrataoplanta-production.up.railway.app';

function _normalizarHostname(hostname) {
  const limpio = String(hostname || '').trim().toLowerCase();
  if (limpio.startsWith('[') && limpio.endsWith(']')) return limpio.slice(1, -1);
  return limpio;
}

function _esIPv4Loopback(hostname) {
  const m = /^127(?:\.(\d{1,3})){3}$/.exec(hostname);
  if (!m) return false;
  return hostname.split('.').slice(1).every((n) => Number(n) >= 0 && Number(n) <= 255);
}

function _esIPv6Loopback(hostname) {
  return hostname === '::1' || hostname === '0:0:0:0:0:0:0:1';
}

function _esEntornoLocal(hostname) {
  return (
    hostname === '' ||
    hostname === 'localhost' ||
    hostname.endsWith('.localhost') ||
    _esIPv4Loopback(hostname) ||
    _esIPv6Loopback(hostname)
  );
}

function _hostnameParaURL(hostname) {
  return hostname.includes(':') ? `[${hostname}]` : hostname;
}

const _hostnameNormalizado = _normalizarHostname(window.location.hostname || '');
const _esLocalhost = _esEntornoLocal(_hostnameNormalizado);

const API_BASE = (() => {
  const forzada = (typeof window.__API_BASE === 'string' ? window.__API_BASE : '').trim();
  if (forzada) return forzada.replace(/\/+$/, '');
  if (_esLocalhost) {
    const host = _hostnameParaURL(_hostnameNormalizado || 'localhost');
    const proto = window.location.protocol === 'https:' ? 'https:' : 'http:';
    return `${proto}//${host}:8000`;
  }
  return RAILWAY_BACKEND;
})();

// Alias de compatibilidad: otras partes del código (share a Instagram con
// OG image) leen `API_BASE_ACTIVA`. Ya no hay "activa vs candidatas", pero
// mantenemos el símbolo para no romper referentes.
let API_BASE_ACTIVA = API_BASE;
const API_TIMEOUT_MS = 12000;
const MAX_REINTENTOS_AUTOMATICOS = 3;
let _reintentosConsecutivos = 0;

console.info('[API] Base activa', { API_BASE, esLocalhost: _esLocalhost });

async function fetchApi(path, options = {}) {
  const url = `${API_BASE}${path}`;
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), API_TIMEOUT_MS);
  try {
    const resp = await fetch(url, { ...options, signal: controller.signal });
    clearTimeout(timeoutId);
    return resp;
  } catch (err) {
    clearTimeout(timeoutId);
    const isTimeout = err?.name === 'AbortError';
    const detalle = isTimeout
      ? `Timeout (${API_TIMEOUT_MS}ms)`
      : (err && err.message ? err.message : String(err));
    const wrapped = isTimeout ? new Error(`Timeout (${API_TIMEOUT_MS}ms) en ${url}`) : err;
    // Mantener el shape `detalles` que consume `_resumenErrorConexion`.
    wrapped.detalles = [{ url, base: API_BASE, detalle }];
    console.warn('[API] Error de conexión', { url, detalle });
    throw wrapped;
  }
}

// ── Estado global de filtros y paginación ──────────────────────────────────
const PREFS_KEY = 'prefs_contrataoplanta';
const FAV_KEY = 'fav_contrataoplanta';

// Lectura robusta de favoritos. Si el valor en localStorage está corrupto
// (escritura parcial, edición manual, bug previo), un JSON.parse crudo lanza
// SyntaxError. Antes algunas lecturas lo atrapaban y otras no: las que no,
// reventaban funciones centrales como renderCard → el listado completo salía
// vacío. Una sola fuente con try/catch evita esa inconsistencia.
function leerFavoritos() {
  try {
    const v = JSON.parse(localStorage.getItem(FAV_KEY) || '[]');
    return Array.isArray(v) ? v : [];
  } catch {
    return [];
  }
}

function cargarPrefs() {
  try { return JSON.parse(localStorage.getItem(PREFS_KEY) || '{}'); } catch { return {}; }
}
function guardarPrefs(prefs) {
  const actual = cargarPrefs();
  localStorage.setItem(PREFS_KEY, JSON.stringify({ ...actual, ...prefs }));
}

const _prefs = cargarPrefs();
const POR_PAGINA_CONFIG = {
  // Mantener paginación clásica: en un agregador con filtros intensivos es más
  // predecible para comparar ofertas entre páginas y no romper el contexto.
  compacta: { opciones: [20, 30, 50, 100], porDefecto: 30 },
  cards:    { opciones: [12, 20, 30, 50], porDefecto: 20 },
  grid:     { opciones: [9, 12, 18, 48], porDefecto: 12 },
};

// Contador de visitas + auto-cambio silencioso a "cierre" en la 3ª visita
// cuando el usuario aún no ha personalizado el orden.
_prefs.visitas = (_prefs.visitas || 0) + 1;
guardarPrefs({ visitas: _prefs.visitas });

function _ordenInicial(prefs) {
  if (prefs.orden_personalizado && prefs.orden) return prefs.orden;
  if ((prefs.visitas || 0) >= 3) return 'cierre';
  return prefs.orden || 'recientes';
}

const TIPOS_POR_DEFECTO = ['planta','contrata','honorarios','codigo_trabajo','otro','no_informa'];
const ORDEN_POR_DEFECTO = _ordenInicial(_prefs);

const estado = {
  pagina: 1,
  q: '',
  region: '',
  profesion: '',
  sector: '',
  tipos: [...TIPOS_POR_DEFECTO],
  cierra_pronto: false,
  nuevas: false,
  solo_con_correo: false,
  excluir_empleos_publicos: false,
  orden:        ORDEN_POR_DEFECTO,
  por_pagina:   _prefs.por_pagina || POR_PAGINA_CONFIG[_prefs.vista || 'cards']?.porDefecto || 20,
  vista:        (_prefs.vista === 'grid' ? 'cards' : _prefs.vista) || 'cards',
  institucion_id: null,       // compat: primer ID o null
  instituciones: [],          // [{id, nombre}, ...] — multi-select
  nivel: '',
  renta_min: null,
  renta_max: null,
  ciudad: '',
  comunas: [],
  vista_listado: 'vigentes',
};
const ORDEN_SHARE_DEFAULT = 'recientes';
let _ofertasPorId = new Map();
let _comunasCatalogo = [];
let _comunasPanelAbierto = false;
let _comunasDraft = [];

function getConfigPorPagina(vista = estado.vista) {
  return POR_PAGINA_CONFIG[vista] || POR_PAGINA_CONFIG.cards;
}

function syncSelectPorPagina(opts = {}) {
  const { resetPagina = false, recargar = false } = opts;
  const sel = document.getElementById('ctrl-por-pagina');
  if (!sel) return;
  const cfg = getConfigPorPagina(estado.vista);
  const guardadoPorVista = (cargarPrefs().por_pagina_por_vista || {})[estado.vista];
  const fallback = cfg.porDefecto;
  const anterior = Number(estado.por_pagina) || fallback;
  const siguiente = cfg.opciones.includes(anterior)
    ? anterior
    : (cfg.opciones.includes(Number(guardadoPorVista)) ? Number(guardadoPorVista) : fallback);

  sel.innerHTML = cfg.opciones
    .map((n) => `<option value="${n}">${n} por página</option>`)
    .join('');
  sel.value = String(siguiente);
  if (siguiente !== anterior) estado.por_pagina = siguiente;
  if (resetPagina) estado.pagina = 1;
  if (recargar) cargarOfertas();
}

let _debounceTimer = null;
function debounceBuscar(ms = 400) {
  clearTimeout(_debounceTimer);
  _debounceTimer = setTimeout(buscar, ms);
}

function comunaNormalizada(valor) {
  return String(valor || '')
    .trim()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase();
}

function resumenComunasSeleccionadas(comunas = []) {
  if (!Array.isArray(comunas) || comunas.length === 0) return 'Seleccionar comunas';
  if (comunas.length === 1) return comunas[0];
  if (comunas.length === 2) return `${comunas[0]}, ${comunas[1]}`;
  return `${comunas[0]}, ${comunas[1]} +${comunas.length - 2}`;
}

// ── Mapas de tipo de contrato a clase CSS + etiqueta legible ─────────────
const TIPO_CSS = {
  planta:         'badge-planta',
  contrata:       'badge-contrata',
  honorarios:     'badge-honorarios',
  codigo_trabajo: 'badge-codigo',
  reemplazo:      'badge-otro',
  otro:           'badge-otro',
  no_informa:     'badge-sin-dato',
  sin_datos:      'badge-sin-dato',
};

const TIPO_LABEL = {
  planta:         'Planta',
  contrata:       'Contrata',
  honorarios:     'Honorarios',
  codigo_trabajo: 'Código del Trabajo',
  reemplazo:      'Reemplazo',
  otro:           'Otro',
  no_informa:     'No informa',
  sin_datos:      'Sin datos',
};

function tipoClaveNormalizada(valor) {
  if (valor == null) return 'sin_datos';
  const s = String(valor).trim();
  if (!s) return 'sin_datos';
  const key = s.toLowerCase()
    .normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-z0-9\s]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  if (!key) return 'sin_datos';
  if (key.includes('planta')) return 'planta';
  if (key.includes('contrata')) return 'contrata';
  if (key.includes('honorario')) return 'honorarios';
  if (key.includes('codigo') && key.includes('trabajo')) return 'codigo_trabajo';
  if (key.includes('reemplazo') || key.includes('suplencia')) return 'reemplazo';
  if (key.includes('no informa') || key.includes('no especifica') || key.includes('sin especificar')) return 'no_informa';
  if (key.includes('otro')) return 'otro';
  return 'otro';
}

function tipoEtiqueta(valorBruto) {
  const clave = tipoClaveNormalizada(valorBruto);
  // "sin_datos"/"no_informa" = calidad jurídica NO especificada en el aviso →
  // etiqueta vacía para que el front OCULTE el badge/campo, en vez de mostrar
  // "Sin datos" (que se leía como si fuera un dato real).
  if (clave === 'sin_datos' || clave === 'no_informa') return '';
  return TIPO_LABEL[clave] || (valorBruto || '');
}

function tipoClase(valorBruto) {
  return TIPO_CSS[tipoClaveNormalizada(valorBruto)] || 'badge-otro';
}

const ICONOS_SECTOR = {
  'Municipal':            '🏛️',
  'Salud Pública':        '🏥',
  'Ejecutivo Central':    '🏢',
  'Educación Superior':   '🎓',
  'Judicial':             '⚖️',
  'Gobierno Regional':    '🗺️',
  'FF.AA. y Orden':       '🛡️',
  'Empresa del Estado':   '🏦',
  'Autónomo/Regulador':   '📋',
  'Legislativo':          '📜',
};

// ── Escape helpers ────────────────────────────────────────────────────────
function escAttr(s) {
  return (s || '')
    .replace(/&/g,'&amp;')
    .replace(/"/g,'&quot;')
    .replace(/'/g,'&#39;')
    .replace(/</g,'&lt;')
    .replace(/>/g,'&gt;');
}
function escHtml(s) {
  return (s || '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}
function sanitizeHighlightHtml(s) {
  const raw = String(s || '');
  const escaped = escHtml(raw);
  return escaped.replace(/&lt;(\/?)mark&gt;/gi, '<$1mark>');
}

const CARGO_SIGLAS_MAYUS = new Set([
  'rrhh','tic','ti','qa','ux','ui','it','pm','api','sql','sap','erp','crm','bi','seo','sem',
  'upc','uci','sapu','aps',
  // Instituciones y grados frecuentes en títulos del sector público.
  'slep','cmsc','sence','minsal','mineduc','minvu','mop','mma','mtt','segpres',
  'cft','ip','dgac','conaf','sernac','sernapesca','sernatur','sernam',
  'indap','inia','corfo','fosis','sii','srcei','sag','sml','senama','senapred',
  'ffaa','pdi','gope','dmc','dom','dideco','daem','dgac','oirs','asistente',
  'eus','esu','eur','icp','etcp','hep',
  // Números romanos (rangos usados en grados y niveles jerárquicos).
  'ii','iii','iv','v','vi','vii','viii','ix','x'
]);

// Siglas con puntos entre letras que deben mostrarse siempre en mayúsculas,
// independientemente de cómo vengan en la fuente. Ej: "e.u.S." → "E.U.S."
const CARGO_SIGLAS_PUNTEADAS = /\b(?:[A-Za-z]\.){2,}(?:[A-Za-z]\.?)?/g;

// Acrónimos a forzar en mayúsculas incluso en títulos con capitalización
// mixta (no sólo en los "gritados"). Complementa CARGO_SIGLAS_MAYUS para
// casos como "Técnico de Auditoría — SLEP Los Libertadores".
const CARGO_ACRONIMOS_FORZADOS = /\b(?:SLEP|CMSC|SENCE|MINSAL|MINEDUC|MINVU|SEGPRES|CFT|DGAC|CONAF|CORFO|FOSIS|SII|SRCEI|SAG|SML|SENAMA|SENAPRED|FFAA|PDI|DAEM|DIDECO|DOM|OIRS|IP|UCI|UPC|SAPU|APS|EUS|ESU|RRHH|TIC|ERP|CRM|API|SQL)\b/gi;

const CARGO_PROPIOS = new Map([
  ['chile', 'Chile'],
  ['santiago', 'Santiago'],
  ['valparaiso', 'Valparaíso'],
  ['biobio', 'Biobío'],
  ['araucania', 'Araucanía'],
  ['o\'higgins', "O'Higgins"],
  ['nuble', 'Ñuble'],
  ['magallanes', 'Magallanes'],
  ['aysen', 'Aysén'],
  ['tarapaca', 'Tarapacá'],
  ['antofagasta', 'Antofagasta'],
  ['coquimbo', 'Coquimbo'],
  ['maule', 'Maule'],
  ['los', 'Los'],
  ['rios', 'Ríos'],
  ['lagos', 'Lagos'],
  ['excel', 'Excel'],
  ['python', 'Python'],
  ['java', 'Java'],
  ['javascript', 'JavaScript'],
  ['typescript', 'TypeScript'],
  ['react', 'React'],
  ['node', 'Node'],
  ['aws', 'AWS'],
  ['power', 'Power'],
  ['office', 'Office']
]);

const CARGO_STOPWORDS = new Set(['de','del','la','las','el','los','y','e','en','para','con','por','al','a','o','u','sin']);
const CARGO_ACENTOS = new Map([
  ['tecnico', 'técnico'],
  ['tecnica', 'técnica'],
  ['administracion', 'administración'],
  ['organizacion', 'organización'],
  ['enfermeria', 'enfermería'],
  ['campana', 'campaña'],
  ['imagenologia', 'imagenología'],
  ['farmacia', 'farmacia'],
  ['gestion', 'gestión'],
  ['publica', 'pública'],
  ['analisis', 'análisis'],
  ['clinica', 'clínica'],
  ['logistica', 'logística'],
  ['academica', 'académica'],
  ['programacion', 'programación']
]);

function _capitalizarPrimera(s) {
  return s ? s.charAt(0).toLocaleUpperCase('es-CL') + s.slice(1) : '';
}

function _normalizarTokenCargo(token, idx) {
  const limpio = String(token || '');
  const base = limpio.toLocaleLowerCase('es-CL').normalize('NFD').replace(/[\u0300-\u036f]/g, '');
  if (!base) return limpio;
  if (CARGO_SIGLAS_MAYUS.has(base)) return limpio.toUpperCase();
  if (CARGO_PROPIOS.has(base)) return CARGO_PROPIOS.get(base);

  let palabra = limpio.toLocaleLowerCase('es-CL');
  if (CARGO_ACENTOS.has(base)) palabra = CARGO_ACENTOS.get(base);
  if (idx > 0 && CARGO_STOPWORDS.has(base)) return palabra;
  return _capitalizarPrimera(palabra);
}

function _limpiarPrefijosCargo(txt) {
  let s = txt;

  // Elimina prefijos tipo código de concurso: 006AP-26, 011-26, COD-123, etc.
  s = s.replace(/^\s*(?:c[oó]d(?:igo)?[:\s-]*)?(?:[a-z]{0,4}\d{1,5}[a-z]{0,4}(?:[-/]\d{1,5}[a-z]{0,4})+|\d{1,5}[a-z]{0,4}(?:[-/]\d{1,5}[a-z]{0,4})+)\s+/i, '');
  s = s.replace(/^\s*\d{1,3}\s+(?=[a-záéíóúüñ])/i, '');

  // Elimina cantidades no informativas: "2 cargos", "1 vacante", etc.
  s = s.replace(/\b\d+\s*(?:cargos?|vacantes?|cupos?|plazas?)\b/gi, '');
  s = s.replace(/^\s*(?:cargos?|vacantes?|cupos?|plazas?)\b[:\s-]*/i, '');

  // Limpieza de separadores residuales.
  s = s.replace(/^[\s:;,.–—-]+/, '').replace(/\s{2,}/g, ' ').trim();
  return s;
}

function _aplicarAcronimosForzados(texto) {
  if (!texto) return texto;
  let out = texto.replace(CARGO_SIGLAS_PUNTEADAS, (m) => m.toUpperCase());
  out = out.replace(CARGO_ACRONIMOS_FORZADOS, (m) => m.toUpperCase());
  return out;
}

function _sanitizarPuntuacion(texto) {
  if (!texto) return texto;
  // "palabra ," o "palabra  ," → "palabra,"  (coma/punto/; antes debe ir
  // pegado a la palabra anterior, nunca con espacio que lo preceda).
  let out = texto.replace(/\s+([,;:!?])/g, '$1');
  // "palabra,palabra" → "palabra, palabra" (asegura espacio después).
  out = out.replace(/([,;:])(?=[^\s\d])/g, '$1 ');
  // Colapsa espacios múltiples residuales.
  out = out.replace(/[ \t]{2,}/g, ' ').trim();
  return out;
}

function normalizarTituloOferta(cargo) {
  const original = String(cargo || '');
  const sinPrefijos = _limpiarPrefijosCargo(original);
  if (!sinPrefijos) return '';

  const letras = sinPrefijos.replace(/[^A-Za-zÁÉÍÓÚÜÑáéíóúüñ]/g, '');
  const mayus = (letras.match(/[A-ZÁÉÍÓÚÜÑ]/g) || []).length;
  const minus = (letras.match(/[a-záéíóúüñ]/g) || []).length;
  const pareceGritado = mayus > 0 && (minus === 0 || mayus / Math.max(1, minus) > 3);

  let resultado;
  if (!pareceGritado) {
    resultado = _capitalizarPrimera(sinPrefijos.replace(/\s{2,}/g, ' ').trim());
  } else {
    const tokens = sinPrefijos.split(/(\s+|[-/(),.:;])/g).filter(Boolean);
    let idxPalabra = 0;
    const normalizado = tokens.map((t) => {
      if (/^\s+$/.test(t) || /^[-/(),.:;]$/.test(t)) return t;
      const token = _normalizarTokenCargo(t, idxPalabra);
      idxPalabra += 1;
      return token;
    }).join('');
    resultado = _capitalizarPrimera(normalizado.replace(/\s{2,}/g, ' ').trim());
  }

  resultado = _aplicarAcronimosForzados(resultado);
  resultado = _sanitizarPuntuacion(resultado);
  return resultado;
}

// Formato de texto libre (descripción / requisitos) a HTML estructurado.
// La lógica vive en rich-text.js y se expone como window.formatRichText.

function isValidHttpUrl(url) {
  if (!url || typeof url !== 'string') return false;
  try {
    const parsed = new URL(url);
    return parsed.protocol === 'http:' || parsed.protocol === 'https:';
  } catch {
    return false;
  }
}

function isIsoDate(iso) {
  if (!iso || typeof iso !== 'string') return false;
  if (!/^\d{4}-\d{2}-\d{2}$/.test(iso)) return false;
  const d = new Date(`${iso}T00:00:00Z`);
  return !Number.isNaN(d.getTime()) && d.toISOString().slice(0, 10) === iso;
}

function jsonLdScript(payload) {
  return `<script type="application/ld+json">${JSON.stringify(payload).replace(/</g, '\\u003c')}<\/script>`;
}

function buildJobPostingJsonLd(oferta) {
  const titulo = (oferta?.cargo || '').trim();
  const institucion = (oferta?.institucion || '').trim();
  const fechaValida = isIsoDate(oferta?.fecha_cierre) ? oferta.fecha_cierre : null;
  const region = (oferta?.region || '').trim();
  const ciudad = ciudadValida(oferta?.ciudad || '', institucion).trim();
  const urlOficial = (oferta?.url_oferta || '').trim();

  const errores = [];
  if (!titulo) errores.push('cargo');
  if (!institucion) errores.push('institucion');
  if (!fechaValida) errores.push('fecha_cierre (YYYY-MM-DD)');
  if (!region && !ciudad) errores.push('ubicacion');
  if (!isValidHttpUrl(urlOficial)) errores.push('url_oferta');
  if (errores.length) return { valido: false, markup: '', errores };

  const location = {
    "@type": "Place",
    "address": {
      "@type": "PostalAddress",
      "addressCountry": "CL",
      ...(ciudad ? { "addressLocality": ciudad } : {}),
      ...(region ? { "addressRegion": region } : {})
    }
  };

  const payload = {
    "@context": "https://schema.org",
    "@type": "JobPosting",
    "title": titulo,
    "hiringOrganization": {
      "@type": "Organization",
      "name": institucion
    },
    "jobLocation": [location],
    "validThrough": `${fechaValida}T23:59:59-04:00`,
    "datePosted": isIsoDate(oferta?.fecha_publicacion) ? oferta.fecha_publicacion : fechaValida,
    "url": urlOficial
  };

  if (typeof oferta?.renta_bruta_min === 'number' && oferta.renta_bruta_min > 0) {
    payload.baseSalary = {
      "@type": "MonetaryAmount",
      "currency": "CLP",
      "value": {
        "@type": "QuantitativeValue",
        "value": oferta.renta_bruta_min,
        "unitText": "MONTH"
      }
    };
  }

  if (oferta?.jornada) payload.workHours = oferta.jornada;
  // Mapeo conservador al vocabulario schema.org (mismo criterio que el SSR
  // en api/services/seo.py). Se normaliza por substring/categoría —no por
  // clave exacta— porque el dato puede venir con calificativos o etiquetas
  // combinadas ("Honorarios (suma alzada)", "Código del Trabajo (Reemplazo)").
  // El sector público es jornada completa salvo honorarios/reemplazos: ante
  // un tipo desconocido o vacío usamos FULL_TIME como default para no omitir
  // employmentType (warning de Search Console).
  const _tipo = (oferta?.tipo_contrato || '').toLowerCase();
  const _jornada = (oferta?.jornada || '').toLowerCase();
  let _esPartTime = ['part time', 'part-time', 'parcial', 'media jornada', 'por hora']
    .some(s => _tipo.includes(s) || _jornada.includes(s));
  // Jornadas con horas semanales numéricas ("22 hrs / semana"): bajo la
  // jornada legal completa chilena (44 hrs) ⇒ part-time.
  if (!_esPartTime) {
    const _mh = _jornada.match(/(\d{1,2})\s*(?:hrs?\.?|horas?)\s*\/?\s*semanal?/);
    if (_mh && +_mh[1] > 0 && +_mh[1] < 44) _esPartTime = true;
  }
  let _empType = 'FULL_TIME';
  if (_tipo.includes('honorario')) _empType = 'CONTRACTOR';
  else if (['reemplazo', 'suplencia', 'plazo fijo', 'plazo definido', 'transitori'].some(s => _tipo.includes(s))) _empType = 'TEMPORARY';
  else if (_tipo.includes('practica') || _tipo.includes('práctica') || _tipo.includes('pasant')) _empType = 'INTERN';
  else if (_esPartTime) _empType = 'PART_TIME';
  payload.employmentType = _empType;
  if (oferta?.descripcion) payload.description = oferta.descripcion;

  return { valido: true, markup: jsonLdScript(payload), errores: [] };
}

// ── Validación de URL (http/https, parseable, no vacía) ───────────────────
const esUrlValida = (typeof isValidHttpUrl === 'function')
  ? isValidHttpUrl
  : function (u) {
      if (!u || typeof u !== 'string') return false;
      const s = u.trim();
      if (!s || s === '#' || s.toLowerCase().startsWith('javascript:')) return false;
      try {
        const url = new URL(s);
        return url.protocol === 'http:' || url.protocol === 'https:';
      } catch {
        return false;
      }
    };

// ── Botón "Bases oficiales": se muestra si hay un enlace de bases utilizable ──
// Regla: url_bases presente, distinta de url_oferta y NO marcada como rota por
// el backend (false). Si aún no se comprobó (null) — validate_offer_urls no
// corre tras cada scrape — se acepta con validación de formato en cliente, en
// vez de ocultar un enlace legítimo hasta que pase el job. Coherente con el
// botón Postular, que ya usa url_bases bajo esta misma laxitud. Sólo se oculta
// si el backend confirmó que el enlace está roto (false).
function esPortadaEmpleosPublicos(valor) {
  try {
    const url = new URL(valor);
    return ['www.empleospublicos.cl', 'empleospublicos.cl'].includes(url.hostname)
      && !url.search
      && ['/', '/index.aspx'].includes(url.pathname.toLowerCase());
  } catch {
    return false;
  }
}

function basesMostrable(oferta) {
  return !!oferta.url_bases
    && !esPortadaEmpleosPublicos(oferta.url_bases)
    && oferta.url_bases !== oferta.url_oferta
    && oferta.url_bases_valida !== false
    && (oferta.url_bases_valida === true || esUrlValida(oferta.url_bases));
}

function renderBtnBases(oferta) {
  if (!basesMostrable(oferta)) return '';
  return `<button class="btn-ver" type="button" data-action="abrir-visor-bases" data-stop-propagation="true" data-oferta-id="${Number(oferta.id) || 0}">Bases oficiales</button>`;
}

// ── ¿La oferta tiene una URL de postulación utilizable? ─────────────────
function ofertaPostulable(oferta) {
  const flag = oferta.url_oferta_valida;
  if (flag === false) return false;
  if (flag === true)  return true;
  return esUrlValida(oferta.url_oferta);
}

// ── Utilidades de formato ──────────────────────────────────────────────────
// La renta que se informa debe ser BRUTA. Cuando la fuente solo publica la
// LÍQUIDA hay que señalarlo para no inducir a error (la líquida es menor).
// Por eso solo se anexa la marca " líquida"; el caso bruto se asume por defecto.
function rentaTipoSufijo(tipo) {
  return (tipo || '').toLowerCase() === 'liquida' ? ' líquida' : '';
}

function formatRenta(min, max, grado, tipo) {
  // `min > 0`: 0 no es una renta válida (dato faltante o mal scrapeado), y el
  // `if (min)` anterior lo trataba como ausente — además ignoraba el caso de
  // ofertas que sólo publican el techo (max sin min).
  const tieneMin = min != null && min > 0;
  const tieneMax = max != null && max > 0;
  const suf = rentaTipoSufijo(tipo);
  if (tieneMin) {
    const minF = '$' + min.toLocaleString('es-CL');
    if (tieneMax && max !== min) return minF + ' – $' + max.toLocaleString('es-CL') + suf;
    return minF + suf;
  }
  if (tieneMax) return 'Hasta $' + max.toLocaleString('es-CL') + suf;
  // `grado` (grado EUS) es scrapeado; el resultado se inyecta con innerHTML en
  // la tarjeta, así que se escapa. El resto de ramas son montos numéricos.
  if (grado) return 'Grado ' + escHtml(String(grado)) + ' EUS';
  return null;
}

// Versión HTML para la vista compacta: muestra min/max en dos líneas
// cuando hay rango, para evitar truncar valores largos en columnas angostas.
function formatRentaRow(min, max, grado, tipo) {
  const tieneMin = min != null && min > 0;
  const tieneMax = max != null && max > 0;
  const sufHtml = rentaTipoSufijo(tipo)
    ? `<span class="renta-tipo-liquida">líquida</span>`
    : '';
  if (tieneMin) {
    const minF = '$' + min.toLocaleString('es-CL');
    if (tieneMax && max !== min) {
      const maxF = '$' + max.toLocaleString('es-CL');
      return `<span class="renta-principal">${minF}</span><span class="renta-rango">hasta ${maxF}</span>${sufHtml}`;
    }
    return `<span class="renta-principal">${minF}</span>${sufHtml}`;
  }
  if (tieneMax) return `<span class="renta-principal">hasta $${max.toLocaleString('es-CL')}</span>${sufHtml}`;
  if (grado) return `<span class="renta-principal" style="font-size:11.5px">Grado ${escHtml(String(grado))} EUS</span>`;
  return null;
}

function formatFecha(iso) {
  if (!iso) return null;
  const d = new Date(iso + 'T00:00:00');
  return d.toLocaleDateString('es-CL', { day: 'numeric', month: 'long', year: 'numeric' });
}

// ── Días transcurridos desde una fecha ISO (YYYY-MM-DD o ISO datetime) ────
function diasDesdeHoy(iso) {
  if (!iso) return null;
  try {
    const fecha = new Date(String(iso).length <= 10 ? iso + 'T00:00:00' : iso);
    if (isNaN(fecha.getTime())) return null;
    const hoy = new Date();
    const msDia = 86400000;
    const d0 = Date.UTC(hoy.getFullYear(), hoy.getMonth(), hoy.getDate());
    const d1 = Date.UTC(fecha.getFullYear(), fecha.getMonth(), fecha.getDate());
    return Math.max(0, Math.round((d0 - d1) / msDia));
  } catch { return null; }
}

// ── Texto "hace X días" a partir de fecha_publicacion o primera detección ──
// detectada_en es la PRIMERA vez que el scraper vio la oferta; fecha_scraped
// se refresca en cada re-scrapeo y hacía que ofertas viejas parecieran nuevas.
function frescuraTexto(oferta) {
  const iso = oferta?.fecha_publicacion || oferta?.detectada_en || oferta?.fecha_scraped || null;
  const d = diasDesdeHoy(iso);
  if (d === null || d > 30) return null;
  if (d <= 2) return `✨ Nueva · hace ${d === 0 ? 'menos de 1 día' : d === 1 ? '1 día' : `${d} días`}`;
  return d === 1 ? 'Publicada hace 1 día' : `Publicada hace ${d} días`;
}

// ── Sugerencias populares para el estado vacío ────────────────────────────
const BUSQUEDAS_POPULARES = [
  { label: 'Psicólogo · RM',        q: 'psicólogo', region: 'Metropolitana de Santiago' },
  { label: 'Contador',              q: 'contador' },
  { label: 'Enfermero · Salud',     q: 'enfermero', sector: 'Salud Pública' },
  { label: 'Profesor',              q: 'profesor' },
  { label: 'Ingeniero · Ejecutivo', q: 'ingeniero', sector: 'Ejecutivo Central' },
];

function parseLocalDate(value) {
  if (!value) return null;
  const text = String(value).trim();
  if (!text) return null;
  if (/^\d{4}-\d{2}-\d{2}$/.test(text)) {
    const [y,m,d] = text.split('-').map(Number);
    return new Date(y, m - 1, d);
  }
  const parsed = new Date(text);
  if (Number.isNaN(parsed.getTime())) return null;
  return new Date(parsed.getFullYear(), parsed.getMonth(), parsed.getDate());
}

function getOfertaEstado(oferta) {
  if (!oferta) return { key: 'unknown', dias: null };
  // Fuente de verdad: el estado que calcula el backend (OFFER_STATUS_SQL),
  // ya evaluado en hora de Chile. Recalcular acá con `new Date()` del
  // navegador divergía del backend cerca del cambio de día UTC y hacía que
  // el contador (data.total del backend) y la lista (filtrada en JS) no
  // cuadraran — páginas con menos tarjetas de las contadas, o vacías con
  // contador positivo. Sólo recalculamos por fecha si el backend no mandó
  // estado (p.ej. favoritos guardados en localStorage de versiones viejas).
  const ESTADOS_VALIDOS = ['closed', 'active', 'closing_today', 'upcoming'];
  if (oferta.estado && ESTADOS_VALIDOS.includes(oferta.estado)) {
    const dias = oferta.dias_restantes ?? null;
    return { key: oferta.estado, dias };
  }
  const hoy = new Date();
  const hoyLocal = new Date(hoy.getFullYear(), hoy.getMonth(), hoy.getDate());
  const inicio = parseLocalDate(oferta.fecha_inicio);
  const cierre = parseLocalDate(oferta.fecha_cierre);
  if (inicio && inicio > hoyLocal) return { key: 'upcoming', dias: Math.round((inicio - hoyLocal) / 86400000) };
  if (cierre) {
    const dias = Math.round((cierre - hoyLocal) / 86400000);
    if (dias < 0) return { key: 'closed', dias };
    if (dias === 0) return { key: 'closing_today', dias };
    return { key: 'active', dias };
  }
  return { key: 'active', dias: oferta.dias_restantes ?? null };
}

function plazoInfo(oferta) {
  const estadoOferta = getOfertaEstado(oferta);
  const dias = estadoOferta.dias;
  if (estadoOferta.key === 'closed') return { clase: 'status-closed', texto: 'Finalizada', color: 'var(--texto2)' };
  if (estadoOferta.key === 'closing_today') return { clase: 'status-closing-today', texto: 'Cierra hoy', color: 'var(--naran)' };
  if (estadoOferta.key === 'upcoming') return { clase: 'status-upcoming', texto: 'Próximamente', color: 'var(--cielo)' };
  if (dias === null || dias === undefined) return { clase: 'status-active', texto: 'Disponible', color: 'var(--verde)' };
  if (dias === 1) return { clase: 'status-closing-today', texto: 'Cierra mañana', color: 'var(--naran)' };
  if (dias <= 5) return { clase: 'status-closing-today', texto: `Cierra en ${dias} ${dias === 1 ? 'día' : 'días'}`, color: 'var(--naran)' };
  return { clase: 'status-active', texto: `${dias} ${dias === 1 ? 'día disponible' : 'días disponibles'}`, color: 'var(--verde)' };
}

// ── Logos institucionales (dominio oficial + proveedores de respaldo) ─────
const PORTALES_EMPLEO = new Set([
  'empleospublicos.cl','trabajando.com','trabajando.cl','hiringroom.com',
  'buk.cl','chileatiende.cl','empleos.gob.cl','postulaciones.cl',
  'sistemadeconcursos.cl','mitrabajodigno.cl','ucampus.net',
]);

function esDominioPortal(dominio) {
  if (!dominio) return false;
  const d = dominio.toLowerCase().replace(/^www\./, '');
  for (const portal of PORTALES_EMPLEO) {
    if (d === portal || d.endsWith('.' + portal)) return true;
  }
  return false;
}

// Catálogo curado de fallback cuando el backend no provee institucion_sitio_web
// y no podemos inferir el dominio desde url_oferta (p. ej. oferta intermediada
// por empleospublicos.cl). La clave se compara contra el nombre normalizado.
const DOMINIOS_INSTITUCIONALES_REFERENCIA = [
  ['ministerio de salud', 'minsal.cl'],
  ['ministerio de educacion', 'mineduc.cl'],
  ['ministerio de hacienda', 'hacienda.cl'],
  ['ministerio del interior', 'interior.gob.cl'],
  ['ministerio de relaciones exteriores', 'minrel.gob.cl'],
  ['ministerio de defensa', 'defensa.cl'],
  ['ministerio de justicia', 'minjusticia.gob.cl'],
  ['ministerio de obras publicas', 'mop.gob.cl'],
  ['ministerio de vivienda', 'minvu.cl'],
  ['ministerio de transportes', 'mtt.gob.cl'],
  ['ministerio de agricultura', 'minagri.gob.cl'],
  ['ministerio de mineria', 'minmineria.cl'],
  ['ministerio de energia', 'energia.gob.cl'],
  ['ministerio de medio ambiente', 'mma.gob.cl'],
  ['ministerio de economia', 'economia.gob.cl'],
  ['ministerio de desarrollo social', 'desarrollosocialyfamilia.gob.cl'],
  ['ministerio de la mujer', 'minmujeryeg.gob.cl'],
  ['ministerio de cultura', 'cultura.gob.cl'],
  ['ministerio del deporte', 'mindep.cl'],
  ['ministerio de ciencia', 'minciencia.gob.cl'],
  ['ministerio del trabajo', 'mintrab.gob.cl'],
  ['servicio de salud metropolitano', 'redsalud.gob.cl'],
  ['subsecretaria de salud', 'minsal.cl'],
  ['poder judicial', 'pjud.cl'],
  ['fiscalia', 'fiscaliadechile.cl'],
  ['contraloria general de la republica', 'contraloria.cl'],
  ['superintendencia de pensiones', 'spensiones.cl'],
  ['superintendencia de salud', 'supersalud.gob.cl'],
  ['superintendencia de educacion', 'supereduc.cl'],
  ['superintendencia de valores', 'cmfchile.cl'],
  ['comision para el mercado financiero', 'cmfchile.cl'],
  ['servicio de impuestos internos', 'sii.cl'],
  ['tesoreria general de la republica', 'tesoreria.cl'],
  ['direccion del trabajo', 'dt.gob.cl'],
  ['direccion de compras', 'chilecompra.cl'],
  ['junji', 'junji.cl'],
  ['fundacion integra', 'integra.cl'],
  ['junta nacional de jardines', 'junji.cl'],
  ['junta nacional de auxilio escolar', 'junaeb.cl'],
  ['carabineros de chile', 'carabineros.cl'],
  ['policia de investigaciones', 'investigaciones.cl'],
  ['gendarmeria de chile', 'gendarmeria.gob.cl'],
  ['servicio nacional de aduanas', 'aduana.cl'],
  ['servicio agricola y ganadero', 'sag.gob.cl'],
  ['corporacion nacional forestal', 'conaf.cl'],
  ['instituto nacional de estadisticas', 'ine.cl'],
  ['instituto de previsión social', 'ips.gob.cl'],
  ['instituto de seguridad laboral', 'isl.gob.cl'],
  ['sercotec', 'sercotec.cl'],
  ['corfo', 'corfo.cl'],
  ['sence', 'sence.cl'],
  ['conadi', 'conadi.gob.cl'],
  ['sernac', 'sernac.cl'],
  ['sernapesca', 'sernapesca.cl'],
  ['sernatur', 'sernatur.cl'],
  ['sernameg', 'sernameg.gob.cl'],
  ['dipres', 'dipres.gob.cl'],
  ['cgr', 'contraloria.cl'],
  ['municipalidad de santiago', 'municipalidaddesantiago.cl'],
  ['municipalidad de puente alto', 'mpuentealto.cl'],
  ['municipalidad de maipu', 'maipu.cl'],
  ['municipalidad de la florida', 'laflorida.cl'],
  ['municipalidad de las condes', 'lascondes.cl'],
  ['municipalidad de providencia', 'providencia.cl'],
  ['municipalidad de vitacura', 'vitacura.cl'],
  ['municipalidad de nunoa', 'nunoa.cl'],
  ['municipalidad de la reina', 'lareina.cl'],
  ['municipalidad de penalolen', 'penalolen.cl'],
  ['municipalidad de san bernardo', 'sanbernardo.cl'],
  ['municipalidad de concepcion', 'concepcion.cl'],
  ['municipalidad de valparaiso', 'munivalparaiso.cl'],
  ['municipalidad de vina del mar', 'munivina.cl'],
  ['municipalidad de temuco', 'temuco.cl'],
  ['municipalidad de antofagasta', 'municipalidadantofagasta.cl'],
  ['municipalidad de la serena', 'laserena.cl'],
  ['municipalidad de iquique', 'municipioiquique.cl'],
  ['municipalidad de arica', 'municipalidadarica.cl'],
  ['hospital clinico', 'redsalud.gob.cl'],
  ['servicio de salud', 'redsalud.gob.cl'],
  // Empresas del Estado y autónomos
  ['codelco', 'codelco.cl'],
  ['corporacion nacional del cobre', 'codelco.cl'],
  ['bancoestado', 'bancoestado.cl'],
  ['banco estado', 'bancoestado.cl'],
  ['banco del estado', 'bancoestado.cl'],
  ['enap', 'enap.cl'],
  ['empresa nacional del petroleo', 'enap.cl'],
  ['metro de santiago', 'metro.cl'],
  ['empresa de los ferrocarriles', 'efe.cl'],
  ['ferrocarriles del estado', 'efe.cl'],
  ['banco central', 'bcentral.cl'],
  ['television nacional', 'tvn.cl'],
  ['correos de chile', 'correos.cl'],
  ['empresa de correos', 'correos.cl'],
  ['fonasa', 'fonasa.cl'],
  ['fondo nacional de salud', 'fonasa.cl'],
  // Servicios y superintendencias
  ['subtel', 'subtel.gob.cl'],
  ['subsecretaria de telecomunicaciones', 'subtel.gob.cl'],
  ['indap', 'indap.gob.cl'],
  ['instituto de desarrollo agropecuario', 'indap.gob.cl'],
  ['servel', 'servel.cl'],
  ['servicio electoral', 'servel.cl'],
  ['suseso', 'suseso.cl'],
  ['superintendencia de seguridad social', 'suseso.cl'],
  ['injuv', 'injuv.gob.cl'],
  ['instituto nacional de la juventud', 'injuv.gob.cl'],
  ['senama', 'senama.gob.cl'],
  ['servicio nacional del adulto mayor', 'senama.gob.cl'],
  ['senadis', 'senadis.gob.cl'],
  ['servicio nacional de la discapacidad', 'senadis.gob.cl'],
  ['senda', 'senda.gob.cl'],
  ['sename', 'sename.cl'],
  ['servicio nacional de menores', 'sename.cl'],
  ['mejor ninez', 'mejorninez.cl'],
  ['proteccion especializada a la ninez', 'mejorninez.cl'],
  ['reinsercion social juvenil', 'reinsercionjuvenil.gob.cl'],
  ['sernageomin', 'sernageomin.cl'],
  ['dgac', 'dgac.gob.cl'],
  ['direccion general de aeronautica', 'dgac.gob.cl'],
  ['direccion general de aguas', 'dga.gob.cl'],
  ['comision nacional de riego', 'cnr.gob.cl'],
  ['serviu', 'minvu.cl'],
  ['instituto nacional de deportes', 'ind.cl'],
  ['instituto nacional de derechos humanos', 'indh.cl'],
  ['instituto de salud publica', 'ispch.gob.cl'],
  ['instituto antartico', 'inach.cl'],
  ['instituto forestal', 'infor.cl'],
  ['instituto de investigaciones agropecuarias', 'inia.cl'],
  ['instituto nacional de propiedad industrial', 'inapi.cl'],
  // Agencias y comisiones
  ['agencia de calidad de la educacion', 'agenciaeducacion.cl'],
  ['agencia nacional de investigacion', 'anid.cl'],
  ['agencia nacional de ciberseguridad', 'anci.gob.cl'],
  ['comision chilena de energia nuclear', 'cchen.cl'],
  ['comision chilena del cobre', 'cochilco.cl'],
  ['comision nacional de energia', 'cne.cl'],
  ['comision nacional de acreditacion', 'cnachile.cl'],
  ['consejo de defensa del estado', 'cde.cl'],
  ['consejo nacional de television', 'cntv.cl'],
  ['consejo nacional de educacion', 'cned.cl'],
  ['consejo para la transparencia', 'cplt.cl'],
  ['chilevalora', 'chilevalora.cl'],
  ['prochile', 'prochile.cl'],
  // Legislativo y control
  ['biblioteca del congreso', 'bcn.cl'],
  ['camara de diputados', 'camara.cl'],
  ['senado', 'senado.cl'],
  ['tribunal constitucional', 'tribunalconstitucional.cl'],
  ['tribunal de defensa de la libre competencia', 'tdlc.cl'],
  ['tribunal ambiental', 'tribunalambiental.cl'],
  // Defensorías
  ['defensoria penal publica', 'dpp.cl'],
  ['defensoria de los derechos de la ninez', 'defensorianinez.cl'],
  ['defensoria del contribuyente', 'dedecon.cl'],
  // Servicios adicionales
  ['servicio medico legal', 'sml.gob.cl'],
  ['servicio nacional de migraciones', 'serviciomigraciones.cl'],
  ['servicio de evaluacion ambiental', 'sea.gob.cl'],
  ['servicio nacional del patrimonio cultural', 'patrimoniocultural.gob.cl'],
  ['servicio nacional de prevencion y respuesta ante desastres', 'senapred.cl'],
  ['servicio de biodiversidad', 'sbap.gob.cl'],
  ['servicio civil', 'serviciocivil.cl'],
  ['registro civil', 'registrocivil.cl'],
  ['fondo de solidaridad e inversion social', 'fosis.gob.cl'],
  ['fosis', 'fosis.gob.cl'],
  ['cenabast', 'cenabast.cl'],
  // Direcciones MOP
  ['direccion de vialidad', 'vialidad.cl'],
  ['direccion general del territorio maritimo', 'directemar.cl'],
  ['direccion general de relaciones economicas', 'direcon.gob.cl'],
  ['direccion general de movilizacion', 'dgmn.cl'],
  ['junta de aeronautica civil', 'jac.gob.cl'],
  ['oficina de estudios y politicas agrarias', 'odepa.gob.cl'],
  // FF.AA. y defensa
  ['ejercito de chile', 'ejercito.cl'],
  ['armada de chile', 'armada.cl'],
  ['fuerza aerea de chile', 'fach.mil.cl'],
  ['estado mayor conjunto', 'emco.mil.cl'],
  ['capredena', 'capredena.gob.cl'],
  // Empresas del Estado
  ['enami', 'enami.cl'],
  ['empresa nacional de mineria', 'enami.cl'],
  ['enaer', 'enaer.cl'],
  ['asmar', 'asmar.cl'],
  ['famae', 'famae.cl'],
  ['polla', 'polla.cl'],
  ['zofri', 'zofri.cl'],
  ['empresa portuaria valparaiso', 'puertovalparaiso.cl'],
  ['empresa portuaria san antonio', 'puertosanantonio.com'],
  // Secretarías generales
  ['secretaria general de gobierno', 'msgg.gob.cl'],
  ['secretaria general de la presidencia', 'minsegpres.gob.cl'],
  // Fundaciones
  ['fundacion prodemu', 'prodemu.cl'],
  ['parque metropolitano', 'parquemet.cl'],
  // Universidades estatales
  ['universidad de chile', 'uchile.cl'],
  ['universidad de santiago', 'usach.cl'],
  ['usach', 'usach.cl'],
  ['universidad de valparaiso', 'uv.cl'],
  ['universidad de concepcion', 'udec.cl'],
  ['universidad tecnica federico santa maria', 'usm.cl'],
  ['universidad de talca', 'utalca.cl'],
  ['universidad de la frontera', 'ufro.cl'],
  ['universidad austral', 'uach.cl'],
  ['universidad de antofagasta', 'uantof.cl'],
  ['universidad de la serena', 'userena.cl'],
  ['universidad del bio-bio', 'ubiobio.cl'],
  ['universidad de magallanes', 'umag.cl'],
  ['universidad de tarapaca', 'uta.cl'],
  ['universidad de atacama', 'uda.cl'],
  ['universidad de playa ancha', 'upla.cl'],
  ['universidad tecnologica metropolitana', 'utem.cl'],
  ['universidad metropolitana de ciencias de la educacion', 'umce.cl'],
  // Gobiernos Regionales
  ['gobierno regional de antofagasta', 'goreantofagasta.cl'],
  ['gobierno regional de arica', 'gorearicayparinacota.cl'],
  ['gobierno regional de atacama', 'goreatacama.cl'],
  ['gobierno regional de aysen', 'goreaysen.cl'],
  ['gobierno regional de biobio', 'gorebiobio.cl'],
  ['gobierno regional de coquimbo', 'gorecoquimbo.cl'],
  ['gobierno regional de la araucania', 'gorearaucania.cl'],
  ['gobierno regional de los lagos', 'goreloslagos.cl'],
  ['gobierno regional de los rios', 'goredelosrios.cl'],
  ['gobierno regional de magallanes', 'goremagallanes.cl'],
  ['gobierno regional de maule', 'goremaule.cl'],
  ['gobierno regional metropolitana', 'gobiernosantiago.cl'],
  ['gobierno regional de nuble', 'goredenuble.cl'],
  ['gobierno regional de ohiggins', 'goreohiggins.cl'],
  ['gobierno regional de tarapaca', 'goretarapaca.gov.cl'],
  ['gobierno regional de valparaiso', 'gobiernovalparaiso.cl'],
  // Hospitales
  ['hospital barros luco', 'hospitalbarrosluco.gob.cl'],
  ['hospital san borja arriaran', 'hcsba.cl'],
  ['hospital calvo mackenna', 'calvomackenna.cl'],
  ['hospital militar', 'hospitalmilitar.cl'],
  ['hospital roberto del rio', 'hrrio.cl'],
  ['hospital san juan de dios', 'hsjd.redsalud.gob.cl'],
  ['hospital sotero del rio', 'hospitalsoterodelrio.cl'],
  ['hospital del salvador', 'hsalvador.cl'],
  // Corporaciones municipales
  ['corporacion municipal de valparaiso', 'cmvalparaiso.cl'],
  ['corporacion municipal de vina del mar', 'cmvm.cl'],
  ['corporacion municipal de villa alemana', 'cmva.cl'],
  ['corporacion municipal de rancagua', 'educormun.cl'],
  ['corporacion municipal de punta arenas', 'apscormupa.cl'],
  ['corporacion municipal de antofagasta', 'cmds.cl'],
  ['corporacion municipal de iquique', 'cormudesi.cl'],
  ['corporacion municipal de calama', 'comdescalama.cl'],
  ['corporacion municipal de penalolen', 'cormup.cl'],
  ['corporacion municipal de colina', 'corporacioncolina.cl'],
  ['corporacion municipal de macul', 'corpomunimacul.cl'],
  // Asistencia Judicial
  ['corporacion de asistencia judicial', 'cajmetro.cl'],
  // Empresas portuarias
  ['empresa portuaria de arica', 'puertoarica.cl'],
  ['empresa portuaria antofagasta', 'anfport.cl'],
  ['empresa portuaria coquimbo', 'puertocoquimbo.cl'],
  ['empresa portuaria iquique', 'epi.cl'],
  ['empresa portuaria talcahuano', 'puertotalcahuano.cl'],
  // Otros servicios frecuentes
  ['ministerio publico', 'fiscaliadechile.cl'],
  ['bienes nacionales', 'bienesnacionales.cl'],
  ['museo interactivo mirador', 'mim.cl'],
  ['invest chile', 'investchile.gob.cl'],
  ['ingresa', 'ingresa.cl'],
];

// Cache de resolución para evitar recalcular en cada renderCard.
const _LOGO_CACHE = new Map();

// `imgFavFallback` y `imgFavCheckQuality` vienen de shared-shell.js, que los
// registra sincrónicamente antes del primer render. Evitamos declararlos
// aquí (antes había una versión inline que se quedaba en emoji al fallar la
// primera fuente) para que la cadena robusta siempre gane.

function dominioDesdeUrl(url) {
  if (!url) return '';
  try {
    return new URL(url).hostname.replace(/^www\./, '').toLowerCase();
  } catch {
    return '';
  }
}

function dominioInstitucionalPorNombre(nombreInstitucion) {
  const key = comunaNormalizada(nombreInstitucion || '');
  if (!key) return '';
  let best = null;
  for (const [needle, domain] of DOMINIOS_INSTITUCIONALES_REFERENCIA) {
    if ((key.includes(needle) || (key.length >= 8 && needle.includes(key))) &&
        (!best || needle.length > best.needle.length)) {
      best = { needle, domain };
    }
  }
  return best ? best.domain : '';
}

function normalizarDominio(dominio) {
  return (dominio || '').trim().toLowerCase().replace(/^www\./, '');
}

function resolverDominioInstitucional(oferta) {
  const cacheKey = [
    oferta?.institucion_id || '',
    oferta?.institucion || '',
    oferta?.institucion_sitio_web || '',
    oferta?.institucion_url_empleo || '',
    oferta?.url_oferta || '',
  ].join('|');
  if (_LOGO_CACHE.has(cacheKey)) return _LOGO_CACHE.get(cacheKey);

  // 1. Sitio web oficial expuesto por la API desde el catálogo maestro.
  //    Es la fuente más confiable: nunca resuelve al portal intermediario.
  const sitioApi = normalizarDominio(dominioDesdeUrl(oferta?.institucion_sitio_web || '') || oferta?.institucion_sitio_web || '');
  if (sitioApi && !esDominioPortal(sitioApi)) {
    const res = { domain: sitioApi, confiable: true, fuente: 'Sitio web oficial declarado en catálogo institucional' };
    _LOGO_CACHE.set(cacheKey, res);
    return res;
  }

  // 2. url_empleo declarada en la tabla instituciones: aceptable sólo si NO
  //    es un portal intermediario (empleospublicos.cl, trabajando, buk, etc.).
  const oficial = normalizarDominio(dominioDesdeUrl(oferta?.institucion_url_empleo || ''));
  if (oficial && !esDominioPortal(oficial)) {
    const res = { domain: oficial, confiable: true, fuente: 'Dominio oficial declarado por la institución' };
    _LOGO_CACHE.set(cacheKey, res);
    return res;
  }

  // 3. Dominio directo de la URL de la oferta: confiable si la institución
  //    publica en su propio dominio y no pasa por un portal.
  const dominioOferta = normalizarDominio(dominioDesdeUrl(oferta?.url_oferta || ''));
  if (dominioOferta && !esDominioPortal(dominioOferta)) {
    const res = { domain: dominioOferta, confiable: true, fuente: 'Dominio directo de la oferta institucional' };
    _LOGO_CACHE.set(cacheKey, res);
    return res;
  }

  // 4. Catálogo curado por nombre normalizado (fallback robusto para ofertas
  //    intermediadas cuando el backend no trajo institucion_sitio_web).
  const porNombre = dominioInstitucionalPorNombre(oferta?.institucion || '');
  if (porNombre) {
    const res = { domain: porNombre, confiable: true, fuente: 'Dominio institucional sugerido por catálogo curado' };
    _LOGO_CACHE.set(cacheKey, res);
    return res;
  }

  // 5. Fallback visual neutro (sin logo): mejor mostrar ícono de sector que
  //    usar el logo de un portal intermediario. NUNCA devolvemos el dominio
  //    del portal como si fuera la institución.
  const res = { domain: '', confiable: false, fuente: 'Sin dominio institucional verificable' };
  _LOGO_CACHE.set(cacheKey, res);
  return res;
}

// SVGs compactos por sector, sincronizados con shared-shell.js.
// Los usamos cuando no hay dominio verificable (evita el flash de la img
// que se reemplaza) o cuando queremos renderizar el placeholder desde JS
// sin depender del onerror.
const SECTOR_SVG_PATHS = {
  municipal:   '<path d="M12 2 L3 7 h18 Z M4 9 v10 M8 9 v10 M12 9 v10 M16 9 v10 M20 9 v10 M3 21 h18"/>',
  salud:       '<path d="M9 3 h6 v6 h6 v6 h-6 v6 h-6 v-6 H3 V9 h6 Z"/>',
  educacion:   '<path d="M2 9 L12 4 L22 9 L12 14 Z M6 11 V17 c0 1 3 3 6 3 s6-2 6-3 V11"/>',
  ejecutivo:   '<path d="M4 20 V8 l8-4 l8 4 V20 Z M9 20 V14 h6 v6 M9 9 h2 M13 9 h2 M9 12 h2 M13 12 h2"/>',
  judicial:    '<path d="M12 3 V21 M6 6 h12 M5 9 h4 M15 9 h4 M4 14 c0-2 2-3 3-3 s3 1 3 3 M14 14 c0-2 2-3 3-3 s3 1 3 3"/>',
  ffaa:        '<path d="M12 2 L4 6 V12 c0 5 4 8 8 10 c4-2 8-5 8-10 V6 Z"/>',
  empresa:     '<path d="M3 7 h18 v13 H3 Z M8 7 V4 h8 v3 M3 11 h18 M10 15 h4"/>',
  regional:    '<path d="M3 6 L9 3 L15 6 L21 3 V18 L15 21 L9 18 L3 21 Z M9 3 V18 M15 6 V21"/>',
  universidad: '<path d="M2 9 L12 4 L22 9 L12 14 Z M6 11 V17 c0 1 3 3 6 3 s6-2 6-3 V11 M19 9 V14"/>',
  default:     '<path d="M4 20 V9 l8-5 l8 5 V20 Z M9 20 V14 h6 v6"/>'
};

function sectorDeNombre(nombre) {
  const n = (nombre || '').toLowerCase();
  if (/municipalidad|municipal|muni\.|corporaci[óo]n\s+(?:de\s+(?:desarrollo|educaci|salud)|municipal)/.test(n)) return 'municipal';
  if (/hospital|salud|clinic|consultori|cesfam|servicio\s+de\s+salud|cenabast|seremi\s+de\s+salud/.test(n)) return 'salud';
  if (/universidad|instituto\s+profesional|centro\s+de\s+formaci|cft\s+estatal/.test(n)) return 'universidad';
  if (/colegio|escuela|liceo|educaci|servicio\s+local\s+de\s+educaci/.test(n)) return 'educacion';
  if (/poder\s+judicial|juzgado|corte|fiscal|tribunal|defensor[íi]a|registro\s+civil/.test(n)) return 'judicial';
  if (/fuerzas|armada|ej[ée]rcito|carabineros|pdi|gendarmer|bomberos|fuerza\s+a[ée]rea|famae|asmar|enaer|emco/.test(n)) return 'ffaa';
  if (/gobierno\s+regional|intendencia|gore|delegaci[óo]n\s+presidencial/.test(n)) return 'regional';
  if (/empresa|banco|metro|tvn|codelco|enap|enami|correos|portuari|polla|zofri/.test(n)) return 'empresa';
  if (/ministerio|subsecretar|superintendencia|servicio\s+(?:de|nacional|civil)|direcci[óo]n|agencia|comisi[óo]n|consejo|contralor|secretar[íi]a\s+general/.test(n)) return 'ejecutivo';
  return 'default';
}

function sectorIconHtml(nombreInstitucion) {
  const sec = sectorDeNombre(nombreInstitucion);
  const paths = SECTOR_SVG_PATHS[sec] || SECTOR_SVG_PATHS.default;
  return `<div class="sector-icon-fallback sector-icon-fallback--${sec}" data-sector="${sec}" aria-hidden="true"><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" width="100%" height="100%" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round">${paths}</svg></div>`;
}

function getInstIcon(oferta) {
  const resolved = resolverDominioInstitucional(oferta);
  const institucionNombre = oferta?.institucion || 'institución';
  // Sin dominio verificable → renderizamos el ícono SVG del sector
  // directamente (no dependemos del flujo onerror del <img>).
  if (!resolved.domain) {
    return {
      html: sectorIconHtml(institucionNombre),
      confiable: false,
      fuente: resolved.fuente,
    };
  }
  const dom = escAttr(resolved.domain);
  // Fuente primaria = logo REAL en /logos/<dominio>.png (si se sube uno oficial).
  // Debe coincidir con sources[0] de shared-shell.js → si no existe (404),
  // advance() pasa a DuckDuckGo → Google s2 → apple-touch-icon → ícono de sector.
  // No usamos logos dibujados a mano: sólo logos reales (subidos o el favicon
  // oficial de la institución); si no hay, se muestra el ícono del sector.
  const primary = `/logos/${dom}.png`;
  // Repositorio propio: si ya resolvimos un logo bueno para este dominio en una
  // visita anterior (cacheado en localStorage por shared-shell.js), lo usamos
  // como source inicial → se pinta al primer frame, sin parpadeo. data-attempt
  // sigue en 0, así que si el cacheado fallara, la cadena de fallback corre.
  let inicial = primary;
  try {
    const cached = (typeof window !== 'undefined' && window.__logoCacheGet)
      ? window.__logoCacheGet(resolved.domain) : null;
    if (cached) inicial = cached;
  } catch (_) { /* sin caché: usamos logo local */ }
  return {
    html: `<img src="${escAttr(inicial)}" data-domain="${dom}" data-attempt="0" alt="Logo de ${escAttr(institucionNombre)}" loading="lazy" decoding="async">`,
    confiable: Boolean(resolved.confiable),
    fuente: resolved.fuente,
  };
}

// Evita mostrar la ciudad cuando coincide con el nombre de la institución
function ciudadValida(ciudad, institucion) {
  if (!ciudad) return '';
  const a = ciudad.toLowerCase().trim();
  const b = (institucion || '').toLowerCase().trim();
  if (a === b || b.includes(a) || a.includes(b)) return '';
  return ciudad;
}

// Filtra jornadas inválidas como "0 horas" o "00 horas semanales"
function jornadaValida(jornada) {
  if (!jornada) return null;
  if (/^\s*0+\s*horas?/i.test(jornada)) return null;
  return jornada;
}

const REGIONES_ALIAS = {
  'RM': 'Región Metropolitana',
  'METROPOLITANA': 'Región Metropolitana',
  'METROPOLITANA DE SANTIAGO': 'Región Metropolitana',
  'MAULE': 'Región del Maule',
  'BIOBIO': 'Región del Biobío',
  'BIOBÍO': 'Región del Biobío',
  'NUBLE': 'Región de Ñuble',
  'ÑUBLE': 'Región de Ñuble',
  'OHIGGINS': "Región del Libertador General Bernardo O'Higgins",
  "O'HIGGINS": "Región del Libertador General Bernardo O'Higgins",
  'OHÍGGINS': "Región del Libertador General Bernardo O'Higgins",
  'ARICA Y PARINACOTA': 'Región de Arica y Parinacota',
  'ATACAMA': 'Región de Atacama',
  'AYSEN': 'Región de Aysén del General Carlos Ibáñez del Campo',
  'AYSÉN': 'Región de Aysén del General Carlos Ibáñez del Campo',
  'ANTOFAGASTA': 'Región de Antofagasta',
  'COQUIMBO': 'Región de Coquimbo',
  'LA ARAUCANIA': 'Región de La Araucanía',
  'LA ARAUCANÍA': 'Región de La Araucanía',
  'LOS RIOS': 'Región de Los Ríos',
  'LOS RÍOS': 'Región de Los Ríos',
  'LOS LAGOS': 'Región de Los Lagos',
  'TARAPACA': 'Región de Tarapacá',
  'TARAPACÁ': 'Región de Tarapacá',
  'VALPARAISO': 'Región de Valparaíso',
  'VALPARAÍSO': 'Región de Valparaíso',
  'MAGALLANES': 'Región de Magallanes y de la Antártica Chilena',
};

function normalizarRegion(region) {
  return (region || '')
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/\./g, '')
    .replace(/\s+/g, ' ')
    .trim()
    .toUpperCase();
}

function nombreRegionCompleto(region) {
  if (!region) return '';
  const limpio = region.trim();
  if (!limpio) return '';
  const key = normalizarRegion(limpio);
  if (REGIONES_ALIAS[key]) return REGIONES_ALIAS[key];
  if (/^REGION\s+/i.test(limpio) || /^REGIÓN\s+/i.test(limpio)) return limpio;
  return `Región de ${limpio}`;
}

// Iconos del botón "Comparar" como SVG: el glifo "⇆" no existe en Inter y caía
// a una fuente de sistema que lo dibujaba más ancho, saliéndose del botón.
const CMP_SVG_SWAP = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="17 1 21 5 17 9"/><path d="M21 5H9a4 4 0 0 0-4 4"/><polyline points="7 23 3 19 7 15"/><path d="M3 19h12a4 4 0 0 0 4-4"/></svg>';
const CMP_SVG_CHECK = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="20 6 9 17 4 12"/></svg>';

// ── Renderizar tarjeta de oferta ───────────────────────────────────────────
// Resalta en amarillo (mark.cop-hl) las palabras del texto relacionadas con la
// búsqueda activa. Apertura morfológica por raíz: "ingeniero" resalta también
// "ingeniera"/"ingeniería"; "administrador" resalta "administración". Compara
// sin tildes, palabra por palabra, y devuelve HTML escapado (seguro).
function resaltarBusqueda(texto, q) {
  const safe = escHtml(texto || '');
  const query = (q || '').trim();
  if (!texto || query.length < 2) return safe;
  const fold = (s) => s.normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase();
  const STOP = new Set(['de', 'del', 'la', 'el', 'los', 'las', 'y', 'e', 'o', 'u', 'en', 'para', 'por', 'con', 'a', 'un', 'una', 'al']);
  const raices = query.split(/\s+/).map(fold)
    .filter((t) => t.length >= 3 && !STOP.has(t))
    .map((t) => {
      if (t.length <= 4) return t;
      // raíz = quita hasta ~1/4 de la cola (flexión de género/derivación),
      // mínimo 4 chars: "ingeniero"→"ingeni", "administrador"→"administr".
      const cut = Math.max(4, t.length - (Math.floor(t.length / 4) + 1));
      return t.slice(0, cut);
    });
  if (!raices.length) return safe;
  // Tokeniza el original en palabras/separadores y escapa cada parte.
  return String(texto).split(/([\p{L}\p{N}]+)/gu).map((seg, i) => {
    if (i % 2 === 1) {
      const fw = fold(seg);
      return raices.some((r) => fw.startsWith(r))
        ? '<mark class="cop-hl">' + escHtml(seg) + '</mark>'
        : escHtml(seg);
    }
    return escHtml(seg);
  }).join('');
}

// Etiquetas administrativas que algunas fuentes anteponen al texto de la
// descripción ("DESCRIPCIÓN DE LA OFERTA:", "FUNCIONES DEL CARGO", etc.).
// Las quitamos del inicio del resumen para que se lea más natural. Se aplica
// de forma repetida porque a veces vienen encadenadas y sin puntuación
// ("FUNCIONES PRINCIPALES ACTIVIDADES RESULTADO FINAL ESPERADO DE LA FUNCIÓN…").
const _RE_ENCABEZADOS_DESC = /^(?:descripci[oó]n\s+(?:de\s+la\s+oferta|del\s+cargo|del\s+puesto|general|del\s+empleo)|(?:principales\s+)?funciones?(?:\s+(?:del\s+cargo|del\s+puesto|principales|generales|y\s+actividades))?|actividades(?:\s+principales|\s+del\s+cargo)?|tareas(?:\s+principales|\s+del\s+cargo)?|objetivo(?:s)?(?:\s+(?:del\s+cargo|del\s+puesto|general(?:es)?))?|misi[oó]n\s+del\s+cargo|prop[oó]sito(?:\s+(?:del\s+cargo|principal|del\s+puesto))?|resultado(?:s)?\s+(?:final(?:es)?\s+)?esperado(?:s)?(?:\s+de\s+la\s+funci[oó]n|\s+del\s+cargo)?|perfil(?:\s+(?:del\s+cargo|del\s+puesto|requerido|ocupacional))?|requisitos(?:\s+(?:del\s+cargo|generales|m[ií]nimos|de\s+postulaci[oó]n))?|competencias(?:\s+(?:requeridas|del\s+cargo))?|antecedentes(?:\s+(?:del\s+cargo|generales))?|otros\s+antecedentes|detalle\s+de\s+la\s+oferta|resumen\s+de\s+la\s+oferta|c[oó]mo\s+postular|forma\s+de\s+postul(?:ar|aci[oó]n)|modo\s+de\s+postul(?:ar|aci[oó]n)|instrucciones\s+de\s+postulaci[oó]n)\b[\s:.\-–—]*/i;

// Boilerplate de postulación: cuando, tras limpiar el encabezado, el resumen
// empieza directamente con instrucciones de cómo postular ("Postula en línea
// en el portal de Empleos Públicos…"), es texto genérico casi idéntico en
// todas las ofertas. No aporta como resumen, así que preferimos ocultarlo.
// Cada alternativa termina en \b para anclar a palabra completa: así
// "Postulante debe contar…" (resumen legítimo) NO se confunde con el verbo
// "postula", que sí indica boilerplate ("Postula en línea…").
const _RE_POSTULACION_BOILERPLATE = /^(?:postul(?:a|ar|e|en|aci[oó]n(?:es)?)\b|para\s+postular\b|deber[aá]n?\s+postular\b|las?\s+postulaci[oó]n(?:es)?\b|el\s+proceso\s+de\s+postulaci[oó]n\b|ingresa(?:r|ndo)?\s+(?:a|al|en)\b)/i;

// Marcador de lista al inicio del texto: "1.", "1.-", "1)", "(1)", "•", "-",
// "a)"… Lo quitamos del preview para que no empiece con un número suelto
// ("1. Generar…" → "Generar…"). Sólo afecta el resumen de la tarjeta.
const _RE_MARCADOR_LISTA_INICIO = /^(?:\(?\d{1,2}\)|\d{1,2}\s*[.\-)]|[a-zA-Z]\)|[-*•·▪◦–—])\s*[.\-–—]?\s+/;

function _limpiarEncabezadoDesc(texto) {
  let t = String(texto || '').trim();
  // Hasta 5 pasadas por si vienen rótulos encadenados sin puntuación
  // ("FUNCIONES PRINCIPALES ACTIVIDADES RESULTADO FINAL ESPERADO…").
  for (let i = 0; i < 5; i++) {
    let limpio = t.replace(_RE_ENCABEZADOS_DESC, '').trim();
    limpio = limpio.replace(_RE_MARCADOR_LISTA_INICIO, '').trim();
    if (limpio === t) break;
    t = limpio;
  }
  return t;
}

function renderCard(oferta) {
  const cargoDisplay = normalizarTituloOferta(oferta.cargo);
  const renta = formatRenta(oferta.renta_bruta_min, oferta.renta_bruta_max, oferta.grado_eus, oferta.renta_tipo);
  const plazo = plazoInfo(oferta);
  const tipoCss = tipoClase(oferta.tipo_contrato);
  const tipoLabel = tipoEtiqueta(oferta.tipo_contrato);
  const regionCompleta = nombreRegionCompleto(oferta.region);
  // Para el chip de región: los nombres oficiales muy largos ("Región de Aysén
  // del General Carlos Ibáñez del Campo") se partían en dos líneas en la
  // tarjeta. Si el nombre es largo, usamos la forma canónica corta ("Aysén").
  const regionChip = regionCompleta.length > 24
    ? (regionCanonica(oferta.region) || regionCompleta)
    : regionCompleta;
  const sector  = oferta.sector || '';
  const ciudad  = ciudadValida(oferta.ciudad, oferta.institucion);
  const jornada = jornadaValida(oferta.jornada);
  const frescura = frescuraTexto(oferta);
  const instLogo = getInstIcon(oferta);

  const favs = leerFavoritos();
  const esFav = favs.some(f => f.id === oferta.id);
  const jobPosting = buildJobPostingJsonLd(oferta);
  if (!jobPosting.valido) {
    console.debug('[SEO] JobPosting omitido en card por campos faltantes:', jobPosting.errores, oferta?.id);
  }

  // Estructura obligatoria (spec §7):
  //   1. Institución  →  2. Cargo  →  3. Chips clave (contrato + región)
  //   4. Meta secundaria (renta + comuna + publicación)
  //   5. Estado + fecha cierre  →  6. CTA "Ver detalle"  →  7. Favorito
  // El sector se elimina del chip-wrap: es contextual y compite con la
  // institución. La "Renta no informada" también se omite — es ruido
  // cuando el dato no está; preferimos ocultar el span.
  const UI = window.UI_STRINGS || {};
  // Descripción de la tarjeta: texto plano recortado a una altura estándar
  // (CSS line-clamp) con "ver más" para expandir. Se oculta si no hay datos
  // (igual que el resto de campos sin contenido).
  let _descRaw = (oferta.descripcion || '').replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();
  // Quitamos etiquetas/encabezados de relleno al inicio ("DESCRIPCIÓN DE LA
  // OFERTA:", "FUNCIONES DEL CARGO", "OTROS ANTECEDENTES:", etc.) para que el
  // resumen se lea más fluido y natural, sin el rótulo administrativo delante.
  _descRaw = _limpiarEncabezadoDesc(_descRaw);
  // Si el resumen queda como puras instrucciones de postulación ("Cómo
  // postular: Postula en línea…"), es ruido genérico: no lo mostramos.
  if (_RE_POSTULACION_BOILERPLATE.test(_descRaw)) _descRaw = '';
  // Tope de caracteres del resumen de la tarjeta. El CSS line-clamp limita la
  // ALTURA visible, pero el texto completo igual entraba al DOM y al expandir
  // "ver más" algunas descripciones quedaban en un muro larguísimo. Lo acotamos
  // a un preview breve (cortando en la última palabra para no partir a la mitad);
  // el texto íntegro vive en el modal de detalle ("Ver detalles").
  const _DESC_CARD_MAX = 150;
  if (_descRaw.length > _DESC_CARD_MAX) {
    let _cut = _descRaw.slice(0, _DESC_CARD_MAX);
    const _lastSpace = _cut.lastIndexOf(' ');
    if (_lastSpace > _DESC_CARD_MAX * 0.6) _cut = _cut.slice(0, _lastSpace);
    _descRaw = _cut.trimEnd().replace(/[.,;:]+$/, '') + '…';
  }
  const _descCard = _descRaw ? escHtml(_descRaw) : '';
  return `
  <div class="oferta-card${esFav ? ' favorita' : ''}${oferta.destacada ? ' destacada' : ''}${plazo.clase ? ' urg-' + plazo.clase : ''}" data-oferta-id="${oferta.id}" role="button" tabindex="0" aria-label="Ver detalle: ${escAttr(cargoDisplay)}">
    <button class="btn-fav-card${esFav ? ' activo' : ''}"
      data-id="${oferta.id}"
      data-cargo="${escAttr(cargoDisplay)}"
      data-inst="${escAttr(oferta.institucion)}"
      data-region="${escAttr(oferta.region || '')}"
      data-cierre="${escAttr(oferta.fecha_cierre || '')}"
      data-url="${escAttr(oferta.url_oferta || '')}"
      data-action="toggle-fav" data-stop-propagation="true"
      title="${esFav ? 'Quitar de favoritos' : 'Guardar como favorito'}"
    >${esFav ? '♥' : '♡'}</button>
    <div class="oferta-header">
      <div class="oferta-logo${instLogo.confiable ? ' oferta-logo--verificada' : ''}" title="${escAttr(instLogo.fuente)}">${instLogo.html}</div>
      <div class="oferta-meta">
        <div class="oferta-institucion">${resaltarBusqueda(_aplicarAcronimosForzados(oferta.institucion || ''), estado.q) || 'Institución pública'}</div>
        <div class="oferta-cargo"><span class="oferta-cargo-link">${resaltarBusqueda(cargoDisplay, estado.q)}</span></div>
        <div class="oferta-tipo-wrap">
          ${oferta.destacada ? `<span class="badge badge-destacada" title="Oferta destacada en nuestras redes sociales">⭐ Destacada</span>` : ''}
          ${tipoLabel ? `<span class="badge ${tipoCss}">${tipoLabel}</span>` : ''}
          ${regionChip ? `<span class="badge badge-region">🗺 ${escHtml(regionChip)}</span>` : ''}
        </div>
      </div>
    </div>
    <div class="oferta-detalles">
      ${renta ? `<span class="oferta-renta">${renta}</span>` : ''}
      ${ciudad ? `<span class="oferta-detalle">
        <svg width="14" height="14" fill="none" stroke="currentColor" stroke-width="2" viewBox="0 0 24 24"><circle cx="12" cy="10" r="3"/><path d="M12 2C8.13 2 5 5.13 5 9c0 5.25 7 13 7 13s7-7.75 7-13c0-3.87-3.13-7-7-7z"/></svg>
        ${escHtml(ciudad)}
      </span>` : ''}
      ${jornada ? `<span class="oferta-detalle">⏱ ${escHtml(jornada)}</span>` : ''}
      ${/* Mostramos SOLO uno: "hace X días" es más útil cuando es reciente
           (<=30d, frescura ≠ null). Si es más antigua, cae a la fecha
           absoluta. Antes se duplicaban los dos renglones. */''}
      ${frescura
        ? `<span class="oferta-frescura${frescura.startsWith('✨') ? ' frescura-nueva' : ''}">${escHtml(frescura)}</span>`
        : (oferta.fecha_publicacion ? `<span class="oferta-detalle">🗓 Publicada ${formatFecha(oferta.fecha_publicacion)}</span>` : '')}
    </div>
    ${_descCard ? `<div class="oferta-desc-wrap">
      <p class="oferta-desc">${_descCard}</p>
      <button class="oferta-desc-toggle" type="button" data-action="toggle-desc" data-stop-propagation="true" aria-expanded="false" title="Ver más" aria-label="Ver descripción completa" hidden><svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m6 9 6 6 6-6"/></svg></button>
    </div>` : ''}
    <div class="oferta-footer">
      <div class="oferta-plazo">
        <div class="plazo-dot ${plazo.clase}"></div>
        <span class="plazo-text plazo-text--${plazo.clase}">${plazo.texto}</span>
        ${oferta.fecha_cierre ? `<span class="oferta-plazo-fecha">· ${formatFecha(oferta.fecha_cierre)}</span>` : ''}
      </div>
      <div class="oferta-acciones">
        <button class="oferta-id-chip" type="button" data-action="copiar-id" data-stop-propagation="true" data-oferta-id="${Number(oferta.id) || 0}" title="ID de la oferta — clic para copiar" aria-label="Copiar ID de la oferta ${Number(oferta.id) || 0}">#${Number(oferta.id) || 0}</button>
        <button class="btn-detalle" type="button" data-action="abrir-modal" data-stop-propagation="true" data-oferta-id="${Number(oferta.id) || 0}">${UI.CTA_VER_DETALLE || 'Ver detalles'}</button>
        <button class="cop-cmp-btn cop-cmp-btn--icon" type="button" data-action="toggle-comparar" data-stop-propagation="true" data-oferta-id="${Number(oferta.id) || 0}" title="Comparar oferta" aria-label="Comparar oferta">${CMP_SVG_SWAP}</button>
      </div>
    </div>
    ${jobPosting.markup}
  </div>`;
}

// ── Flecha de "ver más" en la descripción de la tarjeta ───────────────────
// La flecha sólo tiene sentido cuando el texto recortado (CSS line-clamp)
// realmente se desborda. Tras pintar la lista medimos cada descripción y
// mostramos el chevron únicamente en las que tienen contenido oculto. Se
// difiere con requestAnimationFrame para medir con el layout ya aplicado.
function _marcarDescripcionesExpandibles() {
  var aplicar = function () {
    var wraps = document.querySelectorAll('.oferta-desc-wrap');
    for (var i = 0; i < wraps.length; i++) {
      var wrap = wraps[i];
      if (wrap.classList.contains('is-expanded')) continue;
      var p = wrap.querySelector('.oferta-desc');
      var btn = wrap.querySelector('.oferta-desc-toggle');
      if (!p || !btn) continue;
      btn.hidden = p.scrollHeight <= p.clientHeight + 2;
    }
  };
  if (typeof requestAnimationFrame === 'function') requestAnimationFrame(aplicar);
  else aplicar();
}

// ── Favorito directo desde tarjeta ────────────────────────────────────────
function toggleFavCard(btn) {
  const KEY = 'fav_contrataoplanta';
  const id  = parseInt(btn.dataset.id);
  let favs  = leerFavoritos();
  const idx = favs.findIndex(f => f.id === id);
  const card = btn.closest('.oferta-card, .oferta-row');

  if (idx >= 0) {
    favs.splice(idx, 1);
    btn.textContent = '♡';
    btn.classList.remove('activo');
    btn.title = 'Guardar como favorito';
    card.classList.remove('favorita');
  } else {
    favs.push({
      id,
      cargo:       btn.dataset.cargo,
      institucion: btn.dataset.inst,
      region:      btn.dataset.region,
      fecha_cierre: btn.dataset.cierre || null,
      url_oferta:  btn.dataset.url,
      guardado_en: new Date().toISOString(),
    });
    btn.textContent = '♥';
    btn.classList.add('activo');
    btn.title = 'Quitar de favoritos';
    card.classList.add('favorita');
  }
  localStorage.setItem(KEY, JSON.stringify(favs));
  actualizarNavFavs();
}

// ── Vista compacta (fila densa) ────────────────────────────────────────────
function renderRowCompacta(oferta) {
  const cargoDisplay = normalizarTituloOferta(oferta.cargo);
  const plazo     = plazoInfo(oferta);
  const tipoCss   = tipoClase(oferta.tipo_contrato);
  const tipoLabel = tipoEtiqueta(oferta.tipo_contrato);
  const regionCompleta = nombreRegionCompleto(oferta.region);
  const regionChip = regionCompleta.length > 24
    ? (regionCanonica(oferta.region) || regionCompleta)
    : regionCompleta;
  const rentaHtml = formatRentaRow(oferta.renta_bruta_min, oferta.renta_bruta_max, oferta.grado_eus, oferta.renta_tipo);
  const instLogo = getInstIcon(oferta);
  const favs  = leerFavoritos();
  const esFav = favs.some(f => f.id === oferta.id);
  const jobPosting = buildJobPostingJsonLd(oferta);
  if (!jobPosting.valido) {
    console.debug('[SEO] JobPosting omitido en row por campos faltantes:', jobPosting.errores, oferta?.id);
  }
  return `
  <div class="oferta-row${esFav ? ' favorita' : ''}${oferta.destacada ? ' destacada' : ''}" data-oferta-id="${oferta.id}" role="button" tabindex="0" aria-label="Ver detalle: ${escAttr(cargoDisplay)}">
    <div class="row-main">
      <div class="row-logo${instLogo.confiable ? ' row-logo--verificada' : ''}" title="${escAttr(instLogo.fuente)}" aria-hidden="true">${instLogo.html}</div>
      <div class="row-textcol">
        <div class="row-inst">${escHtml(_aplicarAcronimosForzados(oferta.institucion || '')) || 'Institución pública'}</div>
        <div class="row-cargo" title="${escAttr(cargoDisplay)}">${oferta.destacada ? '<span title="Oferta destacada en redes sociales">⭐ </span>' : ''}${escHtml(cargoDisplay)}</div>
        <div class="row-sub">
          ${regionChip ? `<span class="row-region">🗺 ${escHtml(regionChip)}</span>` : ''}
          <button class="oferta-id-chip oferta-id-chip--row" type="button" data-action="copiar-id" data-stop-propagation="true" data-oferta-id="${Number(oferta.id) || 0}" title="ID de la oferta — clic para copiar" aria-label="Copiar ID de la oferta ${Number(oferta.id) || 0}">#${Number(oferta.id) || 0}</button>
        </div>
      </div>
    </div>
    <div class="row-meta">
      ${tipoLabel ? `<span class="badge badge-tipo-row ${tipoCss}">${tipoLabel}</span>` : ''}
    </div>
    <div class="row-plazo">
      <div class="plazo-dot ${plazo.clase}"></div>
      <span style="color:${plazo.color}">${plazo.texto}</span>
    </div>
    <div class="row-renta">${rentaHtml || ''}</div>
    <div class="row-acciones" style="display:flex;gap:6px;align-items:center;justify-content:flex-end">
      <button class="cop-cmp-btn cop-cmp-btn--icon" type="button" data-action="toggle-comparar" data-stop-propagation="true" data-oferta-id="${Number(oferta.id) || 0}" title="Comparar oferta" aria-label="Comparar oferta">${CMP_SVG_SWAP}</button>
      <button class="btn-fav-row${esFav ? ' activo' : ''}"
        data-id="${oferta.id}"
        data-cargo="${escAttr(cargoDisplay)}"
        data-inst="${escAttr(oferta.institucion)}"
        data-region="${escAttr(oferta.region || '')}"
        data-cierre="${escAttr(oferta.fecha_cierre || '')}"
        data-url="${escAttr(oferta.url_oferta || '')}"
        data-action="toggle-fav" data-stop-propagation="true"
        title="${esFav ? 'Quitar de favoritos' : 'Guardar como favorito'}"
      >${esFav ? '♥' : '♡'}</button>
    </div>
    ${jobPosting.markup}
  </div>`;
}

// ── Dispatch según vista activa ────────────────────────────────────────────
function renderItem(oferta) {
  if (estado.vista === 'compacta') return renderRowCompacta(oferta);
  return renderCard(oferta); // cards y grid usan la misma tarjeta (grid es CSS)
}

// ── Cabecera ordenable para vista compacta ────────────────────────────────
function renderHeaderCompacta() {
  const cols = [
    { label: 'Institución / Cargo', orden: 'az',        flex: true },
    { label: 'Tipo',                  orden: null,         flex: false },
    { label: 'Plazo',               orden: 'cierre',     flex: false },
    { label: 'Renta',               orden: 'renta_desc', flex: false, toggle: 'renta_asc' },
  ];
  const cells = cols.map(c => {
    if (!c.orden) {
      return `<span class="col-sort-label">${c.label}</span>`;
    }
    // Si el orden activo coincide con esta columna (o su toggle)
    const esActivo = estado.orden === c.orden || (c.toggle && estado.orden === c.toggle);
    const nextOrden = esActivo && c.toggle && estado.orden === c.orden ? c.toggle : c.orden;
    const arrow = !esActivo ? '↕' : (estado.orden === c.toggle ? '↑' : '↓');
    return `<span class="col-sort${esActivo ? ' activo' : ''}" data-action="set-orden-header" data-orden="${nextOrden}" role="button" tabindex="0">
      ${c.label} <span class="sort-ico">${arrow}</span>
    </span>`;
  });
  return `<div class="oferta-row-header">
    ${cells[0]}${cells[1]}${cells[2]}${cells[3]}
    <span></span>
  </div>`;
}

function setOrdenDesdeHeader(orden) {
  estado.orden  = orden;
  estado.pagina = 1;
  guardarPrefs({ orden, orden_personalizado: true });
  // Sincronizar el select de orden
  const sel = document.getElementById('ctrl-orden');
  if (sel) sel.value = orden;
  cargarOfertas();
}

// ── Esqueletos de carga (3 tarjetas grises) ────────────────────────────────
function renderEsqueletos() {
  const lista = document.getElementById('lista-ofertas');
  // Resetear a vista cards durante carga para los esqueletos
  lista.className = 'ofertas-lista' + (estado.vista === 'grid' ? ' cuadricula' : '');
  lista.innerHTML = Array(3).fill(`
    <div class="oferta-card" style="pointer-events:none">
      <div class="oferta-header">
        <div class="oferta-logo skeleton" style="width:44px;height:44px;border-radius:10px"></div>
        <div class="oferta-meta" style="flex:1">
          <div class="skeleton skeleton-line small" style="margin-bottom:6px"></div>
          <div class="skeleton skeleton-line big"></div>
          <div class="skeleton skeleton-line mid" style="margin-top:6px"></div>
        </div>
      </div>
      <div style="margin:12px 0">
        <div class="skeleton skeleton-line mid"></div>
      </div>
      <div class="oferta-footer" style="border-top:1px solid var(--bg2);padding-top:12px">
        <div class="skeleton skeleton-line small"></div>
        <div class="skeleton" style="width:80px;height:30px;border-radius:7px"></div>
      </div>
    </div>`).join('');
}

// ── Estado vacío / error ──────────────────────────────────────────────────
function renderVacio() {
  const chips = BUSQUEDAS_POPULARES.map((s, i) => `
    <button type="button" class="sugerencia-chip" data-idx="${i}">${escHtml(s.label)}</button>
  `).join('');
  document.getElementById('lista-ofertas').innerHTML = `
    <div class="estado-vacio">
      🔍 No se encontraron ofertas con los filtros seleccionados.
      <p class="estado-mensaje">Prueba con otros términos o quita algunos filtros.</p>
      <div class="estado-sugerencias">
        <div class="estado-sugerencias-titulo">Búsquedas populares</div>
        <div class="estado-sugerencias-chips" id="sugerencias-chips">${chips}</div>
      </div>
      <button type="button" class="estado-alerta-cta" id="btn-estado-alerta">
        🔔 Activar alerta con estos filtros
      </button>
    </div>`;
  document.getElementById('paginacion').innerHTML = '';
  // Enlazar listeners
  document.getElementById('sugerencias-chips')?.addEventListener('click', (e) => {
    const btn = e.target.closest('.sugerencia-chip');
    if (!btn) return;
    aplicarSugerencia(BUSQUEDAS_POPULARES[parseInt(btn.dataset.idx, 10)]);
  });
  document.getElementById('btn-estado-alerta')?.addEventListener('click', prellenarAlertaDesdeFiltros);
}

// Estado vacío específico de la pestaña "Destacadas": no hay filtros que
// ajustar, simplemente todavía no hay ofertas curadas para redes.
function renderVacioDestacadas() {
  document.getElementById('lista-ofertas').innerHTML = `
    <div class="estado-vacio">
      ⭐ Aún no hay ofertas destacadas.
      <p class="estado-mensaje">Acá aparecen las ofertas que publicamos en nuestras redes sociales (Instagram, TikTok, LinkedIn). Vuelve pronto o revisa la pestaña <strong>Vigentes</strong>.</p>
    </div>`;
  document.getElementById('paginacion').innerHTML = '';
}

function aplicarSugerencia(sug) {
  if (!sug) return;
  estado.q        = sug.q || '';
  estado.region   = sug.region || '';
  estado.sector   = sug.sector || '';
  estado.pagina   = 1;
  const inputQ = document.getElementById('input-cargo');
  if (inputQ) inputQ.value = estado.q;
  const selRegion = document.getElementById('filtro-region');
  if (selRegion && estado.region) selRegion.value = estado.region;
  const selSector = document.getElementById('filtro-sector');
  if (selSector && estado.sector) selSector.value = estado.sector;
  cargarOfertas();
}

function prellenarAlertaDesdeFiltros() {
  const setVal = (id, val) => { const el = document.getElementById(id); if (el && val != null) el.value = val; };
  setVal('alerta-keywords', estado.q || '');
  setVal('alerta-region',   estado.region || '');
  setVal('alerta-sector',   estado.sector || '');
  // Si el usuario tiene un solo tipo de contrato activo, pre-seleccionarlo
  if (Array.isArray(estado.tipos) && estado.tipos.length === 1) {
    setVal('alerta-tipo', estado.tipos[0]);
  }
  const widget = document.getElementById('alertas');
  if (widget) widget.scrollIntoView({ behavior: 'smooth', block: 'start' });
  setTimeout(() => document.getElementById('alerta-email')?.focus(), 450);
}

let _reintentoTimer = null;
let _reintentoIntervalo = null;
function _resumenErrorConexion(err) {
  if (!err) return 'No recibimos respuesta desde ninguno de los endpoints configurados.';
  const detallePrincipal = err.message || String(err);
  const intentos = Array.isArray(err.detalles) ? err.detalles : [];
  if (!intentos.length) return detallePrincipal;
  const ultimo = intentos[intentos.length - 1];
  return `${detallePrincipal}. Último intento: ${ultimo.url}`;
}

function _tipoError(err) {
  const detalle = String(err?.message || err || '').toLowerCase();
  if (detalle.includes('timeout')) return 'timeout';
  if (detalle.includes('failed to fetch')) return 'network';
  if (detalle.includes('http 5')) return 'server';
  if (detalle.includes('http 4')) return 'client';
  return 'unknown';
}

function renderError(err = null) {
  const tipo = _tipoError(err);
  const detalle = _resumenErrorConexion(err);
  const mensaje = (
    tipo === 'timeout' ? 'El backend tardó demasiado en responder.' :
    tipo === 'network' ? 'No logramos conectarnos al backend (red, DNS o servicio caído).' :
    tipo === 'server' ? 'El backend respondió con error interno (5xx).' :
    tipo === 'client' ? 'La solicitud fue rechazada por el backend (4xx).' :
    'No se pudo completar la solicitud al backend.'
  );
  const quedanReintentos = _reintentosConsecutivos < MAX_REINTENTOS_AUTOMATICOS;
  document.getElementById('lista-ofertas').innerHTML = `
    <div class="estado-error">
      ⚠️ No pudimos cargar ofertas desde el backend.
      <p class="estado-mensaje">${mensaje}</p>
      <p class="estado-mensaje" id="msg-reintento">${quedanReintentos ? 'Reintentando en 30 segundos...' : 'Se detuvieron los reintentos automáticos.'}</p>
      <p class="estado-mensaje">${detalle}</p>
      <button type="button" class="estado-alerta-cta" id="btn-reintento-manual">Reintentar ahora</button>
    </div>`;
  document.getElementById('paginacion').innerHTML = '';
  document.getElementById('btn-reintento-manual')?.addEventListener('click', () => {
    _reintentosConsecutivos = 0;
    cargarOfertas();
  });

  clearTimeout(_reintentoTimer);
  if (_reintentoIntervalo) clearInterval(_reintentoIntervalo);

  if (!quedanReintentos) return;
  let segs = 30;
  _reintentoIntervalo = setInterval(() => {
    segs--;
    const msg = document.getElementById('msg-reintento');
    if (msg) msg.textContent = `Reintentando en ${segs} segundos...`;
    if (segs <= 0 && _reintentoIntervalo) clearInterval(_reintentoIntervalo);
  }, 1000);
  _reintentoTimer = setTimeout(() => {
    _reintentosConsecutivos += 1;
    cargarOfertas();
  }, 30000);
}

// ── Paginación dinámica ────────────────────────────────────────────────────
let _pagTotal = 0, _pagPaginas = 0; // caché para re-renderizar desde abrirInputPagina

function renderPaginacion(total, paginas) {
  _pagTotal = total; _pagPaginas = paginas;
  const cont = document.getElementById('paginacion');
  if (paginas <= 1) { cont.innerHTML = ''; return; }

  const p = estado.pagina;
  let html = '';

  // Botón anterior
  html += `<button class="pag-btn" type="button" ${p <= 1 ? 'disabled' : ''} data-action="ir-pagina" data-pagina="${p-1}">‹</button>`;

  // Páginas (ventana de 5 alrededor de la actual)
  const desde = Math.max(1, p - 2);
  const hasta = Math.min(paginas, p + 2);
  if (desde > 1) { html += `<button class="pag-btn" type="button" data-action="ir-pagina" data-pagina="1">1</button>`; }
  if (desde > 2) {
    const mid = Math.round((1 + desde) / 2);
    html += `<button class="pag-btn pag-ellipsis" type="button" data-action="abrir-input-pagina" data-mid="${mid}" data-max="${paginas}" title="Ir a página…">…</button>`;
  }
  for (let i = desde; i <= hasta; i++) {
    html += `<button class="pag-btn ${i === p ? 'activo' : ''}" type="button" data-action="ir-pagina" data-pagina="${i}">${i}</button>`;
  }
  if (hasta < paginas - 1) {
    const mid = Math.round((hasta + paginas) / 2);
    html += `<button class="pag-btn pag-ellipsis" type="button" data-action="abrir-input-pagina" data-mid="${mid}" data-max="${paginas}" title="Ir a página…">…</button>`;
  }
  if (hasta < paginas) { html += `<button class="pag-btn" type="button" data-action="ir-pagina" data-pagina="${paginas}">${paginas}</button>`; }

  // Botón siguiente
  html += `<button class="pag-btn" type="button" ${p >= paginas ? 'disabled' : ''} data-action="ir-pagina" data-pagina="${p+1}">›</button>`;

  cont.innerHTML = html;
}

function abrirInputPagina(btn, mid, max) {
  const inp = document.createElement('input');
  inp.type = 'number';
  inp.min = 1;
  inp.max = max;
  inp.value = mid;
  inp.className = 'pag-input';
  btn.replaceWith(inp);
  inp.focus();
  inp.select();
  let navegado = false;
  inp.addEventListener('keydown', e => {
    if (e.key === 'Enter') {
      const n = Math.min(max, Math.max(1, parseInt(inp.value) || 1));
      navegado = true;
      irPagina(n);
    }
    if (e.key === 'Escape') {
      renderPaginacion(_pagTotal, _pagPaginas);
    }
  });
  inp.addEventListener('blur', () => {
    if (!navegado) setTimeout(() => renderPaginacion(_pagTotal, _pagPaginas), 120);
  });
}

function irPagina(n) {
  estado.pagina = n;
  cargarOfertas();
  document.getElementById('lista-ofertas').scrollIntoView({ behavior: 'smooth', block: 'start' });
}

// Copys por pestaña del listado. Centraliza el texto para que init,
// buscar() y setVistaListado() no se repitan.
const LISTADO_COPYS = {
  vigentes: 'Mostrando concursos vigentes. Revisa los cerrados en la pestaña Cerradas.',
  destacadas: 'Ofertas destacadas: una selección de las mejores oportunidades vigentes, incluidas las que publicamos en nuestras redes sociales (Instagram, TikTok, LinkedIn). No se aplican los filtros del buscador.',
  cerradas: 'Mostrando convocatorias ya cerradas para consulta e historial. Vuelve a Vigentes para postular.',
};

// Sincroniza las pestañas (activo + aria-selected) con la vista actual.
function sincronizarTabsListado(vista) {
  document.getElementById('estado-listado-tabs')?.setAttribute('data-estado', vista);
  ['vigentes', 'destacadas', 'cerradas'].forEach((v) => {
    const tab = document.getElementById('tab-' + v);
    if (!tab) return;
    tab.classList.toggle('activo', v === vista);
    tab.setAttribute('aria-selected', v === vista ? 'true' : 'false');
  });
}

function setVistaListado(vista) {
  estado.vista_listado = vista;
  estado.pagina = 1;
  sincronizarTabsListado(vista);
  const copy = document.getElementById('estado-listado-copy');
  if (copy) copy.textContent = LISTADO_COPYS[vista] || LISTADO_COPYS.vigentes;
  actualizarVisibilidadCompartirBusqueda();
  cargarOfertas();
}

// ── Carga principal de ofertas ─────────────────────────────────────────────
let _solicitudOfertas = 0;
let _busquedaMedida = null;

async function cargarOfertas({ medicion = null } = {}) {
  const solicitud = ++_solicitudOfertas;
  _busquedaMedida = null;
  renderEsqueletos();

  const params = new URLSearchParams({ pagina: estado.pagina, por_pagina: estado.por_pagina, orden: estado.orden });

  // La pestaña "Destacadas" es una vitrina curada: muestra TODAS las ofertas
  // destacadas sin aplicar los filtros activos del buscador (región, sector,
  // término, etc.). Por eso enviamos solo `destacadas` + paginación/orden.
  const esDestacadas = estado.vista_listado === 'destacadas';
  if (esDestacadas) {
    params.set('destacadas', 'true');
  } else {
    if (estado.q)              params.set('q', estado.q);
    if (estado.profesion)      params.set('profesion', estado.profesion);
    if (estado.region && (!Array.isArray(estado.comunas) || estado.comunas.length === 0)) params.set('region', estado.region);
    if (estado.sector)         params.set('sector', estado.sector);
    if (estado.nivel)          params.set('nivel', estado.nivel);
    if (estado.cierra_pronto && estado.vista_listado === 'vigentes')  params.set('cierra_pronto', 'true');
    if (estado.nuevas)         params.set('nuevas', 'true');
    if (estado.solo_con_correo) params.set('solo_con_correo', 'true');
    if (estado.sin_experiencia) params.set('sin_experiencia', 'true');
    if (estado.excluir_empleos_publicos) params.set('excluir_empleos_publicos', 'true');
    if (estado.institucion_id) params.set('institucion', estado.institucion_id);
    if (estado.renta_min)      params.set('renta_min', estado.renta_min);
    if (estado.renta_max)      params.set('renta_max', estado.renta_max);
    if (Array.isArray(estado.comunas) && estado.comunas.length > 0) {
      params.set('comunas', estado.comunas.join(','));
    } else if (estado.ciudad) {
      params.set('ciudad', estado.ciudad);
    }
    // Tipos activos: enviar solo cuando es un subconjunto propio del catálogo.
    // Si están todos activos o ninguno, no filtrar para incluir todos los tipos.
    const TIPOS_CATALOGO_UI = ['planta','contrata','honorarios','codigo_trabajo','otro','no_informa'];
    const tiposActivosApi = estado.tipos.flatMap((tipo) => (
      tipo === 'otro' ? ['otro', 'reemplazo'] : [tipo]
    ));
    const tiposUnicosApi = [...new Set(tiposActivosApi)];
    const tiposCatalogoApi = [...new Set(TIPOS_CATALOGO_UI.flatMap((tipo) => (
      tipo === 'otro' ? ['otro', 'reemplazo'] : [tipo]
    )))];
    if (tiposUnicosApi.length > 0 && tiposUnicosApi.length < tiposCatalogoApi.length) {
      params.set('tipo', tiposUnicosApi.join(','));
    }
  }

  try {
    const endpoint = estado.vista_listado === 'cerradas' ? '/api/historial' : '/api/ofertas';
    const resp = await fetchApi(`${endpoint}?${params}`);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();
    if (solicitud !== _solicitudOfertas) return;

    clearTimeout(_reintentoTimer);
    if (_reintentoIntervalo) clearInterval(_reintentoIntervalo);
    _reintentosConsecutivos = 0;

    const ofertasRaw = data.ofertas || data.historial || [];
    const ofertasFiltradas = ofertasRaw.filter((oferta) => {
      const key = getOfertaEstado(oferta).key;
      return estado.vista_listado === 'cerradas' ? key === 'closed' : key !== 'closed';
    });
    _ofertasPorId = new Map(ofertasFiltradas.map((o) => [Number(o.id), o]));
    if (medicion && !esDestacadas && endpoint === '/api/ofertas'
        && params.get('pagina') === '1' && Number.isInteger(data.total) && data.total >= 0) {
      const evento = data.total === 0 ? 'busqueda_sin_resultados' : 'busqueda_con_resultados';
      window.trackBusquedaMedida?.(evento, medicion);
      if (data.total > 0) {
        _busquedaMedida = { grupo: medicion, ids: new Set(_ofertasPorId.keys()), hasta: Date.now() + 30 * 60 * 1000 };
      }
    }

    // Actualizar contador
    const totalContador = data.total ?? ofertasFiltradas.length;
    document.getElementById('count-num').textContent = totalContador.toLocaleString('es-CL');
    const sub = document.getElementById('count-sub');
    if (sub) sub.textContent = totalContador === 1 ? '· 1 resultado' : '';

    // Parte 10 — fija la línea base para detectar ofertas nuevas (sin F5).
    _nuevasBaseline(totalContador, params.toString());

    if (!ofertasFiltradas.length) {
      if (estado.vista_listado === 'destacadas') { renderVacioDestacadas(); return; }
      renderVacio();
      return;
    }

    // Aplicar clase de vista al contenedor
    const lista = document.getElementById('lista-ofertas');
    lista.className = 'ofertas-lista' + (estado.vista === 'grid' ? ' cuadricula' : estado.vista === 'compacta' ? ' compacta' : '');

    // Renderizar items según vista activa (con cabecera ordenable en modo compacto)
    const header = estado.vista === 'compacta' ? renderHeaderCompacta() : '';
const itemsHtml = ofertasFiltradas.map((oferta, i) => {
  try {
    return renderItem(oferta);
  } catch (err) {
    console.error('Error renderizando oferta', i, oferta, err);
    return '';
  }
}).join('');

lista.innerHTML = header + itemsHtml;
    _marcarDescripcionesExpandibles();
    if (window.repintarComparar) window.repintarComparar();
    // Paginación
    renderPaginacion(data.total ?? ofertasFiltradas.length, data.paginas ?? 1);

  } catch (err) {
    if (solicitud !== _solicitudOfertas) return;
    console.error('Error cargando ofertas:', err);
    renderError(err);
  }
}

// ── Estadísticas del sidebar ───────────────────────────────────────────────
// Estados posibles por bloque:
//   1. cargando  → placeholder "—"
//   2. sin datos → mensaje explícito "Sin datos disponibles"
//   3. error     → mensaje explícito "No se pudieron cargar datos"
//   4. con datos → valor real formateado
function _marcarContadoresError() {
  ['activas','nuevas','cierran','instituciones'].forEach(key => {
    const el = document.querySelector(`[data-stat="${key}"]`);
    if (el && (el.textContent || '').trim() === '—') el.textContent = '—';
  });
}
function _renderVacio(elId, mensaje) {
  const el = document.getElementById(elId);
  if (el) el.innerHTML = `<div class="widget-vacio">${mensaje}</div>`;
}
async function cargarEstadisticas() {
  try {
    const resp = await fetchApi(`/api/estadisticas`);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();

    // Contadores sidebar (0 es un valor válido, no placeholder).
    const setStat = (key, val) => {
      const el = document.querySelector(`[data-stat="${key}"]`);
      if (el) el.textContent = Number(val || 0).toLocaleString('es-CL');
    };
    setStat('activas',       data.activas_hoy);
    setStat('nuevas',        data.nuevas_48h);
    setStat('cierran',       data.cierran_hoy);
    setStat('instituciones', data.instituciones_activas);

    // Pills del hero
    const hsA = document.getElementById('hs-activas');
    const hsN = document.getElementById('hs-nuevas');
    const hsI = document.getElementById('hs-instituciones');
    if (hsA) hsA.textContent = Number(data.activas_hoy || 0).toLocaleString('es-CL');
    if (hsN) hsN.textContent = Number(data.nuevas_48h  || 0).toLocaleString('es-CL');
    if (hsI) hsI.textContent = Number(data.instituciones_activas || 0).toLocaleString('es-CL');

    // Hero (12.1): una sola cifra coherente con la barra superior y stats —
    // instituciones con al menos un concurso activo. Reemplaza el antiguo
    // "N fuentes activas de M instituciones" (dos números que confundían).
    const heroInst = document.getElementById('hero-instituciones-activas');
    if (heroInst) heroInst.textContent = Number(data.instituciones_activas || 0).toLocaleString('es-CL');

    // Sectores
    const sec = Array.isArray(data.por_sector) ? data.por_sector : [];
    if (sec.length) renderSectores(sec);
    else _renderVacio('sectores-lista', 'Aún no hay distribución por sector disponible.');

    // Histórico mensual
    const hist = Array.isArray(data.historico_mensual) ? data.historico_mensual : [];
    if (hist.length) renderHistorico(hist);
    else _renderVacio('historico-lista', 'Histórico mensual no disponible todavía.');

    // Más activas
    const mas = Array.isArray(data.mas_activas) ? data.mas_activas : [];
    if (mas.length) renderMasActivas(mas);
    else _renderVacio('masactivas-lista', 'Sin datos de instituciones activas esta semana.');

  } catch (err) {
    console.warn('No se pudieron cargar estadísticas:', err);
    _marcarContadoresError();
    _renderVacio('sectores-lista',   'No se pudieron cargar los datos. Reintenta en unos minutos.');
    _renderVacio('historico-lista',  'No se pudo cargar el histórico.');
    _renderVacio('masactivas-lista', 'No se pudo cargar la lista de instituciones activas.');
    const lu = document.getElementById('data-last-update');
    if (lu && lu.textContent.includes('cargando')) lu.textContent = 'no disponible';
  }
}

// ── Resumen de fuentes (cuántas están realmente activas en el scraper) ─
async function cargarResumenFuentes() {
  try {
    const resp = await fetchApi(`/api/scraper/resumen`);
    if (!resp.ok) return;
    const data = await resp.json();
    if (!data.disponible) return;
    const activas = data.activas || 0;
    const total = data.total || 0;
    const heroA = document.getElementById('hero-fuentes-activas');
    const heroT = document.getElementById('hero-fuentes-total');
    const footA = document.getElementById('footer-fuentes-activas');
    const footT = document.getElementById('footer-fuentes-total');
    if (heroA) heroA.textContent = activas.toLocaleString('es-CL');
    if (heroT) heroT.textContent = total.toLocaleString('es-CL');
    if (footA) footA.textContent = activas.toLocaleString('es-CL');
    if (footT) footT.textContent = total.toLocaleString('es-CL');
  } catch (err) {
    console.warn('No se pudo cargar resumen de fuentes:', err);
  }
}

function renderSectores(sectores) {
  if (!sectores.length) return;
  const max = sectores[0].total;
  const html = sectores.map(s => {
    const pct = max > 0 ? Math.round((s.total / max) * 100) : 0;
    return `
      <div class="sector-item">
        <span class="sector-nombre">${s.sector || 'Sin sector'}</span>
        <span class="sector-count">${s.total}</span>
      </div>
      <div class="sector-bar"><div class="sector-fill" style="width:${pct}%"></div></div>`;
  }).join('');
  document.getElementById('sectores-lista').innerHTML = html;
}

function renderHistorico(meses) {
  if (!meses.length) return;
  const max = Math.max(...meses.map(m => m.total), 1);
  const MESES_ES = { '01':'Ene','02':'Feb','03':'Mar','04':'Abr','05':'May','06':'Jun',
                     '07':'Jul','08':'Ago','09':'Sep','10':'Oct','11':'Nov','12':'Dic' };
  const html = meses.map((m, i) => {
    const pct = Math.round((m.total / max) * 100);
    const esUltimo = i === meses.length - 1;
    const [, mes] = (m.mes || '').split('-');
    const label = MESES_ES[mes] || m.mes;
    return `
      <div class="hist-mes">
        <span class="hist-label" ${esUltimo ? 'style="color:var(--cielo);font-weight:600"' : ''}>${label}</span>
        <div class="hist-bar-outer">
          <div class="hist-bar-fill" style="width:${pct}%;${esUltimo ? 'background:var(--acento)' : ''}"></div>
        </div>
        <span class="hist-val" ${esUltimo ? 'style="color:var(--acento)"' : ''}>${m.total.toLocaleString('es-CL')}</span>
      </div>`;
  }).join('');
  document.getElementById('historico-lista').innerHTML = html;
}

function renderMasActivas(instituciones) {
  if (!instituciones.length) return;
  const html = instituciones.map(inst => {
    const icono = ICONOS_SECTOR[inst.sector] || '🏢';
    const instId = Number.isFinite(Number(inst.id)) ? Number(inst.id) : 0;
    return `
      <div class="inst-item" role="button" tabindex="0" data-inst-id="${instId}" data-inst-nombre="${escAttr(inst.nombre || '')}">
        <div class="inst-icon">${icono}</div>
        <div class="inst-info">
          <div class="inst-nombre">${escHtml(inst.nombre || 'Institución')}</div>
          <div class="inst-activos">${inst.activas} activos · ${inst.nuevas_semana} nuevos</div>
        </div>
        <span class="inst-arrow">›</span>
      </div>`;
  }).join('');
  const lista = document.getElementById('masactivas-lista');
  lista.innerHTML = html;
  lista.querySelectorAll('.inst-item').forEach(el => {
    const abrir = () => {
      const id = Number.parseInt(el.dataset.instId || '0', 10);
      const nombre = el.dataset.instNombre || '';
      filtrarInstitucion(id, nombre);
    };
    el.addEventListener('click', abrir);
    el.addEventListener('keydown', (ev) => {
      if (ev.key === 'Enter' || ev.key === ' ') {
        ev.preventDefault();
        abrir();
      }
    });
  });
}

function filtrarInstitucion(id, nombre) {
  estado.instituciones = [{ id, nombre: nombre || `Institución #${id}` }];
  estado.institucion_id = String(id);
  _renderChipsInstitucion();
  estado.pagina = 1;
  window.scrollTo({ top: document.getElementById('lista-ofertas').offsetTop - 90, behavior: 'smooth' });
  actualizarVisibilidadCompartirBusqueda();
  cargarOfertas();
}

// ── Etiquetas narrativas de plazo para el modal ───────────────────────────
function plazoDetalle(oferta) {
  const estadoOferta = getOfertaEstado(oferta);
  const dias = estadoOferta.dias;
  if (estadoOferta.key === 'closed') return { clase: 'status-closed', label: 'Convocatoria finalizada', icon: '✕', sub: 'El plazo de postulación ya terminó.' };
  if (estadoOferta.key === 'closing_today') return { clase: 'status-closing-today', label: 'Cierra hoy', icon: '⏰', sub: 'Confirma la hora de cierre en las bases o en el aviso oficial.' };
  if (estadoOferta.key === 'upcoming') return { clase: 'status-upcoming', label: 'Próximamente', icon: 'ℹ', sub: 'La convocatoria aún no abre postulaciones.' };
  if (dias === null || dias === undefined) return { clase: 'status-active', label: 'Disponible', icon: '✓', sub: 'La institución no informó fecha de cierre.' };
  if (dias <= 5) return { clase: 'status-closing-today', label: `Cierra pronto · ${dias} ${dias === 1 ? 'día' : 'días'}`, icon: '⏰', sub: 'Revisa requisitos y postula con anticipación.' };
  return { clase: 'status-active', label: `Disponible · ${dias} ${dias === 1 ? 'día' : 'días'}`, icon: '✓', sub: 'La postulación sigue vigente.' };
}

// ── Modal de detalle ───────────────────────────────────────────────────────
// ── Estado interno del modal: foco previo + listeners de touch ────────────
let _modalLastFocus = null;
let _modalKeydownHandler = null;
let _modalTouchCleanup = null;

function _isWeakSummaryValue(value) {
  if (value == null) return true;
  const normalized = String(value).trim().toLowerCase();
  if (!normalized) return true;
  // Tokens cortos/ambiguos: sólo son "débiles" si el valor ES exactamente eso.
  // Como substring matchearían dentro de palabras normales y descartarían datos
  // válidos — p.ej. 'na' vive en "uNA", "profesioNAl", "ocupacioNAl"; '-' en
  // cualquier guión — dejando fuera "Título profesional de … (excluyente)".
  const exactWeak = [
    '—', '-', 'n/a', 'na', 'no aplica', 'no disponible', 'no informada',
    'no informado', 'no especificada', 'no especificado'
  ];
  if (exactWeak.includes(normalized)) return true;
  // Frases inequívocas: delatan un valor vacío aunque vengan embebidas.
  const phraseWeak = [
    'sin información', 'consultar bases', 'ver bases', 'por definir'
  ];
  return phraseWeak.some((token) => normalized.includes(token));
}

// Filtra valores de formación/título que el sistema no reconoce como dato
// real (placeholders, fragmentos genéricos o demasiado cortos), para no
// presentarlos como campo estructurado (issue #242).
function _esFormacionReconocida(value) {
  const t = String(value == null ? '' : value).trim();
  if (t.length < 6) return false;
  if (_isWeakSummaryValue(t)) return false;
  // Debe tener al menos una palabra alfabética de fondo (evita "N/A", "---", "•").
  if (!/[a-záéíóúñA-ZÁÉÍÓÚÑ]{4,}/.test(t)) return false;
  return true;
}
function _filtrarFormacionDudosa(values) {
  return Array.isArray(values) ? values.filter(_esFormacionReconocida) : [];
}

function _setSummaryField(itemId, value, opts = {}) {
  const { allowWeak = false } = opts;
  const item = document.getElementById(itemId);
  if (!item) return false;
  const valueEl = item.querySelector('.modal-info-val');
  const text = (value == null ? '' : String(value)).trim();
  const useful = !!text && (allowWeak || !_isWeakSummaryValue(text));
  item.hidden = !useful;
  if (useful && valueEl) valueEl.textContent = text;
  return useful;
}

function _renderListInto(listId, values, opts = {}) {
  const { max = 6, emptyText = '', truncateAt = null } = opts;
  const el = document.getElementById(listId);
  if (!el) return 0;
  const items = Array.isArray(values) ? values.filter(Boolean).slice(0, max) : [];
  if (!items.length) {
    el.innerHTML = emptyText ? `<li class="modal-list-empty">${escHtml(emptyText)}</li>` : '';
    el.removeAttribute('data-truncated');
    el.removeAttribute('data-expanded');
    return 0;
  }
  // Truncado con "Ver más" inline: si truncateAt está activo y hay más
  // ítems que el límite, los excedentes se renderizan con
  // `class="modal-list-item--truncated"` y se ocultan vía CSS hasta que
  // el usuario expande la lista.
  const shouldTruncate = truncateAt && items.length > truncateAt;
  if (shouldTruncate) {
    const visible = items.slice(0, truncateAt)
      .map((item) => `<li>${escHtml(String(item))}</li>`).join('');
    const hidden = items.slice(truncateAt)
      .map((item) => `<li class="modal-list-item--truncated">${escHtml(String(item))}</li>`).join('');
    const cuantos = items.length - truncateAt;
    el.innerHTML = `${visible}${hidden}` +
      `<li class="modal-list-toggle">` +
        `<button type="button" data-action="modal-list-expand" data-target="${escAttr(listId)}" data-collapse-label="Ver menos">Ver ${cuantos} más</button>` +
      `</li>`;
    el.setAttribute('data-truncated', 'true');
    el.removeAttribute('data-expanded');
  } else {
    el.innerHTML = items.map((item) => `<li>${escHtml(String(item))}</li>`).join('');
    el.removeAttribute('data-truncated');
    el.removeAttribute('data-expanded');
  }
  return items.length;
}

function _toggleSection(sectionId, visible) {
  const el = document.getElementById(sectionId);
  if (el) el.hidden = !visible;
}

// "Objetivo del cargo": algunos avisos pegan condiciones, requisitos y
// competencias enteras dentro de este campo y el párrafo se vuelve un muro
// de texto que satura el modal. Lo colapsamos a unas pocas líneas (clamp por
// CSS vía `.is-clamped`) y exponemos un botón "Ver más"/"Ver menos".
// Usamos un umbral por caracteres en vez de medir el layout porque el modal
// puede estar oculto al renderizar (offsetHeight == 0) y la medición fallaría.
const _OBJETIVO_UMBRAL_COLAPSO = 260;
function _renderObjetivoColapsable(texto) {
  const p = document.getElementById('modal-objetivo');
  if (!p) return;
  const limpio = String(texto || '');
  p.textContent = limpio;
  const largo = limpio.length > _OBJETIVO_UMBRAL_COLAPSO;
  // Reset: cada apertura del modal reutiliza el mismo nodo, así que partimos
  // siempre colapsado cuando el texto es largo y sin clamp cuando es corto.
  p.classList.toggle('is-clamped', largo);
  const btn = document.getElementById('modal-objetivo-toggle');
  if (btn) {
    btn.hidden = !largo;
    btn.textContent = 'Ver más';
    btn.setAttribute('aria-expanded', 'false');
  }
}

// Marca un subgroupo como "aproximado" cuando la confianza media de la
// categoría está bajo el umbral. Inserta o remueve un span sutil al
// lado del título h5. La idea: que el usuario sepa cuándo confiar
// menos en la clasificación sin esconder los items.
//
// Umbrales (spec §5):
//   confidence >= 0.7 → sin badge (clasificación confiable)
//   0.4 ≤ confidence < 0.7 → badge "~ aproximado"
//   confidence < 0.4 → no debería llegar acá (parser ya filtró)
const _APPROX_BADGE_HTML = '<span class="modal-approx-badge" data-approx-badge="1" title="Clasificación aproximada — revisa el texto completo">~ aproximado</span>';
function _setApproxBadge(secId, confidence) {
  const sec = document.getElementById(secId);
  if (!sec) return;
  const heading = sec.querySelector('h5');
  if (!heading) return;
  const existing = heading.querySelector('[data-approx-badge]');
  // confidence === 0 indica "categoría sin items / no medido", NO baja
  // confianza. Sólo mostramos el badge en el rango medio (0 < x < 0.7).
  const shouldShow = typeof confidence === 'number' && confidence > 0 && confidence < 0.7;
  if (shouldShow && !existing) {
    heading.insertAdjacentHTML('beforeend', ' ' + _APPROX_BADGE_HTML);
  } else if (!shouldShow && existing) {
    existing.remove();
  }
}

// _buildDecisionPoints fue eliminado: todo lo que devolvía ya está visible
// arriba (cargo/institución en el header, estado/cierre en plazo-alert,
// renta/ubicación/tipo/jornada en el grid). El bloque `modal-key-points`
// también fue retirado del DOM para evitar duplicación.

function _collectDataWarnings(oferta) {
  const UI = window.UI_STRINGS || {};
  const warnings = [];
  const inst = String(oferta?.institucion || '').trim();
  const cargo = String(oferta?.cargo || '').trim();
  const descripcion = String(oferta?.descripcion || '').toLowerCase();
  if (!inst || inst.length < 4 || /instituci[oó]n p[úu]blica|municipalidad/i.test(inst)) {
    warnings.push(UI.NOTE_INSTITUCION_AUTODETECTADA
      || 'Institución detectada automáticamente; revisa las bases oficiales antes de postular.');
  }
  if (cargo && descripcion && inst && !descripcion.includes(inst.toLowerCase().slice(0, 8))) {
    warnings.push('El contenido no menciona claramente la institución; valida la fuente oficial.');
  }
  if (!oferta?.region && !oferta?.ciudad) {
    warnings.push(UI.NOTE_UBICACION_FALTANTE
      || 'La ubicación no fue informada con claridad en el aviso original.');
  }
  if (!oferta?.fecha_cierre) {
    warnings.push(UI.NOTE_SIN_FECHA_CIERRE
      || 'No hay fecha de cierre explícita; confirma vigencia en el portal oficial.');
  }
  return warnings;
}

function _focusablesModal() {
  const modal = document.querySelector('#modal .modal');
  if (!modal) return [];
  return Array.from(modal.querySelectorAll(
    'a[href], button:not([disabled]), [tabindex]:not([tabindex="-1"]), input, select, textarea'
  )).filter(el => el.offsetParent !== null || el === document.activeElement);
}

function _instalarFocusTrap() {
  _modalKeydownHandler = (e) => {
    if (e.key !== 'Tab') return;
    const focusables = _focusablesModal();
    if (focusables.length === 0) return;
    const first = focusables[0];
    const last  = focusables[focusables.length - 1];
    if (e.shiftKey && document.activeElement === first) {
      e.preventDefault(); last.focus();
    } else if (!e.shiftKey && document.activeElement === last) {
      e.preventDefault(); first.focus();
    }
  };
  document.addEventListener('keydown', _modalKeydownHandler);
}
function _desinstalarFocusTrap() {
  if (_modalKeydownHandler) {
    document.removeEventListener('keydown', _modalKeydownHandler);
    _modalKeydownHandler = null;
  }
}

// Swipe-down para cerrar el modal en móvil (≤ 600 px)
function _instalarSwipeCierre() {
  if (!window.matchMedia('(max-width: 600px)').matches) return;
  const modalCaja = document.querySelector('#modal .modal');
  const header    = document.querySelector('#modal .modal-header');
  if (!modalCaja || !header) return;
  let startY = null, deltaY = 0, dragging = false;
  const onStart = (e) => {
    if (e.touches.length !== 1) return;
    startY = e.touches[0].clientY; deltaY = 0; dragging = true;
    modalCaja.classList.add('dragging');
  };
  const onMove = (e) => {
    if (!dragging || startY === null) return;
    deltaY = e.touches[0].clientY - startY;
    if (deltaY > 0) {
      modalCaja.style.transform = `translateY(${deltaY}px)`;
      modalCaja.style.opacity = String(Math.max(0.4, 1 - deltaY / 400));
    }
  };
  const onEnd = () => {
    if (!dragging) return;
    dragging = false;
    modalCaja.classList.remove('dragging');
    if (deltaY > 80) {
      cerrarModal(null, true);
    } else {
      modalCaja.style.transform = '';
      modalCaja.style.opacity   = '';
    }
    startY = null; deltaY = 0;
  };
  header.addEventListener('touchstart', onStart, { passive: true });
  header.addEventListener('touchmove',  onMove,  { passive: true });
  header.addEventListener('touchend',   onEnd);
  header.addEventListener('touchcancel', onEnd);
  _modalTouchCleanup = () => {
    header.removeEventListener('touchstart', onStart);
    header.removeEventListener('touchmove',  onMove);
    header.removeEventListener('touchend',   onEnd);
    header.removeEventListener('touchcancel', onEnd);
    modalCaja.style.transform = '';
    modalCaja.style.opacity   = '';
  };
}

// ── Región → nombre canónico para el mapa (claves de MapaChile.counts) ──
const _REGIONES_CANON = [
  'Arica y Parinacota','Tarapacá','Antofagasta','Atacama','Coquimbo','Valparaíso',
  'Metropolitana',"O'Higgins",'Maule','Ñuble','Biobío','La Araucanía','Los Ríos',
  'Los Lagos','Aysén','Magallanes',
];
function regionCanonica(region) {
  const k = (region || '').toString().toLowerCase()
    .normalize('NFD').replace(/[̀-ͯ]/g, '').trim();
  if (!k) return null;
  if (k.includes('arica')) return 'Arica y Parinacota';
  if (k.includes('tarapaca')) return 'Tarapacá';
  if (k.includes('antofagasta')) return 'Antofagasta';
  if (k.includes('atacama')) return 'Atacama';
  if (k.includes('coquimbo')) return 'Coquimbo';
  if (k.includes('valparaiso')) return 'Valparaíso';
  if (k.includes('metropolitana') || k.includes('santiago')) return 'Metropolitana';
  if (k.includes('higgins') || k.includes('ohiggins') || k.includes('libertador')) return "O'Higgins";
  if (k.includes('maule')) return 'Maule';
  if (k.includes('nuble')) return 'Ñuble';
  if (k.includes('biobio') || k.includes('bio bio') || k.includes('bio-bio')) return 'Biobío';
  if (k.includes('araucania')) return 'La Araucanía';
  if (k.includes('los rios')) return 'Los Ríos';
  if (k.includes('los lagos')) return 'Los Lagos';
  if (k.includes('aysen') || k.includes('aisen')) return 'Aysén';
  if (k.includes('magallanes') || k.includes('antartica')) return 'Magallanes';
  return null;
}

// ── Adapta el objeto de la API al esquema que espera FichaOferta ──
// Reusa el parser semántico (window.richText.buildSemanticSections) y los
// helpers de formato existentes. Lo vacío queda null/[] y la ficha lo oculta.
function normalizarOferta(o) {
  const sem = window.richText?.buildSemanticSections
    ? window.richText.buildSemanticSections({ descripcion: o.descripcion || '', requisitos: o.requisitos || '' })
    : null;
  const req = (sem && sem.requisitos) || {};
  const _correoOferta = window.extraerCorreoOferta
    ? window.extraerCorreoOferta((o.descripcion || '') + '\n' + (o.requisitos || ''))
    : null;

  const _icon = (typeof getInstIcon === 'function') ? getInstIcon(o) : null;
  // Resumen breve (comparador): objetivo del cargo o el inicio de la descripción.
  let _resumen = (sem && sem.objetivo) || '';
  if (!_resumen && o.descripcion) {
    _resumen = String(o.descripcion).replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();
  }
  // Tope amplio: el comparador permite EXPANDIR la descripción, así que
  // guardamos bastante más que el resumen corto de antes (180). Igual lo
  // acotamos para no arrastrar descripciones gigantes al localStorage/DOM.
  if (_resumen.length > 600) _resumen = _resumen.slice(0, 597).trimEnd() + '…';

  let portal = null;
  try { if (o.url_oferta) portal = new URL(o.url_oferta).hostname.replace(/^www\./, ''); } catch (e) { /* noop */ }

  // dias_restantes viene del backend; fallback a cálculo desde fecha_cierre.
  let dias = (typeof o.dias_restantes === 'number') ? o.dias_restantes : null;
  if (dias === null && o.fecha_cierre) {
    const hoy = new Date(); hoy.setHours(0, 0, 0, 0);
    dias = Math.round((new Date(o.fecha_cierre + 'T00:00:00') - hoy) / 86400000);
  }

  return {
    cargo:        normalizarTituloOferta(o.cargo) || o.cargo || '',
    institucion:  o.institucion || '',
    verificada:   !!(_icon && _icon.confiable),
    logoHtml:     _icon ? _icon.html : '',
    resumen:      _resumen || null,
    sector:       o.sector || '',
    tipo:         tipoEtiqueta(o.tipo_contrato) || '',
    region:       nombreRegionCompleto(o.region) || o.region || '',
    comuna:       ciudadValida(o.ciudad, o.institucion) || '',
    jornada:      jornadaValida(o.jornada) || '',
    renta:        formatRenta(o.renta_bruta_min, o.renta_bruta_max, o.grado_eus), // string|null (el tipo va en rentaTipo)
    rentaTipo:    o.renta_tipo || null,                                          // 'bruta'|'liquida'|'indeterminada'|null
    rentaRegional: Array.isArray(o.renta_regional) ? o.renta_regional : null,    // [{region,sin_bono,con_bono,notas}]|null
    fechaPublicacion: frescuraTexto(o) || (o.fecha_publicacion ? formatFecha(o.fecha_publicacion) : null),
    fechaCierre:  o.fecha_cierre ? formatFecha(o.fecha_cierre) : null,
    diasRestantes: dias,
    portal,
    portalUrl:    ofertaPostulable(o) ? o.url_oferta : null,
    basesUrl:     basesMostrable(o) ? o.url_bases : null,
    objetivo:     (sem && sem.objetivo) || null,
    funciones:    (sem && sem.funciones) || [],
    requisitos: {
      obligatorios:   req.obligatorios   || [],
      formacion:      _filtrarFormacionDudosa ? _filtrarFormacionDudosa(req.formacion || []) : (req.formacion || []),
      experiencia:    req.experiencia    || [],
      especialidades: req.especialidades || [],
      competencias:   req.competencias   || [],
      documentos:     req.documentos     || [],
      deseables:      req.deseables      || [],
    },
    condiciones:  (sem && sem.condiciones) || [],
    comoPostular: (sem && sem.postulacion) || [],
    // Correo: prioriza el dato estructurado del backend (más confiable que el
    // regex sobre la descripción); si no, cae al reconocido en el cliente.
    email: o.email_postulacion || o.email_consultas || (_correoOferta ? _correoOferta.email : null),
    emailLabel: o.email_postulacion ? 'Correo de postulación'
              : (o.email_consultas ? 'Correo de consultas'
              : (_correoOferta ? _correoOferta.label : null)),
    emailConsultas: (o.email_consultas && o.email_consultas !== o.email_postulacion) ? o.email_consultas : null,
    // Datos estructurados nuevos (empleospublicos). Null si no vienen.
    numeroVacantes: (o.numero_vacantes != null ? o.numero_vacantes : null),
    calidadJuridica: o.calidad_juridica || null,
    estamento: o.estamento || null,
    lugarDesempenio: o.lugar_desempenio || null,
    shareUrl: (o.id != null ? (location.origin + rutaOferta(o.id, o.cargo)) : (o.url_oferta || null)),
  };
}

// Punto de entrada del detalle. Si el componente FichaOferta está cargado,
// usa la ficha nueva; si no (o si falla), cae al modal legacy (#modal).
// Fetch del detalle con reintento ante fallos transitorios (5xx o error de
// red). Cubre el cold-start del backend en Railway al abrir un link
// compartido en frío, que hacía fallar la primera carga del detalle. NO
// reintenta en respuestas 4xx (p.ej. 404: la oferta ya no existe) — esas son
// definitivas y se devuelven tal cual para que la UI muestre el mensaje justo.
async function _fetchOfertaDetalle(ofertaId, { reintentos = 2, esperaMs = 600 } = {}) {
  if (_prefetchCache.has(ofertaId)) {
    const data = await _prefetchCache.get(ofertaId);
    _prefetchCache.delete(ofertaId);
    if (data) return new Response(JSON.stringify(data), { status: 200, headers: { 'Content-Type': 'application/json' } });
  }
  let ultimoError = null;
  for (let intento = 0; intento <= reintentos; intento++) {
    try {
      const resp = await fetchApi(`/api/ofertas/${ofertaId}`);
      if (resp.status >= 500 && intento < reintentos) {
        await new Promise((r) => setTimeout(r, esperaMs * (intento + 1)));
        continue;
      }
      return resp;
    } catch (err) {
      ultimoError = err;
      if (intento < reintentos) {
        await new Promise((r) => setTimeout(r, esperaMs * (intento + 1)));
        continue;
      }
      throw ultimoError;
    }
  }
  throw ultimoError || new Error('No se pudo cargar la oferta');
}

// Pinta el estado de error del modal legacy: oculta el cuerpo/acciones (para
// no dejar el placeholder a medias) y muestra un mensaje claro con la acción
// adecuada. Distingue 404 (oferta retirada, sin reintento) de fallos
// transitorios (ofrece "Reintentar").
function _mostrarErrorDetalle(ofertaId, err) {
  const overlay = document.getElementById('modal');
  if (!overlay) return;
  const es404 = /\b404\b/.test(String(err && err.message));
  const setText = (id, t) => { const el = document.getElementById(id); if (el) el.textContent = t; };
  // Cabecera: limpia datos de placeholder.
  setText('modal-kicker', '');
  const instEl = document.getElementById('modal-institucion');
  if (instEl) { instEl.textContent = ''; instEl.hidden = true; }
  setText('modal-cargo', '');
  const badges = document.getElementById('modal-badges');
  if (badges) badges.innerHTML = '';
  // Oculta cuerpo y acciones; muestra el panel de error.
  const body = overlay.querySelector('.modal-body');
  const actions = overlay.querySelector('.modal-actions');
  if (body) body.hidden = true;
  if (actions) actions.hidden = true;
  setText('modal-error-titulo', es404 ? 'Esta oferta ya no está disponible' : 'No pudimos cargar el detalle');
  setText('modal-error-texto', es404
    ? 'Es posible que el proceso de postulación haya cerrado o que la oferta haya sido retirada.'
    : 'Puede ser un problema temporal de conexión. Inténtalo de nuevo en unos segundos.');
  const retry = document.getElementById('modal-error-retry');
  if (retry) {
    retry.hidden = es404;
    retry.onclick = () => _abrirModalLegacy(ofertaId);
  }
  const panel = document.getElementById('modal-error-panel');
  if (panel) panel.hidden = false;
}

async function abrirModal(ofertaId) {
  window.track?.('offer-view', { id: ofertaId });
  if (window.FichaOferta) {
    try { return await abrirFichaOferta(ofertaId); }
    catch (e) { console.warn('[ficha] fallo, uso modal legacy', e); }
  }
  return _abrirModalLegacy(ofertaId);
}

// Abre la ficha nueva (integracion/ficha-oferta.js) con datos reales.
// Reusa gating (ofertaPostulable/basesMostrable), analytics
// (registrarClicPostular), visor de bases y favoritos existentes.
// Alterna una oferta en el comparador desde la ficha. Devuelve el nuevo
// estado (true=en comparador). Avisa si se alcanzó el máximo.
function _toggleCompararFicha(id) {
  if (!window.Comparador) return false;
  const estabaAntes = Comparador.has(id);
  const ahora = Comparador.toggle(id);
  if (!estabaAntes && ahora === false) {
    (window.mostrarToast || window.alert)('Puedes comparar hasta ' + Comparador.MAX + ' ofertas');
  }
  if (window.repintarComparar) window.repintarComparar();
  return ahora;
}

async function abrirFichaOferta(ofertaId) {
  // Un solo intento: es la ruta primaria (ficha-oferta.js carga antes que
  // app.js). El presupuesto de reintentos vive en la ruta legacy de fallback,
  // que además muestra el panel de error; así no se apilan dos budgets de
  // reintento (ficha + legacy) y el error aparece sin esperas largas.
  const resp = await _fetchOfertaDetalle(ofertaId, { reintentos: 0 });
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
  const o = await resp.json();
  let favs = [];
  favs = leerFavoritos();
  FichaOferta.abrir(normalizarOferta(o), {
    query: estado.q || '',
    profesion: estado.profesion || null,
    region: estado.region || null,
    guardada: favs.some((f) => f.id === o.id),
    onPostular: () => {
      const url = ofertaPostulable(o) ? o.url_oferta : (basesMostrable(o) ? o.url_bases : null);
      if (!url) return;
      registrarClicPostular(o, url);
      window.open(url, '_blank', 'noopener,noreferrer');
    },
    onBases: () => { if (basesMostrable(o)) abrirVisorBases(o); },
    onGuardar: () => toggleFavorito(o),
    comparando: window.Comparador ? Comparador.has(o.id) : false,
    onComparar: () => _toggleCompararFicha(o.id),
  });
}

async function _abrirModalLegacy(ofertaId) {
  const overlay = document.getElementById('modal');
  _modalLastFocus = document.activeElement;
  overlay.classList.add('open');
  window.__updateBackToTopVisibility?.();
  document.body.style.overflow = 'hidden';
  // Restaura el layout normal por si venimos de un estado de error previo
  // (reintento o reapertura): cuerpo/acciones visibles, panel de error oculto.
  const _bodyRestore = overlay.querySelector('.modal-body');
  const _actionsRestore = overlay.querySelector('.modal-actions');
  const _errPanelRestore = document.getElementById('modal-error-panel');
  if (_bodyRestore) _bodyRestore.hidden = false;
  if (_actionsRestore) _actionsRestore.hidden = false;
  if (_errPanelRestore) _errPanelRestore.hidden = true;
  _instalarFocusTrap();
  _instalarSwipeCierre();
  // Foco inicial en el botón principal cuando esté disponible
  setTimeout(() => {
    document.getElementById('modal-btn-postular')?.focus();
  }, 50);

  // Reset de contenido mientras carga (orden: fechas → ubicación → contrato → jornada → renta)
  document.getElementById('modal-kicker').textContent = 'Cargando…';
  const _instElReset = document.getElementById('modal-institucion');
  if (_instElReset) { _instElReset.textContent = ''; _instElReset.hidden = true; }
  document.getElementById('modal-cargo').textContent = '';
  document.getElementById('modal-badges').innerHTML = '';
  document.getElementById('modal-fecha-publicacion').textContent = '—';
  document.getElementById('modal-ubicacion').textContent = '—';
  document.getElementById('modal-tipo-contrato').textContent = '—';
  document.getElementById('modal-jornada').textContent = '—';
  document.getElementById('modal-renta').textContent = '—';
  const _rentaLabelReset = document.getElementById('modal-renta-label');
  if (_rentaLabelReset) _rentaLabelReset.textContent = '💰 Renta bruta';
  document.getElementById('summary-item-publicacion').hidden = false;
  document.getElementById('summary-item-ubicacion').hidden = false;
  document.getElementById('summary-item-tipo').hidden = false;
  document.getElementById('summary-item-jornada').hidden = false;
  document.getElementById('summary-item-renta').hidden = false;
  const summaryNote = document.getElementById('modal-summary-note');
  summaryNote.hidden = true;
  summaryNote.textContent = '';
  document.getElementById('modal-descripcion').innerHTML = '';
  document.getElementById('modal-requisitos').innerHTML = '';
  // Reset de la visibilidad del bloque "Texto completo del aviso"
  // — se recalcula tras fetch en base a si hay descripción/requisitos.
  const _fullTextReset = document.getElementById('modal-descripcion');
  const _fullTextSeccionReset = _fullTextReset ? _fullTextReset.closest('.modal-seccion') : null;
  if (_fullTextSeccionReset) _fullTextSeccionReset.hidden = false;
  _renderListInto('modal-req-obligatorios', []);
  _renderListInto('modal-req-deseables', []);
  _renderListInto('modal-req-experiencia', []);
  _renderListInto('modal-req-formacion', []);
  _renderListInto('modal-req-especialidades', []);
  _renderListInto('modal-req-competencias', []);
  _renderListInto('modal-req-documentos', []);
  _renderListInto('modal-funciones-list', []);
  _renderListInto('modal-condiciones-list', []);
  _renderListInto('modal-postulacion-list', []);
  _renderListInto('modal-residual-list', []);
  _toggleSection('modal-residual-wrap', false);
  // Reset de badges aproximados (se recalculan tras buildSemanticSections).
  document.querySelectorAll('#modal [data-approx-badge]').forEach((b) => b.remove());
  _toggleSection('modal-objetivo-wrap', false);
  _toggleSection('modal-postulacion-wrap', false);
  _toggleSection('modal-data-warning', false);
  _toggleSection('sec-req-obligatorios', false);
  _toggleSection('sec-req-deseables', false);
  _toggleSection('sec-req-experiencia', false);
  _toggleSection('sec-req-formacion', false);
  _toggleSection('sec-req-especialidades', false);
  _toggleSection('sec-req-competencias', false);
  _toggleSection('sec-req-documentos', false);
  document.getElementById('modal-btn-postular').onclick = null;
  document.getElementById('modal-btn-bases').style.display = 'none';
  const alertBox = document.getElementById('modal-plazo-alert');
  alertBox.className = 'modal-plazo-alert status-unknown';
  document.getElementById('modal-plazo-icon').textContent = '•';
  document.getElementById('modal-plazo-label').textContent = '—';
  document.getElementById('modal-plazo-fecha').textContent = '';

  let o;
  try {
    const resp = await _fetchOfertaDetalle(ofertaId);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    o = await resp.json();
  } catch (err) {
    // El fetch (o el parseo) falló: corresponde el panel de error
    // (404 = oferta retirada; 5xx/red = transitorio, con "Reintentar").
    console.error('Error cargando detalle (fetch):', err);
    _mostrarErrorDetalle(ofertaId, err);
    return;
  }

  try {
    const tipoCss  = tipoClase(o.tipo_contrato);
    const tipoLabel = tipoEtiqueta(o.tipo_contrato);
    const regionCompleta = nombreRegionCompleto(o.region);
    const ciudad = ciudadValida(o.ciudad, o.institucion);
    const sector = o.sector || '';
    // En el modal el tipo se indica en la etiqueta (no en el valor) para no
    // duplicar la marca "líquida".
    const renta = formatRenta(o.renta_bruta_min, o.renta_bruta_max, o.grado_eus);
    // Etiqueta del resumen: por defecto "Renta bruta"; si la fuente solo trae
    // líquida, se rotula explícitamente para no inducir a error.
    const rentaLabelEl = document.getElementById('modal-renta-label');
    if (rentaLabelEl) {
      rentaLabelEl.textContent = (o.renta_tipo || '').toLowerCase() === 'liquida'
        ? '💰 Renta líquida'
        : '💰 Renta bruta';
    }
    const detalle = plazoDetalle(o);

    // Jerarquía visual del header:
    //   - kicker: sector (etiqueta institucional secundaria, en mayúsculas)
    //   - institución: entidad contratante destacada en línea propia
    //   - cargo: título principal, con acento visual lateral (ver CSS)
    const institucionTxt = _aplicarAcronimosForzados((o.institucion || '').trim());
    const sectorTxt      = (sector || '').trim();
    document.getElementById('modal-kicker').textContent = sectorTxt.toUpperCase();
    const instEl = document.getElementById('modal-institucion');
    if (instEl) {
      instEl.textContent = institucionTxt || '';
      instEl.hidden = !institucionTxt;
    }
    document.getElementById('modal-cargo').textContent = normalizarTituloOferta(o.cargo) || 'Sin título';
    document.getElementById('modal-badges').innerHTML = [
      `<span class="badge ${tipoCss}">${tipoLabel}</span>`,
      regionCompleta ? `<span class="badge badge-region">🗺 ${escHtml(regionCompleta)}${ciudad ? ' · ' + escHtml(ciudad) : ''}</span>` : '',
    ].join('');

    // Alerta de plazo — aviso breve de urgencia, sin repetir datos del resumen
    alertBox.className = 'modal-plazo-alert ' + detalle.clase;
    document.getElementById('modal-plazo-icon').textContent = detalle.icon;
    document.getElementById('modal-plazo-label').textContent = detalle.label;
    document.getElementById('modal-plazo-fecha').textContent = detalle.sub || '';

    // Resumen ejecutivo (prioriza datos útiles y oculta ruido)
    const jornadaTexto = jornadaValida(o.jornada);
    const ubicacion = [regionCompleta, ciudad].filter(Boolean).join(' · ');
    const fechaPublicacionLabel = o.fecha_publicacion ? formatFecha(o.fecha_publicacion) : 'No informada';
    // La fecha de cierre no entra al grid: ya está en `.modal-plazo-alert`.
    // 5 campos posibles en el resumen (publicación, ubicación, tipo, jornada, renta).
    const visibleCount = [
      _setSummaryField('summary-item-publicacion', fechaPublicacionLabel),
      _setSummaryField('summary-item-ubicacion', ubicacion || ''),
      _setSummaryField('summary-item-tipo', tipoLabel || ''),
      _setSummaryField('summary-item-jornada', jornadaTexto || ''),
      _setSummaryField('summary-item-renta', renta || ''),
    ].filter(Boolean).length;
    // Publicamos el conteo visible para que el CSS elija la mejor grilla
    // (1→1 col, 2→2 col, 3–5→2-3 col). Evita huérfanos.
    const summaryGrid = document.getElementById('modal-info-grid');
    if (summaryGrid) summaryGrid.dataset.count = String(visibleCount);
    if (visibleCount < 2) {
      summaryNote.textContent = window.UI_STRINGS?.NOTE_DATOS_PARCIALES
        || 'Algunos datos no fueron informados claramente por la fuente. Revisa las bases para el detalle completo.';
      summaryNote.hidden = false;
    }

    // Descripción / funciones — formato enriquecido.
    // Umbral bajo para que ambas secciones (Requisitos + Descripción)
    // quepan en el primer viewport con un "Ver más" si hace falta. Los
    // textos cortos (<= umbral) se muestran completos sin truncar.
    // rich-text.js devuelve "" cuando sólo quedan subtítulos huérfanos,
    // así que aquí sólo vemos contenido realmente renderizable.
    // Bloque de texto enriquecido + secciones semánticas: es la parte más
    // dependiente de los datos de la oferta y la más propensa a lanzar
    // (rich-text / buildSemanticSections). La aislamos para que un fallo aquí
    // NO tumbe el modal entero — cabecera, CTA "postular", bases, favorito y
    // compartir igual se renderizan (antes, una excepción acá mostraba
    // "No se pudo obtener el detalle" aunque los datos sí estaban).
    try {
    const desc = o.descripcion || '';
    const descHtml = formatRichText(desc, {
      truncate: true,
      truncateAt: 380,
      suppressHeadings: ['descripción', 'descripción del cargo', 'funciones', 'funciones del cargo']
    });
    const reqTexto = o.requisitos || '';
    const reqHtml  = formatRichText(reqTexto, {
      truncate: true,
      truncateAt: 360,
      suppressHeadings: ['requisitos', 'requisitos principales', 'requisitos del cargo']
    });

    // `modal-descripcion` y `modal-requisitos` viven dentro del mismo
    // <details class="modal-fulltext-details"> en una única `.modal-seccion`.
    // Si ni descripción ni requisitos traen contenido renderizable, se
    // oculta el bloque entero "Texto completo del aviso". No se inyecta
    // fallback acá — las secciones semánticas (funciones/requisitos/...)
    // o el `NOTE_DATOS_PARCIALES` ya cubren el caso de ofertas pobres.
    const reqEl  = document.getElementById('modal-requisitos');
    const descEl = document.getElementById('modal-descripcion');
    const fullTextSeccion = descEl ? descEl.closest('.modal-seccion') : null;
    if (!reqHtml && !descHtml) {
      if (fullTextSeccion) fullTextSeccion.hidden = true;
      descEl && (descEl.innerHTML = '');
      reqEl && (reqEl.innerHTML = '');
    } else {
      if (fullTextSeccion) fullTextSeccion.hidden = false;
      descEl && (descEl.innerHTML = descHtml || '');
      reqEl && (reqEl.innerHTML = reqHtml || '');
    }

    // Parser semántico para separar funciones / requisitos / condiciones.
    const semantic = window.richText?.buildSemanticSections
      ? window.richText.buildSemanticSections({ descripcion: desc, requisitos: reqTexto })
      : null;

    // Render de secciones semánticas. Reglas:
    // - Una sección sin contenido real se oculta COMPLETA (título incluido).
    // - Listas largas se truncan a `truncateAt` y exponen un "Ver N más"
    //   inline que expande la lista in-place sin abrir un modal nuevo.
    //   Spec §6: máx 6 funciones visibles + Ver más; 4 deseables; 4 docs;
    //   etc. `max` sigue siendo el techo absoluto (corte definitivo).
    if (semantic) {
      const countFunc = _renderListInto('modal-funciones-list', semantic.funciones, { max: 12, truncateAt: 6 });
      _toggleSection('modal-funciones-wrap', countFunc > 0);
      const countCond = _renderListInto('modal-condiciones-list', semantic.condiciones, { max: 8, truncateAt: 5 });
      _toggleSection('modal-condiciones-wrap', countCond > 0);
      // Formación: descartar valores no reconocidos antes de mostrarlos.
      const formacionLimpia = _filtrarFormacionDudosa(semantic.requisitos.formacion);
      const countReq = [
        _renderListInto('modal-req-obligatorios', semantic.requisitos.obligatorios, { max: 8, truncateAt: 6 }),
        _renderListInto('modal-req-deseables', semantic.requisitos.deseables, { max: 6, truncateAt: 4 }),
        _renderListInto('modal-req-experiencia', semantic.requisitos.experiencia, { max: 6, truncateAt: 4 }),
        _renderListInto('modal-req-formacion', formacionLimpia, { max: 6, truncateAt: 4 }),
        _renderListInto('modal-req-especialidades', semantic.requisitos.especialidades, { max: 6, truncateAt: 4 }),
        _renderListInto('modal-req-competencias', semantic.requisitos.competencias, { max: 6, truncateAt: 4 }),
        _renderListInto('modal-req-documentos', semantic.requisitos.documentos, { max: 6, truncateAt: 4 }),
      ].reduce((a, b) => a + b, 0);
      _toggleSection('sec-req-obligatorios', semantic.requisitos.obligatorios.length > 0);
      _toggleSection('sec-req-deseables', semantic.requisitos.deseables.length > 0);
      _toggleSection('sec-req-experiencia', semantic.requisitos.experiencia.length > 0);
      _toggleSection('sec-req-formacion', formacionLimpia.length > 0);
      _toggleSection('sec-req-especialidades', semantic.requisitos.especialidades.length > 0);
      _toggleSection('sec-req-competencias', semantic.requisitos.competencias.length > 0);
      _toggleSection('sec-req-documentos', semantic.requisitos.documentos.length > 0);
      _toggleSection('modal-requisitos-wrap', countReq > 0);
      // Badge "~ aproximado" cuando la confianza media de la sub-categoría
      // está por debajo de 0.7. Se aplica sólo a las 7 sub-categorías de
      // requisitos clasificadas vía cascade — funciones/condiciones no
      // pasan por la regla y se asumen confiables.
      const confR = semantic.requisitosConfidence || {};
      _setApproxBadge('sec-req-obligatorios', confR.obligatorios);
      _setApproxBadge('sec-req-deseables', confR.deseables);
      _setApproxBadge('sec-req-experiencia', confR.experiencia);
      _setApproxBadge('sec-req-formacion', confR.formacion);
      _setApproxBadge('sec-req-especialidades', confR.especialidades);
      _setApproxBadge('sec-req-competencias', confR.competencias);
      _setApproxBadge('sec-req-documentos', confR.documentos);
      _toggleSection('modal-objetivo-wrap', !!semantic.objetivo);
      if (semantic.objetivo) {
        _renderObjetivoColapsable(semantic.objetivo);
      }
      _toggleSection('modal-postulacion-wrap', semantic.postulacion.length > 0);
      _renderListInto('modal-postulacion-list', semantic.postulacion, { max: 5 });

      // Pool residual: oraciones que el clasificador no encajó en ninguna
      // categoría con confianza ≥ 0.4. Se exponen al final del bloque
      // "Texto completo del aviso" como bullets — son contenido potencialmente
      // relevante que no merecía un slot propio. Si no hay residuos, el
      // sub-bloque entero queda hidden.
      const residuals = Array.isArray(semantic.residual) ? semantic.residual : [];
      const countResidual = _renderListInto('modal-residual-list', residuals, { max: 12, truncateAt: 5 });
      _toggleSection('modal-residual-wrap', countResidual > 0);
    } else {
      _toggleSection('modal-requisitos-wrap', false);
      _toggleSection('modal-funciones-wrap', false);
      _toggleSection('modal-condiciones-wrap', false);
      _toggleSection('modal-objetivo-wrap', false);
      _toggleSection('modal-postulacion-wrap', false);
      _toggleSection('modal-residual-wrap', false);
    }

    const warnings = _collectDataWarnings(o);
    if (warnings.length) {
      _toggleSection('modal-data-warning', true);
      document.getElementById('modal-data-warning-text').textContent = warnings[0];
    }
    } catch (errTexto) {
      // Datos OK pero el render del texto/secciones falló: ocultamos esas
      // secciones (para no dejar nada a medias) y seguimos con el resto del
      // modal. Logueamos el error real para diagnóstico.
      console.error('[detalle] fallo al renderizar texto/secciones (datos OK):', errTexto, ofertaId);
      const _ftEl = document.getElementById('modal-descripcion');
      const _ftSec = _ftEl ? _ftEl.closest('.modal-seccion') : null;
      if (_ftSec) _ftSec.hidden = true;
      ['modal-funciones-wrap', 'modal-condiciones-wrap', 'modal-objetivo-wrap',
       'modal-postulacion-wrap', 'modal-residual-wrap', 'modal-requisitos-wrap',
       'modal-data-warning'].forEach((id) => _toggleSection(id, false));
    }

    // Botón postular — gateado primero por flag backend, luego por validación cliente.
    const btnPostular = document.getElementById('modal-btn-postular');
    const ofertaOk = ofertaPostulable(o);
    const basesOk  = (o.url_bases_valida === false) ? false
                  : (o.url_bases_valida === true)  ? true
                  : esUrlValida(o.url_bases);
    const urlPostular = ofertaOk ? o.url_oferta : (basesOk && !esPortadaEmpleosPublicos(o.url_bases) ? o.url_bases : null);
    const UI = window.UI_STRINGS || {};
    if (urlPostular) {
      btnPostular.disabled = false;
      btnPostular.textContent = UI.CTA_POSTULAR || 'Ir al portal de postulación →';
      btnPostular.onclick = () => {
        // Defensa en profundidad: aunque el flag backend marque la URL como
        // válida, re-verificamos el esquema http(s) antes de abrirla para no
        // navegar nunca a un `javascript:`/`data:` scrapeado si el backend
        // marcara mal una fila.
        if (!isValidHttpUrl(urlPostular)) return;
        registrarClicPostular(o, urlPostular);
        window.open(urlPostular, '_blank', 'noopener,noreferrer');
      };
    } else {
      btnPostular.disabled = true;
      btnPostular.textContent = UI.CTA_POSTULAR_OFF || 'Postulación no disponible';
      btnPostular.onclick = null;
    }

    // Botón Bases oficiales: sólo si el backend comprobó el enlace (issue #242).
    // Sin comprobar (null) o inválido (false) → se oculta, no se muestra disabled.
    const btnBases = document.getElementById('modal-btn-bases');
    if (basesMostrable(o)) {
      btnBases.style.display = 'inline-flex';
      btnBases.textContent = UI.CTA_BASES || 'Ver bases oficiales';
      btnBases.onclick = () => abrirVisorBases(o);
    } else {
      btnBases.style.display = 'none';
      btnBases.onclick = null;
    }

    // Botón favorito
    const favs = leerFavoritos();
    const btnFav = document.getElementById('modal-btn-favorito');
    const esFavoritaOferta = favs.some(f => f.id === o.id);
    btnFav.textContent = esFavoritaOferta
      ? `♥ ${UI.CTA_GUARDADA || 'Guardada'}`
      : `♡ ${UI.CTA_GUARDAR || 'Guardar'}`;
    btnFav.classList.toggle('btn-modal-sec--activo', esFavoritaOferta);
    btnFav.onclick = () => toggleFavorito(o);

    // Barra de compartir (RRSS + copiar enlace)
    configurarCompartir(o);

  } catch (err) {
    // Último recurso: falló el render de la parte simple (cabecera/resumen/
    // botones) pese a tener datos. Es muy raro tras aislar el texto enriquecido.
    console.error('Error mostrando detalle (datos cargados):', err);
    _mostrarErrorDetalle(ofertaId, err);
  }
}

function cerrarModal(e, force) {
  if (force || e.target === document.getElementById('modal')) {
    cerrarVisorBases({ mantenerScroll: true });
    document.getElementById('modal').classList.remove('open');
    window.__updateBackToTopVisibility?.();
    document.body.style.overflow = '';
    _desinstalarFocusTrap();
    if (_modalTouchCleanup) { _modalTouchCleanup(); _modalTouchCleanup = null; }
    if (_modalLastFocus && typeof _modalLastFocus.focus === 'function') {
      try { _modalLastFocus.focus(); } catch { /* nodo desmontado */ }
    }
    _modalLastFocus = null;
  }
}

let _basesViewerUrl = '';
let _basesViewerLastFocus = null;

function cerrarVisorBases(opts = {}) {
  const { mantenerScroll = false } = opts;
  const overlay = document.getElementById('bases-viewer');
  if (overlay.hidden) return;
  overlay.hidden = true;
  if (!mantenerScroll && !document.getElementById('modal').classList.contains('open')) {
    document.body.style.overflow = '';
  }
  if (_basesViewerLastFocus && typeof _basesViewerLastFocus.focus === 'function') {
    try { _basesViewerLastFocus.focus(); } catch { /* noop */ }
  }
  _basesViewerLastFocus = null;
}

async function copiarEnlaceBases() {
  if (!_basesViewerUrl) return;
  const btn = document.getElementById('bases-action-copy');
  const label = btn.querySelector('span');
  const setCopyText = (txt) => { if (label) label.textContent = txt; else btn.textContent = txt; };
  try {
    await navigator.clipboard.writeText(_basesViewerUrl);
    setCopyText('Enlace copiado ✓');
    btn.classList.add('is-copied');
    setTimeout(() => {
      setCopyText('Copiar enlace');
      btn.classList.remove('is-copied');
    }, 1800);
  } catch {
    prompt('Copia este enlace:', _basesViewerUrl);
  }
}

function abrirVisorBases(oferta) {
  if (!oferta) return;
  const basesUrl = (oferta.url_bases && oferta.url_bases !== oferta.url_oferta) ? oferta.url_bases : oferta.url_oferta;
  if (!esUrlValida(basesUrl)) return;

  _basesViewerLastFocus = document.activeElement;
  _basesViewerUrl = basesUrl;

  const titulo = normalizarTituloOferta(oferta.cargo) || 'Bases oficiales del concurso';
  document.getElementById('bases-viewer-title').textContent = titulo;
  document.getElementById('bases-action-open').href = basesUrl;
  // Preview del destino: dominio + resto de la ruta resumida.
  const urlPreview = document.getElementById('bases-viewer-url');
  if (urlPreview) {
    let previewText = basesUrl;
    try {
      const u = new URL(basesUrl);
      const host = u.hostname.replace(/^www\./, '');
      const path = (u.pathname || '/').replace(/\/+$/, '') || '/';
      previewText = host + (path === '/' ? '' : path);
      if (previewText.length > 68) previewText = previewText.slice(0, 65) + '…';
    } catch { /* URL malformada, mostramos el valor original */ }
    urlPreview.textContent = previewText;
  }
  const btnCopiarBases = document.getElementById('bases-action-copy');
  const copyLabel = btnCopiarBases.querySelector('span');
  if (copyLabel) copyLabel.textContent = 'Copiar enlace';
  btnCopiarBases.classList.remove('is-copied');
  btnCopiarBases.onclick = copiarEnlaceBases;

  document.getElementById('bases-viewer').hidden = false;
  document.body.style.overflow = 'hidden';
}

function abrirVisorBasesPorId(ofertaId) {
  const oferta = _ofertasPorId.get(Number(ofertaId)) || null;
  if (oferta) abrirVisorBases(oferta);
}

// `rutaOferta(id, cargo)` y `slugificarCargo(cargo)` viven en shared-shell.js
// (fuente única, cargada antes que app.js) y se usan como globales aquí y en
// favoritos.js / historial.js. Construyen la ruta canónica /oferta/{id}-{slug}
// con el mismo slug que `_slugify` del backend, evitando el redirect 301.

// Construye el deep-link a esta oferta dentro del dominio actual.
// Ventaja vs compartir oferta.url_oferta directo: el receptor ve nuestra
// previsualización (OG image dinámica) y aterriza en el modal preseleccionado,
// con un solo click para postular. Se limpian hash y query (filtros propios de
// la sesión) para que el enlace sea preciso y apunte sólo a la oferta.
function urlDeepLinkOferta(oferta) {
  const url = new URL(window.location.href);
  url.hash = '';
  url.search = '';
  url.pathname = rutaOferta(oferta.id, oferta.cargo);
  return url.toString();
}

// URL absoluta a la imagen OG dinámica de la oferta (servida por el API).
// El backend responde con Cache-Control agresivo + ETag, así que las
// revisitas son baratas; el browser cachea por días.
function urlImagenOG(ofertaId, formato) {
  const base = API_BASE_ACTIVA || API_BASE || RAILWAY_BACKEND;
  const fmt = formato === 'square' ? 'square' : 'horizontal';
  return `${base}/api/og/${ofertaId}.png?format=${fmt}`;
}

function configurarCompartir(oferta) {
  const url = urlDeepLinkOferta(oferta);
  const titulo = normalizarTituloOferta(oferta.cargo) || 'Oferta laboral';
  const texto = `${titulo} — ${oferta.institucion || 'Institución pública'}`;
  const enc = encodeURIComponent;

  const track = (red) => {
    try { window.umami?.track?.('share', { red, id: oferta.id }); } catch { /* noop */ }
  };

  const btnWa = document.getElementById('share-wa');
  if (btnWa) {
    btnWa.href = `https://wa.me/?text=${enc(texto + ' ' + url)}`;
    btnWa.onclick = () => track('whatsapp');
  }

  const btnLi = document.getElementById('share-li');
  if (btnLi) {
    btnLi.href = `https://www.linkedin.com/sharing/share-offsite/?url=${enc(url)}`;
    btnLi.onclick = () => track('linkedin');
  }

  // Instagram abre nuestro modal de "preview + descargar + copiar enlace".
  // Ese mismo modal se carga sólo cuando el usuario decide compartir —
  // nunca está visible por defecto en el modal de detalle.
  const btnIg = document.getElementById('share-ig');
  if (btnIg) {
    btnIg.onclick = () => {
      track('instagram');
      abrirIG(oferta, url);
    };
  }

  const btnCopy = document.getElementById('share-copy');
  btnCopy.onclick = async () => {
    track('copiar');
    try {
      await navigator.clipboard.writeText(url);
    } catch {
      prompt('Copia este enlace:', url);
      return;
    }
    btnCopy.classList.add('is-copied');
    btnCopy.setAttribute('aria-label', 'Enlace copiado');
    btnCopy.setAttribute('title', '¡Copiado!');
    setTimeout(() => {
      btnCopy.classList.remove('is-copied');
      btnCopy.setAttribute('aria-label', 'Copiar enlace');
      btnCopy.setAttribute('title', 'Copiar enlace');
    }, 1800);
  };
}

// ── QR popover (lazy-loaded library) ──
let _qrLibPromise = null;
const _QR_LIB_SRC = 'https://cdn.jsdelivr.net/npm/qrcode-generator@1.4.4/qrcode.min.js';

function _buscarScriptQR() {
  return Array.from(document.scripts).find((script) => {
    if (script.dataset && script.dataset.qrLib === 'qrcode-generator') return true;
    return script.src === _QR_LIB_SRC;
  }) || null;
}

function _limpiarScriptQR(script) {
  if (script && script.parentNode) script.parentNode.removeChild(script);
}

function _resolverQRLib() {
  if (window.qrcode) return window.qrcode;
  throw new Error('La librería QR se cargó, pero no pudo inicializarse correctamente');
}

function _cargarQRLib() {
  if (window.qrcode) {
    _qrLibPromise = Promise.resolve(window.qrcode);
    return _qrLibPromise;
  }

  if (_qrLibPromise) return _qrLibPromise;

  let script = _buscarScriptQR();
  if (script && script.dataset.qrEstado === 'error') {
    _limpiarScriptQR(script);
    script = null;
  }
  if (script && !window.qrcode && (script.dataset.qrEstado === 'loaded' || script.readyState === 'complete')) {
    _limpiarScriptQR(script);
    script = null;
  }

  if (!script) {
    script = document.createElement('script');
    script.src = _QR_LIB_SRC;
    script.async = true;
    script.dataset.qrLib = 'qrcode-generator';
    script.dataset.qrEstado = 'loading';
    document.head.appendChild(script);
  }

  _qrLibPromise = new Promise((resolve, reject) => {
    const onLoad = () => {
      try {
        script.dataset.qrEstado = 'loaded';
        resolve(_resolverQRLib());
      } catch (err) {
        script.dataset.qrEstado = 'error';
        _limpiarScriptQR(script);
        reject(err);
      }
    };

    const onError = () => {
      script.dataset.qrEstado = 'error';
      _limpiarScriptQR(script);
      reject(new Error('No se pudo cargar la librería QR'));
    };

    script.addEventListener('load', onLoad, { once: true });
    script.addEventListener('error', onError, { once: true });
  }).then((qrcode) => {
    _qrLibPromise = Promise.resolve(qrcode);
    return qrcode;
  }).catch((err) => {
    _qrLibPromise = null;
    throw err;
  });

  return _qrLibPromise;
}

async function abrirQR(url) {
  const pop = document.getElementById('qr-popover');
  const canvas = document.getElementById('qr-canvas');
  const urlEl = document.getElementById('qr-url');
  canvas.innerHTML = '<span style="color:var(--texto3);font-size:13px">Generando…</span>';
  urlEl.textContent = url;
  pop.hidden = false;
  document.body.style.overflow = 'hidden';
  try {
    const qrcode = await _cargarQRLib();
    const qr = qrcode(0, 'M');
    qr.addData(url);
    qr.make();
    canvas.innerHTML = qr.createSvgTag({ scalable: true, margin: 0 });
  } catch (e) {
    canvas.innerHTML = `<span style="color:var(--rojo);font-size:13px">${escHtml(e.message || 'Error generando QR')}</span>`;
  }
}

function cerrarQR() {
  document.getElementById('qr-popover').hidden = true;
  document.body.style.overflow = '';
}

// ── Modal "Compartir oferta" (preview + descarga + enlace) ──
// Se invoca sólo cuando el usuario decide compartir (botón Instagram, o a
// futuro otros triggers). Muestra la imagen OG/IG que verán los contactos,
// el título/institución y un input con el enlace listo para copiar.
//
// El parámetro legacy `ogUrl` ya no se usa — el modal deriva ambas URLs
// (1080x1080 y 1200x630) a partir del `oferta.id` y alterna entre ellas
// con los botones de formato.
function abrirIG(oferta, url /* legacy: ogUrl */) {
  const modal = document.getElementById('ig-modal');
  const dl = document.getElementById('ig-descargar');
  const wa = document.getElementById('ig-whatsapp');
  const img = document.getElementById('share-preview-img');
  const frame = document.getElementById('share-preview-frame');
  const estado = document.getElementById('share-preview-estado');
  const kicker = document.getElementById('share-meta-institucion');
  const titulo = document.getElementById('share-meta-cargo');
  const linkInput = document.getElementById('share-link-input');
  const linkCopy = document.getElementById('share-link-copy');
  const swSq = document.getElementById('share-switch-square');
  const swHz = document.getElementById('share-switch-horizontal');

  // Metadatos de la oferta para contexto.
  if (kicker) kicker.textContent = oferta.institucion || 'Institución pública';
  if (titulo) {
    const t = normalizarTituloOferta(oferta.cargo) || oferta.cargo || 'Oferta laboral';
    titulo.textContent = t;
  }
  if (linkInput) linkInput.value = url;

  // WhatsApp share con texto precompuesto + link.
  if (wa) {
    const texto = `${(oferta.cargo || 'Oferta laboral')} — ${(oferta.institucion || 'Institución pública')}`;
    wa.href = `https://wa.me/?text=${encodeURIComponent(texto + ' ' + url)}`;
  }

  // Carga de preview con switch de formato (square por defecto: el caso
  // de uso principal es Instagram / mensajería cuadrada).
  const urlSquare = urlImagenOG(oferta.id, 'square');
  const urlHorizontal = urlImagenOG(oferta.id, 'horizontal');

  const aplicar = (fmt) => {
    const elegido = fmt === 'horizontal' ? urlHorizontal : urlSquare;
    if (frame) {
      frame.classList.remove('share-preview-frame--error');
      frame.classList.add('share-preview-frame--loading');
      frame.classList.toggle('share-preview-frame--horizontal', fmt === 'horizontal');
    }
    if (estado) { estado.hidden = false; estado.textContent = 'Generando imagen…'; }
    if (img) {
      img.onload = () => {
        if (frame) frame.classList.remove('share-preview-frame--loading');
        if (estado) estado.hidden = true;
      };
      img.onerror = () => {
        if (frame) {
          frame.classList.remove('share-preview-frame--loading');
          frame.classList.add('share-preview-frame--error');
        }
        if (estado) {
          estado.hidden = false;
          estado.textContent = 'No se pudo generar la imagen.';
        }
      };
      img.removeAttribute('src');
      img.src = elegido;
    }
    if (dl) {
      dl.href = elegido;
      dl.setAttribute(
        'download',
        `oferta-${oferta.id}-${fmt === 'horizontal' ? 'og' : 'instagram'}.png`,
      );
    }
    if (swSq) swSq.classList.toggle('is-active', fmt === 'square');
    if (swHz) swHz.classList.toggle('is-active', fmt === 'horizontal');
  };

  if (swSq) swSq.onclick = () => aplicar('square');
  if (swHz) swHz.onclick = () => aplicar('horizontal');
  aplicar('square');

  // Copia del enlace desde el input dedicado.
  if (linkCopy) {
    linkCopy.classList.remove('is-copied');
    linkCopy.textContent = '📋 Copiar';
    linkCopy.onclick = async () => {
      try { await navigator.clipboard.writeText(url); }
      catch {
        if (linkInput) { linkInput.select(); linkInput.setSelectionRange(0, 99999); }
        prompt('Copia este enlace:', url);
        return;
      }
      linkCopy.classList.add('is-copied');
      linkCopy.textContent = '✓ Copiado';
    };
  }

  modal.hidden = false;
  document.body.style.overflow = 'hidden';
}

function cerrarIG() {
  document.getElementById('ig-modal').hidden = true;
  document.body.style.overflow = '';
}

// Cierre por click fuera y por tecla Escape para QR e IG
document.addEventListener('click', (e) => {
  if (e.target.id === 'qr-popover') cerrarQR();
  if (e.target.id === 'ig-modal') cerrarIG();
});
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') {
    if (!document.getElementById('qr-popover')?.hidden) cerrarQR();
    if (!document.getElementById('ig-modal')?.hidden) cerrarIG();
  }
});

function toggleFavorito(oferta) {
  const KEY = 'fav_contrataoplanta';
  let favs = leerFavoritos();
  const idx = favs.findIndex(f => f.id === oferta.id);
  const btn = document.getElementById('modal-btn-favorito');
  if (idx >= 0) {
    favs.splice(idx, 1);
    btn.textContent = '♡ Guardar';
    btn.classList.remove('btn-modal-sec--activo');
  } else {
    favs.push({
      id: oferta.id,
      cargo: normalizarTituloOferta(oferta.cargo),
      institucion: oferta.institucion,
      region: oferta.region,
      fecha_cierre: oferta.fecha_cierre,
      url_oferta: oferta.url_oferta,
      guardado_en: new Date().toISOString(),
    });
    btn.textContent = '♥ Guardado';
    btn.classList.add('btn-modal-sec--activo');
  }
  localStorage.setItem(KEY, JSON.stringify(favs));

  // Sincronizar botón de la tarjeta en el listado si está visible
  const cardBtn = document.querySelector(`.btn-fav-card[data-id="${oferta.id}"]`);
  if (cardBtn) {
    const isFav = favs.some(f => f.id === oferta.id);
    cardBtn.textContent = isFav ? '♥' : '♡';
    cardBtn.title = isFav ? 'Quitar de favoritos' : 'Guardar como favorito';
    cardBtn.classList.toggle('activo', isFav);
    cardBtn.closest('.oferta-card').classList.toggle('favorita', isFav);
  }
  actualizarNavFavs();
}

// ── Autocomplete de institución ────────────────────────────────────────────
let _autocompleteData = [];
let _autocompleteTimer = null;

function initAutocompletarInstitucion() {
  const input    = document.getElementById('input-institucion');
  const dropdown = document.getElementById('autocomplete-dropdown');
  const clearBtn = document.getElementById('btn-clear-inst');
  if (!input) return;

  const chipsWrap = document.getElementById('inst-chips')?.parentElement;
  if (chipsWrap) chipsWrap.addEventListener('click', () => input.focus());

  input.addEventListener('input', () => {
    clearTimeout(_autocompleteTimer);
    const q = input.value.trim();
    if (q.length < 2) { dropdown.style.display = 'none'; return; }
    _autocompleteTimer = setTimeout(() => _buscarInstituciones(q), 300);
  });

  input.addEventListener('keydown', e => {
    if (e.key === 'Escape') { dropdown.style.display = 'none'; input.blur(); }
    if (e.key === 'Enter')  { e.preventDefault(); buscar(); }
    if (e.key === 'Backspace' && !input.value && estado.instituciones.length) {
      _quitarInstitucion(estado.instituciones[estado.instituciones.length - 1].id);
    }
  });

  input.addEventListener('blur', () => {
    setTimeout(() => { dropdown.style.display = 'none'; }, 200);
  });

  clearBtn.addEventListener('click', () => {
    input.value = '';
    clearBtn.style.display = 'none';
    dropdown.style.display = 'none';
    estado.instituciones = [];
    estado.institucion_id = null;
    _renderChipsInstitucion();
    estado.pagina = 1;
    actualizarVisibilidadCompartirBusqueda();
    cargarOfertas();
  });
}

async function _buscarInstituciones(q) {
  try {
    const resp = await fetchApi(`/api/instituciones?q=${encodeURIComponent(q)}&por_pagina=8`);
    if (!resp.ok) return;
    const data = await resp.json();
    _autocompleteData = data.instituciones || data || [];
    const dropdown = document.getElementById('autocomplete-dropdown');
    if (!_autocompleteData.length) { dropdown.style.display = 'none'; return; }

    const idsSeleccionados = new Set(estado.instituciones.map(i => i.id));
    const disponibles = _autocompleteData.filter(inst => !idsSeleccionados.has(inst.id));
    if (!disponibles.length) { dropdown.style.display = 'none'; return; }
    dropdown.innerHTML = disponibles.map((inst) =>
      `<div class="autocomplete-item" data-inst-id="${inst.id}">${escHtml(inst.nombre)}</div>`
    ).join('');

    dropdown.querySelectorAll('.autocomplete-item').forEach(el => {
      el.addEventListener('mousedown', () => {
        const instId = parseInt(el.dataset.instId);
        const inst = _autocompleteData.find(i => i.id === instId);
        if (inst) _seleccionarInstitucion(inst.id, inst.nombre);
      });
    });

    dropdown.style.display = 'block';
  } catch { /* fallo silencioso */ }
}

function _seleccionarInstitucion(id, nombre) {
  if (estado.instituciones.some(i => i.id === id)) return;
  estado.instituciones.push({ id, nombre });
  estado.institucion_id = estado.instituciones.map(i => i.id).join(',');
  const input    = document.getElementById('input-institucion');
  const dropdown = document.getElementById('autocomplete-dropdown');
  input.value = '';
  dropdown.style.display = 'none';
  _renderChipsInstitucion();
  estado.pagina = 1;
  actualizarVisibilidadCompartirBusqueda();
  cargarOfertas();
}

function _quitarInstitucion(id) {
  estado.instituciones = estado.instituciones.filter(i => i.id !== id);
  estado.institucion_id = estado.instituciones.length
    ? estado.instituciones.map(i => i.id).join(',')
    : null;
  _renderChipsInstitucion();
  estado.pagina = 1;
  actualizarVisibilidadCompartirBusqueda();
  cargarOfertas();
}

function _renderChipsInstitucion() {
  const wrap = document.getElementById('inst-chips');
  const clearBtn = document.getElementById('btn-clear-inst');
  if (!wrap) return;
  if (!estado.instituciones.length) {
    wrap.innerHTML = '';
    if (clearBtn) clearBtn.style.display = 'none';
    return;
  }
  if (clearBtn) clearBtn.style.display = 'flex';
  wrap.innerHTML = estado.instituciones.map(i =>
    `<span class="inst-chip" data-id="${i.id}">${escHtml(i.nombre)}<button type="button" class="inst-chip-x" title="Quitar">&times;</button></span>`
  ).join('');
  wrap.querySelectorAll('.inst-chip-x').forEach(btn => {
    btn.addEventListener('click', e => {
      e.stopPropagation();
      const id = parseInt(btn.parentElement.dataset.id);
      _quitarInstitucion(id);
    });
  });
}

async function _cargarNombresInstituciones(ids) {
  try {
    const resp = await fetchApi(`/api/instituciones?por_pagina=1000`);
    if (!resp.ok) return;
    const data = await resp.json();
    const lista = data.instituciones || [];
    estado.instituciones = estado.instituciones.map(inst => {
      const found = lista.find(i => i.id === inst.id);
      return found ? { id: inst.id, nombre: found.nombre } : inst;
    });
    _renderChipsInstitucion();
  } catch { /* fallo silencioso */ }
}

// ── Renta libre ───────────────────────────────────────────────────────────
function formatearRentaInput(inp) {
  const raw = inp.value.replace(/\D/g, '');
  // El wrap se resuelve desde el propio input para soportar renta mínima y
  // máxima (cada una en su .renta-wrap), sin hardcodear el id.
  const wrap = inp.closest('.renta-wrap');
  if (!raw) {
    inp.value = '';
    wrap?.classList.remove('tiene-valor');
    return;
  }
  inp.value = parseInt(raw).toLocaleString('es-CL');
  wrap?.classList.add('tiene-valor');
}

function limpiarRenta() {
  const inp = document.getElementById('filtro-renta-min');
  inp.value = '';
  document.getElementById('renta-wrap').classList.remove('tiene-valor');
  buscar();
}

function limpiarRentaMax() {
  const inp = document.getElementById('filtro-renta-max');
  if (inp) inp.value = '';
  document.getElementById('renta-wrap-max')?.classList.remove('tiene-valor');
  buscar();
}

// ── Búsqueda y filtros ─────────────────────────────────────────────────────
function buscar() {
  const rawQ = document.getElementById('input-cargo').value.trim();
  // Búsqueda por ID: si el usuario escribe solo un número, abrir la oferta directamente.
  const idMatch = rawQ.match(/^#?(\d+)$/);
  if (idMatch) {
    const id = parseInt(idMatch[1], 10);
    if (id > 0) { abrirModal(id); return; }
  }
  if (estado.vista_listado !== 'vigentes') {
    estado.vista_listado = 'vigentes';
    sincronizarTabsListado('vigentes');
    const copyListado = document.getElementById('estado-listado-copy');
    if (copyListado) copyListado.textContent = LISTADO_COPYS.vigentes;
  }
  estado.q         = rawQ;
  estado.region    = document.getElementById('filtro-region').value;
  estado.sector    = document.getElementById('filtro-sector').value;
  estado.nivel     = document.getElementById('filtro-nivel')?.value || '';
  // El campo Ciudad/Comuna fue retirado (API DPA caída). Null-safe: sin él,
  // estado.comunas queda vacío. Antes esto era `getElementById('filtro-ciudad').value`
  // y, al no existir el elemento, lanzaba TypeError abortando toda la búsqueda.
  estado.comunas   = (document.getElementById('filtro-ciudad')?.value || '')
    .split(',')
    .map((c) => c.trim())
    .filter(Boolean);
  estado.ciudad    = estado.comunas[0] || '';
  const rawRenta = document.getElementById('filtro-renta-min').value.replace(/\D/g, '');
  estado.renta_min = rawRenta ? rawRenta : null;
  const rawRentaMax = (document.getElementById('filtro-renta-max')?.value || '').replace(/\D/g, '');
  estado.renta_max = rawRentaMax ? rawRentaMax : null;
  estado.pagina    = 1;
  actualizarVisibilidadCompartirBusqueda();
  // Trackeo de búsqueda: solo disparamos si hay algún filtro aplicado,
  // no en cada keypress vacío. Con debounceBuscar() esto ya sale
  // agregado (1 evento por intento real del usuario).
  if (estado.q || estado.region || estado.sector || estado.renta_min
      || (estado.comunas && estado.comunas.length)) {
    window.track?.('search', {
      q: estado.q || null,
      region: estado.region || null,
      sector: estado.sector || null,
      comunas: (estado.comunas || []).length || null,
      renta_min: estado.renta_min || null,
    });
  }
  cargarOfertas({ medicion: _contextoMedicionBusqueda() });
}

function _contextoMedicionBusqueda() {
  if (estado.vista_listado !== 'vigentes' || !(estado.q || estado.region || estado.profesion
      || estado.sector || estado.nivel || estado.renta_min || estado.renta_max || estado.comunas?.length)) {
    return null;
  }
  // Leer la región que usa el listado, no una selección pendiente del formulario.
  const opciones = document.getElementById('filtro-region')?.options || [];
  const codigo = Array.from(opciones).find(opcion => opcion.value === estado.region)?.dataset.codigo;
  const region = codigo ? String(codigo).padStart(2, '0') : 'sin-region';
  const familia = estado.profesion || window.Profesiones?.detectar(estado.q) || 'sin-clasificar';
  return { region, familia };
}

// Atajos de selección única: activar uno desactiva los demás (no se combinan).
const ATAJOS_EXCLUSIVOS = ['cierra-hoy', 'nuevos', 'sin-experiencia'];

function toggleFiltro(btn, filtro) {
  const esAtajo = ATAJOS_EXCLUSIVOS.indexOf(filtro) !== -1;
  const activando = !btn.classList.contains('activo');
  if (esAtajo && activando) {
    // Apaga los otros atajos (clase + estado) antes de encender este.
    ATAJOS_EXCLUSIVOS.forEach((a) => {
      if (a === filtro) return;
      document.querySelector('.filtro-tag[data-filtro="' + a + '"]')?.classList.remove('activo');
    });
    estado.cierra_pronto = false;
    estado.nuevas = false;
    estado.sin_experiencia = false;
  }

  btn.classList.toggle('activo');

  if (filtro === 'cierra-hoy') {
    estado.cierra_pronto = btn.classList.contains('activo');
  } else if (filtro === 'nuevos') {
    estado.nuevas = btn.classList.contains('activo');
  } else if (filtro === 'sin-experiencia') {
    // Filtro de experiencia (no es un tipo de contrato)
    estado.sin_experiencia = btn.classList.contains('activo');
  } else if (filtro === 'con-correo') {
    estado.solo_con_correo = btn.classList.contains('activo');
  } else if (filtro === 'sin-portal') {
    // Excluir ofertas del portal empleospublicos.cl
    estado.excluir_empleos_publicos = btn.classList.contains('activo');
  } else {
    // Filtro de tipo de contrato
    if (btn.classList.contains('activo')) {
      if (!estado.tipos.includes(filtro)) estado.tipos.push(filtro);
    } else {
      estado.tipos = estado.tipos.filter(t => t !== filtro);
    }
  }

  estado.pagina = 1;
  actualizarVisibilidadCompartirBusqueda();
  cargarOfertas();
}

function setOrdenSelect(sel) {
  estado.orden  = sel.value;
  estado.pagina = 1;
  actualizarVisibilidadCompartirBusqueda();
  guardarPrefs({ orden: estado.orden, orden_personalizado: true });
  cargarOfertas();
}

function setPorPagina(sel) {
  estado.por_pagina = parseInt(sel.value, 10);
  estado.pagina     = 1;
  const prefs = cargarPrefs();
  const porVista = { ...(prefs.por_pagina_por_vista || {}), [estado.vista]: estado.por_pagina };
  guardarPrefs({ por_pagina: estado.por_pagina, por_pagina_por_vista: porVista });
  cargarOfertas();
}

function setVista(modo) {
  if (!['cards','compacta','grid'].includes(modo)) return;
  const vistaAnterior = estado.vista;
  estado.vista = modo;
  guardarPrefs({ vista: modo });
  syncSelectPorPagina({ resetPagina: true });
  // Actualizar botones activos
  ['cards','compacta','grid'].forEach(v => {
    const btn = document.getElementById(`vista-btn-${v}`);
    if (btn) btn.classList.toggle('activo', v === modo);
  });
  // Re-renderizar con nueva vista (sin volver a hacer fetch si ya hay datos)
  const lista = document.getElementById('lista-ofertas');
  if (!lista || lista.children.length === 0) return;
  // Si hay tarjetas visibles, cambiar layout directamente sin refetch
  const nuevaClase = modo === 'grid' ? 'ofertas-lista cuadricula'
                   : modo === 'compacta' ? 'ofertas-lista compacta'
                   : 'ofertas-lista';
  if (lista.className !== nuevaClase || vistaAnterior !== modo) {
    // Necesita re-render porque el markup cambia entre cards y rows
    cargarOfertas();
  }
}

// ── Formulario de alertas ──────────────────────────────────────────────────
async function enviarAlerta() {
  // Si el admin no ha activado las alertas, el widget está en modo
  // "Próximamente": no se envía nada.
  if (document.getElementById('alertas')?.classList.contains('alertas-off')) return;
  const email      = document.getElementById('alerta-email')?.value.trim();
  const keywords   = document.getElementById('alerta-keywords')?.value.trim();
  const region     = document.getElementById('alerta-region')?.value;
  const tipo       = document.getElementById('alerta-tipo')?.value;
  const sector     = document.getElementById('alerta-sector')?.value;
  const frecuencia = document.getElementById('alerta-frecuencia')?.value || 'diaria';
  const btn        = document.getElementById('btn-alerta-submit');

  if (!email || !email.includes('@')) {
    btn.textContent = '⚠️ Ingresa un email válido';
    setTimeout(() => btn.textContent = 'Activar alerta gratuita', 2500);
    return;
  }

  btn.textContent = '⏳ Activando...';
  btn.disabled = true;

  try {
    const body = { email, frecuencia };
    if (keywords)  body.termino       = keywords;
    if (region)    body.region        = region;
    if (tipo)      body.tipo_contrato = tipo;
    if (sector)    body.sector        = sector;

    const resp = await fetchApi(`/api/alertas`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });

    if (resp.ok) {
      const data = await resp.json();
      // Doble opt-in: si la suscripción quedó PENDIENTE de confirmación, no
      // decimos "activada" (aún no lo está); guiamos a revisar el correo.
      const pendiente = data.verificada === false;
      btn.textContent = pendiente ? '✉️ Revisa tu correo' : '✓ ¡Alerta activada!';
      btn.style.background = 'var(--verde)';
      // Limpiar el formulario
      document.getElementById('alerta-email').value = '';
      document.getElementById('alerta-keywords').value = '';
      // Mensaje del backend (confirmación pendiente o alta directa).
      const sugDiv = document.getElementById('mailcheck-suggestion');
      if (sugDiv && data.mensaje) {
        sugDiv.textContent = data.mensaje;
        sugDiv.style.color = pendiente ? 'var(--azul, #1557C0)' : 'var(--verde)';
        sugDiv.style.display = 'block';
      }
      // Trackeo: dispara Umami + el beacon interno (window.track), para que
      // el embudo de conversión del panel cuente las suscripciones.
      (window.track || trackUmami)('alert-subscribe', { region: region || 'todas', frecuencia });
      // Show email typo suggestion if any
      if (data.sugerencia_email && sugDiv) {
        sugDiv.innerHTML = `Nota: ¿Tu email correcto es <strong>${escHtml(data.sugerencia_email)}</strong>?`;
        sugDiv.style.color = 'var(--naran)';
        sugDiv.style.display = 'block';
      }
    } else {
      const errData = await resp.json().catch(() => ({}));
      throw new Error(errData.detail || `HTTP ${resp.status}`);
    }
  } catch (err) {
    btn.textContent = '⚠️ ' + (err.message || 'Error al activar');
    setTimeout(() => {
      btn.textContent = 'Activar alerta gratuita';
      btn.style.background = '';
      btn.disabled = false;
    }, 3000);
  }
}

// ── Inicialización ─────────────────────────────────────────────────────────
// Nota: el botón "Crear alerta" fue retirado del header. El widget de alertas
// sigue disponible en el sidebar (#alertas) y su formulario en #btn-alerta-submit.
document.getElementById('btn-alerta-submit')?.addEventListener('click', enviarAlerta);

// ── Confirmación de suscripción (doble opt-in) ──────────────────────────────
// El correo de verificación enlaza a `?verificar=<token>`. Al cargar la home
// con ese parámetro, confirmamos la suscripción contra la API y mostramos el
// resultado; luego limpiamos el token de la URL para no reintentar al recargar.
async function confirmarSuscripcionDesdeURL() {
  let token = '';
  try {
    token = new URLSearchParams(window.location.search).get('verificar') || '';
  } catch { return; }
  if (!token) return;

  let mensaje, ok = false;
  try {
    const resp = await fetchApi(`/api/alertas/confirmar?token=${encodeURIComponent(token)}`);
    const data = await resp.json().catch(() => ({}));
    ok = resp.ok;
    mensaje = data.mensaje || data.detail ||
      (ok ? 'Suscripción confirmada.' : 'No se pudo confirmar la suscripción.');
  } catch {
    mensaje = 'No se pudo confirmar la suscripción. Revisa tu conexión e intenta de nuevo.';
  }

  // Banner simple, accesible, sin markup no confiable (todo por textContent).
  const banner = document.createElement('div');
  banner.setAttribute('role', 'status');
  banner.style.cssText =
    'position:fixed;left:50%;top:16px;transform:translateX(-50%);z-index:9999;' +
    'max-width:92%;padding:12px 18px;border-radius:10px;font-size:14px;font-weight:600;' +
    'box-shadow:0 6px 24px rgba(0,0,0,.18);color:#fff;background:' +
    (ok ? '#16a34a' : '#dc2626');
  banner.textContent = (ok ? '✓ ' : '⚠️ ') + mensaje;
  document.body.appendChild(banner);
  setTimeout(() => banner.remove(), 6000);

  // Quitar el token de la URL sin recargar (evita reconfirmar / filtrarlo).
  try {
    const url = new URL(window.location.href);
    url.searchParams.delete('verificar');
    window.history.replaceState({}, '', url.pathname + url.search + url.hash);
  } catch { /* noop */ }
}
confirmarSuscripcionDesdeURL();

document.addEventListener('keydown', e => {
  if (e.key !== 'Escape') return;
  const visorAbierto = !document.getElementById('bases-viewer').hidden;
  if (visorAbierto) {
    cerrarVisorBases({ mantenerScroll: true });
    return;
  }
  cerrarModal(null, true);
});

// Activar todos los tipos del catálogo al cargar. Los filtros de cierre/nuevos/
// sin-experiencia quedan inactivos y sólo se activan manualmente.
const _TIPOS_ACTIVABLES = new Set(['planta','contrata','honorarios','codigo_trabajo','otro','no_informa']);
document.querySelectorAll('.filtro-tag.activo[data-filtro]').forEach(btn => {
  const filtro = btn.dataset.filtro;
  if (filtro && _TIPOS_ACTIVABLES.has(filtro)) {
    if (!estado.tipos.includes(filtro)) estado.tipos.push(filtro);
  }
});

// ── Tracking local de clics en Postular (por sector) ─────────────────────
const SECTORES_KEY = 'sectores_explorados_contrataoplanta';
const SECTORES_MAX_EDAD_MS = 1000 * 60 * 60 * 24 * 180; // 6 meses

function _cargarSectoresExplorados() {
  try { return JSON.parse(localStorage.getItem(SECTORES_KEY) || '{}') || {}; }
  catch { return {}; }
}
function _guardarSectoresExplorados(obj) {
  try { localStorage.setItem(SECTORES_KEY, JSON.stringify(obj)); } catch { /* quota */ }
}
function registrarClicPostular(oferta, destino) {
  const medida = _busquedaMedida;
  if (medida && Date.now() <= medida.hasta && medida.ids.has(Number(oferta?.id))
      && destino === oferta?.url_oferta && isValidHttpUrl(destino)) {
    _busquedaMedida = null;
    window.trackBusquedaMedida?.('busqueda_click_oficial', medida.grupo);
  }
  window.track?.('apply-click', {
    id: oferta?.id,
    sector: (oferta?.sector || '').trim() || null,
    institucion: oferta?.institucion_nombre || null,
  });
  const sector = (oferta?.sector || '').trim();
  if (!sector) return;
  const data = _cargarSectoresExplorados();
  const entrada = data[sector] || { clics: 0, ultimo: null };
  entrada.clics += 1;
  entrada.ultimo = new Date().toISOString();
  data[sector] = entrada;
  // Purga lazy: descarta sectores no tocados en 6 meses
  const ahora = Date.now();
  for (const k of Object.keys(data)) {
    const t = data[k]?.ultimo ? new Date(data[k].ultimo).getTime() : 0;
    if (!t || (ahora - t) > SECTORES_MAX_EDAD_MS) delete data[k];
  }
  _guardarSectoresExplorados(data);
  renderSectoresExplorados();
}
function _totalClicsSectores(data) {
  return Object.values(data).reduce((s, v) => s + (v?.clics || 0), 0);
}
// 12.2 — Etiqueta visible del sector. La mayoría de los valores ya son legibles
// (Salud Pública, Ejecutivo Central…); solo el de educación se guarda con un
// value distinto al label del filtro. Aquí lo unificamos para que "sectores
// explorados" muestre la MISMA etiqueta que el filtro y las alertas.
const _SECTOR_LABEL = {
  'Universidad/Educación': 'Educación Superior',
};
function sectorLabel(v) { return _SECTOR_LABEL[v] || v; }

function renderSectoresExplorados() {
  const widget = document.getElementById('widget-sectores-explorados');
  const lista  = document.getElementById('sectores-explorados-lista');
  if (!widget || !lista) return;
  const data = _cargarSectoresExplorados();
  const total = _totalClicsSectores(data);
  if (total < 3) { widget.style.display = 'none'; return; }
  const top = Object.entries(data)
    .map(([sector, v]) => ({ sector, clics: v?.clics || 0 }))
    .sort((a, b) => b.clics - a.clics)
    .slice(0, 3);
  lista.innerHTML = top.map(item => `
    <button type="button" class="sector-explorado" data-sector="${escAttr(item.sector)}">
      <span class="sector-explorado-nombre">${escHtml(sectorLabel(item.sector))}</span>
      <span class="sector-explorado-clics">${item.clics} clic${item.clics === 1 ? '' : 's'}</span>
    </button>
  `).join('');
  widget.style.display = '';
  lista.querySelectorAll('.sector-explorado').forEach(btn => {
    btn.addEventListener('click', () => filtrarPorSectorRapido(btn.dataset.sector));
  });
}
function filtrarPorSectorRapido(sector) {
  if (!sector) return;
  const sel = document.getElementById('filtro-sector');
  if (sel) {
    const opt = Array.from(sel.options).find(o => o.value === sector || o.textContent === sector);
    if (opt) sel.value = opt.value || sector;
  }
  estado.sector = sector;
  estado.pagina = 1;
  window.scrollTo({ top: document.getElementById('lista-ofertas').offsetTop - 90, behavior: 'smooth' });
  cargarOfertas();
}
document.addEventListener('DOMContentLoaded', renderSectoresExplorados);
document.getElementById('btn-reset-sectores')?.addEventListener('click', () => {
  _guardarSectoresExplorados({});
  renderSectoresExplorados();
});

// Contador de favoritos en el nav. Etiqueta fija "♡ Mis favoritos" + el conteo como
// BADGE (no "(N)" inline) — Parte 3.3. El color dorado lo da .nav-link-favs.
function actualizarNavFavs() {
  const favs = leerFavoritos();
  const link = document.getElementById('nav-favoritos');
  if (!link) return;
  const n = favs.length;
  link.innerHTML = '♡ Mis favoritos' + (n > 0 ? ` <span class="nav-fav-badge">${n}</span>` : '');
}
actualizarNavFavs();

// ── Aplicar preferencias guardadas a los controles ────────────────────────
(function aplicarPrefs() {
  const orden = document.getElementById('ctrl-orden');
  if (orden) orden.value = estado.orden;
  syncSelectPorPagina();

  ['cards','compacta','grid'].forEach(v => {
    const btn = document.getElementById(`vista-btn-${v}`);
    if (btn) btn.classList.toggle('activo', v === estado.vista);
  });
})();

// ════════════════════════════════════════════════════════════════
//  POST-AUDIT 2026-04-15 — Parche de producción
//  Event delegation, Escape/click-outside, URL state, a11y extra,
//  helpers de formato chileno, last-updated, back-to-top.
// ════════════════════════════════════════════════════════════════

// ── 1. Event delegation para abrir el modal desde cualquier tarjeta ──
// Reemplaza los onclick="abrirModal(id)" inline (anti-patrón de la auditoría 3.2).
document.getElementById('lista-ofertas')?.addEventListener('click', (e) => {
  if (e.target.closest('.btn-fav-card, .btn-fav-row')) return; // el favorito tiene su lógica
  // Si el click vino de un botón con data-action propio (favoritos,
  // "Ver detalle", "Bases oficiales", etc.), el dispatcher global ya
  // lo maneja — no abrir el modal por encima.
  if (e.target.closest('[data-action]')) return;
  const el = e.target.closest('[data-oferta-id]');
  if (!el) return;
  const id = parseInt(el.dataset.ofertaId, 10);
  if (!isNaN(id)) abrirModal(id);
});
/// Prefetch del detalle al pasar el mouse: al hacer click el modal abre instantáneo.
const _prefetchCache = new Map();
document.getElementById('lista-ofertas')?.addEventListener('mouseenter', (e) => {
  const el = e.target.closest('[data-oferta-id]');
  if (!el) return;
  const id = parseInt(el.dataset.ofertaId, 10);
  if (isNaN(id) || _prefetchCache.has(id)) return;
  const p = fetchApi(`/api/ofertas/${id}`).then(r => r.ok ? r.json() : null).catch(() => null);
  _prefetchCache.set(id, p);
  setTimeout(() => _prefetchCache.delete(id), 120000);
}, true);

// Accesibilidad: Enter / Space también abren el modal cuando la tarjeta tiene foco.
document.getElementById('lista-ofertas')?.addEventListener('keydown', (e) => {
  if (e.key !== 'Enter' && e.key !== ' ') return;
  // Botones internos (favorito, "Ver detalles", chevron de descripción…)
  // manejan su propia tecla — no abrir el modal por encima de ellos.
  if (e.target.closest('.btn-fav-card, .btn-fav-row, [data-action]')) return;
  const el = e.target.closest('[data-oferta-id]');
  if (!el) return;
  e.preventDefault();
  const id = parseInt(el.dataset.ofertaId, 10);
  if (!isNaN(id)) abrirModal(id);
});

// ── 2. Escape cierra el modal + Ctrl/Cmd+K enfoca el buscador ──
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') {
    const visorAbierto = !document.getElementById('bases-viewer').hidden;
    if (visorAbierto) {
      cerrarVisorBases({ mantenerScroll: true });
      return;
    }
    const modal = document.getElementById('modal');
    if (modal && modal.classList.contains('open')) {
      cerrarModal(null, true);
    }
  }
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
    e.preventDefault();
    document.getElementById('input-cargo')?.focus();
  }
});

document.getElementById('bases-viewer')?.addEventListener('click', (e) => {
  if (e.target === document.getElementById('bases-viewer')) {
    cerrarVisorBases({ mantenerScroll: true });
  }
});

// ── 3. Sincronización con la URL (shareable filters) — auditoría 3.5 ──
function construirUrlBusqueda() {
  const url = new URL(window.location.href);
  // Limpiar params previos
  ['q','region','sector','tipos','pagina','ciudad','comunas','renta_min','institucion','orden','cierra_pronto','nuevas','solo_con_correo','vista'].forEach(k => url.searchParams.delete(k));
  const setOrDel = (k, v) => {
    if (v === null || v === undefined || v === '' || v === false ||
        (Array.isArray(v) && v.length === 0)) return;
    url.searchParams.set(k, Array.isArray(v) ? v.join(',') : String(v));
  };
  setOrDel('q', estado.q);
  setOrDel('region', estado.region);
  setOrDel('sector', estado.sector);
  setOrDel('tipos', estado.tipos);
  setOrDel('comunas', estado.comunas);
  setOrDel('ciudad', Array.isArray(estado.comunas) && estado.comunas.length > 0 ? '' : estado.ciudad);
  setOrDel('renta_min', estado.renta_min);
  setOrDel('institucion', estado.institucion_id);
  setOrDel('orden', estado.orden);
  setOrDel('cierra_pronto', estado.cierra_pronto && estado.vista_listado === 'vigentes' ? 'true' : '');
  setOrDel('nuevas', estado.nuevas ? 'true' : '');
  setOrDel('solo_con_correo', estado.solo_con_correo ? 'true' : '');
  setOrDel('excluir_empleos_publicos', estado.excluir_empleos_publicos ? 'true' : '');
  setOrDel('vista', estado.vista_listado !== 'vigentes' ? estado.vista_listado : '');
  setOrDel('pagina', estado.pagina > 1 ? estado.pagina : '');
  return url.toString();
}

function sincronizarURL() {
  try {
    const url = new URL(window.location.href);
    const params = url.searchParams;
    const setOrDel = (k, v) => {
      if (v === null || v === undefined || v === '' || v === false ||
          (Array.isArray(v) && v.length === 0)) {
        params.delete(k);
      } else {
        params.set(k, Array.isArray(v) ? v.join(',') : String(v));
      }
    };
    setOrDel('q', estado.q);
    setOrDel('region', estado.region);
    setOrDel('sector', estado.sector);
    setOrDel('tipos', estado.tipos);
    setOrDel('comunas', estado.comunas);
    setOrDel('ciudad', Array.isArray(estado.comunas) && estado.comunas.length > 0 ? '' : estado.ciudad);
    setOrDel('renta_min', estado.renta_min);
    setOrDel('institucion', estado.institucion_id);
    setOrDel('orden', estado.orden);
    setOrDel('cierra_pronto', estado.cierra_pronto && estado.vista_listado === 'vigentes' ? 'true' : '');
    setOrDel('nuevas', estado.nuevas ? 'true' : '');
    setOrDel('solo_con_correo', estado.solo_con_correo ? 'true' : '');
    setOrDel('excluir_empleos_publicos', estado.excluir_empleos_publicos ? 'true' : '');
    setOrDel('vista', estado.vista_listado !== 'vigentes' ? estado.vista_listado : '');
    setOrDel('pagina', estado.pagina > 1 ? estado.pagina : '');
    window.history.replaceState(null, '', url.toString());
  } catch { /* ignorar */ }
}

// ¿Hay filtros activos que valgan la pena compartir?
function _tiposIguales(a = [], b = []) {
  if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false;
  const as = [...a].sort().join('|');
  const bs = [...b].sort().join('|');
  return as === bs;
}

function hayFiltrosActivos() {
  const tiposFiltran = Array.isArray(estado.tipos) && !_tiposIguales(estado.tipos, TIPOS_POR_DEFECTO);
  return Boolean(
    estado.q?.trim() || estado.region || estado.sector || estado.ciudad || (estado.comunas || []).length ||
    estado.renta_min || estado.instituciones.length || estado.cierra_pronto || estado.nuevas || estado.solo_con_correo ||
    estado.excluir_empleos_publicos ||
    estado.vista_listado !== 'vigentes' || estado.orden !== ORDEN_POR_DEFECTO ||
    tiposFiltran
  );
}

function _tiposEsDefault(tipos = []) {
  if (!Array.isArray(tipos) || tipos.length !== TIPOS_POR_DEFECTO.length) return false;
  return [...tipos].sort().join(',') === [...TIPOS_POR_DEFECTO].sort().join(',');
}

// ¿Hay estado realmente útil para compartir?
// Solo cuenta un filtro/búsqueda real — no preferencias de orden ni pestañas.
function hayEstadoCompartibleReal() {
  const tieneTiposPersonalizados = Array.isArray(estado.tipos) && !_tiposEsDefault(estado.tipos);
  return Boolean(
    estado.q || estado.region || estado.sector || estado.ciudad || (estado.comunas || []).length ||
    estado.renta_min || estado.instituciones.length ||
    estado.cierra_pronto || estado.nuevas || estado.sin_experiencia || estado.solo_con_correo ||
    estado.excluir_empleos_publicos ||
    tieneTiposPersonalizados
  );
}

function actualizarVisibilidadCompartirBusqueda() {
  const hayFiltros = hayEstadoCompartibleReal();
  const btnCompartir = document.getElementById('btn-compartir-busqueda');
  if (btnCompartir) {
    btnCompartir.hidden = !hayFiltros;
    if (!hayFiltros) cerrarCompartirBusqueda();
  }
  // El botón "Limpiar filtros" comparte visibilidad con compartir: sólo
  // aparece cuando hay al menos un filtro activo que cambió el default.
  const btnLimpiar = document.getElementById('btn-limpiar-filtros');
  if (btnLimpiar) btnLimpiar.hidden = !hayFiltros;
}

// Restablece todos los filtros a su estado por defecto: input de cargo,
// región, sector, comuna, renta, institución y chips rápidos. También
// vuelve la pestaña a "vigentes". No toca orden ni vista (preferencias
// del usuario, no filtros de contenido).
function limpiarTodosLosFiltros() {
  const setInputValue = (id, val) => {
    const el = document.getElementById(id);
    if (el) el.value = val;
  };
  setInputValue('input-cargo', '');
  setInputValue('filtro-region', '');
  setInputValue('filtro-sector', '');
  setInputValue('filtro-nivel', '');
  setInputValue('filtro-ciudad', '');
  setInputValue('filtro-renta-min', '');
  setInputValue('filtro-renta-max', '');
  setInputValue('input-institucion', '');
  document.getElementById('renta-wrap')?.classList.remove('tiene-valor');
  document.getElementById('renta-wrap-max')?.classList.remove('tiene-valor');
  const clearInst = document.getElementById('btn-clear-inst');
  if (clearInst) clearInst.style.display = 'none';
  const dropdown = document.getElementById('autocomplete-dropdown');
  if (dropdown) dropdown.style.display = 'none';

  document
    .querySelectorAll('.filtros-tags-wrap .filtro-tag.activo')
    .forEach((t) => t.classList.remove('activo'));

  estado.q = '';
  estado.region = '';
  estado.sector = '';
  estado.ciudad = '';
  estado.comunas = [];
  estado.nivel = '';
  estado.renta_min = null;
  estado.renta_max = null;
  estado.institucion_id = null;
  estado.instituciones = [];
  _renderChipsInstitucion();
  estado.tipos = [...TIPOS_POR_DEFECTO];
  estado.cierra_pronto = false;
  estado.nuevas = false;
  estado.sin_experiencia = false;
  estado.solo_con_correo = false;
  estado.excluir_empleos_publicos = false;
  estado.pagina = 1;

  // Volvemos a la pestaña "Vigentes" — si el usuario estaba en "Cerradas",
  // limpiar filtros implica empezar de cero.
  if (estado.vista_listado !== 'vigentes') {
    estado.vista_listado = 'vigentes';
    sincronizarTabsListado('vigentes');
    const copy = document.getElementById('estado-listado-copy');
    if (copy) copy.textContent = LISTADO_COPYS.vigentes;
  }

  actualizarVisibilidadCompartirBusqueda();
  cargarOfertas();
}

function _resumenFiltros() {
  const partes = [];
  if (estado.q) partes.push(`"${estado.q}"`);
  if (estado.region) partes.push(estado.region);
  if (estado.sector) partes.push(estado.sector);
  if (Array.isArray(estado.comunas) && estado.comunas.length) {
    partes.push(resumenComunasSeleccionadas(estado.comunas));
  } else if (estado.ciudad) {
    partes.push(estado.ciudad);
  }
  if (Array.isArray(estado.tipos) && estado.tipos.length) partes.push(estado.tipos.join('/'));
  return partes.length
    ? `Empleos públicos: ${partes.join(' · ')}`
    : 'Empleos públicos en Chile';
}

function compartirBusquedaContextual(btnRef) {
  if (!hayFiltrosActivos()) return;
  const url = construirUrlBusqueda();
  const titulo = _resumenFiltros();
  if (navigator.share && /Mobi|Android|iPhone|iPad/i.test(navigator.userAgent)) {
    try { window.umami?.track?.('share-busqueda', { red: 'nativo' }); } catch { /* noop */ }
    navigator.share({ title: titulo, text: titulo, url }).catch(() => {});
    return;
  }
  toggleCompartirBusqueda(btnRef);
}

function toggleCompartirBusqueda(btnRef) {
  const pop = document.getElementById('popover-compartir-busqueda');
  if (!pop) return;
  if (!pop.hidden) {
    cerrarCompartirBusqueda();
    return;
  }
  abrirCompartirBusqueda(btnRef);
}

function abrirCompartirBusqueda(btnRef) {
  const pop = document.getElementById('popover-compartir-busqueda');
  if (!pop) return;
  const url = construirUrlBusqueda();
  const titulo = _resumenFiltros();
  const enc = encodeURIComponent;
  const track = (red) => {
    try { window.umami?.track?.('share-busqueda', { red }); } catch { /* noop */ }
  };
  const setHref = (id, href, red) => {
    const el = document.getElementById(id);
    el.href = href;
    el.onclick = () => track(red);
  };
  const btnCopy = document.getElementById('psb-copy');
  if (btnCopy) {
    btnCopy.onclick = async () => {
      try {
        if (navigator.clipboard?.writeText) await navigator.clipboard.writeText(url);
        else window.prompt('Copia este enlace:', url);
      } catch {
        window.prompt('Copia este enlace:', url);
      }
      btnCopy.classList.add('is-copied');
      btnCopy.setAttribute('aria-label', 'Enlace copiado');
      setTimeout(() => {
        btnCopy.classList.remove('is-copied');
        btnCopy.setAttribute('aria-label', 'Copiar enlace de búsqueda');
      }, 1600);
      track('copiar');
    };
  }
  setHref('psb-wa',   `https://wa.me/?text=${enc(titulo + ' ' + url)}`,                          'whatsapp');
  setHref('psb-li',   `https://www.linkedin.com/sharing/share-offsite/?url=${enc(url)}`,        'linkedin');
  setHref('psb-fb',   `https://www.facebook.com/sharer/sharer.php?u=${enc(url)}`,               'facebook');
  setHref('psb-x',    `https://twitter.com/intent/tweet?text=${enc(titulo)}&url=${enc(url)}`,   'x');
  setHref('psb-mail', `mailto:?subject=${enc(titulo)}&body=${enc(titulo + '\n\n' + url)}`,      'email');
  pop.hidden = false;
  const btn = document.getElementById('btn-compartir-busqueda');
  if (btn) btn.setAttribute('aria-expanded', 'true');
}


function cerrarCompartirBusqueda() {
  const pop = document.getElementById('popover-compartir-busqueda');
  if (pop) pop.hidden = true;
  const btn = document.getElementById('btn-compartir-busqueda');
  if (btn) btn.setAttribute('aria-expanded', 'false');
}

async function copiarUrlBusqueda(btnRef) {
  const btn = btnRef || document.getElementById('btn-compartir-busqueda');
  if (!btn) return;
  const url = construirUrlBusqueda();
  const textoOrig = btn.dataset.textoOrig || btn.textContent;
  btn.dataset.textoOrig = textoOrig;
  try {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(url);
    } else {
      window.prompt('Copia este enlace:', url);
    }
    btn.textContent = '✓ Copiado';
    btn.classList.add('btn-copiar-ok');
    btn.classList.add('is-copied');
  } catch {
    window.prompt('Copia este enlace:', url);
    btn.textContent = '✓ Copiado';
    btn.classList.add('is-copied');
  }
  setTimeout(() => {
    btn.textContent = textoOrig;
    btn.classList.remove('btn-copiar-ok');
    btn.classList.remove('is-copied');
  }, 2000);
}

function restaurarFiltrosDesdeURL() {
  try {
    const params = new URLSearchParams(window.location.search);
    if (params.has('q')) {
      estado.q = params.get('q') || '';
      const inp = document.getElementById('input-cargo');
      if (inp) inp.value = estado.q;
    }
    if (params.has('region')) {
      estado.region = params.get('region') || '';
      const sel = document.getElementById('filtro-region');
      if (sel) sel.value = estado.region;
    }
    if (params.has('sector')) {
      estado.sector = params.get('sector') || '';
      const sel = document.getElementById('filtro-sector');
      if (sel) sel.value = estado.sector;
    }
    if (params.has('tipos')) {
      estado.tipos = (params.get('tipos') || '').split(',').filter(Boolean);
      // Sincronizar botones de tipo con el estado restaurado
      document.querySelectorAll('.filtro-tag[data-filtro]').forEach(btn => {
        const filtro = btn.dataset.filtro;
        if (filtro && estado.tipos.includes(filtro)) btn.classList.add('activo');
      });
    }
    if (params.has('institucion')) {
      const raw = params.get('institucion') || '';
      const ids = raw.split(',').map(s => parseInt(s.trim(), 10)).filter(n => n > 0);
      if (ids.length) {
        estado.institucion_id = ids.join(',');
        estado.instituciones = ids.map(id => ({ id, nombre: `#${id}` }));
        _cargarNombresInstituciones(ids);
      }
    }
    if (params.has('comunas')) {
      estado.comunas = (params.get('comunas') || '').split(',').map((c) => c.trim()).filter(Boolean);
      estado.ciudad = estado.comunas[0] || '';
      const inputComunas = document.getElementById('filtro-ciudad');
      if (inputComunas) inputComunas.value = estado.comunas.join(',');
    } else if (params.has('ciudad')) {
      estado.ciudad = params.get('ciudad') || '';
      estado.comunas = estado.ciudad ? [estado.ciudad] : [];
      const inputComunas = document.getElementById('filtro-ciudad');
      if (inputComunas) inputComunas.value = estado.comunas.join(',');
    }
    if (params.has('renta_min')) {
      const renta = Number(params.get('renta_min'));
      if (!Number.isNaN(renta) && renta > 0) {
        estado.renta_min = renta;
        const inputRenta = document.getElementById('filtro-renta-min');
        if (inputRenta) inputRenta.value = Number(renta).toLocaleString('es-CL');
      }
    }
    if (params.has('renta_max')) {
      const renta = Number(params.get('renta_max'));
      if (!Number.isNaN(renta) && renta > 0) {
        estado.renta_max = renta;
        const inputRenta = document.getElementById('filtro-renta-max');
        if (inputRenta) inputRenta.value = Number(renta).toLocaleString('es-CL');
      }
    }
    if (params.has('orden')) {
      estado.orden = params.get('orden') || ORDEN_POR_DEFECTO;
      const selOrden = document.getElementById('ctrl-orden');
      if (selOrden) selOrden.value = estado.orden;
    }
    estado.cierra_pronto = params.get('cierra_pronto') === 'true';
    estado.nuevas = params.get('nuevas') === 'true';
    estado.solo_con_correo = params.get('solo_con_correo') === 'true';
    estado.excluir_empleos_publicos = params.get('excluir_empleos_publicos') === 'true';
    if (params.has('vista')) {
      const vista = params.get('vista');
      if (vista === 'cerradas' || vista === 'vigentes' || vista === 'destacadas') estado.vista_listado = vista;
    }
    // Selectores por data-filtro (el markup usa data-action/data-filtro, no onclick).
    document.querySelector('.filtro-tag[data-filtro="cierra-hoy"]')?.classList.toggle('activo', estado.cierra_pronto);
    document.querySelector('.filtro-tag[data-filtro="nuevos"]')?.classList.toggle('activo', estado.nuevas);
    document.querySelector('.filtro-tag[data-filtro="con-correo"]')?.classList.toggle('activo', estado.solo_con_correo);
    document.querySelector('.filtro-tag[data-filtro="sin-portal"]')?.classList.toggle('activo', estado.excluir_empleos_publicos);
    sincronizarTabsListado(estado.vista_listado);
    const copyListadoInit = document.getElementById('estado-listado-copy');
    if (copyListadoInit) copyListadoInit.textContent = LISTADO_COPYS[estado.vista_listado] || LISTADO_COPYS.vigentes;

    if (params.has('pagina')) {
      const p = parseInt(params.get('pagina'), 10);
      if (!isNaN(p) && p > 0) estado.pagina = p;
    }
  } catch { /* ignorar */ }
}

// Enganchar sincronización: cada vez que cargarOfertas() termina, actualiza la URL.
// Reasignamos la variable local del closure para que las llamadas internas
// (buscar, irPagina, etc.) también pasen por el wrapper.
const _cargarOfertasOriginal = typeof cargarOfertas === 'function' ? cargarOfertas : null;
if (_cargarOfertasOriginal) {
  cargarOfertas = async function(...args) {
    const result = await _cargarOfertasOriginal.apply(this, args);
    sincronizarURL();
    actualizarVisibilidadCompartirBusqueda();
    return result;
  };
}

// ── 4. Formato de fecha chileno DD/MM/YYYY (auditoría 3.8) ──
window.formatFechaCL = function(iso) {
  if (!iso) return '';
  try {
    const d = new Date(iso);
    if (isNaN(d.getTime())) return '';
    return new Intl.DateTimeFormat('es-CL', {
      day: '2-digit', month: '2-digit', year: 'numeric'
    }).format(d);
  } catch { return ''; }
};

// ── 5. "Última actualización" basada en estadisticas.ultima_actualizacion ──
async function mostrarUltimaActualizacion() {
  const absoluta = document.getElementById('data-last-update');
  try {
    const resp = await fetchApi(`/api/estadisticas`);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const data = await resp.json();
    if (!data.ultima_actualizacion) {
      if (absoluta) absoluta.textContent = 'no disponible';
      return;
    }
    const fecha = new Date(data.ultima_actualizacion);
    if (absoluta) {
      absoluta.textContent = fecha.toLocaleString('es-CL', { dateStyle: 'medium', timeStyle: 'short' });
    }
    // La "última actualización" ya se muestra en la cinta superior; no la
    // repetimos en el contador de resultados (evita info duplicada).
  } catch {
    if (absoluta) absoluta.textContent = 'no disponible';
  }
}

// ── 6. Back-to-top flotante (auditoría 3 UX) ──
(function backToTop() {
  const btn = document.createElement('button');
  btn.type = 'button';
  btn.className = 'back-to-top-btn';
  btn.textContent = '↑';
  btn.setAttribute('aria-label', 'Volver al inicio de la página');
  btn.addEventListener('click', () => window.scrollTo({ top: 0, behavior: 'smooth' }));
  document.body.appendChild(btn);
  const updateVisibility = () => {
    const visible = window.scrollY > 400;
    const modalOpen = document.getElementById('modal')?.classList.contains('open');
    btn.classList.toggle('is-visible', visible && !modalOpen);
  };
  window.__updateBackToTopVisibility = updateVisibility;
  window.addEventListener('scroll', updateVisibility, { passive: true });
  updateVisibility();
})();

// ── 7. Aria-pressed dinámico en filtros activos (auditoría 3.11) ──
function actualizarAriaPressed() {
  document.querySelectorAll('[data-filtro-tipo]').forEach(btn => {
    const tipo = btn.dataset.filtroTipo;
    btn.setAttribute('aria-pressed', estado.tipos.includes(tipo) ? 'true' : 'false');
  });
}
document.addEventListener('filtros:cambio', actualizarAriaPressed);

// ── 8. Restaurar filtros antes de la primera carga ──
restaurarFiltrosDesdeURL();

// ── 8.b Deep-link a oferta concreta: ?oferta=ID abre el modal al cargar ──
(function abrirOfertaDesdeURL() {
  try {
    const params = new URLSearchParams(window.location.search);
    const fromQuery = parseInt(params.get('oferta') || '', 10);
    const fromPathMatch = window.location.pathname.match(/^\/oferta\/(\d+)(?:\/)?$/);
    const fromPath = fromPathMatch ? parseInt(fromPathMatch[1], 10) : NaN;
    const id = !isNaN(fromQuery) && fromQuery > 0 ? fromQuery : fromPath;
    if (!isNaN(id) && id > 0) {
      // Esperar al primer pintado para no pelear con la animación de carga.
      window.addEventListener('load', () => setTimeout(() => abrirModal(id), 200));
    }
  } catch { /* ignorar */ }
})();

// ═══ REGIONES DINÁMICAS (API DPA del Estado) ════════════════════════════════
async function cargarRegiones() {
  try {
    const resp = await fetchApi(`/api/regiones`);
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const regiones = await resp.json();

    // Poblar todos los selects de región
    ['filtro-region', 'alerta-region'].forEach(id => {
      const sel = document.getElementById(id);
      if (!sel) return;
      const valorActual = sel.value;
      // Keep first option (placeholder)
      while (sel.options.length > 1) sel.remove(1);
      regiones.forEach(r => {
        const opt = document.createElement('option');
        opt.value = r.nombre;
        opt.textContent = r.nombre;
        opt.dataset.codigo = r.codigo;
        sel.appendChild(opt);
      });
      // Restore previous value if any
      if (valorActual) sel.value = valorActual;
    });

    // Store region codes for comuna loading
    window._regionesDPA = regiones;
    await cargarCatalogoComunas();
    renderResumenComunas();
  } catch (err) {
    console.warn('Error cargando regiones DPA:', err);
  }
}

async function cargarCatalogoComunas() {
  try {
    // El filtro Ciudad/Comuna fue retirado (API DPA del Estado dejó de
    // entregar comunas). Si no está el selector en el DOM, no pedimos nada.
    if (!document.getElementById('comunas-selector')) return;
    if (!Array.isArray(window._regionesDPA) || window._regionesDPA.length === 0) return;
    const peticiones = window._regionesDPA.map(async (r) => {
      const resp = await fetchApi(`/api/regiones/${r.codigo}/comunas`);
      if (!resp.ok) return [];
      const comunas = await resp.json();
      return comunas.map((c) => ({
        nombre: c.nombre,
        region: r.nombre,
        key: comunaNormalizada(c.nombre),
      }));
    });
    const resueltas = await Promise.all(peticiones);
    _comunasCatalogo = resueltas.flat().sort((a, b) => a.nombre.localeCompare(b.nombre, 'es'));
    renderListaComunas();
  } catch (err) {
    console.warn('Error cargando catálogo de comunas:', err);
  }
}

function renderResumenComunas() {
  const resumen = document.getElementById('filtro-comunas-resumen');
  const meta = document.getElementById('filtro-comunas-meta');
  const input = document.getElementById('filtro-ciudad');
  if (!resumen || !meta || !input) return;
  const seleccion = Array.isArray(estado.comunas) ? estado.comunas : [];
  input.value = seleccion.join(',');
  resumen.textContent = resumenComunasSeleccionadas(seleccion);
  meta.textContent = seleccion.length > 1 ? `${seleccion.length} seleccionadas` : '';
}

function renderSeleccionComunas() {
  const cont = document.getElementById('comunas-seleccionadas');
  if (!cont) return;
  if (!_comunasDraft.length) {
    cont.innerHTML = '';
    return;
  }
  cont.innerHTML = _comunasDraft.map((c) => (
    `<span class="comuna-chip">${escHtml(c)} <button type="button" data-remove-comuna="${escAttr(c)}">✕</button></span>`
  )).join('');
  cont.querySelectorAll('button[data-remove-comuna]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const comuna = btn.dataset.removeComuna;
      _comunasDraft = _comunasDraft.filter((c) => c !== comuna);
      renderSeleccionComunas();
      renderListaComunas();
    });
  });
}

function renderListaComunas() {
  const lista = document.getElementById('comunas-lista');
  const q = document.getElementById('filtro-comunas-busqueda')?.value || '';
  if (!lista) return;
  const qNorm = comunaNormalizada(q);
  const filtradas = _comunasCatalogo.filter((item) => {
    if (!qNorm) return true;
    return item.key.includes(qNorm) || comunaNormalizada(item.region).includes(qNorm);
  });
  if (!filtradas.length) {
    lista.innerHTML = '<div class="comunas-vacio">No hay coincidencias para tu búsqueda.</div>';
    return;
  }
  lista.innerHTML = filtradas.map((item) => {
    const checked = _comunasDraft.includes(item.nombre) ? 'checked' : '';
    return `
      <label class="comuna-item">
        <input type="checkbox" value="${escAttr(item.nombre)}" ${checked}>
        <span><strong>${escHtml(item.nombre)}</strong><small>${escHtml(item.region)}</small></span>
      </label>
    `;
  }).join('');
  lista.querySelectorAll('input[type="checkbox"]').forEach((checkbox) => {
    checkbox.addEventListener('change', () => {
      const comuna = checkbox.value;
      if (checkbox.checked) {
        if (!_comunasDraft.includes(comuna)) _comunasDraft.push(comuna);
      } else {
        _comunasDraft = _comunasDraft.filter((c) => c !== comuna);
      }
      _comunasDraft.sort((a, b) => a.localeCompare(b, 'es'));
      renderSeleccionComunas();
    });
  });
}

function abrirSelectorComunas() {
  const panel = document.getElementById('comunas-panel');
  const trigger = document.getElementById('filtro-comunas-trigger');
  if (!panel || !trigger) return;
  _comunasDraft = [...(estado.comunas || [])];
  _comunasPanelAbierto = true;
  panel.hidden = false;
  trigger.setAttribute('aria-expanded', 'true');
  renderSeleccionComunas();
  renderListaComunas();
  document.getElementById('filtro-comunas-busqueda')?.focus();
}

function cerrarSelectorComunas() {
  const panel = document.getElementById('comunas-panel');
  const trigger = document.getElementById('filtro-comunas-trigger');
  if (!panel || !trigger) return;
  _comunasPanelAbierto = false;
  panel.hidden = true;
  trigger.setAttribute('aria-expanded', 'false');
}

function aplicarSelectorComunas() {
  estado.comunas = [..._comunasDraft];
  estado.ciudad = estado.comunas[0] || '';
  renderResumenComunas();
  cerrarSelectorComunas();
  debounceBuscar(150);
}

function inicializarSelectorComunas() {
  const trigger = document.getElementById('filtro-comunas-trigger');
  const cerrar = document.getElementById('comunas-cerrar');
  const limpiar = document.getElementById('comunas-limpiar');
  const aplicar = document.getElementById('comunas-aplicar');
  const search = document.getElementById('filtro-comunas-busqueda');
  if (!trigger || !cerrar || !limpiar || !aplicar || !search) return;

  trigger.addEventListener('click', () => (_comunasPanelAbierto ? cerrarSelectorComunas() : abrirSelectorComunas()));
  cerrar.addEventListener('click', cerrarSelectorComunas);
  limpiar.addEventListener('click', () => {
    _comunasDraft = [];
    search.value = '';
    renderSeleccionComunas();
    renderListaComunas();
  });
  aplicar.addEventListener('click', aplicarSelectorComunas);
  search.addEventListener('input', () => renderListaComunas());
  document.addEventListener('click', (e) => {
    if (!_comunasPanelAbierto) return;
    const wrap = document.getElementById('comunas-selector');
    if (wrap && !wrap.contains(e.target)) cerrarSelectorComunas();
  });
  // Cascading región → comunas: al cambiar la región, limpiamos la
  // selección de comunas (pueden no pertenecer a la nueva región) y
  // refrescamos la UI antes de disparar la búsqueda. Sin esto el
  // usuario puede terminar con comuna de RM + región Valparaíso
  // filtrando y ver 0 resultados sin entender por qué.
  document.getElementById('filtro-region')?.addEventListener('change', () => {
    estado.comunas = [];
    estado.ciudad = '';
    const inputCiudad = document.getElementById('filtro-ciudad');
    if (inputCiudad) inputCiudad.value = '';
    _comunasDraft = [];
    renderResumenComunas();
    if (_comunasPanelAbierto) {
      renderSeleccionComunas();
      renderListaComunas();
    }
    debounceBuscar();
  });
  renderResumenComunas();
}

// ═══ MAILCHECK — Validación de email en tiempo real ═══════════════════════
let _mailcheckTimer = null;
function initMailcheck() {
  const emailInput = document.getElementById('alerta-email');
  if (!emailInput) return;

  // Create suggestion element
  const sugDiv = document.createElement('div');
  sugDiv.id = 'mailcheck-suggestion';
  sugDiv.style.cssText = 'font-size:12px;color:var(--naran);margin-top:4px;display:none;cursor:pointer';
  emailInput.parentNode.insertBefore(sugDiv, emailInput.nextSibling);

  emailInput.addEventListener('blur', async function() {
    const email = this.value.trim();
    if (!email || !email.includes('@')) { sugDiv.style.display = 'none'; return; }

    try {
      const resp = await fetchApi(`/api/validar-email?email=${encodeURIComponent(email)}`);
      if (!resp.ok) return;
      const data = await resp.json();

      if (data.desechable) {
        sugDiv.innerHTML = '⚠️ Este dominio es temporal. Usa un email permanente.';
        sugDiv.style.color = 'var(--rojo)';
        sugDiv.style.display = 'block';
        sugDiv.style.cursor = 'default';
      } else if (data.sugerencia) {
        sugDiv.innerHTML = `¿Quisiste decir <strong>${escHtml(data.sugerencia)}</strong>? <u>Corregir</u>`;
        sugDiv.style.color = 'var(--naran)';
        sugDiv.style.display = 'block';
        sugDiv.style.cursor = 'pointer';
        sugDiv.onclick = () => {
          emailInput.value = data.sugerencia;
          sugDiv.style.display = 'none';
        };
      } else if (!data.valido) {
        sugDiv.innerHTML = `⚠️ ${escHtml(data.motivo || 'Email inválido')}`;
        sugDiv.style.color = 'var(--rojo)';
        sugDiv.style.display = 'block';
        sugDiv.style.cursor = 'default';
      } else {
        sugDiv.style.display = 'none';
      }
    } catch {
      sugDiv.style.display = 'none';
    }
  });

  emailInput.addEventListener('input', () => { sugDiv.style.display = 'none'; });
}

// ═══ MEILISEARCH — Autocompletado de cargos ═══════════════════════════════
let _meiliTimer = null;
function initMeilisearchAutocomplete() {
  const input = document.getElementById('input-cargo');
  if (!input) return;

  // Create dropdown container
  const wrap = input.parentNode;
  wrap.style.position = 'relative';
  const dropdown = document.createElement('div');
  dropdown.id = 'meili-autocomplete';
  dropdown.style.cssText = `
    position:absolute;top:100%;left:0;right:0;z-index:50;
    background:var(--blanco);border:1px solid var(--borde);border-top:none;
    border-radius:0 0 8px 8px;box-shadow:var(--sombra);
    max-height:280px;overflow-y:auto;display:none;
  `;
  wrap.appendChild(dropdown);

  input.addEventListener('input', function() {
    const q = this.value.trim();
    clearTimeout(_meiliTimer);
    if (q.length < 2) { dropdown.style.display = 'none'; return; }

    _meiliTimer = setTimeout(async () => {
      try {
        const resp = await fetchApi(`/api/autocompletar?q=${encodeURIComponent(q)}&limite=8`);
        if (!resp.ok) { dropdown.style.display = 'none'; return; }
        const sugerencias = await resp.json();

        if (!sugerencias.length) { dropdown.style.display = 'none'; return; }

        dropdown.innerHTML = sugerencias.map(s => `
          <div class="meili-item" style="padding:10px 14px;cursor:pointer;border-bottom:1px solid var(--bg2);
            font-size:13px;transition:background .1s"
            onmouseenter="this.style.background='var(--bg2)'"
            onmouseleave="this.style.background=''"
            data-cargo="${escAttr(s.cargo)}">
            <div style="font-weight:500;color:var(--texto)">${s.cargo_highlight ? sanitizeHighlightHtml(s.cargo_highlight) : escHtml(s.cargo)}</div>
            <div style="font-size:11px;color:var(--texto3);margin-top:2px">${escHtml(s.institucion)}${s.region ? ' · ' + escHtml(s.region) : ''}</div>
          </div>
        `).join('');
        dropdown.style.display = 'block';

        dropdown.querySelectorAll('.meili-item').forEach(item => {
          item.addEventListener('click', () => {
            input.value = item.dataset.cargo;
            dropdown.style.display = 'none';
            buscar();
            // Umami: track search selection
            if (typeof umami !== 'undefined') umami.track('search-autocomplete', { cargo: item.dataset.cargo });
          });
        });
      } catch {
        dropdown.style.display = 'none';
      }
    }, 150);
  });

  // Hide dropdown on blur (with delay for click)
  input.addEventListener('blur', () => setTimeout(() => dropdown.style.display = 'none', 200));
  input.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') dropdown.style.display = 'none';
  });
}

// ═══ UMAMI — Eventos personalizados ═══════════════════════════════════════
function trackUmami(evento, datos) {
  if (typeof umami !== 'undefined') {
    try { umami.track(evento, datos); } catch {}
  }
}

// Track search events
const _originalBuscar = typeof buscar === 'function' ? buscar : null;

// Wrap buscar to add analytics
(function() {
  const realBuscar = window.buscar;
  if (!realBuscar) return;
  window.buscar = function() {
    const q = document.getElementById('input-cargo')?.value?.trim();
    const region = document.getElementById('filtro-region')?.value;
    if (q || region) {
      trackUmami('search', { query: q || '', region: region || '' });
    }
    return realBuscar.apply(this, arguments);
  };
})();

// ═══ INICIALIZACIÓN DE INTEGRACIONES ══════════════════════════════════════
inicializarSelectorComunas();
cargarRegiones();
initMailcheck();
initMeilisearchAutocomplete();

// ── Handlers inline → listeners (CSP `script-src 'self'` bloquea `onchange=`,
//    `oninput=`, etc). Reemplazamos los del HTML con listeners reales. ──
(function bindInlineFallbacks() {
  var ordenSel = document.getElementById('ctrl-orden');
  if (ordenSel) ordenSel.addEventListener('change', function () { setOrdenSelect(this); });

  var porPagSel = document.getElementById('ctrl-por-pagina');
  if (porPagSel) porPagSel.addEventListener('change', function () { setPorPagina(this); });

  // Renta mínima y máxima: ambos inputs tenían handlers inline (oninput /
  // onkeydown) que la CSP bloquea. Antes solo se reataba el MÍNIMO, así que
  // el MÁXIMO quedaba sin formateo ni Enter. Reatamos los dos.
  ['filtro-renta-min', 'filtro-renta-max'].forEach(function (id) {
    var inp = document.getElementById(id);
    if (!inp) return;
    inp.addEventListener('input', function () { formatearRentaInput(this); });
    inp.addEventListener('keydown', function (e) {
      if (e.key === 'Enter') { buscar(); this.blur(); }
    });
  });
})();

// ── Estado del widget de alertas (Próximamente / activo) ─────────────
// El widget arranca deshabilitado en el HTML (.alertas-off + campos
// disabled). Esta función lo habilita o lo deja atenuado según la
// config del admin. Por defecto queda deshabilitado.
function aplicarEstadoAlertas(habilitado) {
  const widget = document.getElementById('alertas');
  if (!widget) return;
  const form      = widget.querySelector('.alerta-form');
  const controles = widget.querySelectorAll('.alerta-form input, .alerta-form select, .alerta-form button');
  if (habilitado) {
    widget.classList.remove('alertas-off');
    widget.setAttribute('data-alertas', 'on');
    controles.forEach(el => { el.disabled = false; });
    if (form) form.removeAttribute('aria-hidden');
  } else {
    widget.classList.add('alertas-off');
    widget.setAttribute('data-alertas', 'off');
    controles.forEach(el => { el.disabled = true; });
    if (form) form.setAttribute('aria-hidden', 'true');
  }
}

// ── Configuración del sitio (banner / mantenimiento / footer extra) ──
// Editable desde el panel de gestión; el backend la expone en
// GET /api/site-config. Si el endpoint falla, el sitio sigue normal.
async function cargarSiteConfig() {
  let conf = {};
  try {
    const r = await fetchApi('/api/site-config');
    if (!r || !r.ok) return;
    const resp = await r.json();        // fetchApi devuelve el Response: faltaba parsear
    conf = (resp && resp.config) || {};
  } catch (_) { return; }

  // Banner de aviso (texto plano — textContent evita inyección)
  if (conf.banner_activo === 'true' && (conf.banner_mensaje || '').trim()) {
    let banner = document.getElementById('site-config-banner');
    if (!banner) {
      banner = document.createElement('div');
      banner.id = 'site-config-banner';
      banner.setAttribute('role', 'status');
      banner.style.cssText = 'background:#1d4ed8;color:#fff;text-align:center;' +
        'padding:8px 14px;font-size:14px;line-height:1.4';
      document.body.insertBefore(banner, document.body.firstChild);
    }
    banner.textContent = conf.banner_mensaje.trim();
  }

  // Aviso de mantenimiento (no bloquea el sitio; avisa de forma visible)
  if (conf.mantenimiento === 'true' && !document.getElementById('site-config-mantenimiento')) {
    const aviso = document.createElement('div');
    aviso.id = 'site-config-mantenimiento';
    aviso.setAttribute('role', 'alert');
    aviso.style.cssText = 'background:#b45309;color:#fff;text-align:center;' +
      'padding:8px 14px;font-size:14px;font-weight:600';
    aviso.textContent = '⚠️ Sitio en mantención — algunos datos pueden estar desactualizados.';
    document.body.insertBefore(aviso, document.body.firstChild);
  }

  // Alertas por email: deshabilitadas por defecto ("Próximamente").
  // Solo se habilitan si el admin las activó (alertas_activas === 'true').
  aplicarEstadoAlertas(conf.alertas_activas === 'true');

  // Footer extra: HTML de confianza del OPERADOR. `footer_extra` sólo se puede
  // escribir vía `PUT /config`, protegido por rol `admin` (require_admin). Es un
  // sink de innerHTML intencional (permite markup en el footer); su seguridad
  // depende de que la escritura de site-config siga exigiendo admin. No inyectar
  // aquí datos de fuentes no confiables (scrapers, usuarios).
  if ((conf.footer_extra || '').trim()) {
    const anchor = document.getElementById('site-footer');
    if (anchor) {
      const extra = document.createElement('div');
      extra.id = 'site-config-footer-extra';
      extra.style.cssText = 'text-align:center;padding:10px 14px;font-size:13px;color:#64748b';
      extra.innerHTML = conf.footer_extra;
      anchor.insertAdjacentElement('afterend', extra);
    }
  }

}

// ── Integración: chips de profesión + mapa de vacantes ──────────────
// Conteo de ofertas vigentes por región (cliente, sin endpoint de facetas).
async function _contarOfertasRegion(region) {
  try {
    const r = await fetchApi(`/api/ofertas?region=${encodeURIComponent(region)}&por_pagina=1&vista=vigentes`);
    if (r.ok) { const d = await r.json(); return d.total || 0; }
  } catch (e) { /* noop */ }
  return 0;
}

// Mapa 2 columnas: izquierda el mapa, derecha el panel con las ofertas de la
// región tocada (MapaChile.render devuelve api.setPanel / api.cargando).
// Obtiene los conteos por región (canónicos) en UN solo request. Cacheable:
// se dispara en segundo plano al cargar la página para que, al abrir el mapa,
// los números ya estén listos.
let _mapaCountsPromise = null;
async function _obtenerMapaCounts() {
  const counts = {};
  try {
    const r = await fetchApi('/api/estadisticas');
    if (r.ok) {
      const d = await r.json();
      for (const fila of (d.por_region || [])) {
        const canon = regionCanonica(fila.region);
        if (canon) counts[canon] = (counts[canon] || 0) + (Number(fila.total) || 0);
      }
      return counts;
    }
  } catch (e) { /* cae al fallback */ }
  // Fallback: conteo por región (lento) si estadísticas falla, para no dejar
  // el mapa permanentemente sin números.
  await Promise.all(_REGIONES_CANON.map(async (reg) => { counts[reg] = await _contarOfertasRegion(reg); }));
  return counts;
}

function _prefetchMapaCounts() {
  if (!_mapaCountsPromise) _mapaCountsPromise = _obtenerMapaCounts();
  return _mapaCountsPromise;
}

async function _renderMapaConteos() {
  const host = document.getElementById('mapa-chile');
  if (!host || !window.MapaChile) return;
  let api;
  const onSel = async (region) => {
    if (api && api.cargando) api.cargando();
    try {
      const r = await fetchApi(`/api/ofertas?region=${encodeURIComponent(region)}&vista=vigentes&por_pagina=20&orden=cierre`);
      const d = await r.json();
      const items = d.ofertas || [];
      const filas = items.length
        ? `<div class="ofertas-lista compacta">${items.map(renderRowCompacta).join('')}</div>`
        : '<div class="cop-mapx-hint"><p>No hay ofertas vigentes en esta región.</p></div>';
      if (api && api.setPanel) api.setPanel(`<div class="cop-mapx-title">📍 ${region} <span class="n">· ${items.length} oferta${items.length === 1 ? '' : 's'}</span></div>${filas}`);
      if (window.repintarComparar) window.repintarComparar();
    } catch (e) {
      if (api && api.setPanel) api.setPanel('<div class="cop-mapx-hint"><p>No se pudieron cargar las ofertas.</p></div>');
    }
  };
  // Dibuja el mapa de inmediato; los conteos suelen venir ya precargados
  // (_prefetchMapaCounts se dispara al cargar la página), así que el repintado
  // con números es casi instantáneo al abrir.
  api = MapaChile.render(host, { counts: {}, selected: regionCanonica(estado.region), onSelect: onSel });
  const counts = await _prefetchMapaCounts();
  api = MapaChile.render(host, { counts, selected: regionCanonica(estado.region), onSelect: onSel });
}

function _initIntegracion() {
  // Chips de profesión (sin counts: muestra todas las familias).
  const chipsHost = document.getElementById('chips-profesion');
  if (chipsHost && window.Profesiones) {
    Profesiones.renderChips(chipsHost, {
      selected: estado.profesion || 'all',
      onSelect: (fam) => {
        estado.profesion = fam || '';
        estado.pagina = 1;
        cargarOfertas({ medicion: _contextoMedicionBusqueda() });
      },
    });
  }
  // Mapa de vacantes (carga perezosa al abrir).
  const btnMapa = document.getElementById('btn-mapa-toggle');
  const wrapMapa = document.getElementById('mapa-chile-wrap');
  if (btnMapa && wrapMapa && window.MapaChile) {
    let cargado = false;
    // Precarga los conteos por región en segundo plano (request único), para
    // que al abrir el mapa los números aparezcan de inmediato en vez de
    // quedar vacíos hasta que el usuario interactúe.
    _prefetchMapaCounts();
    btnMapa.addEventListener('click', () => {
      const abrir = wrapMapa.hidden;
      wrapMapa.hidden = !abrir;
      btnMapa.setAttribute('aria-expanded', String(abrir));
      // Con el mapa abierto, el listado general de abajo se oculta (las ofertas
      // se exploran desde el panel del mapa por región). Al cerrarlo, vuelve.
      const lista = document.getElementById('lista-ofertas');
      const pag = document.getElementById('paginacion');
      const hdr = document.querySelector('.oferta-row-header');
      if (lista) lista.style.display = abrir ? 'none' : '';
      if (pag) pag.style.display = abrir ? 'none' : '';
      if (hdr) hdr.style.display = abrir ? 'none' : '';
      btnMapa.classList.toggle('is-on', abrir);
      if (abrir && !cargado) { cargado = true; _renderMapaConteos(); }
    });
    // Click en una fila del panel del mapa → abre la ficha.
    host_clickFichaDesdePanel(document.getElementById('mapa-chile'));
  }

  // ── Comparador de ofertas ──────────────────────────────────────────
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
      fetchOferta: async (id) => (await fetchApi(`/api/ofertas/${id}`)).json(),
      normalizar: (raw) => normalizarOferta(raw),
      onVerDetalles: (id) => abrirModal(id),
    });

    window.repintarComparar = () => {
      const n = Comparador.count();
      tray.classList.toggle('is-on', n > 0);
      const nEl = tray.querySelector('#cmp-tray-n');
      if (nEl) nEl.textContent = n;
      const lblEl = tray.querySelector('#cmp-tray-lbl');
      if (lblEl) lblEl.textContent = (n === 1 ? 'oferta seleccionada' : 'ofertas seleccionadas');
      document.querySelectorAll('.cop-cmp-btn[data-oferta-id]').forEach((b) => {
        const on = Comparador.has(b.getAttribute('data-oferta-id'));
        b.classList.toggle('is-on', on);
        // En tarjetas/filas el botón es sólo ícono (secundario).
        b.innerHTML = on ? CMP_SVG_CHECK : CMP_SVG_SWAP;
        b.title = on ? 'Quitar de comparar' : 'Comparar oferta';
      });
    };
    Comparador.onChange(window.repintarComparar);
  }
}

// Delegación: abrir la ficha al clickear una fila dentro de un contenedor
// (p.ej. el panel del mapa). Ignora clicks en botones con data-action propio.
function host_clickFichaDesdePanel(host) {
  if (!host) return;
  host.addEventListener('click', (e) => {
    if (e.target.closest('[data-action]')) return; // fav / comparar tienen su lógica
    const row = e.target.closest('[data-oferta-id]');
    if (!row) return;
    const id = parseInt(row.dataset.ofertaId, 10);
    if (!isNaN(id)) abrirModal(id);
  });
}

// Carga inicial — sync setup primero, luego requests en paralelo
initAutocompletarInstitucion();
_initIntegracion();
Promise.all([
  cargarOfertas(),
  cargarEstadisticas(),
  cargarResumenFuentes(),
  mostrarUltimaActualizacion(),
  cargarSiteConfig(),
]);
// Polling inteligente: pausa cuando el tab está oculto para no gastar requests.
let _pollingActualizacion = setInterval(mostrarUltimaActualizacion, 5 * 60 * 1000);
document.addEventListener('visibilitychange', () => {
  if (document.hidden) {
    clearInterval(_pollingActualizacion);
    _pollingActualizacion = null;
  } else {
    if (!_pollingActualizacion) {
      mostrarUltimaActualizacion();
      _pollingActualizacion = setInterval(mostrarUltimaActualizacion, 5 * 60 * 1000);
    }
  }
});

// ── Parte 10 — Aviso de nuevas ofertas sin F5 ─────────────────────────────
// Polling liviano (90 s + al recuperar el foco) comparando el `total` del
// listado actual contra la línea base capturada al cargar. Si aparecen ofertas
// nuevas, muestra una píldora OPT-IN; nunca inserta solo. Al tocarla, recarga
// la primera página (conservando filtros) y reinicia la base. Falla en silencio.
const _nuevas = { baseline: null, params: '', timer: null };

function _nuevasBaseline(total, paramsStr) {
  // Solo en la 1ª página de "vigentes": ahí tiene sentido avisar de nuevas.
  if (estado.pagina !== 1 || estado.vista_listado === 'cerradas') return;
  _nuevas.baseline = total;
  _nuevas.params = paramsStr;
  _ocultarAvisoNuevas();
  if (!_nuevas.timer) {
    _nuevas.timer = setInterval(_pollNuevas, 90000);
    window.addEventListener('focus', _pollNuevas);
  }
}

async function _pollNuevas() {
  if (_nuevas.baseline == null || document.hidden) return;
  try {
    const p = new URLSearchParams(_nuevas.params);
    p.set('pagina', '1');
    p.set('por_pagina', '1');
    const r = await fetchApi('/api/ofertas?' + p.toString());
    if (!r.ok) return;
    const d = await r.json();
    const total = d.total ?? 0;
    if (total > _nuevas.baseline) {
      _mostrarAvisoNuevas(total - _nuevas.baseline);
    } else if (total < _nuevas.baseline) {
      // Bajó (cierres): re-anclamos sin avisar para no falsear el conteo.
      _nuevas.baseline = total;
      _ocultarAvisoNuevas();
    }
  } catch (e) { /* sin conexión / error: se reintenta al próximo tick */ }
}

function _avisoNuevasEl() {
  let el = document.getElementById('aviso-nuevas');
  if (!el) {
    el = document.createElement('button');
    el.id = 'aviso-nuevas';
    el.type = 'button';
    el.className = 'aviso-nuevas';
    el.setAttribute('aria-live', 'polite');
    el.hidden = true;
    el.addEventListener('click', () => {
      _ocultarAvisoNuevas();
      estado.pagina = 1;
      cargarOfertas();
      window.scrollTo({ top: 0, behavior: 'smooth' });
    });
    document.body.appendChild(el);
  }
  return el;
}

function _mostrarAvisoNuevas(n) {
  const el = _avisoNuevasEl();
  el.textContent = '▲ ' + n + (n === 1 ? ' nueva oferta · Actualizar' : ' nuevas ofertas · Actualizar');
  el.hidden = false;
}

function _ocultarAvisoNuevas() {
  const el = document.getElementById('aviso-nuevas');
  if (el) el.hidden = true;
}
