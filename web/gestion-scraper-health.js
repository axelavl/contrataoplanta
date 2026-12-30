'use strict';
/* Panel de salud: sólo datos de endpoint JWT recibidos en sesión, sin storage.
   Las funciones puras se exportan también para las pruebas Node. */
(function (root, factory) {
  const ui = factory();
  if (typeof module === 'object' && module.exports) module.exports = ui;
  if (root) root.ScraperHealthUI = ui;
})(typeof window !== 'undefined' ? window : null, function () {
  const STATES = {
    positivo: ['green', 'Persistencia observada'],
    persistencia_red_no_medida: ['yellow', 'Persistencia · red no medida'],
    parcial: ['yellow', 'Parcial: resultados + errores'],
    error: ['red', 'Error registrado'],
    sin_resultados: ['gray', '0 resultados, sin confirmar'],
    sin_persistencia: ['yellow', 'Encontró, no persistió'],
    incompleto: ['yellow', 'Telemetría incompleta'],
    sin_telemetria: ['gray', 'Sin telemetría'],
    evaluacion_sin_extraccion: ['gray', 'Evaluación sin extracción'],
  };
  const ATTR = {
    lote: 'Reporte de lote', id_explicito: 'ID explícito',
    nombre_literal: 'Coincidencia nominal sin ID',
    id_no_catalogado: 'ID no catalogado', nombre_ambiguo: 'Nombre ambiguo',
    sin_atribuir: 'Sin atribución',
  };
  const MARK = {
    fin_corrida: 'Fin de corrida', registro_corrida: 'Registro de corrida',
    inicio_corrida: 'Inicio de corrida',
  };
  const size = 50;
  let data = null, page = 1, generation = 0;
  const lst = x => Array.isArray(x) ? x : [];
  const esc = x => String(x == null ? '—' : x).replace(/[&<>"']/g, ch =>
    ({'&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'}[ch]));
  function number(n) {
    return Number.isInteger(n) && n >= 0 ? n.toLocaleString('es-CL') : '—';
  }
  function date(value) {
    if (!value || !Number.isFinite(Date.parse(value))) return '—';
    return new Intl.DateTimeFormat('es-CL', {
      timeZone: 'America/Santiago', year: '2-digit', month: '2-digit',
      day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false,
    }).format(new Date(value));
  }
  function badge(state, nominal = false) {
    const [color, label] = STATES[state] || STATES.sin_telemetria;
    const shown = nominal && state === 'positivo' ? 'Resultado positivo (nominal)' : label;
    return '<span class="pill ' + (nominal && state === 'positivo' ? 'yellow' : color) + '"' +
      (state === 'persistencia_red_no_medida' ? ' title="Persistencia registrada; cero errores registrados, errores de red no medidos"' : '') + '>' +
      esc(shown) + '</span>';
  }
  function mark(entry) {
    if (!entry) return '—';
    return esc(date(entry.marca)) + '<div class="health-muted">' +
      esc(MARK[entry.tipo_marca] || 'Hora no registrada') +
      (entry.run_id != null ? ' · #' + esc(entry.run_id) : '') + '</div>';
  }
  function age(row) {
    if (row.edad_horas == null) return '';
    const old = row.registro_antiguo ? ' pill yellow' : ' health-muted';
    return '<div class="' + old.trim() + '">' + esc(row.edad_horas) + ' h desde registro' +
      (row.registro_antiguo ? ' · antiguo' : '') + '</div>';
  }
  const fields = ['encontradas', 'guardadas', 'actualizadas', 'errores', 'errores_red'];
  function counters(entry) {
    return fields.map(f => '<td class="health-number"' +
      (f === 'errores_red' && entry && entry[f] == null ? ' title="Red no medida o no informada"' : '') +
      '>' + number(entry && entry[f]) + '</td>').join('');
  }
  function history(row) {
    const observations = lst(row.historial);
    if (!observations.length) return '—';
    return '<details><summary>' + number(row.observaciones_en_ventana) +
      ' registros en ventana</summary><div class="health-history">Mostrando hasta 10.<table>' +
      '<thead><tr><th>Fecha corrida</th><th>Estado</th><th>Encontradas</th>' +
      '<th>Nuevas</th><th>Actual.</th><th>Errores</th><th>Red</th></tr></thead><tbody>' +
      observations.map(e => '<tr><td>' + mark(e) + '</td><td>' +
        badge(e.estado, e.atribucion === 'nombre_literal') + '</td>' + counters(e) + '</tr>').join('') +
      '</tbody></table></div></details>';
  }
  function moduleRow(row) {
    return '<tr><td><strong>' + esc(row.nombre) + '</strong><div class="health-muted">' +
      esc(row.ambito === 'lote_configurado' ? 'Lote configurado' : 'Reporte no atribuido') +
      (row.nota ? ' · ' + esc(row.nota) : '') + '</div></td><td>' +
      badge(row.estado) + '</td><td>' + mark(row.ultimo_intento) + age(row) +
      '</td><td>' + mark(row.ultimo_exito) + (row.ultimo_exito && row.ultimo_exito.estado === 'persistencia_red_no_medida'
        ? '<div class="health-muted">Red no medida</div>' : '') + '</td>' +
      counters(row.ultimo_intento) + '<td>' + history(row) + '</td></tr>';
  }
  function evaluation(e, empty) {
    if (!e) return '—';
    return esc(date(e.fecha)) + '<div class="health-muted">' +
      esc(e.decision || 'Sin decisión') + ' · ' + esc(e.disponibilidad || 'sin disponibilidad') +
      (e.http != null ? ' · HTTP ' + esc(e.http) : '') + '</div>' +
      (empty ? '<div class="health-muted">Evaluador: sin llamados abiertos detectados (no confirma extracción)</div>' :
        e.llamados ? '<div class="health-muted">' + esc(e.llamados) + '</div>' : '') +
      (e.extractor ? '<div class="health-muted">' + esc(e.extractor) + '</div>' : '');
  }
  function sourceRow(row) {
    const attempt = row.ultimo_intento;
    const nominal = attempt && attempt.atribucion === 'nombre_literal';
    return '<tr><td><strong>' + esc(row.nombre) + '</strong><div class="health-muted">ID ' +
      esc(row.id) + ' · catálogo: ' + esc(row.catalogo_estado) + ' / ' + esc(row.catalogo_tipo) +
      '</div></td><td>' + badge(row.estado, nominal) + '<div class="health-muted">' +
      esc(attempt ? ATTR[attempt.atribucion] || 'Ámbito no identificado' : 'Sin reporte por fuente') +
      '</div></td><td>' + mark(attempt) + age(row) + '</td><td>' +
      mark(row.ultimo_exito) + (row.ultimo_exito && row.ultimo_exito.atribucion === 'nombre_literal'
        ? '<div class="health-muted">Nominal, sin ID</div>' : '') + '</td>' +
      counters(attempt) + '<td>' + evaluation(row.evaluacion, row.evaluacion_sin_llamados) +
      '</td><td>' + history(row) + '</td></tr>';
  }
  function runRow(r) {
    return '<tr><td>#' + esc(r.id) + '</td><td>' + esc(date(r.inicio)) + '</td><td>' +
      esc(date(r.fin)) + '</td><td>' + esc(date(r.registro)) + '</td><td>' +
      esc(r.estado || 'No registrado') + '</td><td>' + esc(r.modo) + '</td><td>' +
      number(r.duracion_segundos) + '</td><td>' + number(r.reportes) + '</td></tr>';
  }
  function summary(snapshot) {
    const groups = lst(snapshot.modulos);
    const sources = lst(snapshot.fuentes);
    const count = (rows, state) => rows.filter(r => r.estado === state).length;
    const positives = groups.filter(r => r.estado === 'positivo' && r.edad_horas != null && !r.registro_antiguo).length;
    const persistedUnknownNet = groups.filter(r => r.estado === 'persistencia_red_no_medida' && r.edad_horas != null && !r.registro_antiguo).length;
    const identified = sources.filter(r => r.ultimo_intento &&
      r.ultimo_intento.atribucion === 'id_explicito').length;
    const nominal = sources.filter(r => r.ultimo_intento &&
      r.ultimo_intento.atribucion === 'nombre_literal').length;
    const item = (label, n, hint, color = '') =>
      '<div class="stat-card ' + color + '"><div class="label">' + esc(label) +
      '</div><div class="value">' + number(n) + '</div><div class="sub">' + esc(hint) + '</div></div>';
    return item('Persistencia observada con red medida', positives, 'Reportes no antiguos, no cobertura de todas las fuentes', 'green') +
      item('Persistencia con red no medida', persistedUnknownNet, 'Reportes no antiguos; no equivale a éxito completo', 'yellow') +
      item('Parcial o error', count(groups, 'parcial') + count(groups, 'error'), 'Último reporte de cada lote/reporte', 'yellow') +
      item('Lotes sin telemetría', count(groups, 'sin_telemetria'), 'No equivale a fallo') +
      item('Fuentes con reporte identificable', identified + nominal,
        identified + ' por ID · ' + nominal + ' por nombre literal', 'blue');
  }
  const empty = (span, message) =>
    '<tr class="empty-row"><td colspan="' + span + '">' + esc(message) + '</td></tr>';
  function matches(row, query, state) {
    const content = [row.nombre, row.id, row.catalogo_tipo, row.catalogo_estado].join(' ').toLowerCase();
    return (!state || row.estado === state) && (!query || content.includes(query));
  }
  function filter(doc, resetPage = true) {
    if (!data) return;
    if (resetPage) page = 1;
    const query = (doc.getElementById('health-search').value || '').trim().toLowerCase();
    const state = doc.getElementById('health-state').value || '';
    const modules = lst(data.modulos).filter(r => matches(r, query, state));
    const sources = lst(data.fuentes).filter(r => matches(r, query, state));
    doc.getElementById('health-modules-tbody').innerHTML =
      modules.map(moduleRow).join('') || empty(10, 'Sin reportes/lotes para el filtro');
    const totalPages = Math.max(1, Math.ceil(sources.length / size));
    page = Math.max(1, Math.min(page, totalPages));
    doc.getElementById('health-sources-tbody').innerHTML =
      sources.slice((page - 1) * size, page * size).map(sourceRow).join('') ||
      empty(11, data.catalogo_disponible ? 'Sin fuentes para el filtro' : 'Catálogo no disponible');
    doc.getElementById('health-source-page').textContent =
      sources.length.toLocaleString('es-CL') + ' fuentes · página ' + page + '/' + totalPages;
    doc.getElementById('health-source-prev').disabled = page === 1;
    doc.getElementById('health-source-next').disabled = page === totalPages;
  }
  function paginate(doc, delta) {
    page += delta;
    filter(doc, false);
  }
  function render(doc) {
    doc.getElementById('health-window').textContent =
      number(data.corridas_en_ventana) + ' corridas consultadas · ' +
      date(data.desde) + ' a ' + date(data.hasta) + ' (hora de Chile). ' +
      'Consulta ' + date(data.generado_en) + '. Registro antiguo: > ' +
      number(data.umbral_registro_antiguo_horas) + ' h.';
    doc.getElementById('health-summary').innerHTML = summary(data);
    const notices = [];
    if (!data.catalogo_disponible) notices.push('Catálogo no disponible; no se puede atribuir por fuente.');
    if (!data.evaluaciones_disponibles) notices.push('Evaluaciones no disponibles.');
    notices.push('Extractores dinámicos sin identificación de clase por reporte histórico: ' +
      lst(data.extractores_dinamicos).join(', ') + '.');
    doc.getElementById('health-notice').textContent = notices.join(' ');
    doc.getElementById('health-runs-tbody').innerHTML =
      lst(data.corridas).map(runRow).join('') || empty(8, 'Sin corridas en la ventana');
    filter(doc);
  }
  function reset(doc) {
    generation++;
    data = null; page = 1;
    ['health-window','health-notice','health-source-page'].forEach(id => {
      const el = doc.getElementById(id); if (el) el.textContent = '';
    });
    ['health-summary','health-modules-tbody','health-sources-tbody','health-runs-tbody'].forEach(id => {
      const el = doc.getElementById(id); if (el) el.innerHTML = '';
    });
    ['health-source-prev','health-source-next'].forEach(id => {
      const el = doc.getElementById(id); if (el) el.disabled = true;
    });
  }
  async function load(doc, request, isCurrent = () => true) {
    reset(doc);
    const version = generation;
    const windowEl = doc.getElementById('health-window');
    const raw = Number(doc.getElementById('health-limit').value);
    const limit = [10,20,50].includes(raw) ? raw : 20;
    windowEl.textContent = 'Consultando telemetría privada…';
    try {
      const result = await request('/scraper-health?limit=' + limit);
      if (generation !== version || !isCurrent()) return;
      if (!result || !Array.isArray(result.modulos) || !Array.isArray(result.fuentes) ||
          !Array.isArray(result.corridas)) throw new Error('Respuesta sin formato de telemetría');
      data = result;
      render(doc);
    } catch (e) {
      if (generation !== version || !isCurrent()) return;
      data = null;
      windowEl.textContent = 'No se pudo consultar la salud. Reintenta; no hay diagnóstico disponible.';
      // No exponer contenido privado/credenciales de respuestas de error.
      doc.getElementById('health-notice').textContent = 'Sin conclusión de operación hasta recuperar telemetría.';
    }
  }
  return {load, reset, filter, paginate, badge, moduleRow, sourceRow, runRow, summary, number, mark};
});
