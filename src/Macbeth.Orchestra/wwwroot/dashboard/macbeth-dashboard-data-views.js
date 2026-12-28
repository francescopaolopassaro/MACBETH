/*!
 * MACBETH · libreria dashboard (widget KPI, grafici, contenitore, viste dati)
 * Vanilla JS, nessuna dipendenza esterna.
 */
/*!
 * DashBoardManager - elenchi e griglie dati (estensione della libreria, non modifica gli stili esistenti).
 * Stili aggiunti: datalist (36) e datatable (37).
 * Il chiamante fornisce l'array di righe (`rows`) e le colonne (`columns`), nel JSON dell'endpoint oppure
 * direttamente nella configurazione del widget (`widget.columns`, `widget.rows`, `widget.pageSize`).
 * Eventi: row-*, cell-*, column-*, page-*, pagesize-*, search-*, selection-* (click, dblclick, contextmenu, enter, leave)
 * piu' gli eventi di stato page-change, pagesize-change, sort-change, search-change, selection-change.
 */
(function (root) {
  'use strict';
  var DBM = root.DashBoardManager;
  if (!DBM || !DBM.registerStyle) { return; }
  var k = DBM.kit, el = k.el, fmt = k.fmt, icon = k.icon, hasIcon = k.hasIcon;

  var ALIAS = { success: 'green', warning: 'orange', error: 'red', info: 'blue', neutral: 'slate' };
  var TONES = ['blue', 'green', 'purple', 'orange', 'teal', 'cyan', 'red', 'gold', 'indigo', 'pink', 'darkgreen', 'slate'];
  var MONTHS = ['GEN', 'FEB', 'MAR', 'APR', 'MAG', 'GIU', 'LUG', 'AGO', 'SET', 'OTT', 'NOV', 'DIC'];
  var RESERVED = { key: 1, color: 1, description: 1, url: 1, action: 1, actions: 1, data: 1, cells: 1 };
  var NUMERIC = { number: 1, currency: 1, percent: 1, progress: 1 };
  var DATES = { date: 1, datetime: 1 };

  function tone(name) { name = ALIAS[name] || name; return TONES.indexOf(name) >= 0 ? name : 'slate'; }
  function isObj(v) { return v !== null && typeof v === 'object' && !Array.isArray(v); }
  function has(v) { return v !== null && v !== undefined && v !== ''; }
  function pad(n) { return (n < 10 ? '0' : '') + n; }
  function cap(s) { s = String(s); return s.charAt(0).toUpperCase() + s.slice(1).replace(/[_-]+/g, ' '); }
  function initials(t) {
    var p = String(t || '?').trim().split(/\s+/);
    return ((p[0] || '?').charAt(0) + (p.length > 1 ? p[p.length - 1].charAt(0) : '')).toUpperCase();
  }

  // ---- Modello: colonne e righe normalizzate (il chiamante puo' sostituirle dalla configurazione del widget) ----
  function prepare(data, cfg) {
    var rawRows = (cfg && cfg.rows) || data.rows || [], rawCols = (cfg && cfg.columns) || data.columns || [];
    var rows = rawRows.map(function (r, i) {
      var cells = isObj(r.cells) ? r.cells : (function () { var c = {}; for (var p in r) { if (Object.prototype.hasOwnProperty.call(r, p) && !RESERVED[p]) { c[p] = r[p]; } } return c; })();
      return { key: has(r.key) ? String(r.key) : 'r' + (i + 1), src: r, cells: cells, color: r.color, index: i };
    });
    if (!rawCols.length && rows.length) {
      rawCols = Object.keys(rows[0].cells).map(function (key) { return { key: key, label: cap(key) }; });
    }
    var cols = rawCols.filter(function (c) { return c && c.key && !c.hidden; }).map(function (c) {
      var o = {}; for (var p in c) { if (Object.prototype.hasOwnProperty.call(c, p)) { o[p] = c[p]; } }
      o.label = has(o.label) ? o.label : cap(o.key);
      o.type = o.type || 'text';
      return o;
    });
    return { rows: rows, cols: cols };
  }

  function cellOf(row, col) {
    var v = row.cells[col.key];
    if (isObj(v)) { return { value: v.value !== undefined ? v.value : v.text, text: v.text, obj: v }; }
    return { value: v, text: null, obj: null };
  }

  function colFormat(col) {
    var f = col.format || {}, t = col.type === 'currency' || col.type === 'percent' ? col.type : 'number';
    return { type: t, decimals: f.decimals || (t === 'currency' ? 2 : 0), unit: f.unit, currency: f.currency };
  }

  function dateOf(v) { var t = typeof v === 'number' ? v : Date.parse(v); return isNaN(t) ? null : new Date(t); }

  function textOf(col, cell) {
    if (has(cell.text)) { return String(cell.text); }
    var v = cell.value;
    if (!has(v)) { return ''; }
    switch (col.type) {
      case 'number': case 'currency': case 'percent': return typeof v === 'number' ? fmt(v, colFormat(col)) : String(v);
      case 'progress': return typeof v === 'number' ? fmt(v, { type: 'percent', decimals: 0 }) : String(v);
      case 'date': case 'datetime':
        var d = dateOf(v);
        if (!d) { return String(v); }
        return pad(d.getDate()) + '/' + pad(d.getMonth() + 1) + '/' + d.getFullYear() + (col.type === 'datetime' ? ' ' + pad(d.getHours()) + ':' + pad(d.getMinutes()) : '');
      case 'boolean': return v === true || v === 'true' || v === 1 ? 'Sì' : 'No';
      case 'tags': return [].concat(v).join(', ');
      default: return String(v);
    }
  }

  function sortKey(col, row) {
    var v = cellOf(row, col).value;
    if (!has(v)) { return null; }
    if (NUMERIC[col.type]) { return Number(v); }
    if (DATES[col.type]) { var d = dateOf(v); return d ? d.getTime() : null; }
    if (col.type === 'boolean') { return v === true || v === 'true' || v === 1 ? 1 : 0; }
    return String(v).toLowerCase();
  }

  function compare(a, b) {
    if (a === null && b === null) { return 0; }
    if (a === null) { return 1; }
    if (b === null) { return -1; }
    if (typeof a === 'number' && typeof b === 'number') { return a - b; }
    return String(a).localeCompare(String(b), 'it', { numeric: true });
  }

  // ---- Disegno di una cella secondo il tipo di colonna ----
  function paint(host, col, cell) {
    var v = cell.value, o = cell.obj || {}, text = textOf(col, cell), c, wrap;
    switch (col.type) {
      case 'badge':
        c = o.color || (col.colors && col.colors[String(v)]) || 'slate';
        wrap = el('span', 'dbm-dv-badge dbm-dv-c-' + tone(c));
        if (o.icon && hasIcon(o.icon)) { wrap.appendChild(icon(o.icon)); }
        wrap.appendChild(document.createTextNode(text));
        host.appendChild(wrap); return;
      case 'status':
        c = o.color || (col.colors && col.colors[String(v)]) || 'slate';
        wrap = el('span', 'dbm-dv-status dbm-dv-c-' + tone(c));
        wrap.appendChild(el('i', 'dbm-dv-dot'));
        wrap.appendChild(document.createTextNode(text));
        host.appendChild(wrap); return;
      case 'progress':
        var max = col.max || 100, pct = Math.max(0, Math.min(100, (Number(v) || 0) / max * 100));
        c = o.color || (col.colors && col.colors[String(v)]) || (pct >= 100 ? 'green' : pct >= 50 ? 'blue' : 'orange');
        wrap = el('span', 'dbm-dv-prog dbm-dv-c-' + tone(c));
        var tr = el('span', 'dbm-dv-progtrack'), fl = el('i', 'dbm-dv-progfill');
        fl.style.width = pct + '%'; tr.appendChild(fl);
        wrap.appendChild(tr); wrap.appendChild(el('span', 'dbm-dv-progval', has(cell.text) ? text : Math.round(pct) + '%'));
        host.appendChild(wrap); return;
      case 'avatar':
        wrap = el('span', 'dbm-dv-person');
        var av = el('span', 'dbm-dv-avatar dbm-dv-c-' + tone(o.color || TONES[(String(text).length + String(text).charCodeAt(0 || 0)) % 8]));
        if (o.image) { var im = el('img'); im.src = o.image; im.alt = ''; av.appendChild(im); } else { av.textContent = initials(text); }
        wrap.appendChild(av);
        var nm = el('span', 'dbm-dv-pname'); nm.appendChild(el('span', 'dbm-dv-ptext', text));
        if (has(o.sub)) { nm.appendChild(el('span', 'dbm-dv-psub', o.sub)); }
        wrap.appendChild(nm); host.appendChild(wrap); return;
      case 'icon':
        wrap = el('span', 'dbm-dv-iconcell dbm-dv-c-' + tone(o.color || 'blue'));
        wrap.appendChild(icon(String(v || ''))); host.appendChild(wrap); return;
      case 'boolean':
        var yes = v === true || v === 'true' || v === 1;
        wrap = el('span', 'dbm-dv-bool dbm-dv-c-' + (yes ? 'green' : 'slate'), yes ? '✓' : '✕');
        wrap.title = text; host.appendChild(wrap); return;
      case 'tags':
        wrap = el('span', 'dbm-dv-tags');
        [].concat(has(v) ? v : []).forEach(function (t, i) { wrap.appendChild(el('span', 'dbm-dv-tag dbm-dv-c-' + tone((col.colors && col.colors[String(t)]) || TONES[i % 6]), String(t))); });
        host.appendChild(wrap); return;
      case 'link':
        host.appendChild(el('span', 'dbm-dv-link', text)); return;
      default:
        wrap = el('span', 'dbm-dv-text');
        var line = el("span", "dbm-dv-line"), ic = o.icon || (col.type === "text" ? col.icon : null);
        if (ic && hasIcon(ic)) { line.appendChild(icon(ic)); }
        line.appendChild(document.createTextNode(text)); wrap.appendChild(line);
        if (has(o.sub)) { wrap.appendChild(el('span', 'dbm-dv-sub', o.sub)); }
        if (o.color && (NUMERIC[col.type])) { wrap.classList.add('dbm-dv-c-' + tone(o.color), 'dbm-dv-colored'); }
        host.appendChild(wrap);
    }
  }

  // Dettaglio di un evento su cella: eredita da cella -> colonna -> riga azioni, url, descrizione e dati.
  function cellDetail(row, col, cell) {
    var o = cell.obj || {}, r = row.src, d = {
      kind: 'cell', key: row.key, rowKey: row.key, column: col.key, columnLabel: col.label, label: textOf(col, cell), value: cell.value,
      rowData: row.cells, index: row.index
    };
    ['description', 'url', 'action', 'actions', 'data'].forEach(function (f) {
      var s = o[f] !== undefined && o[f] !== null ? o[f] : (col[f] !== undefined && col[f] !== null && f !== 'description' ? col[f] : r[f]);
      if (s !== undefined && s !== null) { d[f] = s; }
    });
    return d;
  }

  function rowDetail(row) {
    var r = row.src, d = { kind: 'row', key: row.key, rowKey: undefined, label: row.key, rowData: row.cells, index: row.index };
    delete d.rowKey;
    ['description', 'url', 'action', 'actions', 'data'].forEach(function (f) { if (r[f] !== undefined && r[f] !== null) { d[f] = r[f]; } });
    return d;
  }

  // ---- Paginatore: precedente, numeri con ellipsis, successivo ----
  function pageList(page, pages) {
    var out = [], set = { 1: 1 }, i;
    set[pages] = 1; for (i = page - 1; i <= page + 1; i++) { if (i > 1 && i < pages) { set[i] = 1; } }
    var nums = Object.keys(set).map(Number).sort(function (a, b) { return a - b; });
    nums.forEach(function (n, j) { if (j && n - nums[j - 1] > 1) { out.push(0); } out.push(n); });
    return out;
  }

  function buildPager(state, ctx, redraw) {
    var box = el('nav', 'dbm-dv-pager'), pages = state.pages;
    box.setAttribute('aria-label', 'Paginazione');
    if (pages < 2) { box.style.display = 'none'; return box; }
    function go(n) { return function () { if (n < 1 || n > pages || n === state.page) { return; } var from = state.page; state.page = n; redraw(); ctx.emit('page-change', { page: n, from: from, pages: pages, pageSize: state.size, total: state.total }); }; }
    function btn(label, n, cls, title, dis) {
      var b = el('button', 'dbm-dv-pg ' + (cls || ''), label);
      b.type = 'button'; b.title = title || ('Pagina ' + n);
      if (dis) { b.disabled = true; b.classList.add('dbm-dv-dis'); } else { ctx.bind(b, { kind: 'page', key: 'page-' + n, label: title || String(n), page: n }); b.addEventListener('click', go(n)); }
      b.setAttribute('aria-label', b.title);
      box.appendChild(b); return b;
    }
    btn('«', 1, 'dbm-dv-pgedge', 'Prima pagina', state.page === 1);
    btn('‹', state.page - 1, 'dbm-dv-pgedge', 'Pagina precedente', state.page === 1);
    pageList(state.page, pages).forEach(function (n) {
      if (n === 0) { box.appendChild(el('span', 'dbm-dv-gap', '…')); return; }
      var b = btn(String(n), n, n === state.page ? 'dbm-dv-on' : '', 'Pagina ' + n);
      if (n === state.page) { b.setAttribute('aria-current', 'page'); }
    });
    btn('›', state.page + 1, 'dbm-dv-pgedge', 'Pagina successiva', state.page === pages);
    btn('»', pages, 'dbm-dv-pgedge', 'Ultima pagina', state.page === pages);
    return box;
  }

  // ---- Struttura comune: barra strumenti, contenuto, piede con paginatore ----
  function view(body, data, ctx, mode) {
    var cfg = ctx.config || {}, m = prepare(data, cfg);
    if (!m.rows.length || !m.cols.length) { return k.emptyState(body, data.empty || 'Nessun elemento da mostrare'); }
    var cfgSize = has(cfg.pageSize) ? cfg.pageSize : data.pageSize;
    var sizes = (cfg.pageSizes || data.pageSizes || [5, 10, 25, 50]).slice();
    var state = {
      page: 1, filters: {}, size: has(cfgSize) ? (cfgSize | 0) : (mode === 'list' ? 5 : 10), search: '', pages: 1, total: m.rows.length,
      sort: { key: data.sortBy || null, dir: (data.sortDir || 'asc').toLowerCase() === 'desc' ? -1 : 1 }, sel: {}
    };
    if (state.size > 0 && sizes.indexOf(state.size) < 0) { sizes.push(state.size); sizes.sort(function (a, b) { return a - b; }); }
    var searchable = (has(cfg.searchable) ? cfg.searchable : data.searchable) !== false;
    var selectable = !!(has(cfg.selectable) ? cfg.selectable : data.selectable);
    var colByKey = {}; m.cols.forEach(function (c) { colByKey[c.key] = c; });

    var rootEl = el('div', 'dbm-dv dbm-dv-' + mode), bar = el('div', 'dbm-dv-bar'), holder = el('div', 'dbm-dv-holder'), foot = el('div', 'dbm-dv-foot');
    var count = el('span', 'dbm-dv-count');
    if (searchable) {
      var sw = el('label', 'dbm-dv-search'), inp = el('input', 'dbm-dv-input');
      sw.appendChild(icon('search')); inp.type = 'search'; inp.placeholder = 'Cerca…'; inp.setAttribute('aria-label', 'Cerca');
      sw.appendChild(inp); bar.appendChild(sw);
      ctx.bind(inp, { kind: 'search', key: 'search', label: 'Ricerca' });
      inp.addEventListener('input', function () {
        state.search = inp.value; state.page = 1; draw();
        ctx.emit('search-change', { search: state.search, total: state.total });
      });
    }
    m.cols.forEach(function (col) {
      if (!col.filterable) { return; }
      var seen = {}, opts = [];
      m.rows.forEach(function (r) { var t = textOf(col, cellOf(r, col)); if (t && !seen[t]) { seen[t] = 1; opts.push(t); } });
      opts.sort(function (a, b) { return a.localeCompare(b, "it", { numeric: true }); });
      var fl = el("label", "dbm-dv-filter"), fs = el("select", "dbm-dv-select");
      var o0 = el("option", null, col.label + ": tutti"); o0.value = ""; fs.appendChild(o0);
      opts.forEach(function (t) { var o = el("option", null, t); o.value = t; fs.appendChild(o); });
      fl.appendChild(fs); bar.appendChild(fl);
      ctx.bind(fs, { kind: "filter", key: "filter-" + col.key, column: col.key, label: "Filtro " + col.label });
      fs.addEventListener("change", function () {
        if (fs.value) { state.filters[col.key] = fs.value; } else { delete state.filters[col.key]; }
        state.page = 1; draw();
        ctx.emit("filter-change", { column: col.key, value: fs.value || null, filters: JSON.parse(JSON.stringify(state.filters)), total: state.total });
      });
    });
    bar.appendChild(count);
    rootEl.appendChild(bar); rootEl.appendChild(holder); rootEl.appendChild(foot);
    body.appendChild(rootEl);

    function filtered() {
      var term = state.search.trim().toLowerCase(), list = m.rows.slice();
      Object.keys(state.filters).forEach(function (fk) { var fc = colByKey[fk]; list = list.filter(function (r) { return textOf(fc, cellOf(r, fc)) === state.filters[fk]; }); });
      if (term) {
        list = list.filter(function (r) { return m.cols.some(function (c) { return textOf(c, cellOf(r, c)).toLowerCase().indexOf(term) >= 0; }); });
      }
      var sc = state.sort.key && colByKey[state.sort.key];
      if (sc) { list.sort(function (a, b) { return compare(sortKey(sc, a), sortKey(sc, b)) * state.sort.dir || a.index - b.index; }); }
      return list;
    }

    function selectRow(row, tr) {
      if (!selectable) { return; }
      if (state.sel[row.key]) { delete state.sel[row.key]; } else { state.sel[row.key] = row; }
      tr.classList.toggle('dbm-dv-sel', !!state.sel[row.key]);
      var cb = tr.querySelector('input[type=checkbox]'); if (cb) { cb.checked = !!state.sel[row.key]; }
      ctx.emit('selection-change', { keys: Object.keys(state.sel), count: Object.keys(state.sel).length, rows: Object.keys(state.sel).map(function (x) { return state.sel[x].cells; }) });
    }

    function sortBy(col) {
      if (col.sortable === false) { return; }
      if (state.sort.key === col.key) { if (state.sort.dir === 1) { state.sort.dir = -1; } else { state.sort.key = null; state.sort.dir = 1; } }
      else { state.sort.key = col.key; state.sort.dir = 1; }
      state.page = 1; draw();
      ctx.emit('sort-change', { column: state.sort.key, direction: state.sort.key ? (state.sort.dir === 1 ? 'asc' : 'desc') : null });
    }

    function colCell(parent, row, col, cls) {
      var cell = cellOf(row, col), node = el(cls === 'td' ? 'td' : 'div', cls === 'td' ? 'dbm-dv-td dbm-dv-t-' + col.type : 'dbm-dv-cell dbm-dv-t-' + col.type);
      paint(node, col, cell);
      ctx.bind(node, cellDetail(row, col, cell));
      if (cls === 'td') { node.style.textAlign = col.align || (NUMERIC[col.type] ? 'right' : (col.type === 'boolean' ? 'center' : 'left')); }
      parent.appendChild(node); return node;
    }

    function drawTable(list) {
      var wrap = el('div', 'dbm-dv-scroll'), table = el('table', 'dbm-dv-table'), thead = el('thead'), hr = el('tr');
      if (selectable) {
        var sh = el('th', 'dbm-dv-th dbm-dv-chk'), all = el('input'); all.type = 'checkbox'; all.title = 'Seleziona la pagina'; sh.appendChild(all); hr.appendChild(sh);
        all.addEventListener('click', function (e) { e.stopPropagation(); });
        all.addEventListener('change', function () {
          list.forEach(function (r) { if (!!state.sel[r.key] !== all.checked) { var tr = r.__tr; if (tr) { selectRow(r, tr); } } });
        });
      }
      m.cols.forEach(function (col) {
        var on = state.sort.key === col.key, th = el('th', 'dbm-dv-th' + (col.sortable === false ? '' : ' dbm-dv-sortable') + (on ? ' dbm-dv-sorted' : ''));
        if (col.width) { th.style.width = /^\d+$/.test(String(col.width)) ? col.width + 'px' : col.width; }
        th.style.textAlign = col.align || (NUMERIC[col.type] ? 'right' : (col.type === 'boolean' ? 'center' : 'left'));
        th.setAttribute('aria-sort', on ? (state.sort.dir === 1 ? 'ascending' : 'descending') : 'none');
        var lab = el('span', 'dbm-dv-hlabel');
        if (col.icon && hasIcon(col.icon)) { lab.appendChild(icon(col.icon)); }
        lab.appendChild(document.createTextNode(col.label)); th.appendChild(lab);
        if (col.sortable !== false) { th.appendChild(el('span', 'dbm-dv-arrow', on ? (state.sort.dir === 1 ? '▲' : '▼') : '⇅')); }
        var det = { kind: 'column', key: col.key, column: col.key, label: col.label, description: col.description, url: col.url, action: col.action, actions: col.actions, data: col.data };
        ctx.bind(th, det);
        th.addEventListener('click', function () { sortBy(col); });
        hr.appendChild(th);
      });
      thead.appendChild(hr); table.appendChild(thead);
      var tb = el('tbody');
      list.forEach(function (row) {
        var tr = el('tr', 'dbm-dv-tr' + (row.color ? ' dbm-dv-c-' + tone(row.color) + ' dbm-dv-accent' : '') + (state.sel[row.key] ? ' dbm-dv-sel' : ''));
        row.__tr = tr;
        ctx.bind(tr, rowDetail(row));
        if (selectable) {
          var td = el('td', 'dbm-dv-td dbm-dv-chk'), cb = el('input'); cb.type = 'checkbox'; cb.checked = !!state.sel[row.key]; cb.setAttribute('aria-label', 'Seleziona riga');
          cb.addEventListener('click', function (e) { e.stopPropagation(); }); cb.addEventListener('change', function () { selectRow(row, tr); });
          td.appendChild(cb); tr.appendChild(td);
        }
        m.cols.forEach(function (col) { colCell(tr, row, col, 'td'); });
        tr.addEventListener('click', function (e) { if (!(e.target.closest && e.target.closest('input'))) { selectRow(row, tr); } });
        tb.appendChild(tr);
      });
      table.appendChild(tb); wrap.appendChild(table); holder.appendChild(wrap);
    }

    function role(col, i) {
      if (col.role) { return col.role; }
      return i === 0 ? 'title' : i === 1 ? 'subtitle' : 'meta';
    }

    function drawList(list) {
      var ul = el('div', 'dbm-dv-items'), cols = m.cols.map(function (c, i) { return { c: c, r: role(c, i) }; });
      function pick(r) { return cols.filter(function (x) { return x.r === r; }); }
      list.forEach(function (row) {
        var item = el('div', 'dbm-dv-item dbm-dv-c-' + tone(row.color || 'blue') + (state.sel[row.key] ? ' dbm-dv-sel' : ''));
        row.__tr = item;
        ctx.bind(item, rowDetail(row));
        var lead = pick('date')[0], lead2 = pick('avatar')[0] || pick('icon')[0];
        if (lead) {
          var d = dateOf(cellOf(row, lead.c).value), tile = el('div', 'dbm-dv-date');
          if (d) { tile.appendChild(el('span', 'dbm-dv-day', pad(d.getDate()))); tile.appendChild(el('span', 'dbm-dv-mon', MONTHS[d.getMonth()])); }
          else { tile.appendChild(el('span', 'dbm-dv-day', '—')); }
          ctx.bind(tile, cellDetail(row, lead.c, cellOf(row, lead.c))); item.appendChild(tile);
        } else if (lead2) {
          var lc = el('div', 'dbm-dv-lead'); var cell = cellOf(row, lead2.c);
          if (lead2.c.type === 'icon') { lc.className += ' dbm-dv-leadicon'; }
          paint(lc, lead2.c, cell); ctx.bind(lc, cellDetail(row, lead2.c, cell)); item.appendChild(lc);
        } else { item.appendChild(el('span', 'dbm-dv-rail')); }
        var main = el('div', 'dbm-dv-main');
        pick('title').forEach(function (x) { var t = el('div', 'dbm-dv-title'); colCell(t, row, x.c, 'div'); main.appendChild(t); });
        pick('subtitle').forEach(function (x) { var t = el('div', 'dbm-dv-subtitle'); colCell(t, row, x.c, 'div'); main.appendChild(t); });
        var metas = pick('meta');
        if (metas.length) {
          var mr = el('div', 'dbm-dv-meta');
          metas.forEach(function (x) {
            if (!has(cellOf(row, x.c).value) && !has(cellOf(row, x.c).text)) { return; }
            var chip = el('span', 'dbm-dv-metaitem');
            colCell(chip, row, x.c, 'div'); mr.appendChild(chip);
          });
          main.appendChild(mr);
        }
        item.appendChild(main);
        var side = el('div', 'dbm-dv-side');
        pick('badge').forEach(function (x) { colCell(side, row, x.c, 'div'); });
        pick('value').forEach(function (x) { var v = el('div', 'dbm-dv-valuebox'); colCell(v, row, x.c, 'div'); side.appendChild(v); });
        if (side.firstChild) { item.appendChild(side); }
        item.addEventListener('click', function () { selectRow(row, item); });
        ul.appendChild(item);
      });
      holder.appendChild(ul);
    }

    function draw() {
      var list = filtered(), total = list.length;
      state.total = total;
      state.pages = state.size > 0 ? Math.max(1, Math.ceil(total / state.size)) : 1;
      if (state.page > state.pages) { state.page = state.pages; }
      var from = state.size > 0 ? (state.page - 1) * state.size : 0, slice = state.size > 0 ? list.slice(from, from + state.size) : list;
      holder.innerHTML = ''; foot.innerHTML = '';
      count.textContent = total + (total === 1 ? ' elemento' : ' elementi') + (state.search ? (total === 1 ? ' trovato' : ' trovati') : '');
      if (!slice.length) { holder.appendChild(el('div', 'dbm-dv-none', data.empty || 'Nessun risultato per la ricerca.')); }
      else if (mode === 'table') { drawTable(slice); } else { drawList(slice); }
      // piede: intervallo mostrato, righe per pagina, paginatore
      var info = el('div', 'dbm-dv-info', total ? (from + 1) + '–' + (from + slice.length) + ' di ' + total : '0 di 0');
      foot.appendChild(info);
      if (sizes.length > 1 && total > Math.min.apply(null, sizes)) {
        var ps = el('label', 'dbm-dv-ps'), sel = el('select', 'dbm-dv-select');
        ps.appendChild(el('span', null, 'Righe per pagina'));
        sizes.forEach(function (n) { var o = el('option', null, String(n)); o.value = String(n); if (n === state.size) { o.selected = true; } sel.appendChild(o); });
        if (state.size === 0) { var oa = el('option', null, 'Tutte'); oa.value = '0'; oa.selected = true; sel.appendChild(oa); }
        ps.appendChild(sel); foot.appendChild(ps);
        ctx.bind(sel, { kind: 'pagesize', key: 'pagesize', label: 'Righe per pagina' });
        sel.addEventListener('change', function () { state.size = sel.value | 0; state.page = 1; draw(); ctx.emit('pagesize-change', { pageSize: state.size, total: state.total }); });
      }
      foot.appendChild(buildPager(state, ctx, draw));
    }
    draw();
  }

  DBM.registerStyle('datalist', 36, function (body, data, ctx) { view(body, data, ctx, 'list'); });
  DBM.registerStyle('datatable', 37, function (body, data, ctx) { view(body, data, ctx, 'table'); });

})(typeof window !== 'undefined' ? window : this);
