/*!
 * MACBETH · libreria dashboard (widget KPI, grafici, contenitore, viste dati)
 * Vanilla JS, nessuna dipendenza esterna.
 */
/*!
 * MacbethDashboard · contenitore dashboard
 * Il chiamante ottiene css/js e lo scheletro vuoto con GET /api/v1/{chiave}/containers/{codice} (passo 1),
 * poi fornisce LUI i dati di tutti i widget decisi dall'amministratore (e, se vuole, titoli ed eventi) con un solo populate() (passo 2).
 * In modifica l'utente sposta, ridimensiona e nasconde; il layout si salva solo se l'ambiente lo consente.
 */
(function (root) {
  'use strict';
  var COLS = 12, ROW = 80, GAP = 16, MAXH = 20;

  function el(tag, cls, text) { var e = document.createElement(tag); if (cls) e.className = cls; if (text != null) e.textContent = text; return e; }
  function clone(o) { return JSON.parse(JSON.stringify(o)); }
  function px(rows) { return rows * ROW + (rows - 1) * GAP; }

  function attach(host, boot, opts) {
    opts = opts || {};
    var perms = boot.permissions || { enabled: true, edit: false, save: false };
    var surface = host.matches && host.matches('.dbmc') ? host : (host.querySelector('.dbmc') || host);
    surface.classList.add('dbmc');
    var handlers = {}, widgets = [], saved = (boot.layout || []).map(clone), model = null;
    var editing = !!perms.edit && opts.edit !== false, ctrls = [], grid = null, timer = null, toolbar = null;

    function emit(name, detail) { (handlers[name] || []).forEach(function (f) { try { f(detail); } catch (e) { } }); }
    var api = {
      on: function (n, f) { (handlers[n] = handlers[n] || []).push(f); return api; },
      permissions: perms,
      layout: function () { return clone(saved); }
    };

    function layoutOf(id) { for (var i = 0; i < saved.length; i++) if (saved[i].id === id) return saved[i]; return null; }

    function effective(w, i) {
      var l = layoutOf(w.id) || {};
      var h = l.height !== undefined && l.height !== null ? (l.height > 0 ? l.height : null) : (w.height > 0 ? w.height : null);
      return {
        w: w, order: l.order != null ? l.order : 1000 + i,
        width: Math.max(1, Math.min(COLS, l.width || w.width || 4)),
        height: h ? Math.min(MAXH, h) : null,
        visible: l.visible != null ? l.visible : w.visible !== false
      };
    }

    function destroyWidgets() { ctrls.forEach(function (c) { try { c.destroy(); } catch (e) { } }); ctrls = []; }

    function populate(m) {
      model = m || { widgets: [] };
      render();
      return api;
    }

    function render() {
      destroyWidgets();
      surface.innerHTML = '';
      if (!perms.enabled) return;
      // I widget da erogare li ha decisi l'amministratore (boot.widgets); il chiamante consegna i dati per id.
      var given = {};
      (model.widgets || []).forEach(function (g) { if (g && g.id) given[g.id] = g; });
      var served = boot.widgets || [];
      Object.keys(given).forEach(function (id) { if (!served.some(function (s) { return s.id === id; })) { try { console.warn('MacbethDashboardContainer: il widget «' + id + '» non è previsto in questo contenitore'); } catch (e) { } } });
      widgets = served.filter(function (s) { return given[s.id]; }).map(function (s) {
        var m = Object.assign({}, s, given[s.id]); m.id = s.id; return m;       // titolo, stile, misure: quelli dell'amministratore, sovrascrivibili dal chiamante
      });
      if (model.title) surface.appendChild(el('h2', 'dbmc-title', model.title));
      if (perms.edit) { toolbar = buildToolbar(); surface.appendChild(toolbar); }
      grid = el('div', 'dbmc-grid' + (editing ? ' dbmc-edit' : ''));
      surface.appendChild(grid);
      var list = widgets.map(effective).sort(function (a, b) { return a.order - b.order; });
      list.forEach(function (e) { if (e.visible) grid.appendChild(cell(e)); });
      refreshToolbar();
    }

    function cell(e) {
      var c = el('div', 'dbmc-cell'); c.dataset.id = e.w.id; c.dataset.title = e.w.title || '';
      c.style.setProperty('--w', e.width);
      if (e.height) c.style.setProperty('--th', px(e.height) + 'px');
      var body = el('div', 'dbmc-body'); c.appendChild(body);
      var cfg = clone(e.w);
      ['width', 'height', 'visible'].forEach(function (k) { delete cfg[k]; });
      cfg.style = String(cfg.style || 'counter').toLowerCase();
      ctrls.push(root.MacbethDashboard.mount(body, { baseUrl: opts.baseUrl, getToken: opts.getToken, getEndpointToken: opts.getEndpointToken, on: opts.on, actions: opts.actions, widget: cfg }));
      if (perms.edit) {
        var grip = el('div', 'dbmc-grip'); grip.setAttribute('data-drag', ''); grip.title = 'Trascina per spostare'; grip.innerHTML = '<i></i><i></i><i></i><i></i><i></i><i></i>'; c.appendChild(grip);
        var hide = el('button', 'dbmc-hide'); hide.type = 'button'; hide.title = 'Nascondi'; hide.textContent = '×'; hide.addEventListener('click', function () { setVisible(e.w.id, false); }); c.appendChild(hide);
        var r1 = el('div', 'dbmc-rx'); r1.setAttribute('data-resize', 'x'); r1.title = 'Larghezza'; c.appendChild(r1);
        var r2 = el('div', 'dbmc-ry'); r2.setAttribute('data-resize', 'y'); r2.title = 'Altezza (doppio clic: automatica)'; c.appendChild(r2);
        var r3 = el('div', 'dbmc-rc'); r3.setAttribute('data-resize', 'xy'); r3.title = 'Larghezza e altezza'; c.appendChild(r3);
      }
      return c;
    }

    // ---------------------------------------------------------- barra di modifica
    function buildToolbar() {
      var t = el('div', 'dbmc-toolbar');
      t.appendChild(el('span', 'dbmc-hint'));
      t.appendChild(el('span', 'dbmc-hidden'));
      var reset = el('button', 'dbmc-btn'); reset.type = 'button'; reset.textContent = 'Ripristina';
      reset.addEventListener('click', function () { api.reset(); });
      var toggle = el('button', 'dbmc-btn dbmc-btn-main'); toggle.type = 'button';
      toggle.addEventListener('click', function () { api.setEdit(!editing); });
      var status = el('span', 'dbmc-status');
      t.appendChild(status); t.appendChild(reset); t.appendChild(toggle);
      return t;
    }
    function refreshToolbar() {
      if (!toolbar) return;
      var t = toolbar;
      t.querySelector('.dbmc-btn-main').textContent = editing ? 'Fine' : 'Personalizza';
      t.querySelector('.dbmc-btn:not(.dbmc-btn-main)').style.display = editing ? '' : 'none';
      t.querySelector('.dbmc-hint').textContent = editing
        ? 'Trascina il bordo alto per spostare, tira i bordi per ridimensionare' + (perms.save ? '' : ' · le modifiche valgono solo per questa sessione')
        : '';
      var hid = t.querySelector('.dbmc-hidden'); hid.innerHTML = '';
      if (editing) widgets.forEach(function (w) {
        var e = effective(w, 0);
        if (e.visible) return;
        var b = el('button', 'dbmc-chip'); b.type = 'button'; b.textContent = '+ ' + (w.title || w.id);
        b.addEventListener('click', function () { setVisible(w.id, true); });
        hid.appendChild(b);
      });
    }
    function setStatus(text, cls) {
      if (!toolbar) return;
      var s = toolbar.querySelector('.dbmc-status'); s.textContent = text || ''; s.className = 'dbmc-status ' + (cls || '');
      if (text && cls === 'ok') setTimeout(function () { if (s.textContent === text) s.textContent = ''; }, 2500);
    }

    // ---------------------------------------------------------- layout
    function snapshot() {
      var cells = grid ? [].slice.call(grid.querySelectorAll(':scope > .dbmc-cell')) : [];
      var out = [], seen = {};
      cells.forEach(function (c, i) {
        var id = c.dataset.id, w = widgets.filter(function (x) { return x.id === id; })[0], prev = layoutOf(id) || {};
        var th = c.style.getPropertyValue('--th'), rows = th ? Math.round((parseFloat(th) + GAP) / (ROW + GAP)) : 0;
        out.push({ id: id, order: i, width: parseInt(c.style.getPropertyValue('--w'), 10) || 4, height: rows, visible: true });
        seen[id] = 1;
      });
      widgets.forEach(function (w) { if (!seen[w.id]) out.push({ id: w.id, order: out.length, width: (layoutOf(w.id) || {}).width, height: (layoutOf(w.id) || {}).height, visible: false }); });
      return out;
    }
    function commit() {
      saved = snapshot();
      refreshToolbar();
      emit('layout-change', clone(saved));
      if (opts.onLayoutChange) opts.onLayoutChange(clone(saved));
      if (!perms.save || opts.autoSave === false) return;
      clearTimeout(timer);
      timer = setTimeout(persist, opts.saveDelay || 700);
    }
    function url() { return String(opts.baseUrl || '').replace(/\/$/, '') + '/api/v1/' + opts.key + '/containers/' + boot.code + '/layout'; }
    function request(method, body) {
      if (opts.save && method === 'PUT') return Promise.resolve(opts.save(clone(saved)));
      var h = { 'Content-Type': 'application/json' };
      return Promise.resolve(opts.getToken ? opts.getToken() : null).then(function (tok) {
        if (tok) h.Authorization = 'Bearer ' + tok;
        return fetch(url(), { method: method, headers: h, body: body ? JSON.stringify(body) : undefined });
      }).then(function (r) { if (!r.ok) throw new Error('Errore ' + r.status); });
    }
    function persist() {
      setStatus('Salvataggio…', '');
      request('PUT', { widgets: saved }).then(function () { setStatus('Salvato', 'ok'); emit('layout-saved', clone(saved)); })
        .catch(function (err) { setStatus('Non salvato', 'ko'); emit('layout-error', err); });
    }
    function setVisible(id, v) {
      var l = layoutOf(id);
      if (!l) { saved = snapshot(); l = layoutOf(id); }
      l.visible = v;
      var keep = saved; render(); saved = keep; commitAfterRender();
    }
    function commitAfterRender() {
      saved = snapshot(); refreshToolbar();
      emit('layout-change', clone(saved));
      if (opts.onLayoutChange) opts.onLayoutChange(clone(saved));
      if (perms.save && opts.autoSave !== false) { clearTimeout(timer); timer = setTimeout(persist, opts.saveDelay || 700); }
    }

    api.setEdit = function (on) {
      if (!perms.edit) return api;
      editing = !!on;
      if (grid) grid.classList.toggle('dbmc-edit', editing);
      refreshToolbar();
      return api;
    };
    api.reset = function () {
      clearTimeout(timer);
      saved = [];
      var done = perms.save && !opts.save ? request('DELETE') : Promise.resolve();
      return done.then(function () { render(); emit('layout-change', []); setStatus(perms.save ? 'Ripristinato' : '', 'ok'); })
        .catch(function (err) { emit('layout-error', err); });
    };
    api.destroy = function () { clearTimeout(timer); destroyWidgets(); surface.innerHTML = ''; };
    api.populate = populate;

    // ---------------------------------------------------------- trascinamento e ridimensionamento
    function tiles() { return [].slice.call(grid.querySelectorAll(':scope > .dbmc-cell')); }
    function hud(text, x, y) {
      var h = document.getElementById('dbmc-hud');
      if (!h) { h = el('div', 'dbmc-hud'); h.id = 'dbmc-hud'; document.body.appendChild(h); }
      h.textContent = text; h.style.left = (x + 16) + 'px'; h.style.top = (y + 18) + 'px';
    }
    function unhud() { var h = document.getElementById('dbmc-hud'); if (h) h.remove(); }
    function colMetrics() {
      var r = grid.getBoundingClientRect(), gap = parseFloat(getComputedStyle(grid).columnGap) || GAP;
      return { left: r.left, gap: gap, col: (r.width - gap * (COLS - 1)) / COLS };
    }
    function rowsOf(c) { var gap = parseFloat(getComputedStyle(grid).rowGap) || GAP; return Math.max(1, Math.min(MAXH, Math.round((c.getBoundingClientRect().height + gap) / (ROW + gap)))); }

    function begin(cellEl, mode, axis, e) {
      var startX = e.clientX, startY = e.clientY, active = false, ghost = null;
      var order0 = tiles().map(function (t) { return t.dataset.id; }), order = order0.slice();
      var w0 = parseInt(cellEl.style.getPropertyValue('--w'), 10) || 4, th0 = cellEl.style.getPropertyValue('--th'), h0 = rowsOf(cellEl);
      var left0 = cellEl.getBoundingClientRect().left, top0 = cellEl.getBoundingClientRect().top, lastW = w0, lastH = h0, hChanged = false;
      function applyOrder() { tiles().forEach(function (t) { t.style.order = order.indexOf(t.dataset.id); }); }
      function clearOrder() { tiles().forEach(function (t) { t.style.order = ''; }); }
      function end() {
        document.removeEventListener('pointermove', move); document.removeEventListener('pointerup', up);
        document.removeEventListener('keydown', key); document.removeEventListener('pointercancel', cancel);
        grid.classList.remove('dbmc-dragging', 'dbmc-resizing'); cellEl.classList.remove('dbmc-src'); cellEl.removeAttribute('data-hint');
        if (ghost) ghost.remove(); unhud();
      }
      function cancel() { clearOrder(); cellEl.style.setProperty('--w', w0); if (th0) cellEl.style.setProperty('--th', th0); else cellEl.style.removeProperty('--th'); end(); }
      function key(ev) { if (ev.key === 'Escape') cancel(); }
      function place() {
        var m = colMetrics(), r = cellEl.getBoundingClientRect(), from = Math.round((r.left - m.left) / (m.col + m.gap)) + 1;
        var tops = []; tiles().forEach(function (t) { var y = Math.round(t.getBoundingClientRect().top); if (tops.indexOf(y) < 0) tops.push(y); }); tops.sort(function (a, b) { return a - b; });
        var w = parseInt(cellEl.style.getPropertyValue('--w'), 10) || 4;
        return { row: tops.indexOf(Math.round(r.top)) + 1, from: from, to: Math.min(COLS, from + w - 1), w: w };
      }
      function activate() {
        active = true; cellEl.classList.add('dbmc-src');
        if (mode === 'move') {
          grid.classList.add('dbmc-dragging');
          ghost = el('div', 'dbmc-ghost', cellEl.dataset.title || '');
          var r = cellEl.getBoundingClientRect(); ghost.style.width = Math.min(r.width, 420) + 'px'; ghost.style.height = Math.min(r.height, 200) + 'px';
          document.body.appendChild(ghost);
        } else grid.classList.add('dbmc-resizing');
      }
      function move(ev) {
        if (!active) { if (Math.abs(ev.clientX - startX) + Math.abs(ev.clientY - startY) < 5) return; activate(); }
        if (mode === 'move') {
          ghost.style.left = (ev.clientX - ghost.offsetWidth / 2) + 'px'; ghost.style.top = (ev.clientY - 18) + 'px';
          var elx = document.elementFromPoint(ev.clientX, ev.clientY), target = elx && elx.closest && elx.closest('.dbmc-cell');
          if (target && target !== cellEl && target.parentNode === grid) {
            var tr = target.getBoundingClientRect(), after = ev.clientX > tr.left + tr.width / 2;
            var next = order.filter(function (i) { return i !== cellEl.dataset.id; });
            next.splice(next.indexOf(target.dataset.id) + (after ? 1 : 0), 0, cellEl.dataset.id);
            if (next.join() !== order.join()) { order = next; applyOrder(); }
          } else if (!target) {
            var rr = grid.getBoundingClientRect();
            if (ev.clientY > rr.bottom - 40 && order[order.length - 1] !== cellEl.dataset.id) { order = order.filter(function (i) { return i !== cellEl.dataset.id; }).concat(cellEl.dataset.id); applyOrder(); }
          }
          var p = place(), txt = 'Riga ' + p.row + ' · colonne ' + p.from + '–' + p.to + ' (' + p.w + '/' + COLS + ')';
          cellEl.setAttribute('data-hint', txt); hud(txt, ev.clientX, ev.clientY);
        } else {
          var m = colMetrics();
          if (axis !== 'y') { var w = Math.max(1, Math.min(COLS, Math.round((ev.clientX - left0 + m.gap) / (m.col + m.gap)))); if (w !== lastW) { lastW = w; cellEl.style.setProperty('--w', w); } }
          if (axis !== 'x') {
            var gap = parseFloat(getComputedStyle(grid).rowGap) || GAP, h = Math.max(1, Math.min(MAXH, Math.round((ev.clientY - top0 + gap) / (ROW + gap))));
            if (h !== lastH || !hChanged) { lastH = h; hChanged = true; cellEl.style.setProperty('--th', px(h) + 'px'); }
          }
          var q = place(), t2 = (axis !== 'y' ? lastW + '/' + COLS + ' colonne · ' + q.from + '–' + q.to : '') + (axis === 'xy' ? ' · ' : '') + (axis !== 'x' ? (hChanged ? lastH : h0) + ' righe' : '');
          cellEl.setAttribute('data-hint', t2); hud(t2, ev.clientX, ev.clientY);
        }
      }
      function up() {
        var was = active, final = order.slice(), changed = mode === 'move' ? final.join() !== order0.join() : (lastW !== w0 || (hChanged && lastH !== h0));
        end();
        if (!was) return;
        if (mode === 'move' && changed) { final.forEach(function (id, i) { var t = grid.querySelector('.dbmc-cell[data-id="' + id.replace(/"/g, '\\"') + '"]'); if (t) grid.appendChild(t); }); }
        clearOrder();
        if (changed) commit();
      }
      document.addEventListener('pointermove', move); document.addEventListener('pointerup', up);
      document.addEventListener('pointercancel', cancel); document.addEventListener('keydown', key);
    }

    surface.addEventListener('pointerdown', function (e) {
      if (!editing || e.button !== 0 || !grid) return;
      var handle = e.target.closest && e.target.closest('[data-resize],[data-drag]');
      if (!handle) return;
      var c = handle.closest('.dbmc-cell'); if (!c || c.parentNode !== grid) return;
      e.preventDefault();
      if (handle.hasAttribute('data-resize')) begin(c, 'resize', handle.getAttribute('data-resize'), e); else begin(c, 'move', null, e);
    });
    surface.addEventListener('dblclick', function (e) {
      if (!editing) return;
      var h = e.target.closest && e.target.closest('[data-resize]'); if (!h || h.getAttribute('data-resize') === 'x') return;
      var c = h.closest('.dbmc-cell'); if (!c) return;
      c.style.removeProperty('--th'); commit();
    });

    return api;
  }

  root.MacbethDashboardContainer = { version: '1.0.0', attach: attach };
})(typeof window !== 'undefined' ? window : this);
