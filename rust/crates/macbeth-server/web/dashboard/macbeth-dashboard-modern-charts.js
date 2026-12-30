/*!
 * MACBETH · libreria dashboard (widget KPI, grafici, contenitore, viste dati)
 * Vanilla JS, nessuna dipendenza esterna.
 */
/*!
 * MacbethDashboard - grafici moderni (estensione della libreria, non modifica gli stili esistenti).
 * Stili aggiunti: capsule, ringset, spotlight, areaflow, bar3d, donut3d.
 * Colori: per serie/valore tramite format.color (blue, green, purple, orange, teal, cyan, red, gold, indigo, pink, slate).
 */
(function (root) {
  'use strict';
  var DBM = root.MacbethDashboard;
  if (!DBM || !DBM.registerStyle) { return; }
  var k = DBM.kit, el = k.el, svg = k.svg, fmt = k.fmt, shortNum = k.shortNum;

  // Coppie [chiaro, scuro] per i gradienti.
  var TONES = {
    blue: ['#60a5fa', '#2563eb'], green: ['#34d399', '#059669'], purple: ['#a78bfa', '#6d28d9'],
    orange: ['#fbbf24', '#ea580c'], teal: ['#2dd4bf', '#0d9488'], cyan: ['#22d3ee', '#0284c7'],
    red: ['#fb7185', '#dc2626'], gold: ['#fde047', '#d97706'], indigo: ['#818cf8', '#4338ca'],
    pink: ['#f472b6', '#be185d'], darkgreen: ['#34d399', '#065f46'], slate: ['#94a3b8', '#475569']
  };
  var ALIAS = { success: 'green', warning: 'orange', error: 'red', info: 'blue', neutral: 'slate' };
  var CYCLE = ['purple', 'teal', 'pink', 'blue', 'orange', 'green', 'indigo'];
  var uid = 0;

  function toneName(format, i) {
    var c = format && format.color;
    c = ALIAS[c] || c;
    if (!c || c === 'slate' || !TONES[c]) { return CYCLE[i % CYCLE.length]; }
    return c;
  }
  function tone(format, i) { return TONES[toneName(format, i)]; }

  // Gradiente SVG riutilizzabile; ritorna l'id.
  function gradient(defs, id, c1, c2, vertical, o1, o2) {
    var g = svg('linearGradient', { id: id, x1: 0, y1: 0, x2: vertical ? 0 : 1, y2: vertical ? 1 : 0 });
    g.appendChild(svg('stop', { offset: '0%', 'stop-color': c1, 'stop-opacity': o1 === undefined ? 1 : o1 }));
    g.appendChild(svg('stop', { offset: '100%', 'stop-color': c2, 'stop-opacity': o2 === undefined ? 1 : o2 }));
    defs.appendChild(g);
    return id;
  }
  function pointsOf(se) { return se && se.points ? se.points : []; }
  function maxOf(series) {
    var m = 0;
    series.forEach(function (se) { pointsOf(se).forEach(function (p) { if (p.value > m) { m = p.value; } }); });
    return k.niceMax(m || 1);
  }
  function pill(parent, text, color, filled) {
    var p = el('span', 'dbm-m-pill' + (filled ? ' dbm-m-pill-on' : ''), text);
    if (color) { p.style.borderColor = color; if (filled) { p.style.background = color; } }
    parent.appendChild(p);
    return p;
  }

  /* ---------- capsule: barre a capsula (intervallo se due serie) ---------- */
  DBM.registerStyle('capsule', 14, function (body, data, ctx) {
    var series = k.seriesOf(data);
    if (!series.length || !pointsOf(series[0]).length) { return k.emptyState(body); }
    var id = 'dbmc' + (++uid), tip = k.Tooltip(body);
    var labels = pointsOf(series[0]), n = labels.length, H = 190, W = Math.max(280, body.clientWidth || 360);
    var top = 8, bottom = 26, ph = H - top - bottom, slot = W / n, cw = Math.max(8, Math.min(20, slot * 0.5));
    var range = series.length > 1, maxV = maxOf(range ? [series[0], series[1]] : [series[0]]);
    var t = tone(series[0].format, 1);
    var s = svg('svg', { viewBox: '0 0 ' + W + ' ' + H, 'class': 'dbm-chart', width: '100%', height: H });
    var defs = svg('defs', {}); s.appendChild(defs);
    gradient(defs, id, t[0], t[1], true);
    labels.forEach(function (p, i) {
      var x = slot * i + (slot - cw) / 2;
      s.appendChild(svg('rect', { x: x, y: top, width: cw, height: ph, rx: cw / 2, 'class': 'dbm-m-track' }));
      var lo = 0, hi = p.value;
      if (range) { var q = pointsOf(series[1])[i]; var b = q ? q.value : p.value; lo = Math.min(p.value, b); hi = Math.max(p.value, b); }
      var y1 = top + ph * (1 - hi / maxV), y2 = top + ph * (1 - lo / maxV);
      var r = svg('rect', { x: x, y: y1, width: cw, height: Math.max(cw, y2 - y1), rx: cw / 2, fill: 'url(#' + id + ')', 'class': 'dbm-clickable dbm-m-grow' });
      r.addEventListener('mousemove', function (e) { tip.show(e, p.label + ': ' + (range ? fmt(lo, series[0].format) + ' - ' + fmt(hi, series[0].format) : fmt(p.value, series[0].format))); });
      r.addEventListener('mouseleave', tip.hide);
      ctx.bind(r, { key: p.label, label: p.label, value: p.value, series: series[0].name });
      s.appendChild(r);
      var tx = svg('text', { x: x + cw / 2, y: H - 8, 'text-anchor': 'middle', 'class': 'dbm-m-axis' });
      tx.textContent = n > 16 ? String(i + 1) : p.label;
      s.appendChild(tx);
    });
    body.appendChild(s);
    if (series.length) {
      var row = el('div', 'dbm-m-pills');
      series.forEach(function (se, i) { pill(row, se.name || ('Serie ' + (i + 1)), tone(se.format, i + 1)[1], i === 0); });
      body.appendChild(row);
    }
  });

  /* ---------- ringset: anelli di avanzamento con gradiente ---------- */
  DBM.registerStyle('ringset', 15, function (body, data, ctx) {
    var vals = data.values || [];
    if (!vals.length) { return k.emptyState(body); }
    var wrap = el('div', 'dbm-m-rings');
    vals.forEach(function (v, i) {
      var id = 'dbmr' + (++uid), t = tone(v.format, i), max = v.max || 100;
      var pct = Math.max(0, Math.min(1, (v.value || 0) / max)), R = 34, C = 2 * Math.PI * R;
      var cell = el('div', 'dbm-m-ring dbm-clickable');
      var s = svg('svg', { viewBox: '0 0 92 92', 'class': 'dbm-m-ringsvg' });
      var defs = svg('defs', {}); s.appendChild(defs);
      gradient(defs, id, t[0], t[1], false);
      s.appendChild(svg('circle', { cx: 46, cy: 46, r: R, fill: 'none', 'class': 'dbm-m-ringtrack', 'stroke-width': 9 }));
      var arc = svg('circle', { cx: 46, cy: 46, r: R, fill: 'none', stroke: 'url(#' + id + ')', 'stroke-width': 9, 'stroke-linecap': 'round', 'stroke-dasharray': C, 'stroke-dashoffset': C, transform: 'rotate(-90 46 46)', 'class': 'dbm-m-arc' });
      s.appendChild(arc);
      var tx = svg('text', { x: 46, y: 52, 'text-anchor': 'middle', 'class': 'dbm-m-ringval' });
      tx.textContent = v.max && !(v.format && v.format.type === 'percent') ? shortNum(v.value) : fmt(v.value, v.format);
      s.appendChild(tx);
      cell.appendChild(s);
      cell.appendChild(el('div', 'dbm-m-ringlabel', v.label));
      ctx.bind(cell, { key: v.key, label: v.label, value: v.value, url: v.url || null });
      wrap.appendChild(cell);
      root.requestAnimationFrame ? root.requestAnimationFrame(function () { arc.setAttribute('stroke-dashoffset', C * (1 - pct)); }) : arc.setAttribute('stroke-dashoffset', C * (1 - pct));
    });
    body.appendChild(wrap);
  });

  /* ---------- spotlight: numero grande, sparkline, statistiche laterali ---------- */
  DBM.registerStyle('spotlight', 16, function (body, data, ctx) {
    var vals = data.values || [];
    if (!vals.length) { return k.emptyState(body); }
    var main = vals[0], t = tone(main.format, 1), id = 'dbms' + (++uid);
    var box = el('div', 'dbm-m-spot');
    var head = el('div', 'dbm-m-spothead');
    var big = el('div', 'dbm-m-spotbig', k.valueText(main));
    big.style.color = t[1];
    head.appendChild(big);
    head.appendChild(el('div', 'dbm-m-spotdesc', main.description || main.label || data.subtitle || ''));
    var side = el('div', 'dbm-m-spotside');
    vals.slice(1, 4).forEach(function (v) {
      var r = el('div', 'dbm-m-spotstat dbm-clickable');
      r.appendChild(el('span', 'dbm-m-spotnum', k.valueText(v)));
      r.appendChild(el('span', 'dbm-m-spotlbl', v.label));
      ctx.bind(r, { key: v.key, label: v.label, value: v.value, url: v.url || null });
      side.appendChild(r);
    });
    var top = el('div', 'dbm-m-spottop'); top.appendChild(head); if (side.childNodes.length) { top.appendChild(side); }
    box.appendChild(top);
    var pts = pointsOf(k.seriesOf(data)[0]);
    if (pts.length > 1) {
      var W = 320, H = 70, mx = maxOf([{ points: pts }]);
      var xy = pts.map(function (p, i) { return { x: (W / (pts.length - 1)) * i, y: 6 + (H - 12) * (1 - p.value / mx) }; });
      var s = svg('svg', { viewBox: '0 0 ' + W + ' ' + H, preserveAspectRatio: 'none', 'class': 'dbm-m-spark', width: '100%', height: H });
      var defs = svg('defs', {}); s.appendChild(defs);
      gradient(defs, id, t[0], t[1], true, 0.55, 0.05);
      var line = k.smoothPath(xy);
      s.appendChild(svg('path', { d: line + ' L ' + W + ' ' + H + ' L 0 ' + H + ' Z', fill: 'url(#' + id + ')' }));
      s.appendChild(svg('path', { d: line, fill: 'none', stroke: t[0], 'stroke-width': 2, 'vector-effect': 'non-scaling-stroke' }));
      box.appendChild(s);
    }
    var chips = vals.slice(4, 9);
    if (chips.length) {
      var row = el('div', 'dbm-m-chips');
      chips.forEach(function (v, i) {
        var c = tone(v.format, i + 2), max = v.max || 100, pct = Math.max(0, Math.min(1, (v.value || 0) / max));
        var chip = el('span', 'dbm-m-chip dbm-clickable', String(i + 1).padStart(2, '0'));
        chip.style.background = 'conic-gradient(' + c[1] + ' ' + (pct * 360) + 'deg,#e5e7eb 0)';
        chip.title = v.label + ': ' + fmt(v.value, v.format);
        ctx.bind(chip, { key: v.key, label: v.label, value: v.value, url: v.url || null });
        row.appendChild(chip);
      });
      box.appendChild(row);
    }
    body.appendChild(box);
  });

  /* ---------- areaflow: aree sovrapposte con punti, legenda a pillole e mini andamenti ---------- */
  DBM.registerStyle('areaflow', 17, function (body, data, ctx) {
    var series = k.seriesOf(data);
    if (!series.length || !pointsOf(series[0]).length) { return k.emptyState(body); }
    var id = 'dbma' + (++uid), tip = k.Tooltip(body);
    var labels = pointsOf(series[0]), n = labels.length, W = Math.max(300, body.clientWidth || 420), H = 230;
    var pad = { l: 8, r: 8, t: 18, b: 24 }, pw = W - pad.l - pad.r, ph = H - pad.t - pad.b, mx = maxOf(series);
    var s = svg('svg', { viewBox: '0 0 ' + W + ' ' + H, 'class': 'dbm-chart', width: '100%', height: H });
    var defs = svg('defs', {}); s.appendChild(defs);
    for (var g = 0; g <= 3; g++) {
      s.appendChild(svg('line', { x1: pad.l, x2: W - pad.r, y1: pad.t + ph * g / 3, y2: pad.t + ph * g / 3, 'class': 'dbm-m-grid' }));
    }
    function X(i) { return pad.l + (n === 1 ? pw / 2 : pw * i / (n - 1)); }
    function Y(v) { return pad.t + ph * (1 - v / mx); }
    var order = series.map(function (se, i) { return i; }).reverse(); // la prima serie resta davanti
    order.forEach(function (si) {
      var se = series[si], t = tone(se.format, si), gid = id + si;
      gradient(defs, gid, t[0], t[1], true, 0.85, 0.35);
      var xy = pointsOf(se).map(function (p, i) { return { x: X(i), y: Y(p.value) }; });
      var line = k.smoothPath(xy);
      s.appendChild(svg('path', { d: line + ' L ' + X(n - 1) + ' ' + (pad.t + ph) + ' L ' + X(0) + ' ' + (pad.t + ph) + ' Z', fill: 'url(#' + gid + ')' }));
      s.appendChild(svg('path', { d: line, fill: 'none', stroke: t[1], 'stroke-width': 1.5, 'stroke-opacity': .6 }));
      var step = Math.max(1, Math.round(n / 6));
      pointsOf(se).forEach(function (p, i) {
        if (i % step !== (si % step)) { return; }
        var c = svg('circle', { cx: X(i), cy: Y(p.value), r: 5, fill: '#fff', stroke: t[1], 'stroke-width': 3, 'class': 'dbm-clickable' });
        c.addEventListener('mousemove', function (e) { tip.show(e, (se.name ? se.name + ' • ' : '') + p.label + ': ' + fmt(p.value, se.format)); });
        c.addEventListener('mouseleave', tip.hide);
        ctx.bind(c, { key: p.label, label: p.label, value: p.value, series: se.name });
        s.appendChild(c);
      });
    });
    labels.forEach(function (p, i) {
      if (n > 12 && i % Math.ceil(n / 12)) { return; }
      var tx = svg('text', { x: X(i), y: H - 6, 'text-anchor': 'middle', 'class': 'dbm-m-axis' });
      tx.textContent = n > 16 ? String(i + 1).padStart(2, '0') : p.label;
      s.appendChild(tx);
    });
    var layout = el('div', 'dbm-m-flow');
    var main = el('div', 'dbm-m-flowmain');
    var headVal = (data.values && data.values[0]) || null;
    if (headVal) {
      var h = el('div', 'dbm-m-flowhead');
      h.appendChild(el('div', 'dbm-m-flowbig', k.valueText(headVal)));
      h.appendChild(el('div', 'dbm-m-flowlbl', headVal.label));
      main.appendChild(h);
    }
    main.appendChild(s);
    layout.appendChild(main);
    var side = el('div', 'dbm-m-flowside');
    series.forEach(function (se, si) {
      var t = tone(se.format, si), pts = pointsOf(se), last = pts[pts.length - 1];
      var row = el('div', 'dbm-m-flowrow');
      var sp = svg('svg', { viewBox: '0 0 100 30', preserveAspectRatio: 'none', 'class': 'dbm-m-flowspark', width: '100%', height: 30 });
      var m = maxOf([se]);
      sp.appendChild(svg('path', { d: k.smoothPath(pts.map(function (p, i) { return { x: n === 1 ? 50 : 100 * i / (n - 1), y: 4 + 22 * (1 - p.value / m) }; })), fill: 'none', stroke: t[1], 'stroke-width': 2, 'vector-effect': 'non-scaling-stroke', 'stroke-linecap': 'round' }));
      row.appendChild(sp);
      var p = el('div', 'dbm-m-flowpill');
      var dot = el('i', 'dbm-m-dot'); dot.style.background = 'linear-gradient(135deg,' + t[0] + ',' + t[1] + ')';
      p.appendChild(dot);
      p.appendChild(el('span', 'dbm-m-flowname', se.name || ('Serie ' + (si + 1))));
      if (last) { p.appendChild(el('b', null, fmt(last.value, se.format))); }
      row.appendChild(p);
      side.appendChild(row);
    });
    layout.appendChild(side);
    body.appendChild(layout);
  });

  /* ---------- bar3d: colonne isometriche ---------- */
  function shade(hex, f) {
    var n = parseInt(hex.slice(1), 16), r = n >> 16, g = (n >> 8) & 255, b = n & 255;
    function c(x) { return Math.max(0, Math.min(255, Math.round(x * f))); }
    return 'rgb(' + c(r) + ',' + c(g) + ',' + c(b) + ')';
  }
  DBM.registerStyle('bar3d', 18, function (body, data, ctx) {
    var series = k.seriesOf(data);
    if (!series.length || !pointsOf(series[0]).length) { return k.emptyState(body); }
    var id = 'dbmb' + (++uid), tip = k.Tooltip(body);
    var labels = pointsOf(series[0]), n = labels.length, W = Math.max(300, body.clientWidth || 380), H = 240;
    var pad = { l: 12, r: 18, t: 26, b: 28 }, ph = H - pad.t - pad.b, pw = W - pad.l - pad.r, mx = maxOf(series);
    var slot = pw / n, grp = slot * 0.68, bw = Math.min(34, grp / series.length), d = Math.min(12, bw * 0.4);
    var s = svg('svg', { viewBox: '0 0 ' + W + ' ' + H, 'class': 'dbm-chart', width: '100%', height: H });
    var defs = svg('defs', {}); s.appendChild(defs);
    for (var g = 0; g <= 4; g++) {
      var gy = pad.t + ph * g / 4;
      s.appendChild(svg('line', { x1: pad.l, x2: W - pad.r, y1: gy, y2: gy, 'class': 'dbm-m-grid' }));
    }
    series.forEach(function (se, si) {
      var t = tone(se.format, si);
      gradient(defs, id + 'f' + si, t[0], t[1], true);
      pointsOf(se).forEach(function (p, i) {
        var x = pad.l + slot * i + (slot - bw * series.length) / 2 + bw * si, h = Math.max(2, ph * (p.value / mx)), y = pad.t + ph - h, w = bw - 3;
        var grpEl = svg('g', { 'class': 'dbm-clickable dbm-m-bar3d' });
        grpEl.appendChild(svg('rect', { x: x, y: y, width: w, height: h, fill: 'url(#' + id + 'f' + si + ')' }));
        grpEl.appendChild(svg('polygon', { points: [x + w, y, x + w + d, y - d, x + w + d, y + h - d, x + w, y + h].join(' '), fill: shade(t[1], .72) }));
        grpEl.appendChild(svg('polygon', { points: [x, y, x + d, y - d, x + w + d, y - d, x + w, y].join(' '), fill: shade(t[0], 1.08) }));
        grpEl.addEventListener('mousemove', function (e) { tip.show(e, (se.name ? se.name + ' • ' : '') + p.label + ': ' + fmt(p.value, se.format)); });
        grpEl.addEventListener('mouseleave', tip.hide);
        ctx.bind(grpEl, { key: p.label, label: p.label, value: p.value, series: se.name });
        s.appendChild(grpEl);
        if (series.length === 1 && n <= 10) {
          var v = svg('text', { x: x + (w + d) / 2, y: y - d - 4, 'text-anchor': 'middle', 'class': 'dbm-barvalue' });
          v.textContent = shortNum(p.value);
          s.appendChild(v);
        }
      });
    });
    labels.forEach(function (p, i) {
      var tx = svg('text', { x: pad.l + slot * i + slot / 2, y: H - 8, 'text-anchor': 'middle', 'class': 'dbm-m-axis' });
      tx.textContent = p.label;
      s.appendChild(tx);
    });
    body.appendChild(s);
    if (series.length > 1) { k.legend(body, series.map(function (se, i) { return { label: se.name, color: tone(se.format, i)[1] }; })); }
  });

  /* ---------- donut3d: ciambella inclinata con spessore ---------- */
  DBM.registerStyle('donut3d', 19, function (body, data, ctx) {
    var se = k.seriesOf(data)[0];
    if (!se || !pointsOf(se).length) { return k.emptyState(body); }
    var pts = pointsOf(se), total = pts.reduce(function (a, p) { return a + p.value; }, 0);
    if (total <= 0) { return k.emptyState(body); }
    var tip = k.Tooltip(body), R = 66, SW = 30, C = 100, DEPTH = 14;
    var s = svg('svg', { viewBox: '0 0 200 150', 'class': 'dbm-donut dbm-m-donut3d' });
    function arcPath(a1, a2, big) {
      return 'M ' + (C + R * Math.cos(a1)) + ' ' + (C + R * Math.sin(a1)) + ' A ' + R + ' ' + R + ' 0 ' + (big ? 1 : 0) + ' 1 ' + (C + R * Math.cos(a2)) + ' ' + (C + R * Math.sin(a2));
    }
    var slices = [], angle = -Math.PI / 2;
    pts.forEach(function (p, i) {
      var frac = p.value / total;
      if (frac <= 0) { return; }
      var a2 = angle + frac * Math.PI * 2 - (frac === 1 ? 0.0001 : 0);
      slices.push({ p: p, i: i, d: arcPath(angle, a2, frac > 0.5), t: tone(se.format, i), frac: frac });
      angle = a2;
    });
    // spessore: strati scuri impilati, poi la faccia superiore
    for (var layer = DEPTH; layer >= 0; layer--) {
      var gl = svg('g', { transform: 'translate(0,' + (layer + 4) + ') translate(0,' + (C * 0.52) + ') scale(1,.52) translate(0,' + (-C) + ')' });
      slices.forEach(function (sl) {
        var path = svg('path', { d: sl.d, fill: 'none', stroke: layer === 0 ? sl.t[0] : shade(sl.t[1], .62 + (layer / DEPTH) * .0), 'stroke-width': SW });
        if (layer === 0) {
          path.setAttribute('class', 'dbm-clickable');
          path.addEventListener('mousemove', function (e) { tip.show(e, sl.p.label + ': ' + fmt(sl.p.value, se.format) + ' (' + (sl.frac * 100).toFixed(1).replace('.', ',') + '%)'); });
          path.addEventListener('mouseleave', tip.hide);
          ctx.bind(path, { key: sl.p.label, label: sl.p.label, value: sl.p.value, series: se.name });
        }
        gl.appendChild(path);
      });
      s.appendChild(gl);
    }
    var tx = svg('text', { x: C, y: C * 0.52 + 9, 'text-anchor': 'middle', 'class': 'dbm-m-d3total' });
    tx.textContent = shortNum(total);
    s.appendChild(tx);
    var wrap = el('div', 'dbm-donut-wrap'); wrap.appendChild(s);
    body.appendChild(wrap);
    k.legend(body, pts.map(function (p, i) { return { label: p.label + ' (' + fmt(p.value, se.format) + ')', color: tone(se.format, i)[1] }; }));
  });

  /* ---------- segbar: misuratori a segmenti ---------- */
  DBM.registerStyle('segbar', 20, function (body, data, ctx) {
    var vals = data.values || [];
    if (!vals.length) { return k.emptyState(body); }
    var N = 34;
    vals.forEach(function (v, i) {
      var t = tone(v.format, i + 1), max = v.max || 100, on = Math.round(N * Math.max(0, Math.min(1, (v.value || 0) / max)));
      var row = el('div', 'dbm-m-seg dbm-clickable');
      var head = el('div', 'dbm-m-seghead');
      head.appendChild(el('span', 'dbm-m-seglbl', v.label));
      head.appendChild(el('b', 'dbm-m-segval', k.valueText(v)));
      row.appendChild(head);
      var bar = el('div', 'dbm-m-segbar');
      for (var j = 0; j < N; j++) {
        var c = el('i', j < on ? 'dbm-m-segon' : 'dbm-m-segoff');
        if (j < on) { c.style.background = 'linear-gradient(180deg,' + t[0] + ',' + t[1] + ')'; c.style.animationDelay = (j * 12) + 'ms'; }
        bar.appendChild(c);
      }
      row.appendChild(bar);
      ctx.bind(row, { key: v.key, label: v.label, value: v.value, url: v.url || null });
      body.appendChild(row);
    });
  });

  /* ---------- trendstat: numeri con freccia su/giu' (da valore e precedente) ---------- */
  DBM.registerStyle('trendstat', 21, function (body, data, ctx) {
    var vals = data.values || [];
    if (!vals.length) { return k.emptyState(body); }
    var box = el('div', 'dbm-m-trend');
    vals.forEach(function (v, i) {
      var up = v.previous === null || v.previous === undefined || v.value >= v.previous;
      var row = el('div', 'dbm-m-trendrow dbm-clickable');
      var arrow = el('span', 'dbm-m-arrow ' + (up ? 'dbm-m-up' : 'dbm-m-down'), up ? '↑' : '↓');
      row.appendChild(arrow);
      row.appendChild(el('span', 'dbm-m-trendnum', k.valueText(v)));
      row.appendChild(el('span', 'dbm-m-trendlbl', v.label));
      ctx.bind(row, { key: v.key, label: v.label, value: v.value, url: v.url || null });
      box.appendChild(row);
    });
    body.appendChild(box);
  });

  /* ---------- minibars: numero grande con mini istogramma, una colonna per serie ---------- */
  DBM.registerStyle('minibars', 22, function (body, data, ctx) {
    var series = k.seriesOf(data);
    if (!series.length) { return k.emptyState(body); }
    var wrap = el('div', 'dbm-m-minis');
    series.forEach(function (se, si) {
      var t = tone(se.format, si + 1), pts = pointsOf(se), mx = maxOf([se]), tot = pts.reduce(function (a, p) { return a + p.value; }, 0);
      var cell = el('div', 'dbm-m-mini dbm-clickable');
      var num = el('div', 'dbm-m-mininum', shortNum(tot)); num.style.color = si === 1 ? '#ef4444' : '#475569';
      cell.appendChild(num);
      cell.appendChild(el('div', 'dbm-m-minilbl', se.name));
      var bars = el('div', 'dbm-m-minibars');
      pts.forEach(function (p) {
        var b = el('i'); b.style.height = Math.max(8, 100 * p.value / mx) + '%'; b.style.background = t[1]; b.title = p.label + ': ' + fmt(p.value, se.format);
        bars.appendChild(b);
      });
      cell.appendChild(bars);
      ctx.bind(cell, { key: se.name, label: se.name, value: tot, series: se.name });
      wrap.appendChild(cell);
    });
    body.appendChild(wrap);
  });

  /* ---------- combbar: istogramma fine a pettine ---------- */
  DBM.registerStyle('combbar', 23, function (body, data, ctx) {
    var series = k.seriesOf(data);
    if (!series.length || !pointsOf(series[0]).length) { return k.emptyState(body); }
    var se = series[0], pts = pointsOf(se), n = pts.length, W = Math.max(300, body.clientWidth || 380), H = 150, mx = maxOf([se]);
    var id = 'dbmk' + (++uid), t = tone(se.format, 3), tip = k.Tooltip(body), slot = W / n, bw = Math.max(2, Math.min(7, slot * 0.55));
    var s = svg('svg', { viewBox: '0 0 ' + W + ' ' + (H + 22), 'class': 'dbm-chart', width: '100%', height: H + 22 });
    var defs = svg('defs', {}); s.appendChild(defs);
    gradient(defs, id, t[0], t[1], true);
    pts.forEach(function (p, i) {
      var h = Math.max(3, (H - 6) * p.value / mx), x = slot * i + (slot - bw) / 2;
      var r = svg('rect', { x: x, y: H - h, width: bw, height: h, rx: bw / 2, fill: 'url(#' + id + ')', 'class': 'dbm-clickable dbm-m-grow' });
      r.addEventListener('mousemove', function (e) { tip.show(e, p.label + ': ' + fmt(p.value, se.format)); });
      r.addEventListener('mouseleave', tip.hide);
      ctx.bind(r, { key: p.label, label: p.label, value: p.value, series: se.name });
      s.appendChild(r);
      if (i === 0 || (i + 1) % 5 === 0 || i === n - 1) {
        var tx = svg('text', { x: x + bw / 2, y: H + 15, 'text-anchor': 'middle', 'class': 'dbm-m-axis' });
        tx.textContent = n > 12 ? String(i + 1) : p.label;
        s.appendChild(tx);
      }
    });
    body.appendChild(s);
  });

  /* ---------- donutlegend: ciambella multicolore con legenda a pillole e totale ---------- */
  DBM.registerStyle('donutlegend', 24, function (body, data, ctx) {
    var se = k.seriesOf(data)[0];
    if (!se || !pointsOf(se).length) { return k.emptyState(body); }
    var pts = pointsOf(se), total = pts.reduce(function (a, p) { return a + p.value; }, 0), tip = k.Tooltip(body);
    if (total <= 0) { return k.emptyState(body); }
    var wrap = el('div', 'dbm-m-dl');
    var s = svg('svg', { viewBox: '0 0 200 200', 'class': 'dbm-m-dlsvg' });
    var R = 74, SW = 30, C = 100, angle = -Math.PI / 2;
    pts.forEach(function (p, i) {
      var frac = p.value / total; if (frac <= 0) { return; }
      var a2 = angle + frac * Math.PI * 2 - (frac === 1 ? 0.0001 : 0), t = tone(se.format, i);
      var path = svg('path', { d: 'M ' + (C + R * Math.cos(angle)) + ' ' + (C + R * Math.sin(angle)) + ' A ' + R + ' ' + R + ' 0 ' + (frac > 0.5 ? 1 : 0) + ' 1 ' + (C + R * Math.cos(a2)) + ' ' + (C + R * Math.sin(a2)), fill: 'none', stroke: t[0], 'stroke-width': SW, 'class': 'dbm-clickable dbm-m-slice' });
      path.addEventListener('mousemove', function (e) { tip.show(e, p.label + ': ' + fmt(p.value, se.format) + ' (' + (frac * 100).toFixed(1).replace('.', ',') + '%)'); });
      path.addEventListener('mouseleave', tip.hide);
      ctx.bind(path, { key: p.label, label: p.label, value: p.value, series: se.name });
      s.appendChild(path);
      angle = a2;
    });
    var c1 = svg('text', { x: C, y: C + 8, 'text-anchor': 'middle', 'class': 'dbm-m-dlcenter' });
    c1.textContent = data.subtitle || shortNum(total);
    s.appendChild(c1);
    wrap.appendChild(s);
    var leg = el('div', 'dbm-m-dlleg');
    pts.forEach(function (p, i) {
      var t = tone(se.format, i), row = el('div', 'dbm-m-dlrow dbm-clickable');
      var sw = el('i', 'dbm-m-dlsw'); sw.style.background = 'linear-gradient(90deg,' + t[0] + ',' + t[1] + ')';
      row.appendChild(sw); row.appendChild(el('b', null, fmt(p.value, se.format))); row.appendChild(el('span', null, p.label));
      ctx.bind(row, { key: p.label, label: p.label, value: p.value, series: se.name });
      leg.appendChild(row);
    });
    wrap.appendChild(leg);
    body.appendChild(wrap);
    var foot = el('div', 'dbm-m-dlfoot');
    foot.appendChild(el('b', 'dbm-m-dltotal', fmt(total, se.format)));
    var v0 = data.values && data.values[0];
    if (v0) { foot.appendChild(el('span', 'dbm-m-dlbadge', (v0.label || '') + ' ▲')); }
    body.appendChild(foot);
  });

  /* ---------- sparkrows: righe con numero, andamento e pillola ---------- */
  DBM.registerStyle('sparkrows', 25, function (body, data, ctx) {
    var series = k.seriesOf(data);
    if (!series.length) { return k.emptyState(body); }
    series.forEach(function (se, si) {
      var t = tone(se.format, si), pts = pointsOf(se), last = pts[pts.length - 1], m = maxOf([se]), id = 'dbmq' + (++uid);
      var row = el('div', 'dbm-m-srow dbm-clickable');
      row.appendChild(el('span', 'dbm-m-srownum', last ? fmt(last.value, se.format) : '-'));
      var sp = svg('svg', { viewBox: '0 0 100 36', preserveAspectRatio: 'none', 'class': 'dbm-m-srowspark', width: 110, height: 36 });
      var defs = svg('defs', {}); sp.appendChild(defs);
      gradient(defs, id, t[0], t[1], false);
      if (pts.length > 1) {
        sp.appendChild(svg('path', { d: k.smoothPath(pts.map(function (p, i) { return { x: 100 * i / (pts.length - 1), y: 5 + 26 * (1 - p.value / m) }; })), fill: 'none', stroke: 'url(#' + id + ')', 'stroke-width': 2.5, 'vector-effect': 'non-scaling-stroke', 'stroke-linecap': 'round' }));
      }
      row.appendChild(sp);
      var pl = el('span', 'dbm-m-flowpill'); var dot = el('i', 'dbm-m-dot'); dot.style.background = 'linear-gradient(135deg,' + t[0] + ',' + t[1] + ')';
      pl.appendChild(dot); pl.appendChild(el('span', 'dbm-m-flowname', se.name));
      row.appendChild(pl);
      ctx.bind(row, { key: se.name, label: se.name, value: last ? last.value : null, series: se.name });
      body.appendChild(row);
    });
  });


  /* ---------- metrictile: tessera metrica (didascalia, valore, andamento, obiettivo, variazione) ---------- */
  DBM.registerStyle('metrictile', 26, function (body, data, ctx) {
    var vals = data.values || [], series = data.series || [];
    if (!vals.length) { return k.emptyState(body); }
    var STATUS = { success: '#16a34a', green: '#16a34a', error: '#dc2626', red: '#dc2626', warning: '#f97316', orange: '#f97316' };
    var wrap = el('div', 'dbm-m-tiles');
    vals.forEach(function (v, vi) {
      var card = el('div', 'dbm-m-mt dbm-clickable'), t = tone(v.format, vi), col = v.format && STATUS[v.format.color];
      var cap = v.meta && v.meta[0] ? v.meta[0].text : '';
      if (cap) { card.appendChild(el('div', 'dbm-m-mtcap', cap)); }
      card.appendChild(el('div', 'dbm-m-mttitle', v.label));
      var big = el('div', 'dbm-m-mtbig', k.valueText(v));
      if (col) { big.style.color = col; }
      card.appendChild(big);
      var se = null;
      series.forEach(function (x, i) { if (!se && (x.key === v.key || x.name === v.key || x.name === v.label || (series.length === vals.length && i === vi))) { se = x; } });
      var pts = pointsOf(se);
      if (v.max !== null && v.max !== undefined) {
        var pct = Math.max(0, Math.min(1, (v.value || 0) / v.max)), prog = el('div', 'dbm-m-mtprog');
        var row = el('div', 'dbm-m-mtprogrow');
        row.appendChild(el('span', 'dbm-m-mtprogval', v.format && v.format.type === 'percent' ? shortNum(v.value) : fmt(v.value, { type: 'currency' === (v.format && v.format.type) ? 'currency' : 'number', decimals: 0, currency: v.format && v.format.currency })));
        row.appendChild(el('span', 'dbm-m-mtprogmax', '◎ ' + shortNum(v.max)));
        prog.appendChild(row);
        var track = el('div', 'dbm-m-mttrack'), fill = el('i'); fill.style.width = (pct * 100) + '%'; fill.style.background = 'linear-gradient(90deg,' + (col || t[0]) + ',' + (col || t[1]) + ')';
        track.appendChild(fill); prog.appendChild(track);
        card.appendChild(prog);
      } else if (pts.length > 1) {
        var W = 200, H = 54, mx = maxOf([se]), id = 'dbmt' + (++uid), rising = pts[pts.length - 1].value >= pts[0].value;
        var c = col || (rising ? '#16a34a' : '#dc2626');
        var sp = svg('svg', { viewBox: '0 0 ' + W + ' ' + H, preserveAspectRatio: 'none', 'class': 'dbm-m-mtspark', width: '100%', height: H });
        var defs = svg('defs', {}); sp.appendChild(defs);
        gradient(defs, id, c, c, true, 0.25, 0);
        var xy = pts.map(function (p, i) { return { x: W * i / (pts.length - 1), y: 4 + (H - 8) * (1 - p.value / mx) }; }), ln = k.smoothPath(xy);
        sp.appendChild(svg('path', { d: ln + ' L ' + W + ' ' + H + ' L 0 ' + H + ' Z', fill: 'url(#' + id + ')' }));
        sp.appendChild(svg('path', { d: ln, fill: 'none', stroke: c, 'stroke-width': 2, 'vector-effect': 'non-scaling-stroke', 'stroke-linejoin': 'round' }));
        card.appendChild(sp);
      }
      var foot = el('div', 'dbm-m-mtfoot'), src = v.stats && v.stats[0];
      var left = el('span', 'dbm-m-mtsrc');
      if (src && src.icon && k.hasIcon(src.icon)) { left.appendChild(k.icon(src.icon)); }
      left.appendChild(document.createTextNode(src ? src.text : ''));
      foot.appendChild(left);
      if (v.previous !== null && v.previous !== undefined && v.value !== null && v.value !== undefined) {
        var diff = v.value - v.previous, pc = v.previous !== 0 ? Math.abs(diff / v.previous) * 100 : 100;
        var good = v.format && v.format.color === 'error' ? diff <= 0 : diff >= 0;
        foot.appendChild(el('span', 'dbm-m-mtdelta ' + (good ? 'dbm-m-mtgood' : 'dbm-m-mtbad'), (diff >= 0 ? '▲ ' : '▼ ') + pc.toFixed(1).replace('.', ',') + '%'));
      }
      card.appendChild(foot);
      ctx.bind(card, { key: v.key, label: v.label, value: v.value, url: v.url || null });
      wrap.appendChild(card);
    });
    body.appendChild(wrap);
  });

  /* ---------- thumbcards: card con anteprima, icona e titolo ---------- */
  DBM.registerStyle('thumbcards', 27, function (body, data, ctx) {
    var vals = data.values || [];
    if (!vals.length) { return k.emptyState(body); }
    var wrap = el('div', 'dbm-m-thumbs');
    vals.forEach(function (v, i) {
      var t = tone(v.format, i), card = el('div', 'dbm-m-thumb dbm-clickable');
      var img = el('div', 'dbm-m-thumbimg');
      if (v.image) { img.style.backgroundImage = 'url("' + String(v.image).replace(/"/g, '%22') + '")'; }
      else { img.style.background = 'linear-gradient(135deg,' + t[0] + ',' + t[1] + ')'; }
      card.appendChild(img);
      if (v.icon && k.hasIcon(v.icon)) {
        var badge = el('span', 'dbm-m-thumbicon'); badge.style.background = t[1]; badge.appendChild(k.icon(v.icon)); card.appendChild(badge);
      }
      var tx = el('div', 'dbm-m-thumbtext');
      tx.appendChild(el('div', 'dbm-m-thumbtitle', v.label));
      var sub = v.sub || (v.value !== null && v.value !== undefined ? k.valueText(v) : '');
      if (sub) { tx.appendChild(el('div', 'dbm-m-thumbsub', sub)); }
      card.appendChild(tx);
      ctx.bind(card, { key: v.key, label: v.label, value: v.value, url: v.url || null });
      wrap.appendChild(card);
    });
    body.appendChild(wrap);
  });


  function seriesFor(series, v, i, total) {
    var found = null;
    series.forEach(function (x, si) { if (!found && (x.key === v.key || x.name === v.key || x.name === v.label || (series.length === total && si === i))) { found = x; } });
    return found;
  }

  /* ---------- statmini: valore con freccia, confronto e mini grafico (istogramma, area o semicerchio) ---------- */
  DBM.registerStyle('statmini', 28, function (body, data, ctx) {
    var vals = data.values || [], series = data.series || [];
    if (!vals.length) { return k.emptyState(body); }
    var wrap = el('div', 'dbm-m-sms');
    vals.forEach(function (v, vi) {
      var card = el('div', 'dbm-m-sm dbm-clickable'), t = tone(v.format, vi);
      card.appendChild(el('div', 'dbm-m-smtitle', v.label));
      var row = el('div', 'dbm-m-smrow'), left = el('div', 'dbm-m-smleft');
      var big = el('div', 'dbm-m-smbig', k.valueText(v));
      var diff = v.previous !== null && v.previous !== undefined ? v.value - v.previous : null;
      if (diff !== null) {
        var good = v.format && v.format.color === 'error' ? diff <= 0 : diff >= 0;
        big.appendChild(el('span', 'dbm-m-smarrow ' + (good ? 'dbm-m-up' : 'dbm-m-down'), diff >= 0 ? '⬆' : '⬇'));
      }
      left.appendChild(big);
      if (v.sub) { left.appendChild(el('div', 'dbm-m-smsub', v.sub)); }
      row.appendChild(left);
      var se = seriesFor(series, v, vi, vals.length), pts = pointsOf(se), vis = el('div', 'dbm-m-smvis'), id = 'dbmm' + (++uid);
      var good2 = diff === null || diff >= 0, c = good2 ? '#16a34a' : '#ef4444';
      if (v.max !== null && v.max !== undefined) {
        var s = svg('svg', { viewBox: '0 0 100 56', 'class': 'dbm-m-smarc' }), R = 42, C = Math.PI * R, pct = Math.max(0, Math.min(1, (v.value || 0) / v.max));
        s.appendChild(svg('path', { d: 'M 8 52 A 42 42 0 0 1 92 52', fill: 'none', stroke: '#e8ebf0', 'stroke-width': 9, 'stroke-linecap': 'round' }));
        var arc = svg('path', { d: 'M 8 52 A 42 42 0 0 1 92 52', fill: 'none', stroke: t[1], 'stroke-width': 9, 'stroke-linecap': 'round', 'stroke-dasharray': C, 'stroke-dashoffset': C * (1 - pct), 'class': 'dbm-m-arc' });
        s.appendChild(arc);
        var ang = Math.PI * (1 - pct);
        s.appendChild(svg('circle', { cx: 50 + R * Math.cos(ang), cy: 52 - R * Math.sin(ang), r: 4.5, fill: '#fff', stroke: t[1], 'stroke-width': 3 }));
        vis.appendChild(s);
      } else if (pts.length > 1 && v.format && v.format.type === 'percent') {
        var W = 120, H = 56, mx = maxOf([se]);
        var sp = svg('svg', { viewBox: '0 0 ' + W + ' ' + H, preserveAspectRatio: 'none', 'class': 'dbm-m-smarea', width: '100%', height: H });
        var defs = svg('defs', {}); sp.appendChild(defs); gradient(defs, id, c, c, true, 0.45, 0.02);
        var xy = pts.map(function (p, i) { return { x: W * i / (pts.length - 1), y: 6 + (H - 12) * (1 - p.value / mx) }; }), ln = k.smoothPath(xy);
        sp.appendChild(svg('path', { d: ln + ' L ' + W + ' ' + H + ' L 0 ' + H + ' Z', fill: 'url(#' + id + ')' }));
        sp.appendChild(svg('path', { d: ln, fill: 'none', stroke: c, 'stroke-width': 2, 'vector-effect': 'non-scaling-stroke' }));
        var last = xy[xy.length - 2] || xy[0];
        sp.appendChild(svg('circle', { cx: last.x, cy: last.y, r: 3, fill: c }));
        vis.appendChild(sp);
      } else if (pts.length) {
        var bars = el('div', 'dbm-m-smbars'), mx2 = maxOf([se]);
        pts.forEach(function (p, i) {
          var b = el('i', i === pts.length - 1 ? 'dbm-m-smlast' + (good2 ? '' : ' dbm-m-smhatch') : ''); b.style.height = Math.max(14, 100 * p.value / mx2) + '%';
          if (i === pts.length - 1 && good2) { b.style.background = 'linear-gradient(180deg,' + c + ',#22c55e)'; }
          b.title = p.label + ': ' + fmt(p.value, se.format);
          bars.appendChild(b);
        });
        vis.appendChild(bars);
      }
      row.appendChild(vis);
      card.appendChild(row);
      ctx.bind(card, { key: v.key, label: v.label, value: v.value, url: v.url || null });
      wrap.appendChild(card);
    });
    body.appendChild(wrap);
  });

  /* ---------- tasklist: attivita' con categoria colorata, orario e stato completato (value = 1) ---------- */
  DBM.registerStyle('tasklist', 29, function (body, data, ctx) {
    var vals = data.values || [];
    if (!vals.length) { return k.emptyState(body); }
    var box = el('div', 'dbm-m-tasks');
    vals.forEach(function (v, i) {
      var done = v.value === 1, t = TONES[(v.badgeColor && (ALIAS[v.badgeColor] || v.badgeColor))] || tone(v.format, i);
      var row = el('div', 'dbm-m-task dbm-clickable' + (done ? ' dbm-m-done' : ''));
      var top = el('div', 'dbm-m-tasktop');
      if (v.badge) { var chip = el('span', 'dbm-m-taskchip', v.badge); chip.style.background = done ? '#cbd5e1' : t[1]; top.appendChild(chip); }
      top.appendChild(el('span', 'dbm-m-tasktime', v.text || ''));
      row.appendChild(top);
      row.appendChild(el('div', 'dbm-m-tasktitle', v.label));
      if (v.sub) { row.appendChild(el('div', 'dbm-m-tasksub', v.sub)); }
      ctx.bind(row, { key: v.key, label: v.label, value: v.value, url: v.url || null });
      box.appendChild(row);
    });
    body.appendChild(box);
  });

  /* ---------- timegrid: striscia dei giorni + griglia oraria con eventi (data: day, start, end, hatched) ---------- */
  function minutes(hhmm) { var p = String(hhmm || '0:0').split(':'); return (+p[0]) * 60 + (+p[1] || 0); }
  DBM.registerStyle('timegrid', 30, function (body, data, ctx) {
    var days = pointsOf((data.series || [])[0]), evs = (data.values || []).filter(function (v) { return v.data && v.data.start; });
    if (!days.length && !evs.length) { return k.emptyState(body); }
    var sel = null;
    days.forEach(function (d) { if (!sel && d.data && d.data.selected) { sel = d; } });
    sel = sel || days[0];
    var box = el('div', 'dbm-m-tg');
    if (days.length) {
      var strip = el('div', 'dbm-m-tgdays');
      days.forEach(function (d) {
        var c = el('div', 'dbm-m-tgday dbm-clickable' + (d === sel ? ' dbm-m-tgsel' : ''));
        c.appendChild(el('div', 'dbm-m-tgnum', d.label));
        c.appendChild(el('div', 'dbm-m-tgdow', d.description || ''));
        ctx.bind(c, { key: d.key || d.label, label: d.label, series: (data.series[0] || {}).name, kind: 'day' });
        strip.appendChild(c);
      });
      box.appendChild(strip);
    }
    var key = sel && sel.data && sel.data.day;
    var list = evs.filter(function (v) { return !key || !v.data.day || v.data.day === key; })
      .map(function (v) { return { v: v, s: minutes(v.data.start), e: minutes(v.data.end) }; }).sort(function (a, b) { return a.s - b.s || a.e - b.e; });
    if (!list.length) { box.appendChild(el('div', 'dbm-empty', 'Nessun evento')); body.appendChild(box); return; }
    var h0 = Math.floor(Math.min.apply(null, list.map(function (x) { return x.s; })) / 60), h1 = Math.ceil(Math.max.apply(null, list.map(function (x) { return x.e; })) / 60), HOUR = 80;
    // colonne per sovrapposizioni
    var cluster = [], laneEnd = [];
    list.forEach(function (x) {
      var last = cluster[cluster.length - 1];
      if (!last || x.s >= last.end) { last = { items: [], end: 0 }; cluster.push(last); laneEnd = []; }
      var lane = 0; while (laneEnd[lane] > x.s) { lane++; }
      laneEnd[lane] = x.e; x.lane = lane; last.items.push(x); last.end = Math.max(last.end, x.e);
    });
    cluster.forEach(function (c) { var n = Math.max.apply(null, c.items.map(function (x) { return x.lane; })) + 1; c.items.forEach(function (x) { x.lanes = n; }); });
    var grid = el('div', 'dbm-m-tgbody'); grid.style.height = ((h1 - h0) * HOUR) + 'px';
    for (var h = h0; h < h1; h++) {
      var line = el('div', 'dbm-m-tgrow'); line.style.top = ((h - h0) * HOUR) + 'px'; line.style.height = HOUR + 'px';
      line.appendChild(el('span', 'dbm-m-tghour', String(h).padStart(2, '0') + ':00'));
      grid.appendChild(line);
    }
    var layer = el('div', 'dbm-m-tgevents');
    list.forEach(function (x, i) {
      var v = x.v, t = tone(v.format, i), blk = el('div', 'dbm-m-tgev dbm-clickable' + (v.data.hatched ? ' dbm-m-tghatch' : ''));
      blk.style.top = ((x.s - h0 * 60) / 60 * HOUR) + 'px'; blk.style.height = Math.max(24, (x.e - x.s) / 60 * HOUR) + 'px';
      blk.style.left = (100 * x.lane / x.lanes) + '%'; blk.style.width = (100 / x.lanes) + '%';
      if (!v.data.hatched) { blk.style.borderLeftColor = t[1]; blk.style.background = 'color-mix(in srgb, ' + t[1] + ' 12%, #ffffff)'; }
      blk.title = v.label + ' (' + (v.text || (v.data.start + ' - ' + v.data.end)) + ')';
      blk.appendChild(el('div', 'dbm-m-tgtitle', v.label));
      blk.appendChild(el('div', 'dbm-m-tgtime', v.text || (v.data.start + ' - ' + v.data.end)));
      ctx.bind(blk, { key: v.key, label: v.label, value: v.value, url: v.url || null, kind: 'event' });
      layer.appendChild(blk);
    });
    grid.appendChild(layer);
    box.appendChild(grid);
    body.appendChild(box);
  });

  /* ---------- focus: card a gradiente con anello del tempo e pulsante ---------- */
  DBM.registerStyle('focus', 31, function (body, data, ctx) {
    var v = (data.values || [])[0];
    if (!v) { return k.emptyState(body); }
    var t = tone(v.format, 3), id = 'dbmf' + (++uid), card = el('div', 'dbm-m-focus');
    card.style.background = 'linear-gradient(180deg,' + t[1] + ',' + t[0] + ')';
    card.appendChild(el('div', 'dbm-m-focustitle', v.label));
    if (v.sub) { card.appendChild(el('div', 'dbm-m-focussub', v.sub)); }
    var R = 56, C = 2 * Math.PI * R, pct = v.max ? Math.max(0, Math.min(1, (v.value || 0) / v.max)) : 1;
    var s = svg('svg', { viewBox: '0 0 140 140', 'class': 'dbm-m-focusring' });
    s.appendChild(svg('circle', { cx: 70, cy: 70, r: R, fill: 'none', stroke: 'rgba(255,255,255,.28)', 'stroke-width': 9 }));
    s.appendChild(svg('circle', { cx: 70, cy: 70, r: R, fill: 'none', stroke: '#fff', 'stroke-width': 9, 'stroke-linecap': 'round', 'stroke-dasharray': C, 'stroke-dashoffset': C * (1 - pct), transform: 'rotate(-90 70 70)' }));
    var tx = svg('text', { x: 70, y: 82, 'text-anchor': 'middle', 'class': 'dbm-m-focustime' }); tx.textContent = v.text || k.valueText(v);
    s.appendChild(tx); card.appendChild(s);
    var btn = el('button', 'dbm-m-focusbtn dbm-m-btn', v.badge || 'Avvia'); btn.type = 'button';
    ctx.bind(btn, { key: v.key + ':button', label: v.badge || 'Avvia', kind: 'button', url: v.url || null, value: v.value, part: 'button' });
    card.appendChild(btn);
    ctx.bind(card, { key: v.key, label: v.label, value: v.value, url: v.url || null });
    body.appendChild(card);
  });

  /* ---------- emptystate: messaggio, icona e pulsante ---------- */
  DBM.registerStyle('emptystate', 32, function (body, data, ctx) {
    var v = (data.values || [])[0];
    if (!v) { return k.emptyState(body); }
    var box = el('div', 'dbm-m-es'), stack = el('div', 'dbm-m-esicon');
    stack.appendChild(el('i', 'dbm-m-esback')); stack.appendChild(el('i', 'dbm-m-esback dbm-m-esb2'));
    var front = el('i', 'dbm-m-esfront'); front.appendChild(k.icon(v.icon && k.hasIcon(v.icon) ? v.icon : 'description')); stack.appendChild(front);
    box.appendChild(stack);
    box.appendChild(el('div', 'dbm-m-estitle', v.label));
    if (v.sub) { box.appendChild(el('div', 'dbm-m-essub', v.sub)); }
    if (v.badge) {
      var btn = el('button', 'dbm-m-btn dbm-m-esbtn', v.badge); btn.type = 'button';
      ctx.bind(btn, { key: v.key + ':button', label: v.badge, kind: 'button', url: v.url || null, part: 'button' });
      box.appendChild(btn);
    }
    ctx.bind(box, { key: v.key, label: v.label, url: v.url || null });
    body.appendChild(box);
  });

  /* ---------- workload: molte barre sottili colorate per serie, con legenda ---------- */
  DBM.registerStyle('workload', 33, function (body, data, ctx) {
    var series = k.seriesOf(data);
    if (!series.length) { return k.emptyState(body); }
    var all = []; series.forEach(function (se, si) { pointsOf(se).forEach(function (p) { all.push({ p: p, se: se, si: si }); }); });
    var mx = maxOf(series), tip = k.Tooltip(body), W = Math.max(300, body.clientWidth || 420), H = 110, n = all.length, slot = W / n, bw = Math.max(2, Math.min(8, slot * 0.6));
    var s = svg('svg', { viewBox: '0 0 ' + W + ' ' + H, 'class': 'dbm-chart', width: '100%', height: H });
    all.forEach(function (x, i) {
      var h = Math.max(4, (H - 4) * x.p.value / mx), t = tone(x.se.format, x.si);
      var r = svg('rect', { x: slot * i + (slot - bw) / 2, y: H - h, width: bw, height: h, rx: bw / 2, fill: t[1], 'class': 'dbm-clickable dbm-m-grow' });
      r.addEventListener('mousemove', function (e) { tip.show(e, x.se.name + ' • ' + x.p.label + ': ' + fmt(x.p.value, x.se.format)); });
      r.addEventListener('mouseleave', tip.hide);
      ctx.bind(r, { key: x.p.key || x.p.label, label: x.p.label, value: x.p.value, series: x.se.name });
      s.appendChild(r);
    });
    body.appendChild(s);
    k.legend(body, series.map(function (se, i) { return { label: se.name, color: tone(se.format, i)[1] }; }));
  });

  /* ---------- datagrid: griglia con intestazioni ordinabili e celle cliccabili (colonne = serie, righe = punti) ---------- */
  DBM.registerStyle('datagrid', 34, function (body, data, ctx) {
    var cols = data.series || [];
    if (!cols.length || !pointsOf(cols[0]).length) { return k.emptyState(body); }
    var state = { col: -1, dir: 1 }, holder = el('div', 'dbm-m-grid-wrap');
    body.appendChild(holder);
    function draw() {
      holder.innerHTML = '';
      var order = pointsOf(cols[0]).map(function (p, i) { return i; });
      if (state.col >= 0) { order.sort(function (a, b) { return (pointsOf(cols[state.col])[a].value - pointsOf(cols[state.col])[b].value) * state.dir; }); }
      var table = el('table', 'dbm-m-dg'), thead = el('thead'), hr = el('tr');
      hr.appendChild(el('th', 'dbm-m-dgcorner', data.title || ''));
      cols.forEach(function (se, ci) {
        var th = el('th', 'dbm-m-dgh dbm-clickable' + (state.col === ci ? ' dbm-m-dgon' : ''), (se.name || '') + (state.col === ci ? (state.dir > 0 ? ' ▲' : ' ▼') : ''));
        ctx.bind(th, { key: se.key || se.name, label: se.name, series: se.name, kind: 'column' });
        th.addEventListener('click', function () { state.dir = state.col === ci ? -state.dir : 1; state.col = ci; draw(); });
        hr.appendChild(th);
      });
      thead.appendChild(hr); table.appendChild(thead);
      var tb = el('tbody');
      order.forEach(function (ri) {
        var tr = el('tr'), lab = pointsOf(cols[0])[ri];
        var rh = el('th', 'dbm-m-dgrow', lab.label); tr.appendChild(rh);
        cols.forEach(function (se, ci) {
          var p = pointsOf(se)[ri]; if (!p) { tr.appendChild(el('td')); return; }
          var td = el('td', 'dbm-m-dgcell dbm-clickable', fmt(p.value, se.format)), c = tone(se.format, ci);
          td.style.color = se.format && se.format.color && se.format.color !== 'slate' && se.format.color !== 'neutral' ? c[1] : '';
          ctx.bind(td, { key: p.key || p.label, label: p.label, value: p.value, series: se.name, kind: 'cell' });
          tr.appendChild(td);
        });
        tb.appendChild(tr);
      });
      table.appendChild(tb); holder.appendChild(table);
    }
    draw();
  });

  /* ---------- heatmap: griglia di celle colorate per intensita' (righe = serie, colonne = punti) ---------- */
  DBM.registerStyle('heatmap', 35, function (body, data, ctx) {
    var rows = data.series || [];
    if (!rows.length || !pointsOf(rows[0]).length) { return k.emptyState(body); }
    var mx = 0, tip = k.Tooltip(body); rows.forEach(function (se) { pointsOf(se).forEach(function (p) { if (p.value > mx) { mx = p.value; } }); });
    mx = mx || 1;
    var grid = el('div', 'dbm-m-hm'), cols = pointsOf(rows[0]).length;
    grid.style.gridTemplateColumns = '56px repeat(' + cols + ', minmax(14px, 1fr))';
    grid.appendChild(el('span'));
    pointsOf(rows[0]).forEach(function (p, i) { grid.appendChild(el('span', 'dbm-m-hmcol', i % 2 ? '' : p.label.slice(0, 2))); });
    rows.forEach(function (se, si) {
      var t = tone(se.format, si + 4);
      grid.appendChild(el('span', 'dbm-m-hmrow', se.name));
      pointsOf(se).forEach(function (p) {
        var c = el('i', 'dbm-m-hmcell dbm-clickable'), a = 0.1 + 0.9 * (p.value / mx);
        c.style.background = t[1]; c.style.opacity = a.toFixed(2);
        c.addEventListener('mousemove', function (e) { tip.show(e, se.name + ' • ' + p.label + ': ' + fmt(p.value, se.format)); });
        c.addEventListener('mouseleave', tip.hide);
        ctx.bind(c, { key: p.key || p.label, label: p.label, value: p.value, series: se.name, kind: 'cell' });
        grid.appendChild(c);
      });
    });
    body.appendChild(grid);
    var sc = el('div', 'dbm-m-hmscale'); sc.appendChild(el('span', null, 'meno')); var bar = el('i'); bar.style.background = 'linear-gradient(90deg,' + tone(rows[0].format, 4)[0] + ',' + tone(rows[0].format, 4)[1] + ')'; sc.appendChild(bar); sc.appendChild(el('span', null, 'più')); body.appendChild(sc);
  });

})(typeof window !== 'undefined' ? window : this);
