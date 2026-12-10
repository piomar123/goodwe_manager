// "Battery cells" panel: the latest Pylontech BMS sample (bms_poller.py),
// sent as a sticky `bms` SSE event once a minute and replayed on connect.
// Calculations live in bms-cells-calc.js (unit-tested); this file only
// touches the DOM.
(function () {
  'use strict';
  var C = window.BmsCellsCalc;
  var SVG_NS = 'http://www.w3.org/2000/svg';
  var COLORS = { cell: '#6c8ebf', min: '#d9534f', max: '#2e8b57', divider: '#999', label: '#9aa0a6' };
  var HEIGHT = 150, TOP = 6, BAR_H = 112, STRIP_Y = 124, STRIP_H = 18;
  var NARROW_PX = 576;
  var SCALE_KEY = 'bmsTempScale';
  var last = null;
  var scaleMode = loadScaleMode();

  function loadScaleMode() {
    try {
      return window.localStorage.getItem(SCALE_KEY) === 'relative' ? 'relative' : 'absolute';
    } catch (e) {
      return 'absolute';
    }
  }

  function saveScaleMode(mode) {
    try { window.localStorage.setItem(SCALE_KEY, mode); } catch (e) { /* per-browser convenience only */ }
  }

  function el(name, attrs, text) {
    var node = document.createElementNS(SVG_NS, name);
    Object.keys(attrs).forEach(function (k) { node.setAttribute(k, attrs[k]); });
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function div(className, text, color) {
    var node = document.createElement('div');
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    if (color) node.style.color = color;
    return node;
  }

  function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  function hasTemps(s) {
    return Array.isArray(s.cell_temps) && s.cell_temps.length >= s.cell_mv.length;
  }

  function renderSummary(s, ageS) {
    var spread = Math.round((s.cell_voltage_max - s.cell_voltage_min) * 1000);
    var modules = s.module_voltages.map(function (v) { return v.toFixed(2); }).join(' / ');
    document.getElementById('bms-summary').textContent =
      C.formatFlow(s.state, s.current) + ' · SOH ' + s.soh + '%, ' + s.cycle_count + ' cycles · ' +
      'cells ' + s.module_temp_min.toFixed(1) + '–' + s.module_temp_max.toFixed(1) + ' °C' +
      ' (BMS board ' + s.bms_temperature.toFixed(1) + ' °C) · ' +
      s.cell_voltage_min.toFixed(3) + '–' + s.cell_voltage_max.toFixed(3) + ' V, spread ' + spread + ' mV' +
      ' · modules ' + modules + ' V · ' + C.formatAge(ageS) + ' ago' +
      (C.isStale(ageS) ? ' (stale)' : '');
  }

  function renderChart(s, tempScale, left, narrow) {
    var cells = s.cell_mv, temps = hasTemps(s) ? s.cell_temps : null;
    var svg = document.getElementById('bms-cells');
    var width = Math.max(svg.clientWidth || 600, left + cells.length);
    clear(svg);

    var scale = C.cellScale(cells);
    var extremes = C.cellExtremes(cells);
    var step = (width - left) / cells.length;
    var gap = step > 6 ? 2 : (step > 3 ? 1 : 0.5);
    var fs = narrow ? 9 : 11;
    var moduleCount = Math.floor(cells.length / C.CELLS_PER_MODULE);
    var bottom = temps ? STRIP_Y + STRIP_H : TOP + BAR_H;
    var height = temps ? HEIGHT : bottom + 6;
    svg.style.height = height + 'px';
    svg.setAttribute('viewBox', '0 0 ' + width + ' ' + height);

    svg.appendChild(el('text', { x: left - 3, y: TOP + 9, 'text-anchor': 'end', 'font-size': fs, fill: COLORS.label },
      (scale.hi / 1000).toFixed(3)));
    svg.appendChild(el('text', { x: left - 3, y: TOP + BAR_H, 'text-anchor': 'end', 'font-size': fs, fill: COLORS.label },
      (scale.lo / 1000).toFixed(3)));

    cells.forEach(function (mv, i) {
      var h = C.barHeight(mv, scale, BAR_H);
      var color = i === extremes.minIdx ? COLORS.min : (i === extremes.maxIdx ? COLORS.max : COLORS.cell);
      var bar = el('rect', { x: left + i * step + gap / 2, y: TOP + BAR_H - h, width: Math.max(0.8, step - gap), height: h, fill: color });
      bar.appendChild(el('title', {}, C.cellLabel(i, mv, temps ? temps[i] : undefined)));
      svg.appendChild(bar);
    });

    if (temps) {
      svg.appendChild(el('text', { x: left - 3, y: STRIP_Y + 13, 'text-anchor': 'end', 'font-size': fs, fill: COLORS.label }, '°C'));
      for (var m = 0; m < moduleCount; m++) {
        C.moduleSections(temps, m).forEach(function (sec) {
          var x = left + sec.from * step, w = (sec.to - sec.from) * step;
          var block = el('rect', { x: x + 0.5, y: STRIP_Y, width: Math.max(0.5, w - 1), height: STRIP_H, rx: 2,
            fill: C.tempColor(sec.temp, tempScale) });
          block.appendChild(el('title', {}, 'Module ' + (m + 1) + ' cells ' + (sec.from % C.CELLS_PER_MODULE + 1) + '–' +
            (sec.to - m * C.CELLS_PER_MODULE) + ': ' + sec.temp + ' °C'));
          svg.appendChild(block);
          if (w >= 16) {
            svg.appendChild(el('text', { x: x + w / 2, y: STRIP_Y + 13, 'text-anchor': 'middle', 'font-size': w < 24 ? 9 : 11,
              fill: '#111' }, String(Math.round(sec.temp))));
          }
        });
      }
    }

    C.moduleBoundaries(cells.length).forEach(function (i) {
      var x = left + i * step;
      svg.appendChild(el('line', { x1: x, x2: x, y1: TOP, y2: bottom, stroke: COLORS.divider, 'stroke-dasharray': '4 3' }));
    });
  }

  // Per-module figures as HTML under the bars, so they wrap on a phone.
  function renderModuleGrid(s, left) {
    var grid = document.getElementById('bms-modgrid');
    grid.style.marginLeft = left + 'px';
    clear(grid);
    var modules = s.modules || [];
    grid.style.gridTemplateColumns = C.moduleGridColumns(modules.length, s.cell_mv.length);
    modules.forEach(function (m, i) {
      var color = C.spreadColor(m.spread_mv);
      var cell = document.createElement('div');
      cell.appendChild(div('name', 'Module ' + m.module));
      if (m.temp_min !== null && m.temp_min !== undefined) {
        var lo = Math.round(m.temp_min), hi = Math.round(m.temp_max);
        cell.appendChild(div('sub', (lo === hi ? lo : lo + '–' + hi) + ' °C'));
      }
      if (s.module_voltages && s.module_voltages[i] !== undefined) {
        cell.appendChild(div('sub', s.module_voltages[i].toFixed(2) + ' V'));
      }
      var spread = div('', undefined, color);
      var dot = document.createElement('span');
      dot.className = 'dot';
      dot.style.background = color;
      spread.appendChild(dot);
      spread.appendChild(document.createTextNode(' ' + m.spread_mv + ' mV'));
      cell.appendChild(spread);
      if (m.spread_mv > 15) {
        var ids = document.createElement('div');
        var up = document.createElement('span');
        up.style.color = COLORS.max;
        up.textContent = '↑' + m.cell_max;
        var down = document.createElement('span');
        down.style.color = COLORS.min;
        down.textContent = '↓' + m.cell_min;
        ids.appendChild(up);
        ids.appendChild(document.createTextNode(' '));
        ids.appendChild(down);
        cell.appendChild(ids);
      }
      grid.appendChild(cell);
    });
  }

  function renderScale(s, tempScale) {
    var show = hasTemps(s);
    // classList, not style.display: the wrapper's d-inline-flex is !important
    document.getElementById('bms-scale-wrap').classList.toggle('d-none', !show);
    document.getElementById('bms-scale-sw').classList.toggle('d-none', !show);
    document.getElementById('bms-scale-abs').className = scaleMode === 'absolute' ? 'on' : '';
    document.getElementById('bms-scale-rel').className = scaleMode === 'relative' ? 'on' : '';
    if (!show) return;
    var svg = document.getElementById('bms-scale');
    clear(svg);
    var defs = el('defs', {}), grad = el('linearGradient', { id: 'bms-temp-gradient' });
    for (var k = 0; k <= 10; k++) {
      var t = tempScale.lo + (tempScale.hi - tempScale.lo) * k / 10;
      grad.appendChild(el('stop', { offset: (k * 10) + '%', 'stop-color': C.tempColor(t, tempScale) }));
    }
    defs.appendChild(grad);
    svg.appendChild(defs);
    svg.appendChild(el('rect', { x: 6, y: 1, width: 188, height: 8, fill: 'url(#bms-temp-gradient)' }));
    C.scaleTicks(tempScale).forEach(function (t) {
      var x = 6 + (t - tempScale.lo) / (tempScale.hi - tempScale.lo) * 188;
      svg.appendChild(el('text', { x: x, y: 21, 'text-anchor': 'middle', 'font-size': 10, fill: COLORS.label }, String(t)));
    });
  }

  function render() {
    if (!last) return;
    var panel = document.getElementById('bms-panel');
    panel.style.display = '';
    var ageS = C.sampleAgeSeconds(last.timestamp_epoch, Date.now());
    panel.style.opacity = C.isStale(ageS) ? 0.5 : 1;
    renderSummary(last, ageS);
    var narrow = window.innerWidth < NARROW_PX;
    var left = narrow ? 34 : 52;
    var tempScale = hasTemps(last) ? C.tempScale(scaleMode, last.cell_temps) : null;
    renderChart(last, tempScale, left, narrow);
    renderModuleGrid(last, left);
    renderScale(last, tempScale);
  }

  function setScaleMode(mode) {
    scaleMode = mode;
    saveScaleMode(mode);
    render();
  }

  document.getElementById('bms-scale-abs').addEventListener('click', function () { setScaleMode('absolute'); });
  document.getElementById('bms-scale-rel').addEventListener('click', function () { setScaleMode('relative'); });
  window.eventSource.addEventListener('bms', function (e) {
    last = JSON.parse(e.data);
    render();
  });
  setInterval(render, 10000);  // keeps the age (and the stale greying) current
  var resizeTimer = null;
  window.addEventListener('resize', function () {
    clearTimeout(resizeTimer);
    resizeTimer = setTimeout(render, 150);  // once the resize settles, not on every event
  });
})();
