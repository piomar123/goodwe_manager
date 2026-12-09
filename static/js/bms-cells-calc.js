// Pure calculation functions for the "Battery cells" panel (Pylontech BMS
// sample, see bms_poller.py). Same pattern as diagram-calc.js: no DOM
// access, loaded in the browser as a plain <script> (window.BmsCellsCalc)
// and under Node for `node --test tests/js/*.test.js`.
(function (root) {
  'use strict';

  var CELLS_PER_MODULE = 30;  // Force H2 module
  var STALE_AFTER_S = 300;    // same as the HA sensors' expire_after

  // y-axis range: real min/max plus padding, at least minSpanMv wide, so a
  // few mV of spread still shows as visibly different bars.
  function cellScale(cellMv, padMv, minSpanMv) {
    padMv = padMv === undefined ? 3 : padMv;
    minSpanMv = minSpanMv === undefined ? 10 : minSpanMv;
    var lo = Math.min.apply(null, cellMv) - padMv;
    var hi = Math.max.apply(null, cellMv) + padMv;
    if (hi - lo < minSpanMv) {
      var mid = (hi + lo) / 2;
      lo = mid - minSpanMv / 2;
      hi = mid + minSpanMv / 2;
    }
    return { lo: lo, hi: hi };
  }

  function cellExtremes(cellMv) {
    var minIdx = 0, maxIdx = 0;
    for (var i = 1; i < cellMv.length; i++) {
      if (cellMv[i] < cellMv[minIdx]) minIdx = i;
      if (cellMv[i] > cellMv[maxIdx]) maxIdx = i;
    }
    return { minIdx: minIdx, maxIdx: maxIdx };
  }

  // Cell indices where a further module starts (a divider goes before them).
  function moduleBoundaries(cellCount, perModule) {
    perModule = perModule || CELLS_PER_MODULE;
    var out = [];
    for (var i = perModule; i < cellCount; i += perModule) out.push(i);
    return out;
  }

  function barHeight(mv, scale, height) {
    var h = (mv - scale.lo) / (scale.hi - scale.lo) * height;
    return Math.max(1, Math.min(height, h));
  }

  function sampleAgeSeconds(sampleEpochS, nowMs) {
    return Math.max(0, Math.round(nowMs / 1000 - sampleEpochS));
  }

  function isStale(ageS) {
    return ageS > STALE_AFTER_S;
  }

  function formatAge(ageS) {
    return ageS < 120 ? ageS + ' s' : Math.round(ageS / 60) + ' min';
  }

  // "charging 15.2 A" from the BMS state and current (A, + = charging).
  function formatFlow(state, current) {
    var amps = Math.abs(current).toFixed(1) + ' A';
    if (state === 'charge') return 'charging ' + amps;
    if (state === 'discharge') return 'discharging ' + amps;
    if (state === 'idle') return 'idle';
    return state + ' ' + amps;
  }

  // Bar tooltip: "Module 2 cell 5: 3.301 V, 32 °C" (cellIdx 0-based; the
  // temperature is left out for samples without cell_temps).
  function cellLabel(cellIdx, mv, tempC) {
    var label = 'Module ' + (Math.floor(cellIdx / CELLS_PER_MODULE) + 1) + ' cell ' +
      (cellIdx % CELLS_PER_MODULE + 1) + ': ' + (mv / 1000).toFixed(3) + ' V';
    return tempC === undefined || tempC === null ? label : label + ', ' + tempC + ' °C';
  }

  // BMS temperature sensors per module: 4, each covering a fixed run of
  // cells (0-based [from, to) within the module).
  var TEMP_SECTIONS = [[0, 7], [7, 15], [15, 22], [22, 30]];
  var ABSOLUTE_SCALE = { lo: 5, hi: 35 };

  // Colour scale for the temperature blocks: fixed 5-35 °C ('absolute') or
  // the sample's coldest-warmest sensor ('relative', at least 2 °C wide).
  function tempScale(mode, cellTemps) {
    if (mode !== 'relative') return { lo: ABSOLUTE_SCALE.lo, hi: ABSOLUTE_SCALE.hi };
    var lo = Math.min.apply(null, cellTemps), hi = Math.max.apply(null, cellTemps);
    if (hi - lo < 2) {
      var mid = (hi + lo) / 2;
      lo = mid - 1;
      hi = mid + 1;
    }
    return { lo: lo, hi: hi };
  }

  // hue 265 (blue-purple, scale.lo) -> 0 (red, scale.hi), slightly lighter
  // in the middle so the greens/yellows don't look dull.
  function tempColor(t, scale) {
    var x = (t - scale.lo) / (scale.hi - scale.lo);
    x = Math.max(0, Math.min(1, x));
    var hue = Math.round(265 * (1 - x));
    var light = Math.round((52 + 4 * Math.sin(Math.PI * x)) * 10) / 10;
    return 'hsl(' + hue + ', 72%, ' + light + '%)';
  }

  function spreadColor(mv) {
    if (mv <= 15) return '#5cb85c';
    if (mv <= 30) return '#f0ad4e';
    return '#d9534f';
  }

  // The sensor sections of one module (0-based), as stack cell indices.
  function moduleSections(cellTemps, moduleIdx) {
    var base = moduleIdx * CELLS_PER_MODULE;
    return TEMP_SECTIONS.map(function (s) {
      return { from: base + s[0], to: base + s[1], temp: cellTemps[base + s[0]] };
    });
  }

  function scaleTicks(scale) {
    if (scale.lo === ABSOLUTE_SCALE.lo && scale.hi === ABSOLUTE_SCALE.hi) {
      var out = [];
      for (var t = scale.lo; t <= scale.hi; t += 5) out.push(t);
      return out;
    }
    return [scale.lo, Math.round((scale.lo + scale.hi) / 2), scale.hi];
  }

  var BmsCellsCalc = {
    CELLS_PER_MODULE: CELLS_PER_MODULE,
    TEMP_SECTIONS: TEMP_SECTIONS,
    ABSOLUTE_SCALE: ABSOLUTE_SCALE,
    tempScale: tempScale,
    tempColor: tempColor,
    spreadColor: spreadColor,
    moduleSections: moduleSections,
    scaleTicks: scaleTicks,
    cellScale: cellScale,
    cellExtremes: cellExtremes,
    moduleBoundaries: moduleBoundaries,
    barHeight: barHeight,
    sampleAgeSeconds: sampleAgeSeconds,
    isStale: isStale,
    formatAge: formatAge,
    formatFlow: formatFlow,
    cellLabel: cellLabel,
  };

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = BmsCellsCalc;
  } else {
    root.BmsCellsCalc = BmsCellsCalc;
  }
})(typeof window !== 'undefined' ? window : this);
