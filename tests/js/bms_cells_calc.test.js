const { test } = require('node:test');
const assert = require('node:assert/strict');
const {
  cellScale, cellExtremes, moduleBoundaries, barHeight, sampleAgeSeconds, isStale, formatAge, formatFlow, cellLabel,
} = require('../../static/js/bms-cells-calc.js');

test('cellScale pads the real min/max by 3 mV', () => {
  assert.deepEqual(cellScale([3308, 3312, 3310]), { lo: 3305, hi: 3315 });
});

test('cellScale keeps at least a 10 mV span for perfectly balanced cells', () => {
  assert.deepEqual(cellScale([3300, 3300]), { lo: 3295, hi: 3305 });
});

test('cellExtremes returns the first lowest and highest cell index', () => {
  assert.deepEqual(cellExtremes([3310, 3308, 3312, 3308, 3312]), { minIdx: 1, maxIdx: 2 });
});

test('moduleBoundaries marks where each further 30-cell module starts', () => {
  assert.deepEqual(moduleBoundaries(60), [30]);
  assert.deepEqual(moduleBoundaries(120), [30, 60, 90]);
  assert.deepEqual(moduleBoundaries(30), []);
});

test('barHeight maps a cell voltage into the chart height, never below 1 px', () => {
  const scale = { lo: 3300, hi: 3320 };
  assert.equal(barHeight(3310, scale, 100), 50);
  assert.equal(barHeight(3320, scale, 100), 100);
  assert.equal(barHeight(3300, scale, 100), 1);
});

test('sampleAgeSeconds and isStale use the sample epoch', () => {
  const age = sampleAgeSeconds(1000, 1000 * 1000 + 61500);
  assert.equal(age, 62);
  assert.equal(isStale(age), false);
  assert.equal(isStale(301), true);
  assert.equal(sampleAgeSeconds(1000, 999 * 1000), 0);  // clock skew never goes negative
});

test('formatAge shows seconds under 2 min, minutes after', () => {
  assert.equal(formatAge(45), '45 s');
  assert.equal(formatAge(119), '119 s');
  assert.equal(formatAge(600), '10 min');
});

test('formatFlow names the direction and the current magnitude', () => {
  assert.equal(formatFlow('charge', 15.183), 'charging 15.2 A');
  assert.equal(formatFlow('discharge', -17.81), 'discharging 17.8 A');
  assert.equal(formatFlow('idle', 0), 'idle');
  assert.equal(formatFlow('unknown (5)', 0.4), 'unknown (5) 0.4 A');
});

test('cellLabel names module and cell, with the temperature when there is one', () => {
  assert.equal(cellLabel(34, 3301, 32), 'Module 2 cell 5: 3.301 V, 32 °C');
  assert.equal(cellLabel(0, 3276, undefined), 'Module 1 cell 1: 3.276 V');
  assert.equal(cellLabel(1, 3276, -2.5), 'Module 1 cell 2: 3.276 V, -2.5 °C');
});

const {
  tempScale, tempColor, spreadColor, moduleSections, scaleTicks, TEMP_SECTIONS, ABSOLUTE_SCALE,
} = require('../../static/js/bms-cells-calc.js');

test('TEMP_SECTIONS and ABSOLUTE_SCALE', () => {
  assert.deepEqual(TEMP_SECTIONS, [[0, 7], [7, 15], [15, 22], [22, 30]]);
  assert.deepEqual(ABSOLUTE_SCALE, { lo: 5, hi: 35 });
});
test('tempScale absolute is fixed 5-35', () => assert.deepEqual(tempScale('absolute', [18, 29]), { lo: 5, hi: 35 }));
test('tempScale relative spans the sample', () => assert.deepEqual(tempScale('relative', [23, 18, 29]), { lo: 18, hi: 29 }));
test('tempScale relative keeps at least 2 °C when all equal', () => assert.deepEqual(tempScale('relative', [18, 18]), { lo: 17, hi: 19 }));
test('tempColor ends: blue-purple at lo, red at hi, clamped outside', () => {
  const s = { lo: 5, hi: 35 };
  assert.equal(tempColor(5, s), 'hsl(265, 72%, 52%)');
  assert.equal(tempColor(35, s), 'hsl(0, 72%, 52%)');
  assert.equal(tempColor(50, s), tempColor(35, s));
  assert.equal(tempColor(-10, s), tempColor(5, s));
});
test('tempColor of an equal-temperature relative scale is a valid colour', () => {
  assert.match(tempColor(18, tempScale('relative', [18, 18])), /^hsl\(\d+, 72%, \d+(\.\d+)?%\)$/);
});
test('spreadColor thresholds 15 / 30 mV', () => {
  assert.equal(spreadColor(15), '#5cb85c'); assert.equal(spreadColor(16), '#f0ad4e');
  assert.equal(spreadColor(30), '#f0ad4e'); assert.equal(spreadColor(31), '#d9534f');
});
test('moduleSections follows the 7/8/7/8 sensor layout', () => {
  const t = Array(60).fill(20); t[30 + 15] = 27;
  assert.deepEqual(moduleSections(t, 1).map(s => [s.from, s.to, s.temp]),
    [[30, 37, 20], [37, 45, 20], [45, 52, 27], [52, 60, 20]]);
});
test('scaleTicks', () => {
  assert.deepEqual(scaleTicks({ lo: 5, hi: 35 }), [5, 10, 15, 20, 25, 30, 35]);
  assert.deepEqual(scaleTicks({ lo: 18, hi: 29 }), [18, 20, 22, 24, 26, 28]);
});

test('tempScale relative rounds out to whole degrees', () => {
  assert.deepEqual(tempScale('relative', [18.3, 18.6]), { lo: 17, hi: 19 });
  assert.deepEqual(tempScale('relative', [14.3, 22.6]), { lo: 14, hi: 23 });
});

test('scaleTicks on a relative scale are whole, evenly stepped degrees', () => {
  assert.deepEqual(scaleTicks({ lo: 17, hi: 19 }), [17, 18, 19]);
  assert.deepEqual(scaleTicks({ lo: 14, hi: 23 }), [14, 16, 18, 20, 22]);
});

const { moduleGridColumns } = require('../../static/js/bms-cells-calc.js');

test('moduleGridColumns sizes columns by cells so a partial module keeps its share', () => {
  assert.equal(moduleGridColumns(4, 120), 'repeat(4, 30fr)');
  assert.equal(moduleGridColumns(2, 75), 'repeat(2, 30fr) 15fr');
  assert.equal(moduleGridColumns(0, 0), 'repeat(1, 1fr)');
});
