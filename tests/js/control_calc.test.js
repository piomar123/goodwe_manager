const { test } = require('node:test');
const assert = require('node:assert/strict');
const { formatUntil, settingsGroups, hasCommand, EMS_MODES, WORK_MODES } = require('../../static/js/control-calc.js');

const now = Date.parse('2026-12-09T12:00:00+01:00');

test('formatUntil relative parts', () => {
  assert.match(formatUntil('2026-12-09T14:40:00+01:00', now), /^until .+ \(in 2 h 40 min\)$/);
  assert.match(formatUntil('2026-12-09T12:12:00+01:00', now), /\(in 12 min\)$/);
  assert.match(formatUntil('2026-12-09T12:00:30+01:00', now), /\(in < 1 min\)$/);
  assert.match(formatUntil('2026-12-09T11:57:00+01:00', now), /\(expired\)$/);
  assert.equal(formatUntil(null, now), '');
});

test('formatUntil whole hours and unparseable input', () => {
  assert.match(formatUntil('2026-12-09T14:00:00+01:00', now), /\(in 2 h 0 min\)$/);
  assert.equal(formatUntil('not a date', now), '');
});

test('mode name lists', () => {
  assert.equal(EMS_MODES[11], 'Charge battery');
  assert.equal(EMS_MODES[8], 'Battery standby');
  assert.equal(WORK_MODES[3], 'Eco');
  assert.equal(WORK_MODES[0], 'General');
});

test('settingsGroups order, units and labels', () => {
  const g = settingsGroups({ ems_mode: 11, ems_power_limit: 2000, soc_upper_limit: 100, battery_discharge_depth: 10,
    battery_charge_current: 19.0, battery_discharge_current: 19.0, work_mode: 3 }, 417);
  assert.deepEqual(g.map(p => p.map(x => x.label)), [['EMS mode', 'EMS power'], ['Max SoC', 'Min SoC'],
    ['Charge current', 'Discharge current'], ['Work mode', 'Writes today']]);
  assert.deepEqual(g[0][0], { label: 'EMS mode', value: '11', name: 'Charge battery' });
  assert.equal(g[0][1].value, '2000 W'); assert.equal(g[1][1].value, '10 %'); assert.equal(g[2][0].value, '19 A');
  assert.deepEqual(g[3][0], { label: 'Work mode', value: '3', name: 'Eco' });
  assert.deepEqual(g[3][1], { label: 'Writes today', value: '417', name: '' });
});

test('settingsGroups keeps unknown modes and keys', () => {
  const g = settingsGroups({ ems_mode: 42, work_mode: 3, new_reg: 7 }, 0);
  assert.deepEqual(g[0][0], { label: 'EMS mode', value: '42', name: '' });
  assert.deepEqual(g[g.length - 1], [{ label: 'new_reg', value: '7', name: '' }]);
});

test('settingsGroups skips missing keys and drops empty pairs', () => {
  const g = settingsGroups({ soc_upper_limit: 95 }, undefined);
  assert.deepEqual(g, [[{ label: 'Max SoC', value: '95 %', name: '' }]]);
});

test('formatUntil rounds to the nearest minute, so a fresh 7 h override reads 7 h 0 min', () => {
  assert.match(formatUntil('2026-12-09T19:00:00+01:00', now + 50), /\(in 7 h 0 min\)$/);
  assert.match(formatUntil('2026-12-09T12:01:40+01:00', now), /\(in 2 min\)$/);
});

test('hasCommand is false only for auto without a source', () => {
  assert.equal(hasCommand({ mode: 'auto', source: null }), false);
  assert.equal(hasCommand({ mode: 'auto', source: 'predbat' }), true);
  assert.equal(hasCommand({ mode: 'charge', source: 'predbat' }), true);
});

const { floorsText, floorsLine } = require('../../static/js/control-calc.js');

test('floorsText lists only the overridden floors', () => {
  assert.equal(floorsText({ min_soc: 6, reserve: 6 }), 'min SoC 6% · reserve 6%');
  assert.equal(floorsText({ min_soc: 9, reserve: null }), 'min SoC 9%');
  assert.equal(floorsText({ min_soc: null, reserve: 12 }), 'reserve 12%');
});

test('floorsLine shows the floors in use and the planner reserve when it differs', () => {
  assert.equal(floorsLine({ effective_min_soc: 9, effective_reserve_soc: 9, reserve_soc: 9 }), 'Min SoC 9 % · Reserve 9 %');
  assert.equal(floorsLine({ effective_min_soc: 6, effective_reserve_soc: 6, reserve_soc: 9 }),
    'Min SoC 6 % · Reserve 6 % (planner 9 %)');
  assert.equal(floorsLine({ effective_min_soc: 9, effective_reserve_soc: null, reserve_soc: null }), 'Min SoC 9 % · Reserve not set');
  assert.equal(floorsLine({ effective_min_soc: 9, effective_reserve_soc: null, reserve_soc: 90 }),
    'Min SoC 9 % · Reserve ignored (planner 90 %)');  // dashboard override to auto
  assert.equal(floorsLine({ reserve_soc: 12 }), 'Reserve 12 %');  // older state without the effective fields
});
