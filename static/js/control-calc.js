// Pure label/format helpers for the "Battery control" panel. Same pattern as
// bms-cells-calc.js: no DOM access, loaded in the browser as a plain
// <script> (window.ControlCalc) and under Node for `node --test tests/js/`.
(function (root) {
  'use strict';

  // goodwe library EMSMode / OperationMode values.
  var EMS_MODES = {
    1: 'Auto', 2: 'Charge PV', 3: 'Discharge PV', 4: 'Import AC', 5: 'Export AC', 6: 'Conserve',
    7: 'Off-grid', 8: 'Battery standby', 9: 'Buy power', 10: 'Sell power', 11: 'Charge battery',
    12: 'Discharge battery',
  };
  var WORK_MODES = { 0: 'General', 1: 'Off-grid', 2: 'Backup', 3: 'Eco', 4: 'Peak shaving', 5: 'Self-use' };

  // Settings grid: 4 pairs, in this order. unit '' = plain number; names =
  // value -> label shown next to the number.
  var SETTINGS = [
    [{ key: 'ems_mode', label: 'EMS mode', names: EMS_MODES }, { key: 'ems_power_limit', label: 'EMS power', unit: 'W' }],
    [{ key: 'soc_upper_limit', label: 'Max SoC', unit: '%' }, { key: 'battery_discharge_depth', label: 'Min SoC', unit: '%' }],
    [{ key: 'battery_charge_current', label: 'Charge current', unit: 'A' },
      { key: 'battery_discharge_current', label: 'Discharge current', unit: 'A' }],
    [{ key: 'work_mode', label: 'Work mode', names: WORK_MODES }, { key: '_writes_today', label: 'Writes today' }],
  ];

  // "until 14:40:00 (in 2 h 40 min)"; "" without a (valid) time.
  function formatUntil(iso, nowMs) {
    if (!iso) return '';
    var t = Date.parse(iso);
    if (isNaN(t)) return '';
    var until = 'until ' + new Date(t).toLocaleTimeString();
    var diffMs = t - nowMs;
    if (diffMs <= 0) return until + ' (expired)';
    if (diffMs < 60000) return until + ' (in < 1 min)';
    var min = Math.round(diffMs / 60000);
    var h = Math.floor(min / 60);
    return until + ' (in ' + (h ? h + ' h ' + (min % 60) : min) + ' min)';
  }

  // False when the executor has nothing to apply (auto, nobody asked).
  function hasCommand(c) {
    return !(c.mode === 'auto' && !c.source);
  }

  function present(v) {
    return v !== undefined && v !== null;
  }

  function item(spec, v) {
    var value = typeof v === 'number' ? String(Number(v)) : String(v);
    var name = spec.names && Object.prototype.hasOwnProperty.call(spec.names, v) ? spec.names[v] : '';
    return { label: spec.label, value: spec.unit ? value + ' ' + spec.unit : value, name: name };
  }

  // Register values from the executor's state -> [[{label, value, name}]].
  // Missing keys are skipped (a pair left empty is dropped); keys this list
  // doesn't know are appended one per group as "key value", so nothing
  // disappears when the executor reads a new register.
  function settingsGroups(registers, writesToday) {
    var values = Object.assign({}, registers || {}, { _writes_today: writesToday });
    var known = {};
    var groups = [];
    SETTINGS.forEach(function (pair) {
      var group = [];
      pair.forEach(function (spec) {
        known[spec.key] = true;
        if (present(values[spec.key])) group.push(item(spec, values[spec.key]));
      });
      if (group.length) groups.push(group);
    });
    Object.keys(registers || {}).forEach(function (k) {
      if (!known[k]) groups.push([{ label: k, value: String(registers[k]), name: '' }]);
    });
    return groups;
  }

  // The overridden floors only, e.g. "min SoC 6% · reserve 6%".
  function floorsText(fo) {
    var parts = [];
    if (fo.min_soc != null) parts.push('min SoC ' + fo.min_soc + '%');
    if (fo.reserve != null) parts.push('reserve ' + fo.reserve + '%');
    return parts.join(' · ');
  }

  // The floors in use; the planner's reserve too when an override replaces it.
  function floorsLine(c) {
    var hasEffective = c.effective_reserve_soc !== undefined;
    var reserve = hasEffective ? c.effective_reserve_soc : c.reserve_soc;
    var ignored = hasEffective && reserve == null && c.reserve_soc != null;  // dashboard override to auto
    var line = 'Reserve ' + (reserve != null ? reserve + ' %' : ignored ? 'ignored' : 'not set');
    if (hasEffective && reserve !== c.reserve_soc) {
      line += ' (planner ' + (c.reserve_soc != null ? c.reserve_soc + ' %' : 'not set') + ')';
    }
    return (c.effective_min_soc != null ? 'Min SoC ' + c.effective_min_soc + ' % · ' : '') + line;
  }

  var ControlCalc = {
    EMS_MODES: EMS_MODES,
    WORK_MODES: WORK_MODES,
    formatUntil: formatUntil,
    hasCommand: hasCommand,
    floorsText: floorsText,
    floorsLine: floorsLine,
    settingsGroups: settingsGroups,
  };

  if (typeof module !== 'undefined' && module.exports) {
    module.exports = ControlCalc;
  } else {
    root.ControlCalc = ControlCalc;
  }
})(typeof window !== 'undefined' ? window : this);
