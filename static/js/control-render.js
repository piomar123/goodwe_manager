// "Battery control" panel: renders the executor's state (`_control` in every
// SSE message, see control.py state()). Labels and times come from
// control-calc.js (unit-tested); this file only touches the DOM. Strings
// from MQTT/state (mode, source, reason, errors, warnings) go in through
// textContent only, never innerHTML.
(function () {
  'use strict';
  var K = window.ControlCalc;

  function byId(id) {
    return document.getElementById(id);
  }

  function text(id, v) {
    byId(id).textContent = v;
  }

  function span(className, value) {
    var node = document.createElement('span');
    node.className = className;
    node.textContent = value;
    return node;
  }

  function commandText(c) {
    if (!K.hasCommand(c)) return 'none';
    return c.mode + (c.power_w ? ' ' + c.power_w + ' W' : '') +
      (c.power_clamped ? ' (clamped to ' + c.power_applied_w + ' W)' : '') +
      (c.target_soc != null ? ' → ' + c.target_soc + '%' : '') + ' from ' + c.source;
  }

  // "until 19:54:16 (in 7 h 0 min)" split so the relative part can be coloured.
  function splitUntil(iso) {
    var s = K.formatUntil(iso, Date.now());
    var i = s.lastIndexOf(' (');
    return i < 0 ? [s, ''] : [s.slice(0, i), s.slice(i + 1)];
  }

  function renderSettings(c) {
    var grid = byId('control-settings');
    while (grid.firstChild) grid.removeChild(grid.firstChild);
    K.settingsGroups(c.registers, c.writes_today).forEach(function (group) {
      var pair = document.createElement('div');
      group.forEach(function (item) {
        var line = document.createElement('div');
        line.appendChild(span('k', item.label));
        line.appendChild(document.createTextNode(' '));
        line.appendChild(span('v', item.value));
        if (item.name) {
          line.appendChild(document.createTextNode(' '));
          line.appendChild(span('lbl', item.name));
        }
        pair.appendChild(line);
      });
      grid.appendChild(pair);
    });
  }

  function renderOverride(c) {
    var o = c.override;
    byId('control-override-box').hidden = !o;
    if (!o) return;
    var until = splitUntil(o.until);
    text('control-override', o.mode + (o.power_w ? ' ' + o.power_w + ' W' : '') +
      (o.target_soc != null ? ' → ' + o.target_soc + '%' : '') + (until[0] ? ' · ' + until[0] : ''));
    text('control-override-rel', until[1]);
  }

  function renderFloors(c) {
    var fo = c.floor_override;
    byId('control-floors-box').hidden = !fo;
    if (!fo) return;
    var until = splitUntil(fo.until);
    text('control-floors', K.floorsText(fo) + (until[0] ? ' · ' + until[0] : ''));
    text('control-floors-rel', until[1]);
  }

  function renderCommand(c) {
    var overridden = !!c.override && K.hasCommand(c);  // nothing to strike through otherwise
    byId('control-command-line').className = overridden ? 'cmd-inactive' : '';
    text('control-command', commandText(c));
    var until = splitUntil(c.expires_at);
    text('control-command-until', until[0] ? ' · ' + until[0] : '');
    text('control-command-rel', until[1]);
    byId('control-command-rel').className = overridden ? '' : 'text-muted';  // inherits the grey
    text('control-command-note', overridden ? '(not applied while the override is on)' : '');
  }

  window.renderControl = function (c) {
    var panel = byId('control-panel');
    if (!c) { panel.style.display = 'none'; return; }
    panel.style.display = '';
    text('control-effective', c.effective_mode);
    text('control-reason', c.reason ? '(' + c.reason + ')' : '');
    byId('control-shadow').style.display = c.shadow ? '' : 'none';
    renderOverride(c);
    renderFloors(c);
    renderCommand(c);
    var applied = byId('control-applied');
    applied.textContent = c.applied ? 'yes' : 'no';
    applied.className = 'badge ' + (c.applied ? 'bg-success' : 'bg-danger');
    text('control-error', c.last_error || '');
    text('control-reserve', K.floorsLine(c) + (c.discharge_kick ? ' · restarting discharge' : ''));
    text('control-warnings', (c.warnings || []).map(function (w) { return '⚠ ' + w; }).join(' · '));
    renderSettings(c);
  };
})();
