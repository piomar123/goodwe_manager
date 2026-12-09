# Per-module BMS stats and Battery control readability Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Show per-module cell spread and sensor temperatures under the dashboard's cell chart, publish them for HA history, and make the Battery control panel readable (override box, inactive command, labelled settings grid, relative times).

**Architecture:** `bms_poller.sample_to_payload` adds a derived `modules` list, which already reaches both MQTT `goodwe/bms` and the sticky `bms` SSE event. The browser renders it with pure helpers in `static/js/*-calc.js` (node-tested) and DOM-only `*-render.js` files. The control panel's render moves out of `index.html` into `static/js/control-render.js` so it can be checked in a static harness. HA gets 12 MQTT sensors reading `value_json.modules[i]`.

**Tech Stack:** Python 3.11 (unittest via pytest), vanilla JS (UMD calc files, `node --test`), Bootstrap 5.3 Bootswatch Slate, inline SVG, HA MQTT YAML.

**Spec:** `docs/superpowers/specs/2026-12-09-bms-module-stats-and-control-panel-design.md`; approved mockup `docs/superpowers/mockups/2026-12-09-bms-module-stats.html` (the target look; copy its CSS values).

## Global Constraints

- Spread colours: green `#5cb85c` <= 15 mV, amber `#f0ad4e` <= 30 mV, red `#d9534f` above; "↑cell ↓cell" only when spread > 15 mV, ↑ in `#2e8b57`, ↓ in `#d9534f`.
- Temperature sections per 30-cell module: cells 1-7, 8-15, 16-22, 23-30 (0-based `[[0,7],[7,15],[15,22],[22,30]]`).
- Temperature colour: hue 265 (5 °C, blue-purple) -> 0 (35 °C, red), `hsl(H, 72%, L%)` with `L = 52 + 4*sin(pi*x)`; absolute scale 5-35 °C is the default, relative = current sample's min-max.
- Cell numbers shown next to the spread and in `modules[]` are 1-based within the module.
- Strings that come from MQTT/state (`mode`, `source`, `reason`, `last_error`, warnings) go into the DOM via `textContent` only, never `innerHTML` (index.html already relies on this).
- Settings grid order (4 pairs): EMS mode/EMS power | Max SoC/Min SoC | Charge current/Discharge current | Work mode/Writes today; wide = 4 pairs in a row, <= 700 px = 2 pairs per row. Labels exactly: `EMS mode`, `EMS power`, `Max SoC`, `Min SoC`, `Charge current`, `Discharge current`, `Work mode`, `Writes today`.
- Must stay readable at 390-500 px wide (no fixed-size SVG text except axis labels and block temperatures).
- Tests: `python -m pytest tests -q` and `node --test tests/js/*.test.js` both green before each commit. No tests in the Pi live dir.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Branch `bms-module-stats`; no PR is opened unless the user asks.

## Review Focus

1. A sample without `cell_temps` (rows before 0x1800 was read, or a failed temp read): `modules[].temp_min/max` are `None`, the temperature strip is not drawn, the grid shows no temperature line, nothing throws. (Task 1, Task 3.)
2. A 2-module stack (60 cells) or a cell count that is not a multiple of 30: only complete modules are listed; HA sensors for missing modules go unavailable, not 0. (Task 1, Task 5.)
3. Relative scale with all sensors equal (e.g. 18 °C everywhere): no division by zero / NaN colour; the scale spans at least 2 °C around the value. (Task 2.)
4. An override or command whose `until`/`expires_at` is already in the past or missing: shows "expired" or nothing, never "in -3 min". (Task 4.)
5. Unknown `ems_mode`/`work_mode` value or an extra register key from a newer executor: the number is shown without a label, extra keys are appended as `key value`, nothing disappears. (Task 4.)

---

### Task 1: `modules` in the BMS payload

**Files:**
- Modify: `bms_poller.py` (`sample_to_payload`, new `module_stats`)
- Modify: `MQTT_TOPICS.md` (`bms` section: document `modules`), `CHANGELOG.md` (Unreleased/Changed: one line)
- Test: `tests/test_bms_poller.py` (`PayloadTest`)

**Interfaces:**
- Produces: `module_stats(cell_mv: list[int], cell_temps: list[float] | None, per_module: int = 30) -> list[dict]`; each dict `{"module": int (1-based), "spread_mv": int, "cell_max": int, "cell_max_mv": int, "cell_min": int, "cell_min_mv": int, "temp_min": float | None, "temp_max": float | None}`; `sample_to_payload(sample)["modules"]` is that list.

- [ ] **Step 1: Write the failing tests** in `PayloadTest`:

```python
def test_payload_has_per_module_stats(self):
    p = bms_poller.sample_to_payload(bms_poller.decode(SUMMARY, CELLS, WHEN, BLOCKS))
    self.assertEqual([m['module'] for m in p['modules']], [1, 2])
    m1 = p['modules'][0]
    self.assertEqual(m1['spread_mv'], max(CELLS[:30]) - min(CELLS[:30]))
    self.assertEqual(m1['cell_max'], CELLS[:30].index(max(CELLS[:30])) + 1)
    self.assertEqual(m1['cell_min_mv'], min(CELLS[:30]))
    self.assertEqual((m1['temp_min'], m1['temp_max']), (25.0, 26.0))
    self.assertEqual((p['modules'][1]['temp_min'], p['modules'][1]['temp_max']), (27.0, 28.0))

def test_module_stats_first_index_wins_ties_and_numbers_within_module(self):
    cells = [3300] * 30 + [3300] * 5 + [3350, 3350] + [3290] * 23
    m = bms_poller.module_stats(cells, None)
    self.assertEqual((m[1]['cell_max'], m[1]['cell_min']), (6, 8))
    self.assertEqual(m[1]['spread_mv'], 60)

def test_module_stats_without_temps(self):
    m = bms_poller.module_stats([3300] * 30, None)
    self.assertIsNone(m[0]['temp_min']); self.assertIsNone(m[0]['temp_max'])

def test_module_stats_skips_an_incomplete_module(self):
    self.assertEqual(len(bms_poller.module_stats([3300] * 45, [20.0] * 45)), 1)
```

- [ ] **Step 2: Run** `python -m pytest tests/test_bms_poller.py -q -k "module or per_module"`; expected FAIL (`module_stats` not defined / KeyError `modules`).
- [ ] **Step 3: Implement `module_stats`** in `bms_poller.py` (only complete modules, `len(cell_mv) // per_module`; temps `None` when `cell_temps` is falsy or shorter than the module) and add `payload['modules'] = module_stats(sample.cell_mv, sample.cell_temps)` in `sample_to_payload`. bms.db is untouched (storage writes the sample, not the payload — verify `bms_storage` doesn't call `sample_to_payload`).
- [ ] **Step 4: Run** `python -m pytest tests -q`; expected all pass.
- [ ] **Step 5: Docs:** `MQTT_TOPICS.md` `bms` section gets a `modules` line in the example JSON and one bullet (derived, 1-based cells within the module, temps null without cell temperatures). `CHANGELOG.md` Unreleased/Changed: "BMS: per-module cell spread and temperature range (`modules` in `goodwe/bms`), shown under the dashboard's cell chart."
- [ ] **Step 6: Commit** `bms_poller.py tests/test_bms_poller.py MQTT_TOPICS.md CHANGELOG.md` — "BMS payload: per-module cell spread and temperature range".

### Task 2: Cell-chart calculation helpers

**Files:**
- Modify: `static/js/bms-cells-calc.js` (add exports)
- Test: `tests/js/bms_cells_calc.test.js`

**Interfaces:**
- Produces (all on `BmsCellsCalc`): `TEMP_SECTIONS` = `[[0,7],[7,15],[15,22],[22,30]]`; `ABSOLUTE_SCALE` = `{lo: 5, hi: 35}`; `tempScale(mode: 'absolute'|'relative', cellTemps: number[]) -> {lo, hi}`; `tempColor(t, scale) -> string` (`hsl(...)` per Global Constraints, clamped to the scale); `spreadColor(mv) -> string`; `moduleSections(cellTemps, moduleIdx /*0-based*/) -> [{from, to, temp}]` (from/to 0-based stack cell indices, temp = the section's first cell value); `scaleTicks(scale) -> number[]` (absolute: `[5,10,15,20,25,30,35]`; relative: `[lo, round((lo+hi)/2), hi]`).

- [ ] **Step 1: Write the failing tests:**

```js
test('tempScale absolute is fixed 5-35', () => assert.deepEqual(tempScale('absolute', [18, 29]), { lo: 5, hi: 35 }));
test('tempScale relative spans the sample', () => assert.deepEqual(tempScale('relative', [23, 18, 29]), { lo: 18, hi: 29 }));
test('tempScale relative keeps at least 2 °C when all equal', () => assert.deepEqual(tempScale('relative', [18, 18]), { lo: 17, hi: 19 }));
test('tempColor ends: blue-purple at lo, red at hi, clamped outside', () => {
  const s = { lo: 5, hi: 35 };
  assert.equal(tempColor(5, s), 'hsl(265, 72%, 52%)');
  assert.equal(tempColor(35, s), 'hsl(0, 72%, 52%)');
  assert.equal(tempColor(50, s), tempColor(35, s));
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
  assert.deepEqual(scaleTicks({ lo: 18, hi: 29 }), [18, 24, 29]);
});
```

- [ ] **Step 2: Run** `node --test tests/js/bms_cells_calc.test.js`; expected FAIL (not a function).
- [ ] **Step 3: Implement** the exports in `bms-cells-calc.js` (no DOM; follow the file's UMD style and add them to the export object).
- [ ] **Step 4: Run** `node --test tests/js/*.test.js`; expected all pass.
- [ ] **Step 5: Commit** — "Cell chart: temperature scale, sections and spread colour helpers".

### Task 3: Cell chart: temperature blocks, module grid, legend

**Files:**
- Modify: `static/js/bms-cells-render.js`, `templates/index.html` (bms-panel markup + a `<style>` block or `static/css/diagram.css` for `.modgrid`, `.dot`, `.scale-sw`)
- Create: `docs/superpowers/mockups/2026-12-09-bms-panel-harness.html` (static check page: loads `/static/bootstrap.min.css` and both bms-cells JS files (Task 4 adds the control files), a fake `window.eventSource` with `addEventListener`, dispatches the mockup's SAMPLE plus a `modules` list built like Task 1, and a 60-cell sample without `cell_temps`; served with `python3 -m http.server` from the repo root)

**Interfaces:**
- Consumes: payload `modules` (Task 1), `BmsCellsCalc` helpers (Task 2).
- Produces: DOM ids `bms-cells` (svg, height 150), `bms-modgrid`, `bms-scale` (svg 200x22), `bms-scale-abs`, `bms-scale-rel`.

- [ ] **Step 1: Markup** in the bms-panel: svg `bms-cells` (150 px), `div#bms-modgrid.modgrid`, legend row (three spread dots with "≤ 15 mV", "≤ 30 mV", "> 30 mV cell spread", "°C" + `svg#bms-scale`, `span.scale-sw` with `a#bms-scale-abs` "absolute" · `a#bms-scale-rel` "relative"), and the line "Each coloured block is one BMS temperature sensor (4 per module: cells 1–7, 8–15, 16–22, 23–30)." Replace the old caption under the chart. CSS values as in the mockup (`.modgrid` grid of 4 columns, dashed left borders, `margin-left` set from JS; `.scale-sw` 0.72 rem grey, active link `#ced4da` with a dotted underline).
- [ ] **Step 2: Render** in `bms-cells-render.js`: bars as today in a 112 px plot; below them the section blocks (`moduleSections`, colour `tempColor`, number label when the block is >= 16 px wide, `<title>` "Module N cells a–b: T °C"); module dividers spanning bars + blocks; axis labels without "V" and font 9 below 576 px, left offset 34 px there (52 px otherwise). No blocks and no "°C" label when `cell_temps` is missing. The grid is built with `createElement`/`textContent` from `last.modules`: name, "min–max °C" (omitted when null), "V.VV V" from `module_voltages`, the dot + "N mV" in `spreadColor`, and "↑a ↓b" when spread > 15. Keep the summary line above the chart as it is.
- [ ] **Step 3: Scale switch:** mode from `localStorage['bmsTempScale']` (`'absolute'` default; read/write in try/catch), click toggles, re-render; the scale svg shows the gradient (11 stops from `tempColor`) and `scaleTicks`.
- [ ] **Step 4: Harness check:** serve the repo root, open the harness, screenshot with headless Chrome at 500 px and 1300 px (`--window-size=500,1500` / `1300,900`, `--virtual-time-budget=4000`); compare with the mockup; also the no-temps sample renders bars and grid without blocks and without errors in the console (`--enable-logging=stderr`).
- [ ] **Step 5: Run** both test suites; expected pass. **Commit** — "Cell chart: per-module temperatures and spread under the bars".

### Task 4: Battery control panel

**Files:**
- Create: `static/js/control-calc.js` (pure, UMD like bms-cells-calc), `static/js/control-render.js` (DOM; defines `window.renderControl(c)`), `tests/js/control_calc.test.js`
- Modify: `templates/index.html` (control-panel markup, include the two scripts before the inline script, delete the inline `renderControl`)

**Interfaces:**
- Produces: `ControlCalc.formatUntil(isoString | null, nowMs) -> string` ("" for null; `"until HH:MM:SS (in 2 h 40 min)"`, `"(in 12 min)"`, `"(in < 1 min)"`, `"(expired)"` when past; time via `toLocaleTimeString()`); `ControlCalc.EMS_MODES` / `WORK_MODES` (spec's lists); `ControlCalc.settingsGroups(registers: object, writesToday: number) -> Array<Array<{label, value, name}>>` — 4 groups in the Global Constraints order, values with units (`2000 W`, `100 %`, `19 A`, mode numbers as `"11"` with `name: "Charge battery"`), then one extra group per unknown key `{label: key, value: String(v)}`; missing known keys are skipped.
- Produces: `window.renderControl(c)` with the same input as today's inline function.

- [ ] **Step 1: Write the failing tests:**

```js
const now = Date.parse('2026-12-09T12:00:00+01:00');
test('formatUntil relative parts', () => {
  assert.match(formatUntil('2026-12-09T14:40:00+01:00', now), /\(in 2 h 40 min\)$/);
  assert.match(formatUntil('2026-12-09T12:12:00+01:00', now), /\(in 12 min\)$/);
  assert.match(formatUntil('2026-12-09T12:00:30+01:00', now), /\(in < 1 min\)$/);
  assert.match(formatUntil('2026-12-09T11:57:00+01:00', now), /\(expired\)$/);
  assert.equal(formatUntil(null, now), '');
});
test('settingsGroups order, units and labels', () => {
  const g = settingsGroups({ ems_mode: 11, ems_power_limit: 2000, soc_upper_limit: 100, battery_discharge_depth: 10,
    battery_charge_current: 19.0, battery_discharge_current: 19.0, work_mode: 3 }, 417);
  assert.deepEqual(g.map(p => p.map(x => x.label)), [['EMS mode', 'EMS power'], ['Max SoC', 'Min SoC'],
    ['Charge current', 'Discharge current'], ['Work mode', 'Writes today']]);
  assert.deepEqual(g[0][0], { label: 'EMS mode', value: '11', name: 'Charge battery' });
  assert.equal(g[0][1].value, '2000 W'); assert.equal(g[1][1].value, '10 %'); assert.equal(g[2][0].value, '19 A');
  assert.deepEqual(g[3][1], { label: 'Writes today', value: '417', name: '' });
});
test('settingsGroups keeps unknown modes and keys', () => {
  const g = settingsGroups({ ems_mode: 42, work_mode: 3, new_reg: 7 }, 0);
  assert.deepEqual(g[0][0], { label: 'EMS mode', value: '42', name: '' });
  assert.deepEqual(g[g.length - 1], [{ label: 'new_reg', value: '7', name: '' }]);
});
```

- [ ] **Step 2: Run** `node --test tests/js/control_calc.test.js`; expected FAIL.
- [ ] **Step 3: Implement** `control-calc.js`.
- [ ] **Step 4: Markup + render** (as in the mockup): mode line with "(override)" when `c.override`; `div.override-box` (orange `#f0ad4e` border, 12 % orange background) holding "Override: {mode}{ power W} · " + `formatUntil(c.override.until)` with the relative part in `text-warning`, and the Clear override form/button `btn btn-sm btn-warning` with `bi-x-lg`, right-aligned; hidden without an override. Command line: when overridden, class `cmd-inactive` (grey), the command text in a struck-through span plus "(not applied while the override is on)"; otherwise today's text plus `formatUntil(c.expires_at)`. Applied/Reserve on one line. Settings: `div.settings-grid` (4 columns of pairs, 2 at <= 700 px), each pair a div with two lines `k` grey label, `v` value, `lbl` grey name. Warnings and error lines stay. Manual override: duration as `.input-group.input-group-sm` with `<span class="input-group-text">min</span>`. All MQTT-derived strings via `textContent`.
- [ ] **Step 5: Harness:** add two fake `_control` objects to the Task 3 harness (with override as in the mockup; without override, `expires_at` 12 min ahead) and call `renderControl`; screenshot at 500 and 1300 px; compare with the mockup.
- [ ] **Step 6: Run** both suites; **commit** — "Battery control: override box, inactive command, labelled settings".

### Task 5: HA sensors (repo `home-assistant-raspberry4`, branch `main`, push straight to main)

**Files:**
- Modify: `homeassistant/config/configuration.yaml` (MQTT sensors, right after the existing `goodwe/bms` sensors), `CLAUDE.md` there (one line under the BMS notes)

- [ ] **Step 1:** For N = 1..4 add three sensors, `unique_id` `goodwe_bms_module_N_cell_spread` / `_temp_min` / `_temp_max`, names `Goodwe BMS Module N Cell Spread` (mV, `state_class: measurement`, icon `mdi:arrow-expand-vertical`, `json_attributes_topic: goodwe/bms` + `json_attributes_template` returning `{"cell_max": .., "cell_max_mv": .., "cell_min": .., "cell_min_mv": ..}` of module N), `... Temperature Min` / `Max` (°C, `device_class: temperature`); `expire_after: 300`; `value_template: "{{ value_json.modules[N-1].spread_mv if (value_json.modules | default([]) | length) >= N else none }}"` (a `none` result makes the state unknown, so a 2-module payload leaves modules 3-4 unknown, not 0). Temperature sensors the same way, also unknown when the field is null.
- [ ] **Step 2:** Validate on the Pi after copying to the dev clone only: not possible without HA; instead `python3 -c "import yaml"` load with a tag-ignoring loader (as done for apps.yaml) on the Mac, and on deploy run `POST /api/config/core/check_config` before reloading.
- [ ] **Step 3:** Commit + push (`main`). Deploy happens in Task 6.

### Task 6: Deploy and verify (after the user approves and the branch is merged)

- [ ] **Step 1:** Pi: `git -C ~/goodwe_manager status` clean apart from known local files; `git pull`; `systemctl --user restart goodwe_manager` (executor returns to Auto; Predbat re-sends its command within 5 min — tell the user beforehand).
- [ ] **Step 2:** Check one `goodwe/bms` message has `modules` with 4 entries (`mosquitto_sub -C 1 -t goodwe/bms` with the `.env` MQTT login, print only `modules`).
- [ ] **Step 3:** HA: copy `configuration.yaml` into the live dir (sudo cp, root-owned), `check_config` = valid, `POST /api/services/mqtt/reload`, then read the 12 sensors (4 × spread / min / max) and the spread attributes.
- [ ] **Step 4:** Dashboard on the Pi at desktop width and on the user's phone; update dev-meta `CLAUDE.md` goodwe_manager section (Pi commit) and push.
