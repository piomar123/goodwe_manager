# Floor Override Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A timed override of the on-grid minimum SoC and the software reserve, settable from the dashboard, HTTP and MQTT, independent of the mode override, with an automatic discharge kick.

**Architecture:** A `FloorOverride` value in `control.Executor`; every read of `config.min_soc` and of the reserve goes through `effective_min_soc` / `effective_reserve`. Persisted next to the command/override in `control_state.json`. `ControlRuntime` routes the MQTT topic and HTTP calls to it; the dashboard gets a Floors row.

**Tech Stack:** Python 3.11 (unittest/pytest), Flask, aiomqtt, vanilla JS (UMD calc + render, `node --test`).

**Spec:** `docs/superpowers/specs/2026-12-11-floor-override-design.md`

## Global Constraints

- Values: integers 0-100; at least one of `min_soc` / `reserve`; duration 1-720 min (`OVERRIDE_MIN`/`OVERRIDE_MAX`).
- `reserve_soc` in the state stays the planner's reserve (HA reads it back); effective values go in `effective_min_soc` / `effective_reserve_soc`.
- `RESERVE_WARN_BELOW = 9`.
- Kick: only in effective mode `auto`, only after the effective minimum drops, ends on `battery_mode == 2` (discharging) or after 2 min (`KICK_TIMEOUT`).
- MQTT topic `<prefix>/control/floors/set`: JSON object, empty payload clears; invalid payloads are logged and ignored (never crash, never clear).
- Public repo: no personal specifics in code, docs or commit messages.
- Tests: `venv/bin/python -m pytest -q tests` (from the worktree: `../../venv/bin/python -m pytest -q tests`) and `node --test tests/js`.

## Review Focus

1. Override expiring while a freeze or the reserve latch is active: the floors must switch back without a stuck latch (reserve debounces reset when the effective reserve changes).
2. Restart with a saved floor override whose expiry is past or > 12 h ahead: not restored.
3. Override `reserve` below the effective minimum: a warning, no crash, minimum still wins at the inverter.
4. Kick when the battery is idle for another reason (no load): writes 0 for at most 2 min, then the new minimum; never in charge/export/freeze modes.
5. A retained or repeated `floors/set` message re-delivered on reconnect: re-applying the same override must not restart the kick or reset latches.

---

### Task 1: Executor floor override (values, effective floors, persistence, state, warnings)

**Files:**
- Modify: `control.py` (new dataclass + helpers after `command_from_dict`; `Executor.__init__`, `persistent_state`, `restore`, `tick`, `_guarded`, `_update_floor`, `_apply_reserve`, `_settings`, `snapshot`; `RESERVE_WARN_BELOW`; `compute_warnings`)
- Test: `tests/test_control.py` (new `FloorOverrideTest`, `ExecutorFloorOverrideTest`; update `ComputeWarningsTest`)

**Interfaces:**
- Produces:
  - `@dataclass(frozen=True) class FloorOverride: min_soc: Optional[int]; reserve: Optional[int]; expires_at: datetime`
  - `make_floor_override(min_soc, reserve, duration_min, now: datetime) -> FloorOverride` (strings, blanks allowed; raises `CommandError`)
  - `parse_floor_override(payload, now: datetime) -> Optional[FloorOverride]` (bytes/str JSON `{"min_soc", "reserve", "duration_min"}`; empty -> `None`; raises `CommandError`)
  - `floor_to_dict(fo) -> dict`, `floor_from_dict(d) -> FloorOverride`
  - `Executor.set_floor_override(fo: FloorOverride)`, `Executor.clear_floor_override()`, properties `effective_min_soc -> int`, `effective_reserve -> Optional[int]`, `floor_override -> Optional[FloorOverride]`
  - `persistent_state()` gains key `'floors'`; `snapshot()` gains `floor_override` (`{min_soc, reserve, until}` or None), `effective_min_soc`, `effective_reserve_soc`
  - `compute_warnings(..., min_soc: Optional[int] = None)` — new last keyword

- [ ] **Step 1: Write the failing tests** (in `tests/test_control.py`, reusing `CFG` (min_soc 14), `S`, `at`)

```python
class FloorOverrideTest(unittest.TestCase):
    def test_make_from_form_values(self):
        fo = control.make_floor_override('6', '', '30', NOW)
        self.assertEqual(fo, control.FloorOverride(6, None, NOW + timedelta(minutes=30)))

    def test_make_rejections(self):
        for args in (('', '', '30'), ('101', '', '30'), ('6', '', '0'), ('6', '', '721'), ('x', '', '30')):
            with self.assertRaises(control.CommandError, msg=args):
                control.make_floor_override(*args, NOW)

    def test_parse_json_and_empty_clears(self):
        fo = control.parse_floor_override(b'{"min_soc": 9, "reserve": 9, "duration_min": 60}', NOW)
        self.assertEqual(fo, control.FloorOverride(9, 9, NOW + timedelta(minutes=60)))
        self.assertIsNone(control.parse_floor_override(b'', NOW))
        for bad in (b'nope', b'[1]', b'{"duration_min": 60}', b'{"min_soc": 5}'):
            with self.assertRaises(control.CommandError, msg=bad):
                control.parse_floor_override(bad, NOW)

    def test_dict_round_trip(self):
        fo = control.FloorOverride(6, None, NOW + timedelta(minutes=5))
        self.assertEqual(control.floor_from_dict(control.floor_to_dict(fo)), fo)


class ExecutorFloorOverrideTest(unittest.TestCase):
    def test_min_soc_override_is_written_and_expires(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(6, None, at(60)))
        self.assertEqual(ex.tick(S(50), at(0))['battery_discharge_depth'], 6)
        self.assertEqual(ex.tick(S(50), at(61))['battery_discharge_depth'], 14)
        self.assertIsNone(ex.snapshot(at(61))['floor_override'])

    def test_reserve_override_replaces_planner_reserve_until_cleared(self):
        ex = control.Executor(CFG)
        ex.set_reserve(25)
        ex.set_floor_override(control.FloorOverride(None, 10, at(600)))
        ex.tick(S(20), at(0))
        self.assertEqual(ex.tick(S(20), at(40))['battery_discharge_depth'], 14)  # 20 > 10: no reserve freeze
        snap = ex.snapshot(at(40))
        self.assertEqual((snap['reserve_soc'], snap['effective_reserve_soc'], snap['effective_min_soc']), (25, 10, 14))
        ex.clear_floor_override()
        ex.tick(S(20), at(41))
        self.assertEqual(ex.tick(S(20), at(72))['battery_discharge_depth'], 20)  # planner's 25 applies again

    def test_freeze_floor_uses_effective_minimum(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(6, None, at(600)))
        ex.submit(Command(Mode.FREEZE_CHARGE, None, None, 'p', at(300)))
        for t in range(4):
            depth = ex.tick(S(8), at(t))['battery_discharge_depth']
        self.assertEqual(depth, 8)  # max(6, 8), not max(14, 8)

    def test_persistence_round_trip_and_stale_skipped(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(6, 6, at(600)))
        saved = ex.persistent_state()
        fresh = control.Executor(CFG)
        self.assertEqual(fresh.restore(saved, at(10)), ['floors min_soc 6 reserve 6 until ' + at(600).isoformat()])
        self.assertEqual(fresh.effective_min_soc, 6)
        stale = control.Executor(CFG)
        self.assertEqual(stale.restore(saved, at(601)), [])
        self.assertEqual(stale.effective_min_soc, 14)


# in ComputeWarningsTest: replace the 'reserve 8% is below 10%' expectation with
#   'reserve 8% is below 9% (near the BMS floor, SoC is unreliable there)'
# and add:
    def test_reserve_below_min_soc_warning(self):
        self.assertEqual(control.compute_warnings({}, None, 9, None, min_soc=12),
                         ['reserve 9% is below the minimum SoC 12% (it has no effect)'])
        self.assertEqual(control.compute_warnings({}, None, 9, None, min_soc=9), [])
```

- [ ] **Step 2: Run them to see them fail**

Run: `../../venv/bin/python -m pytest -q tests/test_control.py`
Expected: FAIL — `AttributeError: module 'control' has no attribute 'make_floor_override'` (and the warning text mismatch).

- [ ] **Step 3: Implement in `control.py`**

- Validation in `make_floor_override` mirrors `make_override` (duration whole minutes, `OVERRIDE_MIN..OVERRIDE_MAX`); `parse_floor_override` requires a JSON object and delegates to `make_floor_override` with `duration_min` required.
- `effective_min_soc`: `fo.min_soc if fo and fo.min_soc is not None else config.min_soc`; `effective_reserve` likewise over `self._reserve`.
- Expiry: at the top of `tick` (before `_active`), drop an expired override.
- Whenever the effective reserve changes (set/clear/expiry), reset `_reserve_latched`, `_reserve_deb`, `_reserve_release_deb` — same as `set_reserve`. Setting an identical override (`==` the current one) is a no-op.
- Replace `self._config.min_soc` in `_guarded`, `_update_floor`, `_settings` and `self._reserve` in `_apply_reserve`, `_update_floor` (freeze_export floor) with the effective values. `set_reserve`/`reserve` keep the planner's value.
- `restore` adds the `'floors'` entry when `now < expires_at <= now + OVERRIDE_MAX`, description `f'floors min_soc {m} reserve {r} until {iso}'`.
- `RESERVE_WARN_BELOW = 9`; `compute_warnings` appends `f'reserve {reserve}% is below the minimum SoC {min_soc}% (it has no effect)'` when both are given and `reserve < min_soc`.

- [ ] **Step 4: Run the whole Python suite**

Run: `../../venv/bin/python -m pytest -q tests`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add control.py tests/test_control.py
git commit -m "control: timed floor override for the minimum SoC and reserve"
```

### Task 2: Discharge kick

**Files:**
- Modify: `control.py` (`Sample.battery_mode`, `KICK_TIMEOUT`, `Executor.tick`/`_settings`/`snapshot`)
- Test: `tests/test_control.py` (new `ExecutorDischargeKickTest`, one `SampleTest` case)

**Interfaces:**
- Consumes: `effective_min_soc`, `set_floor_override` (Task 1).
- Produces: `Sample.battery_mode: Optional[int]` (from runtime `battery_mode`, 2 = discharging); `KICK_TIMEOUT = timedelta(minutes=2)`; snapshot key `discharge_kick: bool`.

- [ ] **Step 1: Write the failing tests**

```python
class ExecutorDischargeKickTest(unittest.TestCase):
    def _blocked(self):
        ex = control.Executor(CFG)  # normal minimum 14
        ex.tick(control.Sample(soc=16, battery_mode=1), at(0))
        return ex

    def test_lowered_minimum_kicks_until_discharging(self):
        ex = self._blocked()
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        self.assertEqual(ex.tick(control.Sample(soc=16, battery_mode=1), at(1))['battery_discharge_depth'], 0)
        self.assertTrue(ex.snapshot(at(1))['discharge_kick'])
        self.assertEqual(ex.tick(control.Sample(soc=16, battery_mode=2), at(20))['battery_discharge_depth'], 9)
        self.assertFalse(ex.snapshot(at(20))['discharge_kick'])

    def test_kick_gives_up_after_two_minutes(self):
        ex = self._blocked()
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        ex.tick(control.Sample(soc=16, battery_mode=1), at(1))
        self.assertEqual(ex.tick(control.Sample(soc=16, battery_mode=1), at(122))['battery_discharge_depth'], 9)

    def test_no_kick_when_already_discharging_or_soc_clear_of_the_margin(self):
        for sample in (control.Sample(soc=16, battery_mode=2), control.Sample(soc=40, battery_mode=1),
                       control.Sample(soc=8, battery_mode=1)):
            ex = control.Executor(CFG)
            ex.tick(sample, at(0))
            ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
            self.assertEqual(ex.tick(sample, at(1))['battery_discharge_depth'], 9, sample)

    def test_no_kick_outside_auto(self):
        ex = self._blocked()
        ex.submit(Command(Mode.CHARGE, 2000, None, 'p', at(900)))
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        self.assertEqual(ex.tick(control.Sample(soc=16, battery_mode=1), at(1))['battery_discharge_depth'], 9)

    def test_same_override_resent_does_not_kick_again(self):
        ex = self._blocked()
        fo = control.FloorOverride(9, None, at(3600))
        ex.set_floor_override(fo)
        ex.tick(control.Sample(soc=16, battery_mode=2), at(1))
        ex.set_floor_override(fo)
        self.assertEqual(ex.tick(control.Sample(soc=16, battery_mode=1), at(2))['battery_discharge_depth'], 9)

# in SampleTest:
    def test_battery_mode(self):
        self.assertEqual(control.Sample.from_runtime({'battery_mode': 2}).battery_mode, 2)
        self.assertIsNone(control.Sample.from_runtime({}).battery_mode)
```

- [ ] **Step 2: Run to see them fail**

Run: `../../venv/bin/python -m pytest -q tests/test_control.py -k "Kick or battery_mode"`
Expected: FAIL — `TypeError: Sample.__init__() got an unexpected keyword argument 'battery_mode'`.

- [ ] **Step 3: Implement**

`Sample.battery_mode` appended last with default `None` (keeps positional construction in other tests working). In `tick`, after the mode is decided: keep `self._last_min` (effective minimum of the previous tick); start the kick when `effective_min_soc < self._last_min`, mode is `AUTO`, `effective_min_soc < soc < self._last_min + INVERTER_RESUME_MARGIN` and `battery_mode != 2`; end it on `battery_mode == 2`, `now >= kick start + KICK_TIMEOUT`, or a non-AUTO mode. While kicking, the AUTO row of `_settings` writes depth 0. Log the start and the end (`logger.info`).

- [ ] **Step 4: Run the whole Python suite**

Run: `../../venv/bin/python -m pytest -q tests`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add control.py tests/test_control.py
git commit -m "control: restart a blocked discharge when the minimum SoC is lowered"
```

### Task 3: Runtime, MQTT topic and HTTP routes

**Files:**
- Modify: `control_runtime.py` (`on_mqtt_message`, `set_floor_override`, `clear_floor_override`, `_build_state` warnings), `mqtt_bridge.py` (`CONTROL_TOPICS`), `main.py` (routes)
- Test: `tests/test_control_runtime.py`, `tests/test_main_control_routes.py`

**Interfaces:**
- Consumes: Task 1 API.
- Produces: `ControlRuntime.set_floor_override(fo)`, `ControlRuntime.clear_floor_override()`; `POST /control/floors` (form `min_soc`, `reserve`, `duration_min`; 302 / 400 / 504 like `/control/override`); `POST /control/floors/clear`; MQTT suffix `control/floors/set`.

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_control_runtime.py, in ControlRuntimeTest
    def test_floors_message_sets_and_clears(self):
        clock, inv, mqtt, rt = make()
        rt.on_mqtt_message('control/floors/set', b'{"min_soc": 6, "duration_min": 30}')
        run(rt, clock, 3)
        self.assertEqual(mqtt.states[-1]['effective_min_soc'], 6)
        self.assertIn(('battery_discharge_depth', 6), inv.writes)
        rt.on_mqtt_message('control/floors/set', b'garbage')  # ignored, override kept
        run(rt, clock, 1)
        self.assertEqual(mqtt.states[-1]['effective_min_soc'], 6)
        rt.on_mqtt_message('control/floors/set', b'')
        run(rt, clock, 11)
        self.assertEqual(mqtt.states[-1]['effective_min_soc'], 14)
        self.assertIsNone(mqtt.states[-1]['floor_override'])

    def test_floor_override_survives_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'state.json')
            clock, inv, mqtt, rt = make(state_path=path)
            rt.set_floor_override(control.make_floor_override('6', '6', '30', T0))
            run(rt, clock, 2)
            clock2, inv2, mqtt2, rt2 = make(state_path=path)
            run(rt2, clock2, 1)
            self.assertEqual(mqtt2.states[-1]['floor_override']['min_soc'], 6)

    def test_warnings_use_effective_floors(self):
        clock, inv, mqtt, rt = make()
        rt.on_mqtt_message('control/reserve/set', b'25')
        rt.set_floor_override(control.make_floor_override('12', '8', '30', T0))
        run(rt, clock, 1)
        self.assertEqual([w for w in mqtt.states[-1]['warnings'] if 'reserve' in w],
                         ['reserve 8% is below 9% (near the BMS floor, SoC is unreliable there)',
                          'reserve 8% is below the minimum SoC 12% (it has no effect)'])

# tests/test_main_control_routes.py, in ControlRoutesEnabledTest
    def test_floors_valid(self):
        response = self.client.post('/control/floors', data={'min_soc': '9', 'reserve': '', 'duration_min': '60'})
        self.assertEqual(response.status_code, 302)
        fo = self.runtime.set_floor_override.call_args.args[0]
        self.assertEqual((fo.min_soc, fo.reserve), (9, None))

    def test_floors_invalid_is_400(self):
        response = self.client.post('/control/floors', data={'min_soc': '', 'reserve': '', 'duration_min': '60'})
        self.assertEqual(response.status_code, 400)
        self.runtime.set_floor_override.assert_not_called()

    def test_floors_clear(self):
        self.assertEqual(self.client.post('/control/floors/clear').status_code, 302)
        self.runtime.clear_floor_override.assert_called_once()
```

Also assert in the existing MQTT bridge subscription test (if one lists `CONTROL_TOPICS`) that `control/floors/set` is subscribed; if none exists, add `self.assertIn('control/floors/set', mqtt_bridge.CONTROL_TOPICS)` to `tests/test_control_runtime.py`.

- [ ] **Step 2: Run to see them fail**

Run: `../../venv/bin/python -m pytest -q tests/test_control_runtime.py tests/test_main_control_routes.py`
Expected: FAIL — `AttributeError: 'ControlRuntime' object has no attribute 'set_floor_override'`; routes 404.

- [ ] **Step 3: Implement**

`on_mqtt_message('control/floors/set')`: `parse_floor_override`; `None` -> clear; `CommandError` -> `logger.warning('Rejected floor override: ...')`, keep the current one. `_build_state`: pass `executor.effective_reserve`, the hold value from `executor.effective_min_soc`, and `min_soc=executor.effective_min_soc` to `compute_warnings`. Routes mirror `/control/override` / `/control/override/clear`, log `Floor override: ...` / `Floor override cleared`.

- [ ] **Step 4: Run the whole Python suite**

Run: `../../venv/bin/python -m pytest -q tests`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add control_runtime.py mqtt_bridge.py main.py tests/test_control_runtime.py tests/test_main_control_routes.py
git commit -m "control: floor override over MQTT (control/floors/set) and HTTP"
```

### Task 4: Dashboard Floors row

**Files:**
- Modify: `static/js/control-calc.js` (new `floorsText`), `static/js/control-render.js` (`renderFloors`, Reserve line), `templates/index.html` (active-floors box + form)
- Test: `tests/js/control_calc.test.js`

**Interfaces:**
- Consumes: state fields `floor_override`, `effective_min_soc`, `effective_reserve_soc`, `reserve_soc`.
- Produces: `floorsText(fo) -> string` exported from `ControlCalc`.

- [ ] **Step 1: Write the failing test**

```js
const { floorsText } = require('../../static/js/control-calc.js');
test('floorsText lists only the overridden floors', () => {
  assert.equal(floorsText({ min_soc: 6, reserve: 6 }), 'min SoC 6% · reserve 6%');
  assert.equal(floorsText({ min_soc: 9, reserve: null }), 'min SoC 9%');
  assert.equal(floorsText({ min_soc: null, reserve: 12 }), 'reserve 12%');
});
```

- [ ] **Step 2: Run to see it fail**

Run: `node --test tests/js`
Expected: FAIL — `floorsText is not a function`.

- [ ] **Step 3: Implement**

- `index.html`: under the existing override box, a `#control-floors-box` (same `override-box` style, hidden when null) showing `floorsText` + the `splitUntil` end time and relative part, with a Clear form posting to `/control/floors/clear`. Inside the "Manual override" `<details>`, a second form posting to `/control/floors`: `min_soc` and `reserve` number inputs (0-100, placeholders "min SoC %", "reserve %"), `duration_min` (1-720, default 60), button "Set floors".
- Reserve line: `Reserve: <effective> %` plus ` (planner N %)` when `effective_reserve_soc !== reserve_soc`; add `· Min SoC: <effective_min_soc> %`.

- [ ] **Step 4: Run JS tests, then check the page in the dry-run app**

Run: `node --test tests/js` — Expected: all pass.
Run the app with `--dry-run` and the docs harness if it covers the control panel (`docs/battery-panels-harness.html`), set a floor override via the form, screenshot at phone and desktop width; the Floors box shows and clears.

- [ ] **Step 5: Commit**

```bash
git add static/js/control-calc.js static/js/control-render.js templates/index.html tests/js/control_calc.test.js
git commit -m "dashboard: floor override row in the Battery control panel"
```

### Task 5: Docs

**Files:**
- Modify: `MQTT_TOPICS.md` (new `control/floors/set` section after `control/reserve/set`; state example gains `floor_override`, `effective_min_soc`, `effective_reserve_soc`, `discharge_kick`; warning threshold 9), `CHANGELOG.md` (Unreleased entry)

- [ ] **Step 1: Update both files** — payload example `{"min_soc": 6, "reserve": 6, "duration_min": 60}`, empty clears, not retained by the publisher, survives a restart, the kick, `reserve_soc` keeps meaning the planner's reserve.
- [ ] **Step 2: Run the full suites** — `../../venv/bin/python -m pytest -q tests` and `node --test tests/js`, both pass.
- [ ] **Step 3: Commit**

```bash
git add MQTT_TOPICS.md CHANGELOG.md
git commit -m "docs: floor override topic and state fields"
```

---

## Review amendments (fresh plan review, 2026-12-11) — these supersede the task text above

- **C1 (Task 3):** also modify `tests/test_mqtt_bridge.py:323`: the expected subscription list gains `('goodwe/control/floors/set', 1)`. Drop the "if none exists" fallback.
- **I1 (Task 1):** the `freeze_export` floor is re-set when `(effective_reserve, effective_min_soc)` changes (key the cache on both, not only the reserve). The `freeze_charge`/`standby` floor is *not* moved by a minimum change: it is a freeze at the SoC, and raising it above the SoC would make DoD holding charge from the grid. Test: an override set during `freeze_export` with no reserve changes the depth from 14 to 6.
- **I2-I4 (Task 2, replaces the kick algorithm):** track `self._last_depth` = the last desired `battery_discharge_depth` (starts `None`: no kick on the first tick, so a restored override never kicks at startup). `set_floor_override` / `clear_floor_override` / expiry arm a pending kick (`self._kick_armed_at = now`, or the next tick's `now` when set outside `tick`) if the effective minimum changes. On each tick while armed: start the kick if on-grid, mode AUTO, `battery_mode == 1` (GoodWe standby; `None`/3 never start one) and `effective_min_soc < soc < self._last_depth + INVERTER_RESUME_MARGIN`; disarm after `KICK_TIMEOUT` without starting. A running kick ends on `battery_mode == 2`, off-grid, non-AUTO, or `KICK_TIMEOUT` after it started. Extra tests: a restored override does not kick; `battery_mode=None` does not kick; a drop on a `waiting for SoC`/non-AUTO tick kicks on the first AUTO tick within 2 min.
- **I5:** AUTO only. Spec updated.
- **I6:** accepted as is; the live box now runs reserve = minimum = 9, so the warning stays quiet there. CHANGELOG mentions it.
- **I7 (Task 1):** `set_reserve` always stores the planner's value but resets the reserve latch/debounces only when `effective_reserve` changes. Test: with an override reserve active and latched, a new planner value keeps the latch.
- **I8 (Task 1):** when an override ends (expiry or clear) and the steady SoC is below the normal minimum, keep `effective_min_soc = max(previous effective minimum, int(steady SoC))` (a "restore floor") until the steady SoC reaches the normal minimum or a new override is set; snapshot `effective_min_soc` shows it. Test: override 6 at SoC 8 expires -> depth 8, not 14; SoC 14 -> depth 14. Spec updated.
- **M1:** "same override" = same `min_soc` and `reserve` (expiry may differ): update the expiry only, no kick, no latch reset. The test re-sends with a later `expires_at`.
- **M2:** documented in `MQTT_TOPICS.md`: don't publish it retained (a retained one re-applies, with a new expiry, on every reconnect).
- **M3:** `restore` restores floors only if no live floor override exists, in its own try/except (a malformed entry logs and is skipped without affecting command/override restore).
- **M4:** values via the existing `_number` + `int()`; bools rejected (`isinstance(v, bool)` -> CommandError).
- **M5:** warning order: the `RESERVE_WARN_BELOW` one, then reserve-below-minimum, then the `min_soc_hold` one.
- **M6 (Task 5):** also `MQTT_TOPICS.md:612` (warning threshold 9), README lines describing `CONTROL_MIN_SOC` as the only way, and `docs/battery-panels-harness.html` mock state (new fields).
- **M7 (Task 4):** export `floorsText` from `ControlCalc`; call `renderFloors(c)` from `renderControl`.
- **M8 (Task 3):** `ControlRoutesDisabledTest` expects 404 for both new routes.
- **M9:** the local venv is Python 3.9: no `X | None`, no `match`.
