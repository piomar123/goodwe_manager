# Per-module cell spread and temperatures, battery control panel readability

Date: 2026-12-09. Status: approved design (short). Mockup (approved):
`docs/superpowers/mockups/2026-12-09-bms-module-stats.html` (self-contained, real BMS sample 2026-12-09 09:29).

## Why

The Force H2 grew from 2 to 4 modules on 2026-12-08 (2 new + 2 old). The first full top charge showed what the
stack-wide min/max hides: the new modules sit within 2-5 mV, old module 3 had a 92 mV spread (cells 77/81/86 high,
78/60/67 low at both ends: an SoC offset, fixed by resistive balancing only at the top), module 4 went 56 -> 15 mV
during the hold. The old modules also run 5-9 °C warmer than the new ones after a charge. The user wants to see,
per module, the cell spread and the temperatures live on the dashboard, and their history (days) in HA, to watch
module 3 converge. Separately, the Battery control panel is hard to read while an override is on.

## Goals

- Live, under the existing cell chart: per module a strip of temperature blocks, module name, temperature range,
  module voltage, cell spread with a colour, and the highest/lowest cell when the spread is above 15 mV.
- HA: per module spread and temperature min/max as sensors, so HA keeps the history.
- Battery control panel: override clearly marked, command visibly inactive under an override, settings readable
  with labels and units, relative "until" times, a visible Clear override button, no dangling "min".

## Non-goals / anti-goals

- No history chart on the dashboard (HA has it).
- No per-cell temperature colouring: the BMS has only 4 sensors per module; colouring single cells would suggest
  detail that isn't there.
- No change to what bms.db stores or to the BMS polling.
- Must stay readable on a phone (~390 px wide): no text drawn inside the SVG at fixed size except the axis labels
  and the temperature numbers in the blocks.

## Approaches

1. **Per-module figures computed on the server (chosen).** `bms_poller.sample_to_payload` adds a `modules` list; the
   same payload already goes to MQTT (`goodwe/bms`) and to the dashboard (sticky `bms` SSE event), so both read the
   same numbers, computed once in tested Python. HA sensors read `value_json.modules[i]`.
2. Compute in the browser and in HA templates. No server change, but the same calculation twice (JS + Jinja) that
   can drift apart. Rejected.

## Design

### Data (`bms_poller.py`)

`sample_to_payload` adds `modules`: one entry per module (30 cells each, `CELLS_PER_MODULE`), in BMS order:

```
{"module": 1, "spread_mv": 92, "cell_max_mv": 3501, "cell_max": 18, "cell_min_mv": 3409, "cell_min": 19,
 "temp_min": 23.0, "temp_max": 27.0}
```

- `cell_max` / `cell_min`: 1-based cell number **within the module**, the same numbering as the chart tooltip
  ("Module 3 cell 18"). (Builder's call: the mockup showed stack-wide numbers 78/79; within-module numbers match the
  tooltip and the "Module N" label next to them. Easy to switch.)
- Temperatures from `cell_temps` (None/omitted when the sample has none). Ties: first index.
- bms.db is unchanged (the `modules` list is derived, not stored).

### Dashboard: Battery cells panel (`bms-cells-calc.js`, `bms-cells-render.js`, `index.html`)

As in the mockup:
- SVG keeps the bars (lowest cell red, highest green, unchanged) and gets a row of temperature blocks below them:
  4 blocks per module = the BMS sensor sections, cells 1-7, 8-15, 16-22, 23-30 (confirmed: every change in the
  last 3000 samples falls on these boundaries). Each block coloured on the scale and labelled with its temperature
  when it is at least 16 px wide.
- Below the SVG, an HTML grid aligned to the module columns (same left offset as the bars): "Module N", temperature
  range, module voltage, spread with a dot (green <= 15 mV, amber <= 30 mV, red above), and when spread > 15 mV
  "↑cell ↓cell" in the bar colours (green highest, red lowest). Wraps on a phone instead of overlapping.
- Legend line: the three spread dots, the colour scale (gradient with ticks) and a small subtle text switch
  "absolute · relative". Absolute = fixed 5-35 °C (5 °C blue-purple, hue 265 -> 0 red at 35), the default; relative =
  the current sample's coldest-warmest sensor. The choice is remembered in localStorage (per-browser convenience,
  try/catch, default absolute when unavailable).
- One line of explanation under the legend: each block is one BMS temperature sensor.
- The chart's left axis labels shrink (no "V" suffix, smaller font) below 576 px.
- Pure calculations (temperature colour, sections, spread colour, the grid's per-module fields from the payload)
  go in `bms-cells-calc.js` with node tests; the render file stays DOM-only.

### Dashboard: Battery control panel (`index.html`, `renderControl`)

- Override active: an orange-bordered box "Override: charge 2000 W · until 19:54:16 (in 7 h 0 min)" with a solid
  warning-coloured "✕ Clear override" button inside it. Mode line shows "(override)".
- Command line greyed, its value struck through, "(not applied while the override is on)". Without an override it
  looks as today, plus the relative time when it has `expires_at`.
- Relative time: "in 2 h 40 min", "in 12 min", "in < 1 min"; refreshed by the existing ticking timer.
- Settings: a compact grid of 4 pairs, in this order (wide: one row of 4 pairs; phone: 2 pairs per row):
  `EMS mode 11 Charge battery` / `EMS power 2000 W` | `Max SoC 100 %` / `Min SoC 10 %` |
  `Charge current 19 A` / `Discharge current 19 A` | `Work mode 3 Eco`. Mapping from the register names:
  ems_mode, ems_power_limit (W), soc_upper_limit (%), battery_discharge_depth (%), battery_charge_current (A),
  battery_discharge_current (A), work_mode. EMS names from the goodwe library's EMSMode (1 Auto, 2 Charge PV,
  3 Discharge PV, 4 Import AC, 5 Export AC, 6 Conserve, 7 Off-grid, 8 Battery standby, 9 Buy power, 10 Sell power,
  11 Charge battery, 12 Discharge battery); work modes from OperationMode (0 General, 1 Off-grid, 2 Backup, 3 Eco,
  4 Peak shaving, 5 Self-use). Unknown values show the number only. Unknown register keys are appended as today
  (key=value), so nothing disappears if the executor adds a register.
- "writes today N" moves to the Applied/Reserve line, muted.
- Manual override form: duration in an input group with a "min" addon.
- Label/format helpers that are pure (relative time, register labels) get node tests, in a new
  `static/js/control-calc.js` following the bms-cells-calc pattern.

### HA (`home-assistant-raspberry4`, `configuration.yaml`, MQTT sensors next to the existing `goodwe/bms` ones)

12 sensors: for N = 1..4, `Goodwe BMS Module N Cell Spread` (mV), `... Temperature Min` (°C),
`... Temperature Max` (°C), `value_json.modules[N-1]`, same `expire_after` as the existing BMS sensors, and the
highest/lowest cell number and mV as attributes of the spread sensor. Unavailable when the payload has fewer than N
modules. Deployed by copying the file and reloading MQTT YAML (no HA restart).

## Testing

- Python: `sample_to_payload` modules (spread, ids, ties, missing temps, 2 and 4 modules) in `tests/test_bms_poller.py`.
- JS: node tests for the new calc functions (`tests/js/`).
- Manual: dashboard at desktop and phone width (headless Chrome at 500 px; the user checks on the phone).

## Deploy

Pi: `git pull` in `~/goodwe_manager` after merge + `systemctl --user restart goodwe_manager` (the restart reverts
the executor to auto; do it when no override matters). HA: copy `configuration.yaml`, reload MQTT, check the 12
sensors. Update dev-meta CLAUDE.md / HA notes with the new sensors.
