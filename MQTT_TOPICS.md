# MQTT topics published by the optional bridge

Reference for the topics/payloads `mqtt_bridge.py` publishes (and, for
battery control, subscribes to) when `MQTT_HOST` is set (see README.MD's "MQTT bridge" section for setup).
Every topic is prefixed with `MQTT_TOPIC_PREFIX` (default `goodwe`) -
paths below omit the prefix for brevity, e.g. `telemetry` is really
published to `goodwe/telemetry`.

## `bridge/status` (retained)

`online` while connected, `offline` on a clean shutdown or as the
connection's Last Will (published by the broker if the process dies
without disconnecting cleanly). Use this to detect a stale/missing
bridge rather than assuming silence means "nothing changed."

## `telemetry` (not retained, ~1Hz)

The same sample just written to `data.db`'s `inverter_history` row - all
of `sensors.SELECTED_SENSORS` plus `CalculatedValuesEvaluator`'s derived
fields (`_hourly_meter_export`, `_daily_load`, etc.), as a flat JSON
object. **Every value is a string** (mirrors how `inverter_history` rows
are read back) - HA/Predbat consumers must coerce numeric fields
themselves.

## `bms` (not retained, every `BMS_POLL_SECONDS`, default 60 s)

Only published when the optional Pylontech BMS poller is enabled
(`BMS_LOGGER_HOST` / `BMS_LOGGER_SERIAL` in `.env`). One accepted BMS
sample, with **real JSON numbers** (unlike `telemetry`):

```json
{"timestamp": "2026-09-29 08:45:30", "timestamp_epoch": 1790664330,
 "state": "idle", "pack_voltage": 196.5, "current": 0.0, "bms_temperature": 36.0,
 "soc": 33, "soh": 97, "remaining_capacity": 2.347, "cycle_count": 679,
 "charge_voltage_limit": 216.0, "charge_current_limit": 18.5,
 "discharge_voltage_limit": 174.0, "discharge_current_limit": 18.5,
 "cell_voltage_max": 3.276, "cell_voltage_min": 3.273,
 "cell_voltage_max_id": 3, "cell_voltage_min_id": 24,
 "cell_temp_max": 28.0, "cell_temp_min": 25.0, "cell_temp_max_id": 30, "cell_temp_min_id": 22,
 "module_voltage_max": 98.25, "module_voltage_min": 98.24,
 "module_voltage_max_id": 0, "module_voltage_min_id": 1,
 "module_temp_max": 27.2, "module_temp_min": 25.7, "module_temp_max_id": 1, "module_temp_min_id": 0,
 "charge_today_wh": 2652, "discharge_today_wh": 4021,
 "charge_total_kwh": 4942, "discharge_total_kwh": 4902, "fully_charged": false,
 "module_voltages": [98.25, 98.24], "module_temps": [25.7, 27.2],
 "cell_mv": [3276, 3275, ...], "cell_temps": [26.0, 26.0, ...],
 "modules": [{"module": 1, "spread_mv": 3, "cell_max": 4, "cell_max_mv": 3276,
              "cell_min": 25, "cell_min_mv": 3273, "temp_min": 25.0, "temp_max": 26.0}, ...]}
```

- `current` is positive while charging (the inverter's `ibattery1` uses the
  opposite sign); `state` is `charge` / `discharge` / `idle`.
- `bms_temperature` is the BMS's own sensor (the same 36 °C the inverter
  reports as `battery_temperature`). `module_temp_*` (0.1 °C, what the
  SolarMan app shows) and `cell_temp_*` (1 °C steps) are the cells.
- `module_voltages` / `module_temps` have one value per module, and
  `cell_mv` / `cell_temps` one per cell (cell n is in module n // 30). Cell
  temperatures come in 1 °C steps, with about 8 cells sharing each reading.
- Ids in the `*_id` fields are 0-based (cells 0-59 and modules 0-1 for two
  modules, 0-119 and 0-3 for four).
- `modules` is derived from `cell_mv` / `cell_temps` (not stored in bms.db):
  one entry per complete 30-cell module, `module` and `cell_max` / `cell_min`
  1-based (cells numbered within the module, first one on ties),
  `spread_mv` = highest - lowest cell, `temp_min` / `temp_max` the module's
  sensor range, `null` when the sample has no cell temperatures.
- `charge_today_wh`/`discharge_today_wh` reset at midnight (BMS clock).

Nothing is published while the BMS can't be read - use `expire_after` on
HA sensors.

## `prices/export` (retained, published at startup and on day rollover)

```json
{"raw_today": [{"start": "2026-09-21T00:00:00+02:00", "end": "2026-09-21T00:15:00+02:00", "value": 0.42}, ...],
 "raw_tomorrow": [...]}
```

RCE day-ahead export prices in zł/kWh, with the 23% prosument VAT bonus
applied (see README.MD's `RCE_EXPORT_GRANULARITY`/
`RCE_EXPORT_NEGATIVE_PRICES` switches). `raw_tomorrow` is `[]` (not an
error) when tomorrow's RCE prices aren't cached yet - see
`export_price.build_export_price_payload`'s docstring.

## `prices/import` (retained, published at startup and on day rollover, only if `TARIFF_IMPORT_CONFIG` is set)

Same `{"raw_today": [...], "raw_tomorrow": [...]}` shape as above, band
values from `tariff_engine.bands_for_day()` (see `TARIFF_SCHEMA.md`) in
zł/kWh instead of RCE prices.

## `forecast/pv` (retained, published at startup and on day rollover)

```json
{"today": [{"period_start": "2026-09-21T06:00:00+02:00", "pv_estimate": 1.2, "pv_estimate10": 0.8, "pv_estimate90": 1.6}, ...],
 "tomorrow": [...]}
```

The combined Solcast forecast (`pv_forecast_payload.build_detailed_forecast`),
reusing whatever `ForecastPrefetchThread` already fetched into
`forecast_history.db` rather than calling Solcast again. `tomorrow` is
`[]` when tomorrow's forecast hasn't been fetched yet. Values are kWh
per period. This is the shape Predbat's `pv_forecast_today`/
`pv_forecast_tomorrow` config expects (as a `detailedForecast`-style
list), though the JSON keys here are just `today`/`tomorrow` - map them
to those two Predbat config keys in your HA template/sensor setup.

## Example Home Assistant sensor config

Excerpt from the author's deployed `configuration.yaml` (Home Assistant
in Docker on a Raspberry Pi 4) - one `mqtt:` block can only have
a single `sensor:`/`binary_sensor:` key each, so these entries are merged
into whatever else that host's config already defines under those keys
rather than living in their own file.

```yaml
mqtt:
  sensor:
    - name: "Goodwe PV Power"
      unique_id: goodwe_pv_power
      state_topic: "goodwe/telemetry"
      value_template: "{{ value_json.ppv }}"
      unit_of_measurement: "W"
      device_class: power
      state_class: measurement
    - name: "Goodwe Load Power"
      unique_id: goodwe_load_power
      state_topic: "goodwe/telemetry"
      # load_ptotal, not house_consumption: house_consumption is a
      # derived sum of several registers that goes visibly wrong (even
      # negative) during battery charge/discharge ramps, while
      # load_ptotal is a single raw register with no such error.
      value_template: "{{ value_json.load_ptotal }}"
      unit_of_measurement: "W"
      device_class: power
      state_class: measurement
    - name: "Goodwe Grid Power"
      unique_id: goodwe_grid_power
      state_topic: "goodwe/telemetry"
      value_template: "{{ value_json.pgrid }}"
      unit_of_measurement: "W"
      device_class: power
      state_class: measurement
    - name: "Goodwe Battery Power"
      unique_id: goodwe_battery_power
      state_topic: "goodwe/telemetry"
      value_template: "{{ value_json.pbattery1 }}"
      unit_of_measurement: "W"
      device_class: power
      state_class: measurement
    - name: "Goodwe Battery SOC"
      unique_id: goodwe_battery_soc
      state_topic: "goodwe/telemetry"
      value_template: "{{ value_json.battery_soc }}"
      unit_of_measurement: "%"
      device_class: battery
      state_class: measurement
    # Daily energy counters - sourced from the inverter's own lifetime
    # counters via goodwe_manager's midnight-anchored deltas (e_day is
    # already daily), not integrated from power readings, so these don't
    # drift. These map directly to Predbat's
    # load_today/pv_today/import_today/export_today.
    - name: "Goodwe PV Today"
      unique_id: goodwe_pv_today
      state_topic: "goodwe/telemetry"
      value_template: "{{ value_json.e_day }}"
      unit_of_measurement: "kWh"
      device_class: energy
      state_class: total_increasing
    - name: "Goodwe Load Today"
      unique_id: goodwe_load_today
      state_topic: "goodwe/telemetry"
      value_template: "{{ value_json._daily_load }}"
      unit_of_measurement: "kWh"
      device_class: energy
      state_class: total_increasing
    - name: "Goodwe Import Today"
      unique_id: goodwe_import_today
      state_topic: "goodwe/telemetry"
      value_template: "{{ value_json._daily_meter_import }}"
      unit_of_measurement: "kWh"
      device_class: energy
      state_class: total_increasing
    - name: "Goodwe Export Today"
      unique_id: goodwe_export_today
      state_topic: "goodwe/telemetry"
      value_template: "{{ value_json._daily_meter_export }}"
      unit_of_measurement: "kWh"
      device_class: energy
      state_class: total_increasing
    # Price sensors for Predbat's metric_octopus_export/metric_octopus_import
    # (the generic, non-Octopus rate mechanism). json_attributes_topic with
    # no template pulls every top-level JSON key (raw_today, raw_tomorrow)
    # onto the entity as attributes directly.
    - name: "Goodwe Export Price"
      unique_id: goodwe_export_price
      state_topic: "goodwe/prices/export"
      value_template: "{{ (value_json.raw_today[0].value) if value_json.raw_today else 'unknown' }}"
      json_attributes_topic: "goodwe/prices/export"
      unit_of_measurement: "zł/kWh"
    - name: "Goodwe Import Price"
      unique_id: goodwe_import_price
      state_topic: "goodwe/prices/import"
      value_template: "{{ (value_json.raw_today[0].value) if value_json.raw_today else 'unknown' }}"
      json_attributes_topic: "goodwe/prices/import"
      unit_of_measurement: "zł/kWh"
    # PV forecast for Predbat's pv_forecast_today/pv_forecast_tomorrow +
    # *_attribute: detailedForecast config - two entities from the one
    # combined MQTT topic, each reshaped via json_attributes_template to
    # carry only its own day's list under the exact "detailedForecast" key
    # Predbat expects. The state must be the summed daily kWh, not a
    # period count: Predbat's solcast.py cross-checks sum(pv_estimate)
    # against the sensor's own state to detect kWh-per-slot vs.
    # kW-average-per-slot data (factor 1.0 vs 2.0/4.0) - a state that
    # isn't that sum matches neither factor and the forecast can't be
    # scaled correctly.
    - name: "Goodwe PV Forecast Today"
      unique_id: goodwe_pv_forecast_today
      state_topic: "goodwe/forecast/pv"
      value_template: "{{ value_json.today | sum(attribute='pv_estimate') | round(2) }}"
      unit_of_measurement: "kWh"
      device_class: energy
      json_attributes_topic: "goodwe/forecast/pv"
      json_attributes_template: "{{ {'detailedForecast': value_json.today} | tojson }}"
    - name: "Goodwe PV Forecast Tomorrow"
      unique_id: goodwe_pv_forecast_tomorrow
      state_topic: "goodwe/forecast/pv"
      value_template: "{{ value_json.tomorrow | sum(attribute='pv_estimate') | round(2) }}"
      unit_of_measurement: "kWh"
      device_class: energy
      json_attributes_topic: "goodwe/forecast/pv"
      json_attributes_template: "{{ {'detailedForecast': value_json.tomorrow} | tojson }}"

  binary_sensor:
    # Answers "is the goodwe_manager MQTT bridge alive" directly, rather
    # than inferring it from staleness of other goodwe/* topics - backed
    # by an MQTT Last Will (fires on an unclean disconnect) plus an
    # explicit publish on clean connect/disconnect.
    - name: "Goodwe Bridge Status"
      unique_id: goodwe_bridge_status
      state_topic: "goodwe/bridge/status"
      payload_on: "online"
      payload_off: "offline"
      device_class: connectivity
```

## `control/set` (subscribed, QoS 1, not retained) - only when `CONTROL_MODE` is `shadow` or `on`

```json
{"mode": "charge", "power_w": 3000, "target_soc": 80, "source": "predbat", "ttl_s": 900}
```

| Field | Meaning |
|---|---|
| `mode` | `auto`, `charge`, `export`, `freeze_charge`, `freeze_export`, `standby`, `ems_standby` (experimental: the inverter's Battery Standby EMS mode 8) |
| `power_w` | required for `charge`/`export`, optional for `standby` (its top-up power, default 1000 W); clamped to 100 W … `CONTROL_MAX_CHARGE_W` (charge) or `CONTROL_MAX_EXPORT_W` (export) (the inverter enforces the live BMS limit itself; `bms_charge_limit_w`/`bms_discharge_limit_w` in the state show it) |
| `target_soc` | optional for `charge`/`export`/`freeze_charge`/`standby`: standby → tops up with `charge` once the SoC is 2 points below it, back to standby at the target (0 A also blocks the inverter's own DoD-holding top-up); above it standby doesn't discharge down to it; charge → `freeze_charge` once reached; export → `auto` once reached; freeze_charge (Predbat "Hold charging") → `auto` while the SoC is above it, then frozen there once reached. A freeze_charge target at or above the SoC freezes at once |

`freeze_charge` raises the on-grid minimum SoC (`battery_discharge_depth`) to the current SoC (never below `CONTROL_MIN_SOC`) and follows a rising SoC in 3-point steps; before the first SoC reading it stays `auto` (`reason: waiting for SoC`). `standby` is both freezes at once: charge current 0 plus the same minimum-SoC floor (before the first SoC reading only the charging is blocked). It is not sent by Predbat; use it from the dashboard override (1 min - 12 h) or a manual command, e.g. to rest the battery before measuring it. The inverter only discharges again 5 points above its minimum, so a freeze ending near `CONTROL_MIN_SOC` shows a warning.
| `ttl_s` / `expires_at` | one required unless `mode` is `auto`; max 3600 s / 60 min ahead. Re-send before it runs out (Predbat: `repeat: true`) |
| `stop` | with `mode: auto` only: `charge` or `export` - clears the current command only if it is in that domain |
| `source`, `id` | free text, echoed in the state |

Invalid commands are rejected (the current one stays) and reported in `control/state.last_error`.

## `control/reserve/set` (subscribed, retained)

Integer SoC % software reserve; empty payload clears it. In `auto`, SoC at or below it (for 30 s) switches to `freeze_charge` until SoC is 2 points above. In `freeze_export` the on-grid minimum SoC is set to it instead (`export_floor` in the state; never above the SoC, set when the freeze starts or the reserve changes, not lowered as the SoC falls), so the battery stops covering the house at the reserve without charging from PV. A dashboard override to `auto` ignores it while it runs (a planner's hold may have raised it to the SoC), so the battery discharges down to the minimum SoC; a reserve set by a floor override still applies.

## `control/floors/set` (subscribed; publish it *not* retained)

Timed floor override, independent of the commands and of the dashboard mode override (the planner keeps
the mode): `{"min_soc": 6, "reserve": 6, "duration_min": 60}`. Either value may be left out (at least one is
needed), 0-100; duration 1-720 min. Empty payload clears it; invalid payloads are logged and ignored. While
it runs, `min_soc` replaces `CONTROL_MIN_SOC` and `reserve` replaces the reserve from `control/reserve/set`
(those messages are still stored and apply again afterwards). It survives a restart and ends on its own; a
retained message would be re-applied, with a new expiry, on every reconnect. The dashboard and
`POST /control/floors` (`min_soc`, `reserve`, `duration_min`) / `POST /control/floors/clear` set the same
override.

- **Discharge kick:** the inverter discharges again only 5 points above the minimum it stopped at, so after
  the minimum is lowered (in `auto`, on-grid, battery in standby, SoC between the new minimum and the old
  one + 5) the executor writes 0 until the battery discharges (`battery_mode` 2) or 2 min pass, then the new
  minimum (`discharge_kick: true` meanwhile).
- **Ending below the normal minimum:** the minimum is held at the SoC (never above it, DoD holding would
  charge from the grid) until the SoC reaches `CONTROL_MIN_SOC`; `effective_min_soc` shows it. Also across a
  restart, and when the override ended while the process was stopped; a reserve-only override keeps it.

## `control/state` (retained, on change and every 10 s)

```json
{"mode": "charge", "effective_mode": "freeze_charge", "power_w": 3000, "power_applied_w": 3000,
 "power_clamped": false, "bms_charge_limit_w": 3420, "bms_discharge_limit_w": 3420, "target_soc": 80, "source": "predbat", "expires_at": "2026-09-26T15:10:00+02:00",
 "since": "2026-09-26T14:58:12+02:00", "override": null, "reserve_soc": 25, "reason": "target_soc reached",
 "floor_override": null, "effective_min_soc": 14, "effective_reserve_soc": 25, "discharge_kick": false,
 "shadow": false, "off_grid": false, "freeze_floor": 80, "export_floor": null, "applied": true, "last_error": null, "warnings": [],
 "writes_today": 14,
 "registers": {"ems_mode": 1, "ems_power_limit": 0, "battery_charge_current": 19.0,
               "battery_discharge_current": 19.0, "battery_discharge_depth": 80, "soc_upper_limit": 100,
               "work_mode": 3}}
```

`reserve_soc` is always the reserve from `control/reserve/set` (Home Assistant reads it back, so an override
there would make the planner re-send its value); `effective_min_soc` / `effective_reserve_soc` are the floors
in use (`effective_reserve_soc` is null while a dashboard `auto` override ignores the reserve), `floor_override` is `{"min_soc", "reserve", "until"}` while one runs.

`applied` is true only when the last read-back of all five mode settings matches what `effective_mode` needs. `off_grid` is true during a grid outage (and 60 s after it), when everything is held at `auto`.

## Home Assistant + Predbat example

As deployed by the author (Predbat v9.4.x, the custom inverter definition
checked against its `inverter.py`). Predbat calls the service templates,
which run an HA script that publishes the JSON command; the executor's
state comes back as MQTT sensors. Predbat also writes charge/discharge
rate, target SoC, windows and schedule switches - these are HA helpers
holding Predbat's own view (the rate helper is what it passes as
`power`); only the reserve reaches the executor.

Merge the `mqtt:` entries below with the sensors from "Example Home
Assistant sensor config" above (one `mqtt:` key per config), and the
`template:` entries with any you already have.

`configuration.yaml`:

```yaml
mqtt:
  sensor:
    - name: "Goodwe Control Mode"
      unique_id: goodwe_control_mode
      state_topic: "goodwe/control/state"
      value_template: "{{ value_json.effective_mode }}"
      json_attributes_topic: "goodwe/control/state"
      availability_topic: "goodwe/bridge/status"
      payload_available: "online"
      payload_not_available: "offline"
      icon: mdi:battery-sync
    - name: "Goodwe Control Reason"
      unique_id: goodwe_control_reason
      state_topic: "goodwe/control/state"
      value_template: "{{ value_json.reason }}"
      availability_topic: "goodwe/bridge/status"
      payload_available: "online"
      payload_not_available: "offline"
      icon: mdi:information-outline
    - name: "Goodwe Control Warnings"
      unique_id: goodwe_control_warnings
      state_topic: "goodwe/control/state"
      # State is capped at 255 chars by HA; the full list is in the
      # warnings attribute of Goodwe Control Mode.
      value_template: >-
        {% set w = (value_json.warnings or []) + ([value_json.last_error] if value_json.last_error else []) %}
        {{ (w | join('; ') if w else 'none')[:250] }}
      availability_topic: "goodwe/bridge/status"
      payload_available: "online"
      payload_not_available: "offline"
      icon: mdi:alert-outline
  binary_sensor:
    - name: "Goodwe Control Applied"
      unique_id: goodwe_control_applied
      state_topic: "goodwe/control/state"
      value_template: "{{ 'ON' if value_json.applied else 'OFF' }}"
      availability_topic: "goodwe/bridge/status"
      payload_available: "online"
      payload_not_available: "offline"
    - name: "Goodwe Off Grid"
      unique_id: goodwe_off_grid
      state_topic: "goodwe/control/state"
      value_template: "{{ 'ON' if value_json.off_grid else 'OFF' }}"
      availability_topic: "goodwe/bridge/status"
      payload_available: "online"
      payload_not_available: "offline"
      device_class: problem
  number:
    - name: "Goodwe Reserve"
      unique_id: goodwe_reserve
      command_topic: "goodwe/control/reserve/set"
      state_topic: "goodwe/control/state"
      value_template: "{{ value_json.reserve_soc | int(0) }}"
      retain: true
      min: 0
      max: 100
      step: 1
      unit_of_measurement: "%"
      mode: box
      icon: mdi:battery-lock

# Predbat's apps.yaml validation rejects input_boolean for
# scheduled_*_enable (only switch/select/number/time/input_number/
# input_datetime), so these are wrapped in template switches below.
input_boolean:
  goodwe_scheduled_charge_enable:
    name: "Goodwe scheduled charge enable (Predbat)"
    icon: mdi:battery-clock
  goodwe_scheduled_discharge_enable:
    name: "Goodwe scheduled discharge enable (Predbat)"
    icon: mdi:battery-clock-outline

input_datetime:
  goodwe_charge_start_time:
    name: "Goodwe charge start (Predbat)"
    has_date: false
    has_time: true
  goodwe_charge_end_time:
    name: "Goodwe charge end (Predbat)"
    has_date: false
    has_time: true
  goodwe_discharge_start_time:
    name: "Goodwe discharge start (Predbat)"
    has_date: false
    has_time: true
  goodwe_discharge_end_time:
    name: "Goodwe discharge end (Predbat)"
    has_date: false
    has_time: true

input_number:
  goodwe_charge_rate:
    name: "Goodwe charge rate (Predbat)"
    min: 0
    max: 3600
    step: 1
    unit_of_measurement: "W"
    mode: box
  goodwe_discharge_rate:
    name: "Goodwe discharge rate (Predbat)"
    min: 0
    max: 3600
    step: 1
    unit_of_measurement: "W"
    mode: box
  goodwe_charge_limit:
    name: "Goodwe charge limit (Predbat)"
    min: 0
    max: 100
    step: 1
    unit_of_measurement: "%"
    mode: box

template:
  - switch:
      - name: "Goodwe Scheduled Charge Enable"
        unique_id: goodwe_scheduled_charge_enable_switch
        icon: mdi:battery-clock
        state: "{{ is_state('input_boolean.goodwe_scheduled_charge_enable', 'on') }}"
        turn_on:
          - action: input_boolean.turn_on
            target:
              entity_id: input_boolean.goodwe_scheduled_charge_enable
        turn_off:
          - action: input_boolean.turn_off
            target:
              entity_id: input_boolean.goodwe_scheduled_charge_enable
      - name: "Goodwe Scheduled Discharge Enable"
        unique_id: goodwe_scheduled_discharge_enable_switch
        icon: mdi:battery-clock-outline
        state: "{{ is_state('input_boolean.goodwe_scheduled_discharge_enable', 'on') }}"
        turn_on:
          - action: input_boolean.turn_on
            target:
              entity_id: input_boolean.goodwe_scheduled_discharge_enable
        turn_off:
          - action: input_boolean.turn_off
            target:
              entity_id: input_boolean.goodwe_scheduled_discharge_enable
```

`scripts.yaml` (top-level script ids, no `script:` key in this file):

```yaml
goodwe_control:
  alias: "GoodWe control command"
  mode: queued
  max: 10
  fields:
    control_mode:
      description: "auto, charge, export, freeze_charge, freeze_export or standby"
    power:
      description: "W, for charge/export"
    target_soc:
      description: "%, optional for charge/export; for freeze_charge the hold level (discharge down to it, then freeze)"
    stop:
      description: "charge or export, only with mode auto"
  sequence:
    - action: mqtt.publish
      data:
        topic: "goodwe/control/set"
        qos: 1
        retain: false
        payload: >-
          {% set cmd = {'mode': control_mode, 'source': 'predbat', 'ttl_s': 900} %}
          {% if power is defined and power not in ('', None) and control_mode in ('charge', 'export') %}
          {% set cmd = dict(cmd, power_w=power | int) %}
          {% endif %}
          {% if target_soc is defined and target_soc not in ('', None) and control_mode in ('charge', 'export', 'freeze_charge') %}
          {% set cmd = dict(cmd, target_soc=target_soc | int) %}
          {% endif %}
          {% if stop is defined and stop %}
          {% set cmd = dict(cmd, stop=stop) %}
          {% endif %}
          {{ cmd | to_json }}
```

Predbat `apps.yaml` (the keys under `pred_bat:`; everything not listed
keeps Predbat's template default; the last block holds this installation's
battery and inverter sizes, replace them with yours):

```yaml
  timezone: Europe/Warsaw
  currency_symbols:
    - 'zł'
    - 'gr'
  num_inverters: 1
  inverter_type: GWMGR
  inverter:
    name: "GoodWe via goodwe_manager"
    has_rest_api: False
    has_mqtt_api: False
    has_service_api: True
    output_charge_control: "power"
    charge_control_immediate: False
    has_charge_enable_time: True
    has_discharge_enable_time: True
    has_target_soc: True
    target_soc_used_for_discharge: False
    has_reserve_soc: True
    has_timed_pause: False
    has_ge_inverter_mode: False
    has_ge_eco_toggle: False
    has_idle_time: False
    time_button_press: False
    support_charge_freeze: True
    support_discharge_freeze: True
    charge_discharge_with_rate: False
    has_time_window: True
    charge_time_format: "HH:MM:SS"
    charge_time_entity_is_option: True
    can_span_midnight: True
    clock_time_format: "%H:%M:%S"
    soc_units: "%"
    num_load_entities: 1
    write_and_poll_sleep: 2

  charge_rate:
    - input_number.goodwe_charge_rate
  discharge_rate:
    - input_number.goodwe_discharge_rate
  charge_limit:
    - input_number.goodwe_charge_limit
  reserve:
    - number.goodwe_reserve
  scheduled_charge_enable:
    - switch.goodwe_scheduled_charge_enable
  scheduled_discharge_enable:
    - switch.goodwe_scheduled_discharge_enable

  # Every template repeats each Predbat cycle (repeat: true) - the executor
  # drops a command after its 15 min ttl, so a silent Predbat falls back to
  # auto. The stops are scoped: Predbat sends the opposite stop before
  # every start (discharge_stop before charge_start and vice versa).
  charge_start_service:
    - service: script.goodwe_control
      control_mode: charge
      power: "{power}"
      target_soc: "{target_soc}"
      repeat: true
  charge_freeze_service:
    - service: script.goodwe_control
      control_mode: freeze_charge
      target_soc: "{target_soc}"
      repeat: true
  charge_stop_service:
    - service: script.goodwe_control
      control_mode: auto
      stop: charge
      repeat: true
  discharge_start_service:
    - service: script.goodwe_control
      control_mode: export
      power: "{power}"
      target_soc: "{target_soc}"
      repeat: true
  discharge_freeze_service:
    - service: script.goodwe_control
      control_mode: freeze_export
      repeat: true
  discharge_stop_service:
    - service: script.goodwe_control
      control_mode: auto
      stop: export
      repeat: true

  charge_start_time:
    - input_datetime.goodwe_charge_start_time
  charge_end_time:
    - input_datetime.goodwe_charge_end_time
  discharge_start_time:
    - input_datetime.goodwe_discharge_start_time
  discharge_end_time:
    - input_datetime.goodwe_discharge_end_time

  # Sensors from "Example Home Assistant sensor config" above
  battery_power:
    - sensor.goodwe_battery_power
  pv_power:
    - sensor.goodwe_pv_power
  load_power:
    - sensor.goodwe_load_power
  grid_power:
    - sensor.goodwe_grid_power
  soc_percent:
    - sensor.goodwe_battery_soc
  load_today:
    - sensor.goodwe_load_today
  import_today:
    - sensor.goodwe_import_today
  export_today:
    - sensor.goodwe_export_today
  pv_today:
    - sensor.goodwe_pv_today
  pv_forecast_today: sensor.goodwe_pv_forecast_today
  pv_forecast_tomorrow: sensor.goodwe_pv_forecast_tomorrow
  metric_octopus_import: sensor.goodwe_import_price
  metric_octopus_export: sensor.goodwe_export_price

  # This installation: GW8KN-ET + Pylontech Force H2 7.1 kWh
  soc_max:
    - 7.1
  inverter_limit:
    - 8000
  battery_rate_max:
    - 3600
```

`charge_freeze_service` passes `target_soc` for Predbat's "Hold charging"
(discharge down to the limit, then hold); an executor without that support
ignores it and freezes at the current SoC.

Predbat runtime settings (HA entities, not `apps.yaml`): `set_charge_freeze` and `set_export_freeze` on (expert mode), `set_reserve_enable` on, `set_reserve_min` ~12 (the executor warns below 9 %, and when the reserve is below the minimum SoC), `best_soc_min` ~15 % and `best_soc_keep` 20-25 % of 7.1 kWh (see the spec's "Predbat battery model" section; the BMS SoC resyncs around 22-18 %, so levels are a trade-off, not a hard limit), `set_charge_low_power` / `set_export_low_power` on. Keep `battery_rate_max` at the battery's representative rate (3600 W here) - `CONTROL_MAX_CHARGE_W` / `CONTROL_MAX_EXPORT_W` are only ceilings above it.

## Failure behavior

A publish failure on any of the four data topics above is logged and
skipped, not retried until the next natural publish point (next 1Hz
tick for telemetry, next day rollover for the three retained ones) -
see `main.py`'s side-channel try/except blocks around each. A stale
retained price/forecast payload has no distinct "this is stale" signal
today; treat `bridge/status` going `offline` as the closest proxy.
