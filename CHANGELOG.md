# Changelog

Notable changes to this project, especially ones that require action when
upgrading an existing checkout. No formal release process yet - entries are
grouped under `Unreleased` until that changes.

## Unreleased

### Changed

- Control: a dashboard override to `auto` now ignores the planner's reserve
  (`control/reserve/set`) while it runs. Before, a reserve raised by the
  planner's hold kept the battery frozen under the override. A reserve set by
  a floor override still applies.
- Inverter: goodwe pinned to `v0.4.10-piomar.3`, which fixes the ET battery
  error/warning labels (`battery_error`, `battery_warning`): before, any alarm
  in the low word (37006/37010, where all named bits are) decoded to an empty
  label. The raw words `battery_error_l/_h` and `battery_warning_l/_h` are now
  stored in data.db (new columns, added automatically) and sent in telemetry.
  Upgrade: `venv/bin/python -m pip install -r requirements.txt`.
- Control: floor override - a timed minimum SoC and/or reserve from the
  dashboard, `POST /control/floors` or MQTT `control/floors/set`, independent
  of the mode override; restarts a discharge blocked by the inverter's 5-point
  resume margin. State gains `floor_override`, `effective_min_soc`,
  `effective_reserve_soc`, `discharge_kick` (`reserve_soc` unchanged). The
  reserve warning threshold is now 9 %, and a reserve below the minimum SoC
  is warned about (it has no effect) - set the planner's reserve to at least
  `CONTROL_MIN_SOC` to keep it quiet.

- BMS: per-module cell spread and temperature range (`modules` in
  `goodwe/bms`), shown under the dashboard's cell chart.
- Control: new `standby` mode (no charging, no discharge; dashboard override
  or a manual command; with `target_soc` it tops up with charge mode from 2
  points below the target) and separate setpoint ceilings `CONTROL_MAX_CHARGE_W`
  / `CONTROL_MAX_EXPORT_W`. `CONTROL_MAX_BATTERY_W` still works and is the
  default for both, so existing `.env` files need no change.
- Control, experimental and off by default: transition guard for leaving
  charge (`CONTROL_TRANSITION_GUARD_S`, `_VIA`, `_FLOOR_OFFSET`, `_POWER_W`,
  `_FLOOR`), to find a
  switch without Auto's few-second discharge overshoot.

- Settlement and savings stats: `/stats` shows hourly-netted import/export
  (kWh, zl), the deposit credit, and savings vs no PV/battery per day, month
  and year, with a payback chart. New optional `.env` keys
  `TARIFF_HISTORY_CONFIG`, `PV_EXTRA_LOAD_FACTOR`, `INVESTMENT_NET_PLN`; run
  `python _backfill_daily_settlement.py` once to fill past days.
- goodwe is now a pinned fork (0.4.10 + upstream PR #156 + UDP fixes): a
  late inverter response to an earlier attempt is accepted instead of lost,
  each retry waits longer (1, 1.5, 2.25, then 3 s), and stray datagrams no
  longer trigger instant retries. The inverter timeout went from 1 s to
  0.6 s (replies take at most ~0.3 s, and a slower one is still accepted)
  and retries per request from 60 to 5, so a dead link fails after ~8 s
  instead of stalling the poll loop for a minute. Run
  `pip install -r requirements.txt` after pulling.
- Optional off-grid shadow scan guard (off by default):
  `OFF_GRID_SHADOW_SCAN_GUARD=on` turns shadow scan off while the inverter is
  off-grid and restores the previous value after the grid has been up for
  `OFF_GRID_SHADOW_SCAN_COOLDOWN_MIN` (default 15). Independent of
  `CONTROL_MODE`; state in `shadow_scan_guard.json` (git-ignored).
- Dashboard: a "Battery cells" panel (only with the BMS poller enabled) shows
  SOH, cell temperatures, the cell voltage spread and a bar chart of every
  cell's voltage. Sent as a `bms` SSE event once per sample and replayed to
  newly connected browsers.
- Optional Pylontech BMS poller: with `BMS_LOGGER_HOST` / `BMS_LOGGER_SERIAL`
  set in `.env`, cell temperatures, SOH, and every cell's voltage are read
  from the BMS through its SolarMan logger every 60 s, stored in `bms.db`,
  and published on MQTT `goodwe/bms`, along with per-module voltages and
  temperatures, every cell's temperature, current, cycle count,
  remaining capacity, BMS charge/discharge limits, and daily/lifetime energy
  counters. Run `pip install -r requirements.txt` after pulling (new
  dependency `pysolarmanv5`). Without those settings nothing changes. A
  `bms.db` from a pre-merge deployment of this branch is migrated on start
  (rows re-decoded; `cell_temp_*` now 0x1114/5, the 0.1 °C readings moved
  to `module_temp_*`).
- Battery control executor (off by default): MQTT `control/set`/`control/reserve/set`/`control/state`,
  dashboard override, `CONTROL_*` env keys (`CONTROL_MIN_SOC` new: the executor owns the on-grid
  minimum SoC). No behaviour change unless `CONTROL_MODE` is set.
  Today's write count is kept in `control_writes.json` (git-ignored) so the
  `CONTROL_MAX_WRITES_PER_DAY` warning keeps counting across restarts.
- The active control command and dashboard override are saved in
  `control_state.json` (git-ignored) and restored after a restart while
  still unexpired, so a deploy no longer drops Predbat's command to `auto`
  until its next call. Expired, stopped, or implausibly far-ahead entries are
  ignored; a command that arrives before the restore wins.
- Live telemetry now writes to SQLite (`data.db`, `inverter_history` table)
  instead of per-run `data-*.csv` files. **If you have existing CSV files,
  run the one-off migration script** - see the README's "Upgrading" section.
- Added `hourly_summary`, a derived per-hour rollup (energy totals, sample
  count, per-phase grid voltage/frequency min-max, inverter/battery
  temperature min-max, and a `work_mode_label` breakdown), and a `/history`
  page for browsing both raw samples and hourly summaries in the browser.
- `hourly_summary` is kept up to date automatically by the running app (on
  startup and on every hour rollover). A `--full-rescan` option on
  `_backfill_hourly_summary.py` covers the rare case of a gap that needs
  reprocessing after data was manually corrected or imported out of order.
- `manager.log` now rotates at 10MB (5 backups, `manager.log.1`..`.5`), and
  `aiosqlite`'s per-operation DEBUG lines are no longer logged. An existing
  oversized `manager.log` is rotated away on the first write past 10MB
  after upgrading - archive or delete the resulting `manager.log.1`.
- Daily-reset energy counters (`e_day_exp`, `e_day_imp`, `e_load_day`,
  `e_bat_charge_day`, `e_bat_discharge_day`) are now MQTT/SSE-only, not
  persisted to `data.db` (see `sensors.py`'s `DB_SENSORS`). If you're
  re-running `_migrate_csv_to_sqlite.py` against old CSVs, their values for
  these columns are silently dropped on import - harmless, since nothing
  reads them from `data.db`.

### Fixed

- RCE prices on DST days: period labels now come from PSE's UTC fields, not
  the start of its `period` text. On the fall-back day (2026-10-25) the
  first quarter of the repeated hour ("03:00 - 02a:15") was read as 03:00
  CET, an hour late, and "03a:00" sorted after "03:45", so the export
  prices sent to Predbat for 02:00-04:00 were scrambled (a 75-minute band,
  a zero-length one). The cache is fixed in place on first start (no
  re-fetch needed).
