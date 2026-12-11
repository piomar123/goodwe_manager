# Floor override: temporary minimum SoC and reserve

## Why

The two battery floors change only by editing `.env` and restarting (`CONTROL_MIN_SOC`), or through
the planner's own setting (the reserve: Predbat rewrites `control/reserve/set` on every plan, so a
manual value lasts minutes). Lowering them for a short while, e.g. to let the battery run down to
the BMS's SoC sync point before a cheap charge, took a restart, a planner setting and a manual
"drop the minimum to 0 until discharge resumes" step. The floor override does that from the
dashboard or MQTT, for a set duration, and restores the normal values by itself.

## Goals

- Set the on-grid minimum SoC and/or the software reserve for a duration (1 min - 12 h).
- Independent of the mode override and of the planner's commands: the planner keeps the mode.
- Survives a restart (saved with the command/override state) and expires on its own.
- Restarts a blocked discharge when the new minimum allows it.

## Non-goals

- End conditions other than time (next charge, a SoC level).
- Changing the normal values (`CONTROL_MIN_SOC`, the planner's reserve).

## Approaches

1. **Executor-level override (chosen).** A `FloorOverride(min_soc, reserve, expires_at)` in the
   executor; wherever it reads `config.min_soc` or the reserve it reads the effective value
   instead. Persisted in the existing state file.
2. Swap `ControlConfig` at runtime: expiry and restore get messy, the floors are read in several
   places (freezes, hold, warnings).
3. Write `.env` / the retained reserve topic: needs restarts, and the planner overwrites the reserve.

Separate override rather than extra fields on the mode override (user's choice): setting floors
must not take the mode away from the planner.

## Design

- **Values:** `min_soc` and `reserve`, each optional integer 0-100, at least one given; duration
  1-720 min (same limits as the mode override).
- **Effective floors:** `effective_min_soc = override.min_soc if set else config.min_soc`;
  `effective_reserve = override.reserve if set else the planner's reserve`. Every current use of
  `config.min_soc` and the reserve in the executor and the warnings goes through these. The
  planner's reserve updates keep arriving and are stored; they apply again once the override
  ends.
- **Expiry / clear:** checked every tick like the mode override; the normal values are written on
  the next tick. A new override replaces the old one.
- **Discharge kick:** the inverter discharges again only `INVERTER_RESUME_MARGIN` (5) points above
  its minimum. When the effective minimum drops (override set, or expired to a lower value) and
  `effective_min_soc < SoC < previous_min + INVERTER_RESUME_MARGIN`, and the battery is idle, the
  executor writes 0 as the minimum until the battery discharges (or 2 min pass), then the
  effective minimum. Only in auto (charge doesn't discharge, export forces it through the EMS,
  the freezes' floor follows the SoC), on-grid, with the battery in standby. Each kick is logged.
- **Ending below the normal minimum:** if the SoC is below the normal minimum when the override
  ends, the minimum is held at the SoC (never above it: DoD holding would charge from the grid)
  until the SoC reaches the normal minimum.
- **Warning:** `RESERVE_WARN_BELOW` 10 -> 9, also for an override's values. A reserve below the
  effective minimum gets a warning ("reserve below the minimum SoC has no effect").
- **Interfaces:**
  - HTTP: `POST /control/floors` (`min_soc`, `reserve`, `duration_min`), `POST /control/floors/clear`.
  - MQTT: `goodwe/control/floors/set`, JSON `{"min_soc": 6, "reserve": 6, "duration_min": 60}`,
    empty payload clears. Not retained by the publisher (a retained message would re-apply after
    expiry on reconnect); the restart case is covered by the state file.
  - Control state: `floor_override: {min_soc, reserve, until}` or null, plus
    `effective_min_soc` and `effective_reserve_soc`. `reserve_soc` keeps meaning the planner's
    reserve: HA's reserve entity reads it back, and showing the override there would make the
    planner re-send its value on every plan.
  - Dashboard Battery control panel: a "Floors" row: min SoC, reserve, duration, Apply, Clear,
    and the end time while active (`formatUntil`).
- **Docs:** `MQTT_TOPICS.md` (new topic, state fields), `CHANGELOG.md`.

## Left to the builder

Field names inside the executor, the panel's exact layout (follow the existing override row), and
where the kick's 2 min timeout constant lives.
