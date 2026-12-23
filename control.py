"""
control.py
Optimizer-neutral battery control executor - pure logic, no I/O. Turns
commands (MQTT or dashboard) plus runtime samples into desired values for
the inverter's control settings. The measured inverter behaviour every rule
here is based on is in the brainstorm notes of PR #40 (removed from the tree;
see the commit history) and in MQTT_TOPICS.md / README.MD.
"""
import json
import logging
import math
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, List, Mapping, Optional

logger = logging.getLogger(__name__)


class Mode(str, Enum):
    AUTO = 'auto'
    CHARGE = 'charge'
    EXPORT = 'export'
    FREEZE_CHARGE = 'freeze_charge'
    FREEZE_EXPORT = 'freeze_export'
    STANDBY = 'standby'  # both freezes: no charging and no discharge
    EMS_STANDBY = 'ems_standby'  # experimental: the inverter's Battery Standby EMS mode


EMS_AUTO = 1
EMS_DISCHARGE_PV = 3
EMS_BATTERY_STANDBY = 8
EMS_CHARGE_BATTERY = 11

# The five settings every mode fully specifies, and the ones only reported.
# battery_discharge_depth is the raw on-grid minimum SoC % (SolarGo shows it
# inverted as DoD); off-grid the inverter uses its separate offline minimum.
MODE_SETTINGS = ('ems_mode', 'ems_power_limit', 'battery_charge_current', 'battery_discharge_current',
                 'battery_discharge_depth')
REPORTED_SETTINGS = MODE_SETTINGS + ('soc_upper_limit', 'work_mode')

POWERED_MODES = (Mode.CHARGE, Mode.EXPORT)
FLOOR_MODES = (Mode.FREEZE_CHARGE, Mode.STANDBY)  # the minimum SoC follows the SoC
TARGET_ONLY_MODES = (Mode.FREEZE_CHARGE, Mode.STANDBY)  # take target_soc without power_w
STANDBY_TOP_UP_W = 1000  # standby top-up power when the command gives none
STANDBY_TOP_UP_HYSTERESIS = 2  # standby tops up once the SoC is this far below its target
# Transition guard intermediate states: (ems_mode, ems_power_limit)
TRANSITION_VIA = ('charge', 'ems_standby', 'export')
STOP_DOMAINS = {'charge': (Mode.CHARGE, Mode.FREEZE_CHARGE), 'export': (Mode.EXPORT, Mode.FREEZE_EXPORT)}
MIN_POWER_W = 100
MAX_EXPIRY = timedelta(minutes=60)
OVERRIDE_MIN = timedelta(minutes=1)
OVERRIDE_MAX = timedelta(hours=12)
MAX_INVERTER_CURRENT_A = 25.0


class CommandError(ValueError):
    pass


@dataclass(frozen=True)
class Command:
    mode: Mode
    power_w: Optional[int] = None
    target_soc: Optional[int] = None
    source: str = 'unknown'
    expires_at: Optional[datetime] = None
    stop: Optional[str] = None
    id: Optional[str] = None

    def same_request(self, other: Optional['Command']) -> bool:
        """True when other asks for the same thing (expiry/id may differ) -
        a re-sent command then only refreshes the expiry."""
        return other is not None and (self.mode, self.power_w, self.target_soc, self.source, self.stop) == \
            (other.mode, other.power_w, other.target_soc, other.source, other.stop)


def _number(value: Any, what: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise CommandError(f'{what} must be a finite number')
    return value


def parse_command(payload, now: datetime) -> Command:
    """Validate a control/set payload. now must be timezone-aware."""
    try:
        data = json.loads(payload)
    except (TypeError, ValueError) as e:
        raise CommandError(f'invalid JSON: {e}') from e
    if not isinstance(data, dict):
        raise CommandError('command must be a JSON object')
    try:
        mode = Mode(data.get('mode'))
    except ValueError:
        raise CommandError(f"unknown mode: {data.get('mode')!r}") from None

    power = target = None
    if mode in POWERED_MODES or (mode is Mode.STANDBY and data.get('power_w') is not None):
        power = _number(data.get('power_w'), 'power_w')
        if power <= 0:
            raise CommandError(f'{mode.value} needs a positive power_w')
        power = int(power)
    if mode in POWERED_MODES + TARGET_ONLY_MODES and data.get('target_soc') is not None:
        target = _number(data['target_soc'], 'target_soc')
        if not 0 <= target <= 100:
            raise CommandError('target_soc must be 0-100')
        target = int(target)

    stop = data.get('stop')
    if stop is not None and (mode is not Mode.AUTO or stop not in STOP_DOMAINS):
        raise CommandError('stop must be "charge" or "export" and only goes with mode auto')

    expires = None
    if data.get('expires_at') is not None:
        try:
            raw = data['expires_at']
            if isinstance(raw, str) and raw.endswith('Z'):
                raw = raw[:-1] + '+00:00'  # Python < 3.11 fromisoformat doesn't take 'Z'
            expires = datetime.fromisoformat(raw)
        except (TypeError, ValueError):
            raise CommandError(f"invalid expires_at: {data['expires_at']!r}") from None
        if expires.tzinfo is None:
            raise CommandError('expires_at needs a timezone offset')
    elif data.get('ttl_s') is not None:
        expires = now + timedelta(seconds=_number(data['ttl_s'], 'ttl_s'))
    if expires is None and mode is not Mode.AUTO:
        raise CommandError(f'{mode.value} needs expires_at or ttl_s')
    if expires is not None:
        if expires <= now:
            raise CommandError('expiry is in the past')
        if expires > now + MAX_EXPIRY:
            raise CommandError('expiry is more than 60 min ahead')

    source = str(data.get('source') or 'unknown')[:32]
    cid = None if data.get('id') is None else str(data['id'])[:64]
    return Command(mode, power, target, source, expires, stop, cid)


def make_override(mode: str, power_w, target_soc, duration_min, now: datetime) -> Command:
    """Build a dashboard override from form values (strings, blanks allowed)."""
    try:
        duration = timedelta(minutes=int(duration_min))
    except (TypeError, ValueError):
        raise CommandError('duration must be whole minutes') from None
    if not OVERRIDE_MIN <= duration <= OVERRIDE_MAX:
        raise CommandError('duration must be 1 min - 12 h')
    fields: dict = {'mode': mode, 'source': 'dashboard', 'ttl_s': 1}
    if power_w not in (None, ''):
        fields['power_w'] = float(power_w)
    if target_soc not in (None, ''):
        fields['target_soc'] = float(target_soc)
    cmd = parse_command(json.dumps(fields), now)  # reuse all field validation
    return Command(cmd.mode, cmd.power_w, cmd.target_soc, 'dashboard', now + duration)


def command_to_dict(cmd: Command) -> dict:
    """JSON-safe form of a Command, for control_state.json."""
    return {'mode': cmd.mode.value, 'power_w': cmd.power_w, 'target_soc': cmd.target_soc, 'source': cmd.source,
            'expires_at': None if cmd.expires_at is None else cmd.expires_at.isoformat(),
            'stop': cmd.stop, 'id': cmd.id}


def command_from_dict(data: Mapping[str, Any]) -> Command:
    """Inverse of command_to_dict. Raises (KeyError/ValueError/TypeError) on
    anything malformed."""
    expires = data['expires_at']
    expires = None if expires is None else datetime.fromisoformat(expires)
    if expires is not None and expires.tzinfo is None:
        raise ValueError('expires_at needs a timezone offset')
    return Command(Mode(data['mode']),
                   None if data['power_w'] is None else int(data['power_w']),
                   None if data['target_soc'] is None else int(data['target_soc']),
                   str(data['source']), expires, data['stop'], data['id'])


@dataclass(frozen=True)
class FloorOverride:
    """Timed replacement for the on-grid minimum SoC and/or the reserve."""
    min_soc: Optional[int]
    reserve: Optional[int]
    expires_at: datetime


def _floor_value(value: Any, what: str) -> Optional[int]:
    if value is None:
        return None
    value = _number(value, what)
    if not 0 <= value <= 100:
        raise CommandError(f'{what} must be 0-100')
    return int(value)


def _build_floor_override(min_soc: Optional[int], reserve: Optional[int], minutes: Any,
                          now: datetime) -> FloorOverride:
    if min_soc is None and reserve is None:
        raise CommandError('give min_soc and/or reserve')
    minutes = _number(minutes, 'duration_min')
    duration = timedelta(minutes=int(minutes))
    if int(minutes) != minutes or not OVERRIDE_MIN <= duration <= OVERRIDE_MAX:
        raise CommandError('duration must be whole minutes, 1 min - 12 h')
    return FloorOverride(min_soc, reserve, now + duration)


def make_floor_override(min_soc, reserve, duration_min, now: datetime) -> FloorOverride:
    """From dashboard form values (strings, blanks allowed)."""
    def number(raw, what):
        if raw in (None, ''):
            return None
        try:
            return float(raw)
        except (TypeError, ValueError):
            raise CommandError(f'{what} must be a number') from None
    minutes = number(duration_min, 'duration_min')
    if minutes is None:
        raise CommandError('duration_min is required')
    return _build_floor_override(_floor_value(number(min_soc, 'min_soc'), 'min_soc'),
                                 _floor_value(number(reserve, 'reserve'), 'reserve'), minutes, now)


def parse_floor_override(payload, now: datetime) -> Optional[FloorOverride]:
    """From an MQTT control/floors/set payload; empty means clear (None)."""
    text = payload.decode(errors='replace') if isinstance(payload, (bytes, bytearray)) else str(payload)
    if text.strip() == '':
        return None
    try:
        data = json.loads(text)
    except ValueError:
        raise CommandError('invalid JSON') from None
    if not isinstance(data, dict):
        raise CommandError('expected a JSON object')
    if data.get('duration_min') is None:
        raise CommandError('duration_min is required')
    return _build_floor_override(_floor_value(data.get('min_soc'), 'min_soc'),
                                 _floor_value(data.get('reserve'), 'reserve'), data['duration_min'], now)


def floor_to_dict(fo: FloorOverride) -> dict:
    return {'min_soc': fo.min_soc, 'reserve': fo.reserve, 'expires_at': fo.expires_at.isoformat()}


def floor_from_dict(data: Mapping[str, Any]) -> FloorOverride:
    """Inverse of floor_to_dict; raises on anything malformed."""
    expires = datetime.fromisoformat(data['expires_at'])
    if expires.tzinfo is None:
        raise ValueError('expires_at needs a timezone offset')
    value = lambda v: None if v is None else int(v)
    return FloorOverride(value(data['min_soc']), value(data['reserve']), expires)


@dataclass(frozen=True)
class ControlConfig:
    mode: str  # 'shadow' or 'on' ('off' means no ControlConfig at all)
    charge_current_a: float
    discharge_current_a: float
    min_soc: int  # normal battery_discharge_depth, restored whenever not frozen
    max_writes_per_day: int = 300
    max_charge_w: int = 3600  # charge setpoint ceiling
    max_export_w: int = 3600  # export setpoint ceiling (may be lower, e.g. grid operator's limit)
    # Experimental, leaving charge for a non-charging mode: hold an intermediate
    # state this long with the final minimum SoC (+ offset) already written.
    transition_guard_s: int = 0  # 0 = off
    transition_via: str = 'charge'  # one of TRANSITION_VIA
    transition_floor_offset: int = 0
    transition_power_w: int = 0  # setpoint held via charge/export; 0 = MIN_POWER_W
    transition_floor: str = 'early'  # 'early': final minimum SoC during the guard; 'late': only with Auto


def config_from_env(env: Mapping[str, str]) -> Optional[ControlConfig]:
    mode = (env.get('CONTROL_MODE') or 'off').strip().lower()
    if mode == 'off':
        return None
    if mode not in ('shadow', 'on'):
        raise ValueError(f'CONTROL_MODE must be off, shadow or on, not {mode!r}')

    def current(key: str) -> float:
        raw = env.get(key)
        if not raw:
            raise ValueError(f'{key} is required when CONTROL_MODE={mode}')
        value = float(raw)
        if not 0 < value <= MAX_INVERTER_CURRENT_A:
            raise ValueError(f'{key} must be > 0 and <= {MAX_INVERTER_CURRENT_A} A')
        return value

    raw_min = env.get('CONTROL_MIN_SOC')
    if not raw_min:
        raise ValueError(f'CONTROL_MIN_SOC is required when CONTROL_MODE={mode}')
    min_soc = int(raw_min)
    if not 0 <= min_soc <= 100:
        raise ValueError('CONTROL_MIN_SOC must be 0-100')

    both = int(env.get('CONTROL_MAX_BATTERY_W') or 3600)  # older single cap, the default for both
    guard_s = int(env.get('CONTROL_TRANSITION_GUARD_S') or 0)
    via = (env.get('CONTROL_TRANSITION_VIA') or 'charge').strip().lower()
    offset = int(env.get('CONTROL_TRANSITION_FLOOR_OFFSET') or 0)
    guard_power = int(env.get('CONTROL_TRANSITION_POWER_W') or 0)
    floor = (env.get('CONTROL_TRANSITION_FLOOR') or 'early').strip().lower()
    if (guard_s < 0 or via not in TRANSITION_VIA or not 0 <= offset <= 100 or guard_power < 0
            or floor not in ('early', 'late')):
        raise ValueError(f'CONTROL_TRANSITION_GUARD_S >= 0, CONTROL_TRANSITION_VIA one of {TRANSITION_VIA}, '
                         'CONTROL_TRANSITION_FLOOR_OFFSET 0-100, CONTROL_TRANSITION_POWER_W >= 0, '
                         'CONTROL_TRANSITION_FLOOR early or late')
    return ControlConfig(mode, current('CONTROL_CHARGE_CURRENT_A'), current('CONTROL_DISCHARGE_CURRENT_A'), min_soc,
                         int(env.get('CONTROL_MAX_WRITES_PER_DAY') or 300),
                         int(env.get('CONTROL_MAX_CHARGE_W') or both),
                         int(env.get('CONTROL_MAX_EXPORT_W') or both),
                         guard_s, via, offset, guard_power, floor)


def _float_or_none(value) -> Optional[float]:
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class Sample:
    soc: Optional[float] = None
    battery_v: Optional[float] = None
    bms_charge_limit_a: Optional[float] = None
    bms_discharge_limit_a: Optional[float] = None
    off_grid: bool = False
    battery_mode: Optional[int] = None  # GoodWe: 1 standby, 2 discharge, 3 charge

    @staticmethod
    def from_runtime(data: dict) -> 'Sample':
        soc = _float_or_none(data.get('battery_soc'))
        if soc is not None and not 0 <= soc <= 100:
            soc = None
        battery_mode = _float_or_none(data.get('battery_mode'))
        return Sample(soc, _float_or_none(data.get('vbattery1')), _float_or_none(data.get('battery_charge_limit')),
                      _float_or_none(data.get('battery_discharge_limit')), is_off_grid(data),
                      None if battery_mode is None else int(battery_mode))


def is_off_grid(data: dict) -> bool:
    """From runtime data (not the work_mode *setting*): grid_mode 0 not
    connected / 2 fault, work_mode 2 Normal (Off-Grid) - the history shows
    outages as grid_mode 2 + work_mode 2."""
    grid_mode = _float_or_none(data.get('grid_mode'))
    work_mode = _float_or_none(data.get('work_mode'))
    return (grid_mode is not None and grid_mode != 1) or work_mode == 2


TARGET_DEBOUNCE = timedelta(seconds=30)
CHARGE_TARGET_HYSTERESIS = 3
RESERVE_HYSTERESIS = 2
RESERVE_WARN_BELOW = 9
OFF_GRID_RELEASE = timedelta(seconds=60)
FLOOR_STEP = 3  # freeze floor follows a rising SoC in steps of this many points
MIN_FLOOR_SAMPLES = 3  # freeze floor needs this many SoC samples (startup, after reconnect gaps)
INVERTER_RESUME_MARGIN = 5  # inverter discharges again only this far above its minimum SoC
KICK_TIMEOUT = timedelta(minutes=2)  # discharge kick: longest wait to start, and to see discharge
BATTERY_STANDBY, BATTERY_DISCHARGING = 1, 2  # Sample.battery_mode


class _Debounce:
    """Condition must hold for TARGET_DEBOUNCE. A None SoC sample neither
    confirms nor breaks it (callers skip update for None)."""

    def __init__(self):
        self._since: Optional[datetime] = None

    def update(self, condition: bool, now: datetime) -> bool:
        if not condition:
            self._since = None
            return False
        if self._since is None:
            self._since = now
        return now - self._since >= TARGET_DEBOUNCE

    def reset(self):
        self._since = None


class Executor:
    """Decides the desired settings each tick. Not thread-safe - call it only
    from the asyncio loop thread (MQTT reader, poll loop, and Flask routes via
    run_coroutine_threadsafe all run there)."""

    def __init__(self, config: ControlConfig):
        self._config = config
        self._command: Optional[Command] = None
        self._override: Optional[Command] = None
        self._reserve: Optional[int] = None
        self._idle_reason = 'no command'
        self._command_error: Optional[str] = None
        self._effective = Mode.AUTO
        self._reason = 'no command'
        self._since: Optional[datetime] = None
        self._power_applied: Optional[int] = None
        self._clamped = False
        self._reset_latches()
        self._reserve_latched = False
        self._reserve_deb = _Debounce()
        self._reserve_release_deb = _Debounce()
        self._off_grid = False
        self._on_grid_since: Optional[datetime] = None
        self._bms_limits_w: tuple = (None, None)  # informational only, never applied
        self._last_soc: Optional[float] = None
        self._soc_window: deque = deque()  # (time, soc) of the last TARGET_DEBOUNCE
        self._floor: Optional[int] = None
        self._export_floor: Optional[int] = None
        self._export_floor_key: Optional[tuple] = None  # (reserve, minimum) it was set from
        self._floor_override: Optional[FloorOverride] = None
        # After an override ends below the normal minimum: hold the minimum at
        # the SoC (never above it, DoD Holding would charge from the grid).
        self._restore_floor: Optional[int] = None
        self._restore_check = False  # re-evaluate the restore floor once the SoC is known
        # Discharge kick: after the minimum drops, the inverter stays idle until
        # SoC >= old minimum + INVERTER_RESUME_MARGIN; writing 0 restarts it.
        self._last_depth: Optional[int] = None  # last desired battery_discharge_depth
        self._kick_from: Optional[int] = None  # armed: the depth the inverter stopped at
        self._kick_armed_at: Optional[datetime] = None
        self._kick_started: Optional[datetime] = None
        self._min_soc_hold = False
        self._guard_until: Optional[datetime] = None

    # --- inputs ---------------------------------------------------------
    def submit(self, cmd: Command) -> None:
        self._command_error = None
        if cmd.stop is not None:
            if self._command is not None and self._command.mode in STOP_DOMAINS[cmd.stop]:
                self._clear_command('stopped by ' + cmd.source)
            return
        old = self._command
        self._command = cmd
        if old is not None and (cmd.mode, cmd.target_soc, cmd.source) == (old.mode, old.target_soc, old.source):
            return  # a re-send (or only power_w changed, e.g. low-power rates): keep the hold
        if self._override is None:  # while overridden, the latches belong to the override
            self._reset_latches()

    def reject(self, error: str) -> None:
        self._command_error = error

    def set_override(self, cmd: Command) -> None:
        self._override = cmd
        self._reset_latches()

    def clear_override(self) -> None:
        self._override = None
        self._reset_latches()

    def persistent_state(self) -> dict:
        """What survives a restart: the MQTT command, dashboard override and floor override."""
        return {'command': None if self._command is None else command_to_dict(self._command),
                'override': None if self._override is None else command_to_dict(self._override),
                'floors': None if self._floor_override is None else floor_to_dict(self._floor_override),
                'restore_floor': self._restore_floor}

    def restore(self, state: Mapping[str, Any], now: datetime) -> List[str]:
        """Put back a saved command/override that is still valid. Expired ones,
        stop requests, expiries further ahead than they could ever have been
        set (clock trouble), and slots already filled by a live command are
        skipped. Returns a description of each restored item."""
        restored = []
        cmd = state.get('command')
        if cmd is not None and self._command is None:
            cmd = command_from_dict(cmd)
            if cmd.stop is None and cmd.expires_at is not None and now < cmd.expires_at <= now + MAX_EXPIRY:
                self.submit(cmd)
                restored.append(f'command {cmd.mode.value} from {cmd.source} until {cmd.expires_at.isoformat()}')
        override = state.get('override')
        if override is not None and self._override is None:
            override = command_from_dict(override)
            if override.expires_at is not None and now < override.expires_at <= now + OVERRIDE_MAX:
                self.set_override(override)
                restored.append(f'override {override.mode.value} until {override.expires_at.isoformat()}')
        floors = state.get('floors')
        interim = None  # the lowered minimum in force when the process stopped
        if floors is not None and self._floor_override is None:
            try:
                fo = floor_from_dict(floors)
            except (KeyError, ValueError, TypeError) as e:
                logger.warning(f'Ignoring unreadable saved floor override {floors!r}: {e}')
            else:
                if now < fo.expires_at <= now + OVERRIDE_MAX:
                    self._floor_override = fo  # no kick, no restore floor: as if never interrupted
                    restored.append(f'floors min_soc {fo.min_soc} reserve {fo.reserve} until {fo.expires_at.isoformat()}')
                elif fo.expires_at <= now:
                    interim = fo.min_soc  # ended while stopped
        saved_restore = state.get('restore_floor')
        if isinstance(saved_restore, int) and not isinstance(saved_restore, bool):
            interim = saved_restore
        if interim is not None and 0 <= interim < self._config.min_soc and self._restore_floor is None:
            # Until the SoC is known: the last lowered minimum, then never above the SoC.
            self._restore_floor, self._restore_check = int(interim), True
        return restored

    def set_reserve(self, soc: Optional[int]) -> None:
        if soc == self._reserve:
            return  # a re-send (the topic is retained, so every reconnect): keep the hold
        before = self.effective_reserve
        self._reserve = soc
        if self.effective_reserve != before:  # an override reserve keeps its hold
            self._reset_reserve_latch()

    def _reset_reserve_latch(self) -> None:
        self._reserve_latched = False
        self._reserve_deb.reset()
        self._reserve_release_deb.reset()

    @property
    def reserve(self) -> Optional[int]:
        """The planner's reserve (control/reserve/set), override or not."""
        return self._reserve

    @property
    def floor_override(self) -> Optional[FloorOverride]:
        return self._floor_override

    @property
    def effective_min_soc(self) -> int:
        fo = self._floor_override
        if fo is not None and fo.min_soc is not None:
            return fo.min_soc
        if self._restore_floor is not None:
            return self._restore_floor
        return self._config.min_soc

    @property
    def effective_reserve(self) -> Optional[int]:
        fo = self._floor_override
        if fo is not None and fo.reserve is not None:
            return fo.reserve
        if self._override is not None and self._override.mode is Mode.AUTO:
            return None  # the planner's hold is what this override is meant to stop
        return self._reserve

    def set_floor_override(self, fo: FloorOverride) -> None:
        old = self._floor_override
        if old is not None and (old.min_soc, old.reserve) == (fo.min_soc, fo.reserve):
            self._floor_override = fo  # a re-send: only the expiry moves
            return
        self._change_floors(fo)

    def clear_floor_override(self) -> None:
        if self._floor_override is not None:
            self._change_floors(None)

    def _change_floors(self, fo: Optional[FloorOverride]) -> None:
        before_min, before_reserve = self.effective_min_soc, self.effective_reserve
        self._restore_floor, self._restore_check = None, False
        if (fo is None or fo.min_soc is None) and before_min < self._config.min_soc:
            # Back towards the normal minimum from a lowered one: never above the SoC.
            if self._soc_window:
                soc = int(self._steady_soc())
                if soc < self._config.min_soc:
                    self._restore_floor = soc
            else:
                self._restore_floor, self._restore_check = before_min, True
        self._floor_override = fo
        if self.effective_min_soc > before_min:
            self._kick_started = self._kick_from = None  # a raised minimum ends a kick
        if self.effective_reserve != before_reserve:
            self._reset_reserve_latch()
        if self.effective_min_soc < before_min and self._last_depth is not None:
            self._kick_from, self._kick_armed_at = self._last_depth, None  # armed at the next tick

    @property
    def last_soc(self) -> Optional[float]:
        return self._last_soc

    @property
    def min_soc_hold(self) -> bool:
        return self._min_soc_hold

    # --- decision -------------------------------------------------------
    def tick(self, sample: Sample, now: datetime) -> dict:
        if sample.soc is not None:
            self._last_soc = sample.soc
            self._soc_window.append((now, sample.soc))
        # By age, but always keep the last few: after a reading gap the first
        # (possibly garbage) sample must not be the only one the floor sees.
        while len(self._soc_window) > MIN_FLOOR_SAMPLES and now - self._soc_window[0][0] > TARGET_DEBOUNCE:
            self._soc_window.popleft()
        if self._floor_override is not None and self._floor_override.expires_at <= now:
            self._change_floors(None)
        if self._restore_floor is not None and len(self._soc_window) >= MIN_FLOOR_SAMPLES:
            soc = int(self._steady_soc())
            if soc >= self._config.min_soc:
                self._restore_floor, self._restore_check = None, False
            elif self._restore_check:
                self._restore_floor, self._restore_check = soc, False
        active, reason = self._active(now)  # always: keeps expiry running off-grid too
        off_grid = self._update_off_grid(sample.off_grid, now)
        if off_grid:
            # Backup side depends on the battery: never keep a current at 0.
            active, mode, reason = None, Mode.AUTO, 'off-grid'
        else:
            mode, reason = self._targets(active, sample, now, reason)
            mode, reason = self._apply_reserve(mode, sample, now, reason)
        if mode in FLOOR_MODES and self._floor is None and len(self._soc_window) < MIN_FLOOR_SAMPLES:
            # A guessed floor above the real SoC would make the inverter's DoD
            # Holding charge from the grid. Standby still blocks charging.
            mode, reason = (Mode.FREEZE_EXPORT if mode is Mode.STANDBY else Mode.AUTO), 'waiting for SoC'
        self._update_floor(mode)
        self._update_kick(mode, sample, off_grid, now)
        power = None
        if active is not None and mode in POWERED_MODES:
            power = active.power_w if active.mode in POWERED_MODES else (active.power_w or STANDBY_TOP_UP_W)
        power = self._clamp(power, mode, sample)
        self._bms_limits_w = tuple(None if not (a and sample.battery_v and a > 0 and sample.battery_v > 0)
                                   else int(a * sample.battery_v)
                                   for a in (sample.bms_charge_limit_a, sample.bms_discharge_limit_a))
        settings = self._settings(mode, power)
        if off_grid or mode in POWERED_MODES:
            self._guard_until = None
        elif self._effective is Mode.CHARGE and self._config.transition_guard_s > 0:
            self._guard_until = now + timedelta(seconds=self._config.transition_guard_s)
        if self._guard_until is not None and now >= self._guard_until:
            self._guard_until = None
        if self._guard_until is not None:
            settings = self._guarded(mode, settings)
        if mode is not self._effective or self._since is None:
            self._since = now
        self._effective, self._reason, self._power_applied = mode, reason, power
        self._last_depth = settings['battery_discharge_depth']
        return settings

    def _update_kick(self, mode: Mode, sample: Sample, off_grid: bool, now: datetime) -> None:
        if self._kick_started is not None:
            if (sample.battery_mode == BATTERY_DISCHARGING or off_grid or mode is not Mode.AUTO
                    or now >= self._kick_started + KICK_TIMEOUT):
                logger.info(f'Discharge kick ended (battery_mode {sample.battery_mode}, mode {mode.value})')
                self._kick_started = None
            return
        if self._kick_from is None:
            return
        if self._kick_armed_at is None:
            self._kick_armed_at = now
        if sample.battery_mode == BATTERY_DISCHARGING or now >= self._kick_armed_at + KICK_TIMEOUT:
            self._kick_from = None  # not blocked, or the chance has passed
            return
        soc = sample.soc
        if (not off_grid and mode is Mode.AUTO and sample.battery_mode == BATTERY_STANDBY and soc is not None
                and self.effective_min_soc < soc < self._kick_from + INVERTER_RESUME_MARGIN):
            logger.info(f'Discharge kick: minimum SoC 0 until the battery discharges (SoC {soc}, '
                        f'stopped at {self._kick_from}, new minimum {self.effective_min_soc})')
            self._kick_started, self._kick_from = now, None

    def _guarded(self, mode: Mode, settings: dict) -> dict:
        held = self._config.transition_power_w or MIN_POWER_W
        ems, limit = {'charge': (EMS_CHARGE_BATTERY, held), 'ems_standby': (EMS_BATTERY_STANDBY, 0),
                      'export': (EMS_DISCHARGE_PV, held)}[self._config.transition_via]
        depth = settings['battery_discharge_depth']
        if self._config.transition_floor == 'late':
            depth = self.effective_min_soc  # what charge mode had written
        elif mode in FLOOR_MODES and depth is not None:
            depth = min(100, depth + self._config.transition_floor_offset)
        return {**settings, 'ems_mode': ems, 'ems_power_limit': limit, 'battery_discharge_depth': depth}

    def _steady_soc(self) -> float:
        """Lowest SoC of the last TARGET_DEBOUNCE (last known if none): a
        single garbage high sample must never set a floor above the real SoC
        (DoD Holding would then charge from the grid); a garbage low one only
        makes the floor more permissive."""
        return min(soc for _, soc in self._soc_window)

    def _update_floor(self, mode: Mode) -> None:
        min_soc, soc, reserve = self.effective_min_soc, self._last_soc, self.effective_reserve
        if mode in FLOOR_MODES:
            self._export_floor = None
            whole = int(self._steady_soc())
            if self._floor is None:
                self._floor = max(min_soc, whole)
                if (self._effective is Mode.CHARGE and self._config.transition_guard_s > 0
                        and soc is not None):
                    # Just charged, so a rise is real: a floor below the SoC lets Auto
                    # discharge right away, which it starts with an overshoot.
                    self._floor = max(self._floor, int(soc))
            elif whole >= self._floor + FLOOR_STEP:
                self._floor = whole  # keep surplus PV charge; never lowered
            self._min_soc_hold = False
            return
        if mode is Mode.FREEZE_EXPORT:
            # The AUTO reserve latch doesn't run here (it would switch to
            # freeze_charge, letting PV charge the battery), so the on-grid
            # minimum holds the reserve instead. Never above the SoC (DoD
            # Holding would top up from the grid) and set once per freeze:
            # a later drop below it only gets a small hardware top-up, which
            # costs less than a register write per point of drift.
            self._floor = None
            # A reserve or minimum change re-sets it (e.g. Predbat's car hold
            # writes reserve = SoC, or a floor override)
            if self._export_floor is None or (reserve, min_soc) != self._export_floor_key:
                self._export_floor, self._export_floor_key = min_soc, (reserve, min_soc)
                if reserve is not None and self._soc_window:
                    self._export_floor = max(min_soc, min(reserve, int(self._steady_soc())))
            self._min_soc_hold = False
            return
        if (self._floor is not None or self._export_floor is not None) and soc is not None and soc < min_soc + INVERTER_RESUME_MARGIN:
            self._min_soc_hold = True
        elif soc is not None and soc >= min_soc + INVERTER_RESUME_MARGIN:
            self._min_soc_hold = False
        self._floor = None
        self._export_floor = None

    def _update_off_grid(self, off_grid: bool, now: datetime) -> bool:
        if off_grid:
            self._off_grid, self._on_grid_since = True, None
            return True
        if self._off_grid:
            if self._on_grid_since is None:
                self._on_grid_since = now
            if now - self._on_grid_since < OFF_GRID_RELEASE:
                return True
            self._off_grid, self._on_grid_since = False, None
        return False

    def _clear_command(self, reason: str) -> None:
        self._command = None
        self._idle_reason = reason
        if self._override is None:
            self._reset_latches()

    def _reset_latches(self) -> None:
        self._charge_latched = self._export_latched = self._hold_latched = False
        self._charge_deb, self._export_deb, self._hold_deb = _Debounce(), _Debounce(), _Debounce()
        self._charge_release_deb = _Debounce()
        self._top_up_latched = False
        self._top_up_deb, self._top_up_release_deb = _Debounce(), _Debounce()
        self._fresh = True  # first SoC sample of a new command skips the debounce

    def _active(self, now: datetime):
        if self._override is not None:
            if self._override.expires_at <= now:
                self._override = None
                self._reset_latches()
            else:
                return self._override, 'dashboard override'
        if self._command is not None and self._command.expires_at is not None and self._command.expires_at <= now:
            self._clear_command('command expired')
        if self._command is None or self._command.mode is Mode.AUTO:
            if self._command is not None:
                return None, f'auto from {self._command.source}'
            return None, self._idle_reason
        return self._command, f'command from {self._command.source}'

    def _targets(self, active: Optional[Command], sample: Sample, now: datetime, reason: str):
        if active is None:
            return Mode.AUTO, reason
        soc, target, fresh = sample.soc, active.target_soc, self._fresh
        if soc is not None:
            self._fresh = False
        if target is None or soc is None and not (self._charge_latched or self._export_latched or self._hold_latched
                                                  or self._top_up_latched):
            return active.mode, reason
        if active.mode is Mode.STANDBY:
            # 0 A also blocks the inverter's own top-up (DoD holding), so the
            # executor tops up itself: charge mode from 2 points below the
            # target until the target is reached, then standby again.
            if self._top_up_latched:
                if soc is not None and ((fresh and soc >= target) or self._top_up_release_deb.update(soc >= target, now)):
                    self._top_up_latched = False
                    self._top_up_release_deb.reset()
                    self._top_up_deb.reset()
                    return Mode.STANDBY, 'target_soc reached'
                return Mode.CHARGE, 'standby top-up'
            low = soc <= target - STANDBY_TOP_UP_HYSTERESIS
            if (fresh and low) or self._top_up_deb.update(low, now):
                self._top_up_latched = True
                return Mode.CHARGE, 'standby top-up'
            return Mode.STANDBY, reason
        if active.mode is Mode.FREEZE_CHARGE:
            # Predbat "Hold charging": the battery may discharge down to the
            # target, then is frozen there. At or below it on arrival (FrzChrg
            # and car holds send the SoC itself) it freezes at once.
            if self._hold_latched:
                return Mode.FREEZE_CHARGE, 'target_soc reached'
            at_target = int(soc) <= target
            if (fresh and at_target) or self._hold_deb.update(at_target, now):
                self._hold_latched = True
                return Mode.FREEZE_CHARGE, 'target_soc reached'
            return Mode.AUTO, 'holding above target_soc'
        if active.mode is Mode.CHARGE:
            if self._charge_latched:
                if soc is not None and self._charge_release_deb.update(soc < target - CHARGE_TARGET_HYSTERESIS, now):
                    self._charge_latched = False
                    self._charge_deb.reset()
                    self._charge_release_deb.reset()
                    return Mode.CHARGE, reason
                return Mode.FREEZE_CHARGE, 'target_soc reached'
            if (fresh and soc >= target) or self._charge_deb.update(soc >= target, now):
                self._charge_latched = True
                return Mode.FREEZE_CHARGE, 'target_soc reached'
        if active.mode is Mode.EXPORT:
            if self._export_latched:
                return Mode.AUTO, 'target_soc reached'
            if (fresh and soc <= target) or self._export_deb.update(soc <= target, now):
                self._export_latched = True
                return Mode.AUTO, 'target_soc reached'
        return active.mode, reason

    def _apply_reserve(self, mode: Mode, sample: Sample, now: datetime, reason: str):
        reserve = self.effective_reserve
        if mode is not Mode.AUTO or reserve is None:
            self._reserve_latched = False
            self._reserve_deb.reset()
            self._reserve_release_deb.reset()
            return mode, reason
        soc = sample.soc
        if self._reserve_latched:
            if soc is not None and self._reserve_release_deb.update(soc >= reserve + RESERVE_HYSTERESIS, now):
                self._reserve_latched = False
                self._reserve_deb.reset()
                self._reserve_release_deb.reset()
                return mode, reason
            return Mode.FREEZE_CHARGE, 'reserve'
        if soc is not None and self._reserve_deb.update(soc <= reserve, now):
            self._reserve_latched = True
            return Mode.FREEZE_CHARGE, 'reserve'
        return mode, reason

    def _clamp(self, power: Optional[int], mode: Mode, sample: Sample) -> Optional[int]:
        if power is None:
            self._clamped = False
            return None
        # Only the fixed config maximum: the inverter enforces the live BMS
        # limit itself, and following it made the setpoint track voltage
        # jitter (a write every second while the BMS tapers).
        cap = self._config.max_charge_w if mode is Mode.CHARGE else self._config.max_export_w
        clamped = max(MIN_POWER_W, min(power, cap))
        self._clamped = clamped != power
        return clamped

    def _settings(self, mode: Mode, power: Optional[int]) -> dict:
        c, d, m = self._config.charge_current_a, self._config.discharge_current_a, self.effective_min_soc
        ems, limit, charge_a, depth = {
            Mode.AUTO: (EMS_AUTO, 0, c, 0 if self._kick_started is not None else m),
            Mode.CHARGE: (EMS_CHARGE_BATTERY, power, c, m),
            Mode.EXPORT: (EMS_DISCHARGE_PV, power, c, m),
            Mode.FREEZE_CHARGE: (EMS_AUTO, 0, c, self._floor),
            Mode.FREEZE_EXPORT: (EMS_AUTO, 0, 0, self._export_floor),
            Mode.STANDBY: (EMS_AUTO, 0, 0, self._floor),
            Mode.EMS_STANDBY: (EMS_BATTERY_STANDBY, 0, c, m),
        }[mode]
        return {'ems_mode': ems, 'ems_power_limit': limit, 'battery_charge_current': charge_a,
                'battery_discharge_current': d, 'battery_discharge_depth': depth}

    # --- reporting ------------------------------------------------------
    def snapshot(self, now: datetime) -> dict:
        cmd = self._command
        iso = lambda t: None if t is None else t.isoformat()
        return {
            'mode': cmd.mode.value if cmd is not None else Mode.AUTO.value,
            'effective_mode': self._effective.value,
            'power_w': cmd.power_w if cmd is not None else None,
            'power_applied_w': self._power_applied,
            'power_clamped': self._clamped,
            'target_soc': cmd.target_soc if cmd is not None else None,
            'source': cmd.source if cmd is not None else None,
            'expires_at': iso(cmd.expires_at) if cmd is not None else None,
            'since': iso(self._since),
            'override': None if self._override is None else {
                'mode': self._override.mode.value, 'power_w': self._override.power_w,
                'target_soc': self._override.target_soc, 'until': iso(self._override.expires_at)},
            'reserve_soc': self._reserve,
            'floor_override': None if self._floor_override is None else {
                'min_soc': self._floor_override.min_soc, 'reserve': self._floor_override.reserve,
                'until': iso(self._floor_override.expires_at)},
            'effective_min_soc': self.effective_min_soc,
            'effective_reserve_soc': self.effective_reserve,
            'reason': self._reason,
            'command_error': self._command_error,
            'shadow': self._config.mode == 'shadow',
            'off_grid': self._off_grid,
            'bms_charge_limit_w': self._bms_limits_w[0],
            'bms_discharge_limit_w': self._bms_limits_w[1],
            'freeze_floor': self._floor,
            'export_floor': self._export_floor,
            'transition_guard': self._guard_until is not None,
            'discharge_kick': self._kick_started is not None,
        }


def compute_warnings(readback: dict, eco_slots_enabled: Optional[list], reserve: Optional[int],
                     initial_work_mode: Optional[int], min_soc_hold: Optional[int] = None,
                     min_soc: Optional[int] = None) -> list:
    warnings = []
    upper = readback.get('soc_upper_limit')
    if upper is not None and upper != 100:
        warnings.append(f'soc_upper_limit is {upper} (expected 100)')
    work_mode = readback.get('work_mode')
    if initial_work_mode is not None and work_mode is not None and work_mode != initial_work_mode:
        warnings.append(f'work_mode changed from {initial_work_mode} to {work_mode}')
    for i, enabled in enumerate(eco_slots_enabled or [], start=1):
        if enabled:
            warnings.append(f'eco slot {i} is enabled')
    if reserve is not None and reserve < RESERVE_WARN_BELOW:
        warnings.append(f'reserve {reserve}% is below {RESERVE_WARN_BELOW}% (near the BMS floor, SoC is unreliable there)')
    if reserve is not None and min_soc is not None and reserve < min_soc:
        warnings.append(f'reserve {reserve}% is below the minimum SoC {min_soc}% (it has no effect)')
    if min_soc_hold is not None:
        warnings.append(f'discharge may stay blocked until SoC reaches {min_soc_hold + INVERTER_RESUME_MARGIN}% '
                        f'(the inverter resumes {INVERTER_RESUME_MARGIN} points above its minimum SoC after a freeze)')
    return warnings
