"""
tests/test_control.py
Pure-logic tests for control.py - no inverter, no MQTT, fixed clock.
"""
import json
import unittest
from datetime import datetime, timedelta, timezone

import control
from control import Command, CommandError, Mode

NOW = datetime(2026, 9, 26, 14, 0, tzinfo=timezone(timedelta(hours=2)))


def cmd_json(**fields) -> str:
    return json.dumps(fields)


class ParseCommandTest(unittest.TestCase):
    def test_charge_with_expires_at(self):
        cmd = control.parse_command(cmd_json(mode='charge', power_w=3000, target_soc=80, source='predbat',
                                             expires_at=(NOW + timedelta(minutes=15)).isoformat()), NOW)
        self.assertEqual(cmd, Command(Mode.CHARGE, 3000, 80, 'predbat', NOW + timedelta(minutes=15)))

    def test_ttl_s_is_converted_to_expires_at(self):
        cmd = control.parse_command(cmd_json(mode='freeze_charge', ttl_s=900), NOW)
        self.assertEqual(cmd.expires_at, NOW + timedelta(seconds=900))

    def test_expires_at_in_another_offset_is_accepted(self):
        utc = (NOW + timedelta(minutes=10)).astimezone(timezone.utc).isoformat()
        cmd = control.parse_command(cmd_json(mode='freeze_export', expires_at=utc), NOW)
        self.assertEqual(cmd.expires_at, NOW + timedelta(minutes=10))

    def test_expires_at_with_z_suffix(self):
        z = (NOW + timedelta(minutes=10)).astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        cmd = control.parse_command(cmd_json(mode='freeze_export', expires_at=z), NOW)
        self.assertEqual(cmd.expires_at, NOW + timedelta(minutes=10))

    def test_auto_needs_no_expiry(self):
        cmd = control.parse_command(cmd_json(mode='auto', source='predbat', stop='charge'), NOW)
        self.assertEqual((cmd.mode, cmd.expires_at, cmd.stop), (Mode.AUTO, None, 'charge'))

    def test_power_is_ignored_for_unpowered_modes(self):
        cmd = control.parse_command(cmd_json(mode='freeze_export', power_w=500, target_soc=50, ttl_s=60), NOW)
        self.assertEqual((cmd.power_w, cmd.target_soc), (None, None))

    def test_freeze_charge_keeps_its_target_soc_but_not_power(self):
        # Predbat's "Hold charging" (limit below the SoC) is a freeze_charge
        # that carries the limit as target_soc.
        cmd = control.parse_command(cmd_json(mode='freeze_charge', power_w=500, target_soc=86, ttl_s=60), NOW)
        self.assertEqual((cmd.power_w, cmd.target_soc), (None, 86))

    def test_freeze_charge_target_out_of_range_is_rejected(self):
        with self.assertRaises(CommandError):
            control.parse_command(cmd_json(mode='freeze_charge', target_soc=101, ttl_s=60), NOW)

    def test_rejections(self):
        cases = {
            'not json': 'nope',
            'not an object': '[1]',
            'unknown mode': cmd_json(mode='boost', ttl_s=60),
            'charge without power': cmd_json(mode='charge', ttl_s=60),
            'zero power': cmd_json(mode='export', power_w=0, ttl_s=60),
            'bool power': cmd_json(mode='export', power_w=True, ttl_s=60),
            'target above 100': cmd_json(mode='charge', power_w=1000, target_soc=101, ttl_s=60),
            'missing expiry': cmd_json(mode='freeze_charge'),
            'naive expires_at': cmd_json(mode='freeze_charge', expires_at='2026-09-26T14:10:00'),
            'past expires_at': cmd_json(mode='freeze_charge', expires_at=(NOW - timedelta(seconds=1)).isoformat()),
            'too far': cmd_json(mode='freeze_charge', ttl_s=3601),
            'negative ttl': cmd_json(mode='freeze_charge', ttl_s=-5),
            'bad stop': cmd_json(mode='auto', stop='everything'),
            'stop on non-auto': cmd_json(mode='charge', power_w=1000, ttl_s=60, stop='charge'),
            'NaN power': '{"mode": "export", "power_w": NaN, "ttl_s": 60}',
            'infinite target': '{"mode": "charge", "power_w": 1000, "target_soc": Infinity, "ttl_s": 60}',
            'infinite ttl': '{"mode": "freeze_charge", "ttl_s": Infinity}',
        }
        for name, payload in cases.items():
            with self.subTest(name):
                with self.assertRaises(CommandError):
                    control.parse_command(payload, NOW)

    def test_bytes_payload(self):
        cmd = control.parse_command(b'{"mode": "auto"}', NOW)
        self.assertEqual(cmd.mode, Mode.AUTO)

    def test_same_request_ignores_expiry_and_id(self):
        a = Command(Mode.CHARGE, 3000, 80, 'predbat', NOW, id='1')
        b = Command(Mode.CHARGE, 3000, 80, 'predbat', NOW + timedelta(minutes=5), id='2')
        self.assertTrue(a.same_request(b))
        self.assertFalse(a.same_request(Command(Mode.CHARGE, 2500, 80, 'predbat', NOW)))
        self.assertFalse(a.same_request(None))


class MakeOverrideTest(unittest.TestCase):
    def test_form_values_are_parsed(self):
        cmd = control.make_override('export', '1500', '40', '30', NOW)
        self.assertEqual(cmd, Command(Mode.EXPORT, 1500, 40, 'dashboard', NOW + timedelta(minutes=30)))

    def test_blank_optional_fields(self):
        cmd = control.make_override('freeze_charge', '', '', '15', NOW)
        self.assertEqual((cmd.power_w, cmd.target_soc), (None, None))

    def test_duration_bounds(self):
        for bad in ('0', '-5', '721', 'x'):
            with self.subTest(bad), self.assertRaises(CommandError):
                control.make_override('auto', '', '', bad, NOW)

    def test_duration_down_to_one_minute(self):
        for ok, minutes in (('1', 1), ('720', 720)):
            with self.subTest(ok):
                cmd = control.make_override('standby', '', '', ok, NOW)
                self.assertEqual(cmd.expires_at, NOW + timedelta(minutes=minutes))

    def test_charge_needs_power(self):
        with self.assertRaises(CommandError):
            control.make_override('charge', '', '', '60', NOW)


class ConfigFromEnvTest(unittest.TestCase):
    def test_off_by_default(self):
        self.assertIsNone(control.config_from_env({}))
        self.assertIsNone(control.config_from_env({'CONTROL_MODE': 'OFF'}))

    def test_on_with_currents(self):
        cfg = control.config_from_env({'CONTROL_MODE': 'on', 'CONTROL_CHARGE_CURRENT_A': '19',
                                       'CONTROL_DISCHARGE_CURRENT_A': '18.5', 'CONTROL_MIN_SOC': '14'})
        self.assertEqual(cfg, control.ControlConfig('on', 19.0, 18.5, 14, 300, 3600, 3600))

    def test_overrides(self):
        cfg = control.config_from_env({'CONTROL_MODE': 'shadow', 'CONTROL_CHARGE_CURRENT_A': '19',
                                       'CONTROL_DISCHARGE_CURRENT_A': '19', 'CONTROL_MIN_SOC': '10',
                                       'CONTROL_MAX_BATTERY_W': '3000', 'CONTROL_MAX_WRITES_PER_DAY': '100'})
        self.assertEqual((cfg.min_soc, cfg.max_charge_w, cfg.max_export_w, cfg.max_writes_per_day), (10, 3000, 3000, 100))

    def test_invalid(self):
        ok = {'CONTROL_MODE': 'on', 'CONTROL_CHARGE_CURRENT_A': '19', 'CONTROL_DISCHARGE_CURRENT_A': '19',
              'CONTROL_MIN_SOC': '14'}
        cases = [
            {'CONTROL_MODE': 'maybe'},
            {'CONTROL_MODE': 'on'},
            {'CONTROL_MODE': 'on', 'CONTROL_CHARGE_CURRENT_A': '19'},
            {**ok, 'CONTROL_CHARGE_CURRENT_A': '0'},
            {**ok, 'CONTROL_CHARGE_CURRENT_A': '26'},
            {k: v for k, v in ok.items() if k != 'CONTROL_MIN_SOC'},
            {**ok, 'CONTROL_MIN_SOC': '101'},
            {**ok, 'CONTROL_MIN_SOC': '14.5'},
        ]
        for env in cases:
            with self.subTest(env), self.assertRaises(ValueError):
                control.config_from_env(env)


class SampleTest(unittest.TestCase):
    def test_from_runtime(self):
        s = control.Sample.from_runtime({'battery_soc': 55, 'vbattery1': '195.2', 'battery_charge_limit': 18,
                                         'battery_discharge_limit': None})
        self.assertEqual(s, control.Sample(55.0, 195.2, 18.0, None))

    def test_out_of_range_soc_is_none(self):
        self.assertIsNone(control.Sample.from_runtime({'battery_soc': 250}).soc)
        self.assertIsNone(control.Sample.from_runtime({'battery_soc': 'None'}).soc)

    def test_off_grid_detection(self):
        # runtime grid_mode: 0 not connected, 1 connected, 2 fault;
        # runtime work_mode 2 = Normal (Off-Grid). Missing values = on-grid.
        cases = [({}, False), ({'grid_mode': 1}, False), ({'grid_mode': 1, 'work_mode': 1}, False),
                 ({'grid_mode': 2}, True), ({'grid_mode': 0}, True), ({'grid_mode': 1, 'work_mode': 2}, True),
                 ({'grid_mode': '2.0', 'work_mode': '2.0'}, True)]
        for data, expected in cases:
            with self.subTest(data):
                self.assertEqual(control.Sample.from_runtime(data).off_grid, expected)


CFG = control.ControlConfig('on', 19.0, 18.5, 14, 300, 3400, 3400)
S = control.Sample


def at(seconds: float) -> datetime:
    return NOW + timedelta(seconds=seconds)


def warm(ex, soc):
    """A few earlier SoC samples - freeze_charge waits for them before
    setting a floor."""
    for t in (-3, -2, -1):
        ex.tick(S(soc), at(t))


def charge(power=3000, target=None, minutes=15, source='predbat') -> Command:
    return Command(Mode.CHARGE, power, target, source, NOW + timedelta(minutes=minutes))


class ExecutorModesTest(unittest.TestCase):
    def test_no_command_is_auto_with_user_currents(self):
        ex = control.Executor(CFG)
        self.assertEqual(ex.tick(S(50), NOW), {'ems_mode': 1, 'ems_power_limit': 0, 'battery_charge_current': 19.0,
                                                'battery_discharge_current': 18.5, 'battery_discharge_depth': 14})
        self.assertEqual(ex.snapshot(NOW)['reason'], 'no command')

    def test_mode_table(self):
        cases = [
            (charge(2000), (11, 2000, 19.0, 18.5, 14)),
            (Command(Mode.EXPORT, 1500, None, 'p', at(600)), (3, 1500, 19.0, 18.5, 14)),
            (Command(Mode.FREEZE_CHARGE, expires_at=at(600)), (1, 0, 19.0, 18.5, 50)),
            (Command(Mode.FREEZE_EXPORT, expires_at=at(600)), (1, 0, 0, 18.5, 14)),
        ]
        for cmd, expected in cases:
            with self.subTest(cmd.mode):
                ex = control.Executor(CFG)
                warm(ex, 50)
                ex.submit(cmd)
                self.assertEqual(tuple(ex.tick(S(50), NOW).values()), expected)

    def test_expiry_reverts_to_auto(self):
        ex = control.Executor(CFG)
        ex.submit(charge(minutes=1))
        ex.tick(S(50), NOW)
        self.assertEqual(ex.tick(S(50), at(60))['ems_mode'], 1)
        self.assertEqual(ex.snapshot(at(60))['reason'], 'command expired')
        self.assertEqual(ex.snapshot(at(61))['reason'], 'command expired')

    def test_resend_refreshes_expiry(self):
        ex = control.Executor(CFG)
        ex.submit(charge(minutes=1))
        ex.submit(Command(Mode.CHARGE, 3000, None, 'predbat', at(600)))
        self.assertEqual(ex.tick(S(50), at(120))['ems_mode'], 11)

    def test_unscoped_auto_clears_any_command(self):
        ex = control.Executor(CFG)
        ex.submit(charge())
        ex.submit(Command(Mode.AUTO, source='predbat'))
        self.assertEqual(ex.tick(S(50), NOW)['ems_mode'], 1)

    def test_scoped_stop_clears_its_own_domain(self):
        ex = control.Executor(CFG)
        ex.submit(Command(Mode.FREEZE_CHARGE, expires_at=at(600)))
        ex.submit(Command(Mode.AUTO, stop='charge'))
        self.assertEqual(ex.tick(S(50), NOW)['battery_discharge_depth'], 14)

    def test_opposite_scoped_stop_is_ignored(self):
        ex = control.Executor(CFG)
        ex.submit(charge())
        ex.submit(Command(Mode.AUTO, source='predbat', stop='export'))
        ex.submit(charge())
        self.assertEqual(ex.tick(S(50), NOW)['ems_mode'], 11)
        self.assertEqual(ex.snapshot(NOW)['mode'], 'charge')


class ExecutorPowerTest(unittest.TestCase):
    def test_clamped_to_config_max(self):
        ex = control.Executor(CFG)
        ex.submit(charge(8000))
        self.assertEqual(ex.tick(S(50), NOW)['ems_power_limit'], 3400)
        self.assertTrue(ex.snapshot(NOW)['power_clamped'])

    def test_bms_limit_is_reported_not_applied(self):
        # The inverter enforces the BMS limit itself; re-capping from the
        # live limit only made the setpoint follow voltage jitter.
        ex = control.Executor(CFG)
        ex.submit(Command(Mode.EXPORT, 3000, None, 'p', at(600)))
        self.assertEqual(ex.tick(S(50, 190.0, 18.0, 10.0), NOW)['ems_power_limit'], 3000)
        snap = ex.snapshot(NOW)
        self.assertFalse(snap['power_clamped'])
        self.assertEqual((snap['bms_charge_limit_w'], snap['bms_discharge_limit_w']), (3420, 1900))

    def test_bms_limit_unknown(self):
        ex = control.Executor(CFG)
        ex.tick(S(50), NOW)
        self.assertEqual((ex.snapshot(NOW)['bms_charge_limit_w'], ex.snapshot(NOW)['bms_discharge_limit_w']), (None, None))

    def test_raised_to_minimum(self):
        ex = control.Executor(CFG)
        ex.submit(charge(20))
        self.assertEqual(ex.tick(S(50), NOW)['ems_power_limit'], 100)


class ExecutorTargetsTest(unittest.TestCase):
    def test_charge_target_needs_30s_then_freezes(self):
        ex = control.Executor(CFG)
        ex.submit(charge(target=80))
        self.assertEqual(ex.tick(S(79), at(0))['ems_mode'], 11)
        self.assertEqual(ex.tick(S(80), at(5))['ems_mode'], 11)
        self.assertEqual(ex.tick(S(80), at(34))['ems_mode'], 11)
        desired = ex.tick(S(80), at(35))
        self.assertEqual((desired['ems_mode'], desired['battery_discharge_depth']), (1, 80))
        self.assertEqual(ex.snapshot(at(35))['effective_mode'], 'freeze_charge')
        self.assertEqual(ex.snapshot(at(35))['reason'], 'target_soc reached')

    def test_charge_hold_hysteresis(self):
        ex = control.Executor(CFG)
        warm(ex, 60)
        ex.submit(charge(target=50))
        ex.tick(S(60), NOW)  # already met on first sample -> freeze at once
        self.assertEqual(ex.tick(S(48), at(10))['battery_discharge_depth'], 60)  # floor never goes down
        self.assertEqual(ex.tick(S(46), at(20))['ems_mode'], 1)  # release is debounced too
        desired = ex.tick(S(46), at(50))
        self.assertEqual((desired['ems_mode'], desired['battery_discharge_depth']), (11, 14))

    def test_single_low_sample_does_not_release_the_charge_hold(self):
        ex = control.Executor(CFG)
        warm(ex, 80)
        ex.submit(charge(target=80))
        ex.tick(S(80), at(0))
        self.assertEqual(ex.tick(S(0), at(5))['ems_mode'], 1)
        self.assertEqual(ex.tick(S(80), at(10))['battery_discharge_depth'], 80)
        self.assertEqual(ex.tick(S(80), at(60))['battery_discharge_depth'], 80)

    def test_hold_charge_target_below_soc_applies_immediately(self):
        ex = control.Executor(CFG)
        warm(ex, 55)
        ex.submit(charge(target=40))
        self.assertEqual(ex.tick(S(55), NOW)['battery_discharge_depth'], 55)

    def test_export_target_reached_goes_auto_and_stays(self):
        ex = control.Executor(CFG)
        ex.submit(Command(Mode.EXPORT, 2000, 30, 'p', at(900)))
        ex.tick(S(31), at(0))
        ex.tick(S(30), at(1))
        self.assertEqual(ex.tick(S(30), at(31))['ems_mode'], 1)
        self.assertEqual(ex.tick(S(35), at(60))['ems_mode'], 1)

    def test_single_garbage_soc_sample_does_not_latch(self):
        ex = control.Executor(CFG)
        ex.submit(charge(target=80))
        ex.tick(S(60), at(0))
        ex.tick(S(100), at(5))
        ex.tick(S(61), at(10))
        self.assertEqual(ex.tick(S(100), at(40))['ems_mode'], 11)
        ex.set_reserve(25)
        ex.submit(Command(Mode.AUTO))
        ex.tick(S(60), at(50))
        ex.tick(S(0), at(55))
        self.assertEqual(ex.tick(S(60), at(90))['battery_discharge_depth'], 14)

    def test_none_soc_keeps_debounce_running(self):
        ex = control.Executor(CFG)
        ex.submit(charge(target=80))
        ex.tick(S(70), at(0))
        ex.tick(S(80), at(1))
        ex.tick(S(None), at(20))
        ex.tick(S(80), at(31))
        self.assertEqual(ex.snapshot(at(31))['effective_mode'], 'freeze_charge')

    def test_new_command_resets_latch(self):
        ex = control.Executor(CFG)
        ex.submit(charge(target=50))
        ex.tick(S(60), NOW)
        ex.submit(charge(target=90))
        self.assertEqual(ex.tick(S(60), at(1))['ems_mode'], 11)


class ExecutorReserveTest(unittest.TestCase):
    def test_reserve_freezes_after_30s_and_releases_with_hysteresis(self):
        ex = control.Executor(CFG)
        ex.set_reserve(25)
        ex.tick(S(26), at(0))
        ex.tick(S(25), at(1))
        self.assertEqual(ex.tick(S(25), at(31))['battery_discharge_depth'], 25)
        self.assertEqual(ex.snapshot(at(31))['reason'], 'reserve')
        self.assertEqual(ex.tick(S(26), at(40))['battery_discharge_depth'], 25)
        self.assertEqual(ex.tick(S(27), at(50))['battery_discharge_depth'], 25)  # release is debounced too
        self.assertEqual(ex.tick(S(27), at(80))['battery_discharge_depth'], 14)

    def test_single_high_sample_does_not_release_the_reserve(self):
        ex = control.Executor(CFG)
        ex.set_reserve(25)
        ex.tick(S(25), at(0))
        ex.tick(S(25), at(30))
        self.assertEqual(ex.tick(S(100), at(35))['battery_discharge_depth'], 25)
        self.assertEqual(ex.tick(S(25), at(40))['battery_discharge_depth'], 25)
        self.assertEqual(ex.tick(S(25), at(70))['battery_discharge_depth'], 25)

    def test_reserve_does_not_touch_forced_modes(self):
        ex = control.Executor(CFG)
        ex.set_reserve(25)
        ex.submit(Command(Mode.EXPORT, 2000, None, 'p', at(900)))
        ex.tick(S(20), at(0))
        self.assertEqual(ex.tick(S(20), at(60))['ems_mode'], 3)

    def test_resending_same_reserve_keeps_the_hold(self):
        # The reserve topic is retained, so an MQTT reconnect re-delivers it.
        ex = control.Executor(CFG)
        ex.set_reserve(25)
        ex.tick(S(26), at(0))
        ex.tick(S(25), at(1))
        self.assertEqual(ex.tick(S(25), at(31))['battery_discharge_depth'], 25)
        ex.set_reserve(25)
        self.assertEqual(ex.tick(S(25), at(32))['battery_discharge_depth'], 25)

    def test_auto_override_ignores_the_planner_reserve(self):
        # A planner hold raises the reserve to about the SoC, which used to leave
        # the battery frozen under the auto override.
        ex = control.Executor(CFG)
        ex.set_reserve(90)
        ex.submit(Command(Mode.FREEZE_CHARGE, target_soc=89, source='predbat', expires_at=at(900)))
        for t in range(0, 41):
            frozen = ex.tick(S(90), at(t))
        self.assertEqual(frozen['battery_discharge_depth'], 90)
        ex.set_override(Command(Mode.AUTO, source='dashboard', expires_at=at(600)))
        for t in range(41, 120):
            self.assertEqual(ex.tick(S(90), at(t))['battery_discharge_depth'], 14)
        snap = ex.snapshot(at(119))
        self.assertEqual((snap['effective_mode'], snap['reason']), ('auto', 'dashboard override'))
        self.assertEqual((snap['reserve_soc'], snap['effective_reserve_soc']), (90, None))

    def test_planner_reserve_applies_again_after_the_auto_override(self):
        for how in ('expired', 'cleared'):
            with self.subTest(how):
                ex = control.Executor(CFG)
                ex.set_reserve(90)
                ex.set_override(Command(Mode.AUTO, source='dashboard', expires_at=at(60)))
                self.assertEqual(ex.tick(S(85), at(59))['battery_discharge_depth'], 14)
                if how == 'cleared':
                    ex.clear_override()
                ex.tick(S(85), at(60))
                self.assertEqual(ex.tick(S(85), at(91))['battery_discharge_depth'], 85)
                self.assertEqual(ex.snapshot(at(91))['reason'], 'reserve')

    def test_planner_hold_freezes_again_when_the_auto_override_ends(self):
        ex = control.Executor(CFG)
        ex.set_reserve(90)
        ex.submit(Command(Mode.FREEZE_CHARGE, target_soc=85, source='predbat', expires_at=at(900)))
        ex.set_override(Command(Mode.AUTO, source='dashboard', expires_at=at(60)))
        for t in range(0, 60):
            self.assertEqual(ex.tick(S(85), at(t))['battery_discharge_depth'], 14)
        self.assertEqual(ex.tick(S(85), at(60))['battery_discharge_depth'], 85)
        self.assertEqual(ex.snapshot(at(60))['effective_mode'], 'freeze_charge')

    def test_restored_auto_override_still_ignores_the_planner_reserve(self):
        before = control.Executor(CFG)
        before.set_override(Command(Mode.AUTO, source='dashboard', expires_at=at(120)))
        ex = control.Executor(CFG)
        ex.restore(json.loads(json.dumps(before.persistent_state())), at(10))
        ex.set_reserve(90)  # the retained reserve arrives after the restart
        for t in range(10, 120):
            self.assertEqual(ex.tick(S(85), at(t))['battery_discharge_depth'], 14)
        self.assertEqual(ex.snapshot(at(119))['reserve_soc'], 90)
        ex.tick(S(85), at(120))
        self.assertEqual(ex.tick(S(85), at(151))['battery_discharge_depth'], 85)

    def test_auto_override_keeps_a_reserve_from_the_floor_override(self):
        ex = control.Executor(CFG)
        ex.set_reserve(90)
        ex.set_floor_override(control.FloorOverride(None, 50, at(600)))
        ex.set_override(Command(Mode.AUTO, source='dashboard', expires_at=at(600)))
        ex.tick(S(50), at(0))
        ex.tick(S(50), at(1))
        self.assertEqual(ex.tick(S(50), at(31))['battery_discharge_depth'], 50)
        self.assertEqual(ex.snapshot(at(31))['effective_reserve_soc'], 50)

    def test_other_overrides_and_planner_auto_keep_the_planner_reserve(self):
        ex = control.Executor(CFG)
        ex.set_reserve(60)
        ex.submit(Command(Mode.AUTO, source='predbat'))
        ex.tick(S(50), at(0))
        ex.tick(S(50), at(1))
        self.assertEqual(ex.tick(S(50), at(31))['battery_discharge_depth'], 50)
        ex.set_override(Command(Mode.FREEZE_EXPORT, source='dashboard', expires_at=at(600)))
        self.assertEqual(ex.tick(S(70), at(32))['battery_discharge_depth'], 50)
        self.assertEqual(ex.snapshot(at(32))['effective_reserve_soc'], 60)

    def test_reserve_cleared(self):
        ex = control.Executor(CFG)
        ex.set_reserve(25)
        ex.set_reserve(None)
        ex.tick(S(10), at(0))
        self.assertEqual(ex.tick(S(10), at(60))['battery_discharge_depth'], 14)


class ExecutorLatchKeepingTest(unittest.TestCase):
    def test_power_change_keeps_the_charge_hold(self):
        ex = control.Executor(CFG)
        ex.submit(charge(3000, 80))
        warm(ex, 80)
        ex.tick(S(80), at(0))
        ex.submit(charge(1500, 80))  # Predbat low-power rate changed
        self.assertEqual(ex.tick(S(78), at(10))['ems_mode'], 1)

    def test_mqtt_command_does_not_reset_the_override_hold(self):
        ex = control.Executor(CFG)
        ex.set_override(Command(Mode.CHARGE, 2000, 80, 'dashboard', at(900)))
        warm(ex, 80)
        ex.tick(S(80), at(0))
        ex.submit(Command(Mode.EXPORT, 2000, None, 'predbat', at(900)))
        self.assertEqual(ex.tick(S(78), at(10))['ems_mode'], 1)


class ExecutorOverrideTest(unittest.TestCase):
    def test_override_wins_then_expires_back_to_command(self):
        ex = control.Executor(CFG)
        warm(ex, 50)
        ex.submit(Command(Mode.EXPORT, 2000, None, 'predbat', at(3000)))
        ex.set_override(Command(Mode.FREEZE_CHARGE, source='dashboard', expires_at=at(900)))
        self.assertEqual(ex.tick(S(50), at(0))['battery_discharge_depth'], 50)
        snap = ex.snapshot(at(0))
        self.assertEqual((snap['mode'], snap['effective_mode']), ('export', 'freeze_charge'))
        self.assertEqual(snap['override']['mode'], 'freeze_charge')
        self.assertEqual(ex.tick(S(50), at(900))['ems_mode'], 3)
        self.assertIsNone(ex.snapshot(at(900))['override'])

    def test_clear_override(self):
        ex = control.Executor(CFG)
        ex.set_override(Command(Mode.FREEZE_EXPORT, source='dashboard', expires_at=at(900)))
        ex.clear_override()
        self.assertEqual(ex.tick(S(50), at(0))['battery_charge_current'], 19.0)


AUTO_SETTINGS = {'ems_mode': 1, 'ems_power_limit': 0, 'battery_charge_current': 19.0, 'battery_discharge_current': 18.5,
                 'battery_discharge_depth': 14}


class ExecutorOffGridTest(unittest.TestCase):
    def test_off_grid_restores_auto_over_everything(self):
        cmds = [Command(Mode.FREEZE_CHARGE, expires_at=at(900)), Command(Mode.FREEZE_EXPORT, expires_at=at(900)),
                Command(Mode.EXPORT, 2000, None, 'p', at(900)), charge(2000, 90)]
        for cmd in cmds:
            with self.subTest(cmd.mode):
                ex = control.Executor(CFG)
                ex.submit(cmd)
                self.assertEqual(ex.tick(S(50, off_grid=True), NOW), AUTO_SETTINGS)
                snap = ex.snapshot(NOW)
                self.assertEqual((snap['reason'], snap['off_grid'], snap['mode']), ('off-grid', True, cmd.mode.value))

    def test_off_grid_beats_override_and_reserve(self):
        ex = control.Executor(CFG)
        ex.set_reserve(60)
        ex.set_override(Command(Mode.FREEZE_CHARGE, source='dashboard', expires_at=at(900)))
        ex.tick(S(50, off_grid=True), at(0))
        self.assertEqual(ex.tick(S(50, off_grid=True), at(60)), AUTO_SETTINGS)

    def test_back_on_grid_needs_60s_in_a_row(self):
        ex = control.Executor(CFG)
        ex.submit(Command(Mode.FREEZE_CHARGE, expires_at=at(900)))
        ex.tick(S(50, off_grid=True), at(0))
        self.assertEqual(ex.tick(S(50), at(30))['battery_discharge_depth'], 14)
        self.assertEqual(ex.tick(S(50, off_grid=True), at(40))['battery_discharge_depth'], 14)
        self.assertEqual(ex.tick(S(50), at(50))['battery_discharge_depth'], 14)  # timer restarts here
        self.assertEqual(ex.tick(S(50), at(109))['battery_discharge_depth'], 14)
        self.assertEqual(ex.tick(S(48), at(110))['battery_discharge_depth'], 48)  # floor from the SoC now
        self.assertFalse(ex.snapshot(at(110))['off_grid'])

    def test_command_still_expires_while_off_grid(self):
        ex = control.Executor(CFG)
        ex.submit(Command(Mode.FREEZE_CHARGE, expires_at=at(30)))
        ex.tick(S(50, off_grid=True), at(0))
        ex.tick(S(50, off_grid=True), at(31))
        ex.tick(S(50), at(40))
        self.assertEqual(ex.tick(S(50), at(100)), AUTO_SETTINGS)
        self.assertEqual(ex.snapshot(at(100))['reason'], 'command expired')


class ExecutorFreezeFloorTest(unittest.TestCase):
    def frozen(self, soc=None):
        ex = control.Executor(CFG)
        if soc is not None:
            warm(ex, soc)
        ex.submit(Command(Mode.FREEZE_CHARGE, expires_at=at(3600)))
        return ex

    def test_floor_is_current_soc_rounded_down(self):
        ex = self.frozen(55.7)
        self.assertEqual(ex.tick(S(55.7), NOW)['battery_discharge_depth'], 55)
        self.assertEqual(ex.snapshot(NOW)['freeze_floor'], 55)

    def test_floor_follows_rising_soc_in_3_point_steps_and_never_drops(self):
        ex = self.frozen(55)
        ex.tick(S(55), at(0))
        self.assertEqual(ex.tick(S(57.9), at(10))['battery_discharge_depth'], 55)
        self.assertEqual(ex.tick(S(58.2), at(20))['battery_discharge_depth'], 55)  # 55 still in the last 30 s
        ex.tick(S(58.3), at(30))
        self.assertEqual(ex.tick(S(58.5), at(41))['battery_discharge_depth'], 58)
        self.assertEqual(ex.tick(S(56), at(50))['battery_discharge_depth'], 58)
        self.assertEqual(ex.tick(S(None), at(60))['battery_discharge_depth'], 58)

    def test_single_high_sample_does_not_raise_the_floor(self):
        ex = control.Executor(CFG)
        ex.submit(charge(target=80))
        ex.tick(S(81), at(0))
        ex.tick(S(100), at(5))
        self.assertEqual(ex.tick(S(81), at(10))['battery_discharge_depth'], 81)
        self.assertEqual(ex.tick(S(81), at(60))['battery_discharge_depth'], 81)

    def test_floor_after_a_reading_gap_ignores_a_single_high_sample(self):
        ex = self.frozen()
        for t in range(0, 10, 2):
            ex.tick(S(50), at(t))
        ex.tick(S(100), at(60))  # first sample after a reconnect gap
        self.assertEqual(ex.tick(S(50), at(62))['battery_discharge_depth'], 50)

    def test_first_sample_ever_high_does_not_set_the_floor(self):
        ex = self.frozen()
        self.assertEqual(ex.tick(S(100), at(0)), AUTO_SETTINGS)  # needs a few samples first
        self.assertEqual(ex.snapshot(at(0))['reason'], 'waiting for SoC')
        ex.tick(S(50), at(1))
        self.assertEqual(ex.tick(S(50), at(2))['battery_discharge_depth'], 50)

    def test_floor_entry_ignores_a_single_high_sample(self):
        ex = control.Executor(CFG)
        warm(ex, 60)
        ex.submit(Command(Mode.FREEZE_CHARGE, expires_at=at(3600)))
        self.assertEqual(ex.tick(S(100), at(5))['battery_discharge_depth'], 60)

    def test_floor_never_below_min_soc(self):
        ex = self.frozen()
        self.assertEqual(ex.tick(S(9), NOW)['battery_discharge_depth'], 14)

    def test_freeze_charge_waits_for_soc(self):
        ex = self.frozen()
        self.assertEqual(ex.tick(S(None), at(0)), AUTO_SETTINGS)
        snap = ex.snapshot(at(0))
        self.assertEqual((snap['effective_mode'], snap['reason'], snap['freeze_floor']), ('auto', 'waiting for SoC', None))
        ex.tick(S(40), at(1))
        ex.tick(S(40), at(2))
        self.assertEqual(ex.tick(S(40), at(3))['battery_discharge_depth'], 40)

    def test_last_known_soc_is_used_after_a_failed_read(self):
        ex = control.Executor(CFG)
        warm(ex, 62)
        ex.submit(Command(Mode.FREEZE_CHARGE, expires_at=at(3600)))
        self.assertEqual(ex.tick(S(None), at(1))['battery_discharge_depth'], 62)
        self.assertEqual(ex.last_soc, 62)

    def test_leaving_restores_min_and_reentry_takes_the_new_soc(self):
        ex = self.frozen()
        ex.tick(S(70), at(0))
        ex.submit(Command(Mode.AUTO, stop='charge'))
        self.assertEqual(ex.tick(S(65), at(10))['battery_discharge_depth'], 14)
        self.assertIsNone(ex.snapshot(at(10))['freeze_floor'])
        ex.submit(Command(Mode.FREEZE_CHARGE, expires_at=at(3600)))
        self.assertEqual(ex.tick(S(65), at(20))['battery_discharge_depth'], 65)

    def test_min_soc_hold_after_a_freeze_near_min(self):
        ex = control.Executor(CFG)
        warm(ex, 16)
        ex.set_reserve(16)
        ex.tick(S(16), at(0))
        self.assertEqual(ex.tick(S(16), at(30))['battery_discharge_depth'], 16)
        self.assertFalse(ex.min_soc_hold)
        ex.tick(S(18), at(40))
        self.assertEqual(ex.tick(S(18), at(70))['battery_discharge_depth'], 14)  # reserve released at 16 + 2
        self.assertTrue(ex.min_soc_hold)
        ex.tick(S(19), at(80))
        self.assertFalse(ex.min_soc_hold)

    def test_no_min_soc_hold_when_freeze_ends_higher(self):
        ex = self.frozen()
        ex.tick(S(40), at(0))
        ex.submit(Command(Mode.AUTO))
        ex.tick(S(40), at(1))
        self.assertFalse(ex.min_soc_hold)


class ExecutorFreezeExportReserveTest(unittest.TestCase):
    """freeze_export keeps the inverter on-grid minimum at the software reserve
    (the AUTO reserve latch would switch to freeze_charge, which lets PV charge
    the battery - not what Predbat asked for)."""

    def frozen(self, soc, reserve):
        ex = control.Executor(CFG)
        warm(ex, soc)
        ex.set_reserve(reserve)
        ex.submit(Command(Mode.FREEZE_EXPORT, expires_at=at(3600)))
        return ex

    def test_depth_is_the_reserve(self):
        ex = self.frozen(50, 25)
        self.assertEqual(ex.tick(S(50), NOW), {'ems_mode': 1, 'ems_power_limit': 0, 'battery_charge_current': 0,
                                                'battery_discharge_current': 18.5, 'battery_discharge_depth': 25})
        self.assertEqual(ex.snapshot(NOW)['export_floor'], 25)

    def test_depth_never_above_the_soc(self):
        # A depth above the SoC makes the inverter's DoD Holding top up from the grid
        ex = self.frozen(50.6, 60)
        self.assertEqual(ex.tick(S(50.6), NOW)['battery_discharge_depth'], 50)

    def test_single_high_sample_does_not_raise_the_depth(self):
        ex = self.frozen(40, 60)
        self.assertEqual(ex.tick(S(100), NOW)['battery_discharge_depth'], 40)

    def test_without_soc_samples_the_depth_stays_at_min(self):
        ex = control.Executor(CFG)
        ex.set_reserve(25)
        ex.submit(Command(Mode.FREEZE_EXPORT, expires_at=at(3600)))
        self.assertEqual(ex.tick(S(None), NOW)['battery_discharge_depth'], 14)

    def test_no_reserve_or_reserve_below_min_is_min(self):
        for reserve in (None, 8):
            with self.subTest(reserve):
                self.assertEqual(self.frozen(50, reserve).tick(S(50), NOW)['battery_discharge_depth'], 14)

    def test_depth_is_not_lowered_when_the_soc_falls(self):
        # Set once (a write per freeze); a BMS jump below it gets a small hardware top-up
        ex = self.frozen(30, 60)
        ex.tick(S(30), at(0))
        self.assertEqual(ex.tick(S(26), at(60))['battery_discharge_depth'], 30)

    def test_reserve_change_during_the_freeze_is_followed(self):
        # Predbat's car hold writes reserve = SoC to stop the battery feeding the car
        ex = self.frozen(50, 12)
        self.assertEqual(ex.tick(S(50), at(0))['battery_discharge_depth'], 14)
        ex.set_reserve(50)
        self.assertEqual(ex.tick(S(50), at(5))['battery_discharge_depth'], 50)
        ex.set_reserve(12)
        self.assertEqual(ex.tick(S(50), at(10))['battery_discharge_depth'], 14)

    def test_leaving_restores_min_and_reentry_takes_the_new_soc(self):
        ex = self.frozen(50, 60)
        ex.tick(S(50), at(0))
        ex.submit(Command(Mode.AUTO, stop='export'))
        self.assertEqual(ex.tick(S(45), at(40))['battery_discharge_depth'], 14)
        self.assertIsNone(ex.snapshot(at(40))['export_floor'])
        ex.submit(Command(Mode.FREEZE_EXPORT, expires_at=at(3600)))
        self.assertEqual(ex.tick(S(45), at(41))['battery_discharge_depth'], 45)

    def test_min_soc_hold_after_a_freeze_near_min(self):
        ex = self.frozen(16, 16)
        self.assertEqual(ex.tick(S(16), at(0))['battery_discharge_depth'], 16)
        ex.submit(Command(Mode.AUTO, stop='export'))
        ex.set_reserve(None)
        self.assertEqual(ex.tick(S(16), at(1))['battery_discharge_depth'], 14)
        self.assertTrue(ex.min_soc_hold)

    def test_off_grid_still_wins(self):
        ex = self.frozen(50, 25)
        self.assertEqual(ex.tick(S(50, off_grid=True), NOW)['battery_discharge_depth'], 14)


class ExecutorHoldAboveTargetTest(unittest.TestCase):
    """Predbat "Hold charging": freeze_charge with a target_soc below the SoC.
    The battery may discharge down to the target, then is frozen there. A
    freeze_charge without a target (FrzChrg, car/iBoost hold) freezes at the
    current SoC at once - see ExecutorFreezeFloorTest."""

    def hold(self, soc, target=86):
        ex = control.Executor(CFG)
        warm(ex, soc)
        ex.submit(Command(Mode.FREEZE_CHARGE, None, target, 'predbat', at(3600)))
        return ex

    def test_discharge_stays_allowed_while_soc_is_above_the_target(self):
        ex = self.hold(90)
        s = ex.tick(S(90), NOW)
        self.assertEqual((s['ems_mode'], s['battery_discharge_depth']), (control.EMS_AUTO, CFG.min_soc))
        self.assertEqual(ex.snapshot(NOW)['effective_mode'], 'auto')
        self.assertIsNone(ex.snapshot(NOW)['freeze_floor'])

    def test_freezes_at_the_target_after_the_debounce(self):
        ex = self.hold(90)
        ex.tick(S(90), NOW)
        ex.tick(S(86), at(10))
        self.assertEqual(ex.tick(S(86), at(20))['battery_discharge_depth'], CFG.min_soc)  # not debounced yet
        s = ex.tick(S(86), at(41))
        self.assertEqual(s['battery_discharge_depth'], 86)
        self.assertEqual(ex.snapshot(at(41))['effective_mode'], 'freeze_charge')

    def test_stays_frozen_when_pv_lifts_the_soc_back_above_the_target(self):
        ex = self.hold(90)
        ex.tick(S(86), at(0))
        ex.tick(S(86), at(31))
        self.assertEqual(ex.tick(S(88), at(40))['battery_discharge_depth'], 86)
        self.assertEqual(ex.snapshot(at(40))['effective_mode'], 'freeze_charge')

    def test_soc_already_at_or_below_the_target_freezes_at_the_soc(self):
        ex = self.hold(85, target=86)
        s = ex.tick(S(85), NOW)
        self.assertEqual(s['battery_discharge_depth'], 85)

    def test_resending_the_same_hold_keeps_the_latch(self):
        ex = self.hold(90)
        ex.tick(S(86), at(0))
        ex.tick(S(86), at(31))
        ex.submit(Command(Mode.FREEZE_CHARGE, None, 86, 'predbat', at(3600)))
        self.assertEqual(ex.tick(S(88), at(40))['battery_discharge_depth'], 86)

    def test_a_new_target_restarts_the_hold(self):
        ex = self.hold(90)
        ex.tick(S(86), at(0))
        ex.tick(S(86), at(31))
        ex.submit(Command(Mode.FREEZE_CHARGE, None, 80, 'predbat', at(3600)))
        s = ex.tick(S(86), at(40))
        self.assertEqual(s['battery_discharge_depth'], CFG.min_soc)  # 86 is above the new target 80

    def test_target_never_lowers_the_floor_below_min_soc(self):
        ex = self.hold(20, target=10)
        ex.tick(S(20), NOW)
        ex.tick(S(10), at(1))
        s = ex.tick(S(10), at(32))
        self.assertEqual(s['battery_discharge_depth'], CFG.min_soc)

    def test_target_equal_to_the_whole_soc_freezes_at_once(self):
        # FrzChrg / car hold send target = the SoC rounded; 90.4 vs 90 must not
        # turn an ordinary freeze into a discharge.
        ex = self.hold(90.4, target=90)
        self.assertEqual(ex.tick(S(90.4), NOW)['battery_discharge_depth'], 90)

    def test_without_a_target_it_still_freezes_at_the_soc_at_once(self):
        ex = control.Executor(CFG)
        warm(ex, 90)
        ex.submit(Command(Mode.FREEZE_CHARGE, None, None, 'predbat', at(3600)))
        self.assertEqual(ex.tick(S(90), NOW)['battery_discharge_depth'], 90)

    def test_reserve_above_the_target_still_freezes_first(self):
        # Predbat also sets reserve = target + 1; whichever is reached first wins.
        ex = self.hold(90)
        ex.set_reserve(87)
        ex.tick(S(87), at(0))
        s = ex.tick(S(87), at(31))
        self.assertEqual(s['battery_discharge_depth'], 87)


class ExecutorSnapshotTest(unittest.TestCase):
    def test_snapshot_fields(self):
        ex = control.Executor(control.ControlConfig('shadow', 19.0, 18.5, 14))
        ex.submit(charge(3000, 80))
        ex.tick(S(50), NOW)
        ex.reject('invalid JSON: x')
        snap = ex.snapshot(NOW)
        self.assertEqual(snap['mode'], 'charge')
        self.assertEqual(snap['power_w'], 3000)
        self.assertEqual(snap['power_applied_w'], 3000)
        self.assertEqual(snap['target_soc'], 80)
        self.assertEqual(snap['source'], 'predbat')
        self.assertEqual(snap['expires_at'], (NOW + timedelta(minutes=15)).isoformat())
        self.assertEqual(snap['since'], NOW.isoformat())
        self.assertEqual(snap['command_error'], 'invalid JSON: x')
        self.assertTrue(snap['shadow'])
        self.assertIsNone(snap['freeze_floor'])

    def test_accepted_command_clears_command_error(self):
        ex = control.Executor(CFG)
        ex.reject('bad')
        ex.submit(charge())
        self.assertIsNone(ex.snapshot(NOW)['command_error'])


class ComputeWarningsTest(unittest.TestCase):
    def test_all_warnings(self):
        w = control.compute_warnings({'soc_upper_limit': 90, 'work_mode': 0}, [True, False, True, False], 8, 3)
        self.assertEqual(w, ['soc_upper_limit is 90 (expected 100)', 'work_mode changed from 3 to 0',
                             'eco slot 1 is enabled', 'eco slot 3 is enabled',
                             'reserve 8% is below 9% (near the BMS floor, SoC is unreliable there)'])

    def test_no_warnings(self):
        self.assertEqual(control.compute_warnings({'soc_upper_limit': 100, 'work_mode': 3}, [False] * 4, 25, 3), [])
        self.assertEqual(control.compute_warnings({'soc_upper_limit': 100, 'work_mode': 3}, [False] * 4, 12, 3), [])
        self.assertEqual(control.compute_warnings({}, None, None, None), [])

    def test_min_soc_hold_warning(self):
        self.assertEqual(control.compute_warnings({}, None, None, None, min_soc_hold=14),
                         ['discharge may stay blocked until SoC reaches 19% (the inverter resumes 5 points '
                          'above its minimum SoC after a freeze)'])


if __name__ == '__main__':
    unittest.main()


class ExecutorStandbyTest(unittest.TestCase):
    """standby = both freezes at once: no charging (charge current 0) and no
    discharge (on-grid minimum SoC at the current SoC). For resting the
    battery, e.g. before measuring module voltages."""

    def standby(self, soc=None):
        ex = control.Executor(CFG)
        if soc is not None:
            warm(ex, soc)
        ex.submit(Command(Mode.STANDBY, expires_at=at(3600)))
        return ex

    def test_parse(self):
        cmd = control.parse_command(cmd_json(mode='standby', ttl_s=600), NOW)
        self.assertEqual((cmd.mode, cmd.power_w, cmd.target_soc), (Mode.STANDBY, None, None))

    def test_parse_takes_target_and_top_up_power(self):
        cmd = control.parse_command(cmd_json(mode='standby', power_w=500, target_soc=50, ttl_s=60), NOW)
        self.assertEqual((cmd.power_w, cmd.target_soc), (500, 50))

    def test_parse_power_optional(self):
        cmd = control.parse_command(cmd_json(mode='standby', target_soc=50, ttl_s=60), NOW)
        self.assertEqual((cmd.power_w, cmd.target_soc), (None, 50))

    def test_blocks_charge_and_discharge(self):
        ex = self.standby(55.7)
        self.assertEqual(ex.tick(S(55.7), NOW), {'ems_mode': 1, 'ems_power_limit': 0, 'battery_charge_current': 0,
                                                  'battery_discharge_current': 18.5, 'battery_discharge_depth': 55})
        self.assertEqual(ex.snapshot(NOW)['effective_mode'], 'standby')

    def test_floor_never_drops_below_min_soc(self):
        ex = self.standby(8)
        self.assertEqual(ex.tick(S(8), NOW)['battery_discharge_depth'], 14)

    def test_waits_for_soc_without_charging(self):
        # No floor yet: block charging only rather than guess a floor.
        ex = self.standby()
        settings = ex.tick(S(55), NOW)
        self.assertEqual((settings['battery_charge_current'], settings['battery_discharge_depth']), (0, 14))
        self.assertEqual(ex.snapshot(NOW)['reason'], 'waiting for SoC')

    def test_off_grid_restores_auto(self):
        ex = self.standby(50)
        self.assertEqual(ex.tick(S(50, off_grid=True), NOW), AUTO_SETTINGS)

    def test_stop_requests_do_not_clear_it(self):
        ex = self.standby(50)
        for domain in ('charge', 'export'):
            ex.submit(Command(Mode.AUTO, source='predbat', stop=domain))
        self.assertEqual(ex.tick(S(50), NOW)['battery_charge_current'], 0)

    def test_dashboard_override(self):
        cmd = control.make_override('standby', '', '', 120, NOW)
        self.assertEqual((cmd.mode, cmd.expires_at), (Mode.STANDBY, NOW + timedelta(hours=2)))


class ExecutorSplitCapsTest(unittest.TestCase):
    """Charge and export power are capped separately (a larger battery may
    charge faster than the grid operator allows it to export)."""

    def test_charge_and_export_caps(self):
        cfg = control.ControlConfig('on', 19.0, 18.5, 14, max_charge_w=7200, max_export_w=3600)
        cases = [(charge(8000), 7200), (charge(5000), 5000),
                 (Command(Mode.EXPORT, 5000, None, 'p', at(600)), 3600),
                 (Command(Mode.EXPORT, 3000, None, 'p', at(600)), 3000)]
        for cmd, expected in cases:
            with self.subTest(cmd):
                ex = control.Executor(cfg)
                ex.submit(cmd)
                self.assertEqual(ex.tick(S(50), NOW)['ems_power_limit'], expected)
                self.assertEqual(ex.snapshot(NOW)['power_clamped'], expected != cmd.power_w)

    def test_env_split_caps(self):
        base = {'CONTROL_MODE': 'on', 'CONTROL_CHARGE_CURRENT_A': '19', 'CONTROL_DISCHARGE_CURRENT_A': '19',
                'CONTROL_MIN_SOC': '10'}
        cfg = control.config_from_env({**base, 'CONTROL_MAX_CHARGE_W': '7200', 'CONTROL_MAX_EXPORT_W': '3600'})
        self.assertEqual((cfg.max_charge_w, cfg.max_export_w), (7200, 3600))

    def test_env_old_single_cap_sets_both(self):
        base = {'CONTROL_MODE': 'on', 'CONTROL_CHARGE_CURRENT_A': '19', 'CONTROL_DISCHARGE_CURRENT_A': '19',
                'CONTROL_MIN_SOC': '10'}
        cfg = control.config_from_env({**base, 'CONTROL_MAX_BATTERY_W': '3000'})
        self.assertEqual((cfg.max_charge_w, cfg.max_export_w), (3000, 3000))
        cfg = control.config_from_env({**base, 'CONTROL_MAX_BATTERY_W': '3000', 'CONTROL_MAX_CHARGE_W': '7200'})
        self.assertEqual((cfg.max_charge_w, cfg.max_export_w), (7200, 3000))
        cfg = control.config_from_env(base)
        self.assertEqual((cfg.max_charge_w, cfg.max_export_w), (3600, 3600))


class ExecutorStandbyTargetTest(unittest.TestCase):
    """standby with target_soc: 0 A keeps the inverter's own DoD holding from
    topping up, so the executor tops up itself with charge mode once the SoC
    is 2 points below the target, back to standby once it reaches it."""

    def standby(self, soc, target=80, power=None):
        ex = control.Executor(CFG)
        warm(ex, soc)
        ex.submit(Command(Mode.STANDBY, power, target, 'manual', at(3600)))
        return ex

    def test_at_or_above_target_is_plain_standby(self):
        for soc in (80, 79, 90):
            with self.subTest(soc):
                ex = self.standby(soc)
                settings = ex.tick(S(soc), NOW)
                self.assertEqual((settings['ems_mode'], settings['battery_charge_current']), (1, 0))
                self.assertEqual(ex.snapshot(NOW)['effective_mode'], 'standby')

    def test_tops_up_two_below_target(self):
        ex = self.standby(78)
        settings = ex.tick(S(78), NOW)  # first sample of a new command skips the debounce
        self.assertEqual((settings['ems_mode'], settings['ems_power_limit'], settings['battery_charge_current'],
                          settings['battery_discharge_depth']), (11, 1000, 19.0, 14))
        snap = ex.snapshot(NOW)
        self.assertEqual((snap['effective_mode'], snap['reason']), ('charge', 'standby top-up'))

    def test_top_up_power_from_command_capped_by_charge_max(self):
        self.assertEqual(self.standby(70, power=2500).tick(S(70), NOW)['ems_power_limit'], 2500)
        self.assertEqual(self.standby(70, power=9000).tick(S(70), NOW)['ems_power_limit'], 3400)

    def test_drift_starts_top_up_after_debounce(self):
        ex = self.standby(80)
        ex.tick(S(80), at(0))
        self.assertEqual(ex.tick(S(78), at(10))['ems_mode'], 1)
        self.assertEqual(ex.tick(S(78), at(39))['ems_mode'], 1)
        self.assertEqual(ex.tick(S(78), at(40))['ems_mode'], 11)

    def test_one_point_flicker_does_not_top_up(self):
        ex = self.standby(80)
        for t in range(0, 300, 10):
            self.assertEqual(ex.tick(S(79 if t % 20 else 80), at(t))['ems_mode'], 1)

    def test_top_up_ends_at_target_then_stays_standby(self):
        ex = self.standby(78)
        ex.tick(S(78), at(0))
        self.assertEqual(ex.tick(S(80), at(100))['ems_mode'], 11)  # debounce starts
        settings = ex.tick(S(80), at(130))
        self.assertEqual((settings['ems_mode'], settings['battery_charge_current']), (1, 0))
        snap = ex.snapshot(at(130))
        self.assertEqual((snap['effective_mode'], snap['reason']), ('standby', 'target_soc reached'))
        self.assertEqual(ex.tick(S(79), at(200))['ems_mode'], 1)

    def test_top_up_keeps_charging_on_missing_soc(self):
        ex = self.standby(78)
        ex.tick(S(78), at(0))
        self.assertEqual(ex.tick(S(None), at(10))['ems_mode'], 11)

    def test_off_grid_restores_auto(self):
        ex = self.standby(78)
        ex.tick(S(78), at(0))
        self.assertEqual(ex.tick(S(78, off_grid=True), at(10)), AUTO_SETTINGS)

    def test_dashboard_override_with_target(self):
        cmd = control.make_override('standby', '', '75', 60, NOW)
        self.assertEqual((cmd.mode, cmd.target_soc, cmd.power_w), (Mode.STANDBY, 75, None))


class ExecutorEmsStandbyTest(unittest.TestCase):
    """ems_standby: experimental, the inverter's own Battery Standby EMS mode
    (8: battery power 0, no meter loop) with the normal limits, to measure
    how it treats PV and the house load and whether leaving it overshoots."""

    def test_settings(self):
        ex = control.Executor(CFG)
        ex.submit(Command(Mode.EMS_STANDBY, expires_at=at(600)))
        self.assertEqual(ex.tick(S(50), NOW), {'ems_mode': 8, 'ems_power_limit': 0, 'battery_charge_current': 19.0,
                                                'battery_discharge_current': 18.5, 'battery_discharge_depth': 14})
        self.assertEqual(ex.snapshot(NOW)['effective_mode'], 'ems_standby')

    def test_parse_ignores_power_and_target(self):
        cmd = control.parse_command(cmd_json(mode='ems_standby', power_w=500, target_soc=50, ttl_s=60), NOW)
        self.assertEqual((cmd.mode, cmd.power_w, cmd.target_soc), (Mode.EMS_STANDBY, None, None))

    def test_off_grid_restores_auto(self):
        ex = control.Executor(CFG)
        ex.submit(Command(Mode.EMS_STANDBY, expires_at=at(600)))
        self.assertEqual(ex.tick(S(50, off_grid=True), NOW), AUTO_SETTINGS)


class ExecutorTransitionGuardTest(unittest.TestCase):
    """Leaving charge for a non-charging mode, Auto's meter loop overshoots
    for a few seconds (1-3.5 kW discharge, export) before the minimum SoC
    applies. The guard holds an intermediate state for a few seconds first,
    with the final minimum SoC already written, to find a switch without it."""

    def cfg(self, guard_s=15, via='charge', offset=0):
        return control.ControlConfig('on', 19.0, 18.5, 14, 300, 3400, 3400, guard_s, via, offset)

    def charged(self, cfg, target=80, soc=79):
        ex = control.Executor(cfg)
        warm(ex, soc)
        ex.submit(charge(3000, target))
        ex.tick(S(soc), at(0))
        return ex

    def test_off_by_default(self):
        ex = control.Executor(CFG)
        warm(ex, 79)
        ex.submit(charge(3000, 80))
        ex.tick(S(79), at(0))
        self.assertEqual(ex.tick(S(80), at(1))['ems_mode'], 11)
        s = ex.tick(S(80), at(31))
        self.assertEqual((s['ems_mode'], s['battery_discharge_depth']), (1, 79))  # lowest SoC of the last 30 s

    def test_floor_is_current_soc_when_guarded(self):
        # SoC rose to 80 while charging; a floor of 79 would let Auto discharge (and overshoot) at once
        ex = self.charged(self.cfg())
        ex.tick(S(80), at(1))
        self.assertEqual(ex.tick(S(80), at(31))['battery_discharge_depth'], 80)
        self.assertEqual(ex.tick(S(80), at(46))['battery_discharge_depth'], 80)

    def test_via_charge_holds_charge_mode_at_100w_with_floor_written(self):
        ex = self.charged(self.cfg())
        ex.tick(S(80), at(1))
        s = ex.tick(S(80), at(31))  # target reached -> freeze_charge
        self.assertEqual((s['ems_mode'], s['ems_power_limit'], s['battery_discharge_depth']), (11, 100, 80))
        self.assertEqual(ex.snapshot(at(31))['effective_mode'], 'freeze_charge')
        self.assertTrue(ex.snapshot(at(31))['transition_guard'])
        self.assertEqual(ex.tick(S(80), at(45))['ems_mode'], 11)
        s = ex.tick(S(80), at(46))
        self.assertEqual((s['ems_mode'], s['ems_power_limit'], s['battery_discharge_depth']), (1, 0, 80))
        self.assertFalse(ex.snapshot(at(46))['transition_guard'])

    def test_floor_offset_only_during_guard(self):
        ex = self.charged(self.cfg(offset=5))
        ex.tick(S(80), at(1))
        self.assertEqual(ex.tick(S(80), at(31))['battery_discharge_depth'], 85)
        self.assertEqual(ex.tick(S(80), at(46))['battery_discharge_depth'], 80)

    def test_floor_offset_capped_at_100(self):
        ex = self.charged(self.cfg(offset=5), target=100, soc=99)
        ex.tick(S(100), at(1))
        self.assertEqual(ex.tick(S(100), at(31))['battery_discharge_depth'], 100)  # floor 99 + 5

    def test_via_ems_standby(self):
        ex = self.charged(self.cfg(via='ems_standby'))
        ex.tick(S(80), at(1))
        s = ex.tick(S(80), at(31))
        self.assertEqual((s['ems_mode'], s['ems_power_limit'], s['battery_discharge_depth']), (8, 0, 80))

    def test_via_export(self):
        ex = self.charged(self.cfg(via='export'))
        ex.tick(S(80), at(1))
        s = ex.tick(S(80), at(31))
        self.assertEqual((s['ems_mode'], s['ems_power_limit'], s['battery_discharge_depth']), (3, 100, 80))

    def test_charge_to_auto_guarded_too(self):
        ex = self.charged(self.cfg())
        ex.submit(Command(Mode.AUTO, source='predbat', stop='charge'))
        s = ex.tick(S(79), at(5))
        self.assertEqual((s['ems_mode'], s['ems_power_limit'], s['battery_discharge_depth']), (11, 100, 14))
        self.assertEqual(ex.tick(S(79), at(20))['ems_mode'], 1)

    def test_off_grid_cancels_guard(self):
        ex = self.charged(self.cfg())
        ex.tick(S(80), at(1))
        ex.tick(S(80), at(31))
        self.assertEqual(ex.tick(S(80, off_grid=True), at(33)), AUTO_SETTINGS)

    def test_guard_power_configurable(self):
        cfg = control.ControlConfig('on', 19.0, 18.5, 14, 300, 3400, 3400, 15, 'charge', 0, 1000)
        ex = self.charged(cfg)
        ex.tick(S(80), at(1))
        s = ex.tick(S(80), at(31))
        self.assertEqual((s['ems_mode'], s['ems_power_limit'], s['battery_discharge_depth']), (11, 1000, 80))

    def test_late_floor_keeps_charge_floor_until_auto(self):
        cfg = control.ControlConfig('on', 19.0, 18.5, 14, 300, 3400, 3400, 15, 'charge', 0, 0, 'late')
        ex = self.charged(cfg)
        ex.tick(S(80), at(1))
        s = ex.tick(S(80), at(31))
        self.assertEqual((s['ems_mode'], s['ems_power_limit'], s['battery_discharge_depth']), (11, 100, 14))
        s = ex.tick(S(80), at(46))
        self.assertEqual((s['ems_mode'], s['battery_discharge_depth']), (1, 80))

    def test_guard_power_and_floor_from_env(self):
        env = {'CONTROL_MODE': 'on', 'CONTROL_CHARGE_CURRENT_A': '19', 'CONTROL_DISCHARGE_CURRENT_A': '18.5',
               'CONTROL_MIN_SOC': '10', 'CONTROL_TRANSITION_GUARD_S': '20',
               'CONTROL_TRANSITION_POWER_W': '1000', 'CONTROL_TRANSITION_FLOOR': 'late'}
        cfg = control.config_from_env(env)
        self.assertEqual((cfg.transition_power_w, cfg.transition_floor), (1000, 'late'))
        cfg = control.config_from_env({**env, 'CONTROL_TRANSITION_POWER_W': '', 'CONTROL_TRANSITION_FLOOR': ''})
        self.assertEqual((cfg.transition_power_w, cfg.transition_floor), (0, 'early'))
        with self.assertRaises(ValueError):
            control.config_from_env({**env, 'CONTROL_TRANSITION_FLOOR': 'never'})
        with self.assertRaises(ValueError):
            control.config_from_env({**env, 'CONTROL_TRANSITION_POWER_W': '-1'})

    def test_back_to_charge_cancels_guard(self):
        ex = self.charged(self.cfg())
        ex.submit(Command(Mode.AUTO, source='predbat', stop='charge'))
        ex.tick(S(79), at(5))
        ex.submit(charge(2000, 90))
        s = ex.tick(S(79), at(6))
        self.assertEqual((s['ems_mode'], s['ems_power_limit']), (11, 2000))
        self.assertFalse(ex.snapshot(at(6))['transition_guard'])

    def test_not_after_other_modes(self):
        ex = control.Executor(self.cfg())
        warm(ex, 50)
        ex.submit(Command(Mode.EXPORT, 2000, None, 'p', at(600)))
        ex.tick(S(50), at(0))
        ex.submit(Command(Mode.FREEZE_CHARGE, None, None, 'p', at(600)))
        self.assertEqual(ex.tick(S(50), at(1))['ems_mode'], 1)

    def test_env(self):
        base = {'CONTROL_MODE': 'on', 'CONTROL_CHARGE_CURRENT_A': '19', 'CONTROL_DISCHARGE_CURRENT_A': '19',
                'CONTROL_MIN_SOC': '10'}
        cfg = control.config_from_env(base)
        self.assertEqual((cfg.transition_guard_s, cfg.transition_via, cfg.transition_floor_offset), (0, 'charge', 0))
        cfg = control.config_from_env({**base, 'CONTROL_TRANSITION_GUARD_S': '20', 'CONTROL_TRANSITION_VIA': 'export',
                                       'CONTROL_TRANSITION_FLOOR_OFFSET': '5'})
        self.assertEqual((cfg.transition_guard_s, cfg.transition_via, cfg.transition_floor_offset), (20, 'export', 5))
        with self.assertRaises(ValueError):
            control.config_from_env({**base, 'CONTROL_TRANSITION_VIA': 'auto'})


class FloorOverrideTest(unittest.TestCase):
    def test_make_from_form_values(self):
        fo = control.make_floor_override('6', '', '30', NOW)
        self.assertEqual(fo, control.FloorOverride(6, None, NOW + timedelta(minutes=30)))

    def test_make_rejections(self):
        for args in (('', '', '30'), ('101', '', '30'), ('6', '', '0'), ('6', '', '721'), ('x', '', '30'),
                     ('6', '-1', '30')):
            with self.assertRaises(control.CommandError, msg=args):
                control.make_floor_override(*args, NOW)

    def test_parse_json_and_empty_clears(self):
        fo = control.parse_floor_override(b'{"min_soc": 9, "reserve": 9, "duration_min": 60}', NOW)
        self.assertEqual(fo, control.FloorOverride(9, 9, NOW + timedelta(minutes=60)))
        self.assertIsNone(control.parse_floor_override(b'', NOW))
        self.assertIsNone(control.parse_floor_override(b'  ', NOW))
        for bad in (b'nope', b'[1]', b'{"duration_min": 60}', b'{"min_soc": 5}', b'{"min_soc": true, "duration_min": 5}',
                    b'{"min_soc": "5", "duration_min": 5}'):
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

    def test_snapshot_fields(self):
        ex = control.Executor(CFG)
        ex.set_reserve(12)
        self.assertEqual(ex.snapshot(at(0))['effective_min_soc'], 14)
        ex.set_floor_override(control.FloorOverride(6, None, at(60)))
        ex.tick(S(50), at(0))
        snap = ex.snapshot(at(0))
        self.assertEqual(snap['floor_override'], {'min_soc': 6, 'reserve': None, 'until': at(60).isoformat()})
        self.assertEqual((snap['effective_min_soc'], snap['effective_reserve_soc'], snap['reserve_soc']), (6, 12, 12))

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

    def test_planner_reserve_change_keeps_a_latch_held_by_the_override_reserve(self):
        ex = control.Executor(CFG)
        ex.set_reserve(25)
        ex.set_floor_override(control.FloorOverride(None, 20, at(600)))
        for t in range(3):
            ex.tick(S(20), at(t))  # the freeze floor needs MIN_FLOOR_SAMPLES readings
        self.assertEqual(ex.tick(S(20), at(31))['battery_discharge_depth'], 20)
        self.assertEqual(ex.snapshot(at(31))['reason'], 'reserve')
        ex.set_reserve(30)  # effective reserve still 20
        self.assertEqual(ex.tick(S(20), at(32))['battery_discharge_depth'], 20)
        self.assertEqual(ex.snapshot(at(32))['reason'], 'reserve')

    def test_freeze_charge_floor_uses_effective_minimum(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(6, None, at(600)))
        ex.submit(Command(Mode.FREEZE_CHARGE, None, None, 'p', at(300)))
        for t in range(4):
            depth = ex.tick(S(8), at(t))['battery_discharge_depth']
        self.assertEqual(depth, 8)  # max(6, 8), not max(14, 8)

    def test_freeze_export_floor_follows_a_minimum_change(self):
        ex = control.Executor(CFG)
        ex.submit(Command(Mode.FREEZE_EXPORT, None, None, 'p', at(300)))
        self.assertEqual(ex.tick(S(40), at(0))['battery_discharge_depth'], 14)
        ex.set_floor_override(control.FloorOverride(6, None, at(600)))
        self.assertEqual(ex.tick(S(40), at(1))['battery_discharge_depth'], 6)

    def test_ending_below_the_normal_minimum_holds_at_the_soc(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(6, None, at(60)))
        for t in range(4):
            ex.tick(S(8), at(t))
        self.assertEqual(ex.tick(S(8), at(61))['battery_discharge_depth'], 8)  # not 14 above the SoC
        self.assertEqual(ex.snapshot(at(61))['effective_min_soc'], 8)
        for t in range(62, 100):
            depth = ex.tick(S(14), at(t))['battery_discharge_depth']
        self.assertEqual(depth, 14)

    def test_cleared_with_soc_below_the_override_minimum_holds_at_the_soc(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(9, None, at(600)))
        for t in range(4):
            ex.tick(S(7), at(t))  # SoC below the override minimum (e.g. after off-grid)
        ex.clear_floor_override()
        self.assertEqual(ex.tick(S(7), at(5))['battery_discharge_depth'], 7)  # never above the SoC

    def _in_restore_tail(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(6, None, at(60)))
        for t in range(4):
            ex.tick(S(8), at(t))
        self.assertEqual(ex.tick(S(8), at(61))['battery_discharge_depth'], 8)
        return ex

    def test_reserve_only_override_keeps_the_restore_floor(self):
        ex = self._in_restore_tail()
        ex.set_floor_override(control.FloorOverride(None, 5, at(600)))
        self.assertEqual(ex.tick(S(8), at(62))['battery_discharge_depth'], 8)

    def test_restore_floor_survives_a_restart(self):
        saved = self._in_restore_tail().persistent_state()
        ex = control.Executor(CFG)
        ex.restore(saved, at(62))
        for t in range(62, 66):
            self.assertEqual(ex.tick(S(8), at(t))['battery_discharge_depth'], 8)

    def test_override_that_expired_while_down_holds_at_the_soc(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(6, None, at(60)))
        saved = ex.persistent_state()
        fresh = control.Executor(CFG)
        self.assertEqual(fresh.restore(saved, at(100)), [])
        self.assertEqual(fresh.tick(S(8), at(100))['battery_discharge_depth'], 6)  # the last floor until SoC is known
        for t in range(101, 104):
            depth = fresh.tick(S(8), at(t))['battery_discharge_depth']
        self.assertEqual(depth, 8)
        normal = control.Executor(CFG)
        normal.restore(saved, at(100))
        for t in range(100, 104):
            depth = normal.tick(S(50), at(t))['battery_discharge_depth']
        self.assertEqual(depth, 14)

    def test_persistence_round_trip_and_stale_skipped(self):
        ex = control.Executor(CFG)
        ex.set_floor_override(control.FloorOverride(6, 6, at(600)))
        saved = ex.persistent_state()
        fresh = control.Executor(CFG)
        self.assertEqual(fresh.restore(saved, at(10)), ['floors min_soc 6 reserve 6 until ' + at(600).isoformat()])
        self.assertEqual(fresh.effective_min_soc, 6)
        stale = control.Executor(CFG)
        self.assertEqual(stale.restore(saved, at(601)), [])
        self.assertIsNone(stale.floor_override)
        for t in range(601, 605):
            stale.tick(S(50), at(t))
        self.assertEqual(stale.effective_min_soc, 14)

    def test_restore_keeps_a_live_override_and_skips_a_malformed_entry(self):
        live = control.Executor(CFG)
        live.set_floor_override(control.FloorOverride(9, None, at(60)))
        self.assertEqual(live.restore({'floors': control.floor_to_dict(control.FloorOverride(6, 6, at(600)))}, at(1)), [])
        self.assertEqual(live.effective_min_soc, 9)
        ex = control.Executor(CFG)
        cmd = Command(Mode.FREEZE_EXPORT, None, None, 'p', at(300))
        restored = ex.restore({'command': control.command_to_dict(cmd), 'floors': {'bad': 1}}, at(1))
        self.assertEqual(len(restored), 1)
        self.assertEqual(ex.effective_min_soc, 14)


class FloorWarningsTest(unittest.TestCase):
    def test_reserve_below_min_soc_warning(self):
        self.assertEqual(control.compute_warnings({}, None, 9, None, min_soc=12),
                         ['reserve 9% is below the minimum SoC 12% (it has no effect)'])
        self.assertEqual(control.compute_warnings({}, None, 9, None, min_soc=9), [])

    def test_order(self):
        self.assertEqual(control.compute_warnings({}, None, 8, None, min_soc_hold=12, min_soc=12),
                         ['reserve 8% is below 9% (near the BMS floor, SoC is unreliable there)',
                          'reserve 8% is below the minimum SoC 12% (it has no effect)',
                          'discharge may stay blocked until SoC reaches 17% (the inverter resumes 5 points '
                          'above its minimum SoC after a freeze)'])


def B(soc, battery_mode):
    return control.Sample(soc=soc, battery_mode=battery_mode)


class ExecutorDischargeKickTest(unittest.TestCase):
    def _blocked(self):
        ex = control.Executor(CFG)  # normal minimum 14
        ex.tick(B(16, 1), at(0))
        return ex

    def test_lowered_minimum_kicks_until_discharging(self):
        ex = self._blocked()
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        self.assertEqual(ex.tick(B(16, 1), at(1))['battery_discharge_depth'], 0)
        self.assertTrue(ex.snapshot(at(1))['discharge_kick'])
        self.assertEqual(ex.tick(B(16, 2), at(20))['battery_discharge_depth'], 9)
        self.assertFalse(ex.snapshot(at(20))['discharge_kick'])

    def test_kick_gives_up_after_two_minutes(self):
        ex = self._blocked()
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        ex.tick(B(16, 1), at(1))
        self.assertEqual(ex.tick(B(16, 1), at(122))['battery_discharge_depth'], 9)

    def test_no_kick_when_already_discharging_or_soc_clear_of_the_margin_or_mode_unknown(self):
        for sample in (B(16, 2), B(40, 1), B(8, 1), B(16, None), B(16, 3)):
            ex = control.Executor(CFG)
            ex.tick(sample, at(0))
            ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
            self.assertEqual(ex.tick(sample, at(1))['battery_discharge_depth'], 9, sample)

    def test_no_kick_outside_auto_but_on_the_first_auto_tick_within_two_minutes(self):
        ex = self._blocked()
        ex.submit(Command(Mode.CHARGE, 2000, None, 'p', at(5)))
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        self.assertEqual(ex.tick(B(16, 1), at(1))['battery_discharge_depth'], 9)
        self.assertEqual(ex.tick(B(16, 1), at(6))['battery_discharge_depth'], 0)  # command expired: auto

    def test_armed_kick_lapses_after_two_minutes(self):
        ex = self._blocked()
        ex.submit(Command(Mode.CHARGE, 2000, None, 'p', at(200)))
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        ex.tick(B(16, 1), at(1))
        ex.submit(Command(Mode.AUTO, None, None, 'p'))
        self.assertEqual(ex.tick(B(16, 1), at(130))['battery_discharge_depth'], 9)

    def test_no_kick_off_grid(self):
        ex = self._blocked()
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        sample = control.Sample(soc=16, off_grid=True, battery_mode=1)
        ex.tick(sample, at(1))
        self.assertFalse(ex.snapshot(at(1))['discharge_kick'])

    def test_same_values_resent_does_not_kick_again(self):
        ex = self._blocked()
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        ex.tick(B(16, 2), at(1))
        ex.set_floor_override(control.FloorOverride(9, None, at(3700)))
        self.assertEqual(ex.tick(B(16, 1), at(2))['battery_discharge_depth'], 9)

    def test_raising_the_minimum_ends_a_running_kick(self):
        ex = self._blocked()
        ex.set_floor_override(control.FloorOverride(9, None, at(3600)))
        self.assertEqual(ex.tick(B(16, 1), at(1))['battery_discharge_depth'], 0)
        ex.clear_floor_override()
        self.assertEqual(ex.tick(B(16, 1), at(2))['battery_discharge_depth'], 14)
        self.assertFalse(ex.snapshot(at(2))['discharge_kick'])

    def test_restored_override_does_not_kick(self):
        ex = control.Executor(CFG)
        ex.restore({'floors': control.floor_to_dict(control.FloorOverride(9, None, at(600)))}, at(0))
        self.assertEqual(ex.tick(B(16, 1), at(0))['battery_discharge_depth'], 9)
        self.assertEqual(ex.tick(B(16, 1), at(1))['battery_discharge_depth'], 9)

    def test_battery_mode_from_runtime(self):
        self.assertEqual(control.Sample.from_runtime({'battery_mode': 2}).battery_mode, 2)
        self.assertIsNone(control.Sample.from_runtime({}).battery_mode)
