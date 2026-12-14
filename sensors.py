"""
Sensor domain definitions shared by main.py, storage.py, and the CSV
migration script. Deliberately has no import-time side effects (no env var
requirements) so it can be imported safely from tests and utility scripts.
"""
from typing import Any, Mapping, Optional

SELECTED_SENSORS = [
    'timestamp',
    'ppv',
    'ppv1',
    'ppv2',
    'vpv1',
    'vpv2',
    'ipv1',
    'ipv2',
    'pv1_mode_label',
    'pv2_mode_label',
    'function_bit',
    'bus_voltage',
    'nbus_voltage',
    'operation_mode',
    'pgrid',
    'pgrid2',
    'pgrid3',
    'vgrid',
    'igrid',
    'fgrid',
    'vgrid2',
    'igrid2',
    'fgrid2',
    'vgrid3',
    'igrid3',
    'fgrid3',
    'meter_freq',
    'grid_mode',
    'grid_mode_label',
    'grid_in_out',
    'grid_in_out_label',
    'total_inverter_power',
    'active_power',
    'reactive_power',
    'apparent_power',
    'load_mode1',
    'load_mode2',
    'load_mode3',
    'load_p1',
    'load_p2',
    'load_p3',
    'load_ptotal',
    'house_consumption',
    'active_power1',
    'active_power2',
    'active_power3',
    'active_power_total',
    'reactive_power_total',
    'meter_active_power1',
    'meter_active_power2',
    'meter_active_power3',
    'meter_active_power_total',
    'meter_reactive_power1',
    'meter_reactive_power2',
    'meter_reactive_power3',
    'meter_reactive_power_total',
    'meter_apparent_power1',
    'meter_apparent_power2',
    'meter_apparent_power3',
    'meter_apparent_power_total',
    'meter_power_factor1',
    'meter_power_factor2',
    'meter_power_factor3',
    'meter_power_factor',
    'meter_type',
    'backup_p1',
    'backup_p2',
    'backup_p3',
    'backup_ptotal',
    'backup_v1',
    'backup_v2',
    'backup_v3',
    'backup_i1',
    'backup_i2',
    'backup_i3',
    'backup_f1',
    'backup_f2',
    'backup_f3',
    'ups_load',
    'temperature_air',
    'temperature',
    'vbattery1',
    'ibattery1',
    'pbattery1',
    'battery_mode',
    'battery_mode_label',
    'battery_temperature',
    'battery_soc',
    'battery_charge_limit',
    'battery_discharge_limit',
    'battery_error',
    'battery_warning',
    # Raw BMS alarm/warning words behind the two labels above (37006/37012,
    # 37010/37013), kept so an alarm can be checked even where the label
    # table has no name for a bit (goodwe < v0.4.10-piomar.3 also dropped
    # the low word when decoding the labels).
    'battery_error_l',
    'battery_error_h',
    'battery_warning_l',
    'battery_warning_h',
    'warning_code',
    'diagnose_result_label',
    'error_codes',
    'errors',
    'e_total',
    'e_total_exp',
    'e_total_imp',
    'e_day',
    'e_day_exp',
    'e_day_imp',
    'e_load_total',
    'e_load_day',
    'meter_e_total_exp',
    'meter_e_total_imp',
    'e_bat_charge_total',
    'e_bat_charge_day',
    'e_bat_discharge_total',
    'e_bat_discharge_day',
    'work_mode',
    'work_mode_label',
    'rssi',
]

# Today-only counters that are only useful transiently (e.g. published in
# MQTT telemetry for Home Assistant to track "today so far") - not worth a
# lifetime of rows in data.db, since they reset to 0 every midnight and
# _estimate_battery_efficiency.py-style historical analysis already prefers
# the lifetime counters. `e_day` (PV, also daily-reset) is deliberately NOT
# in this set despite looking like it belongs here: it's load-bearing for
# _estimate_battery_efficiency.py's pv_ac measurement (its input counter,
# with a midnight-rollover guard built specifically for it) - dropping it
# would silently break inverter_loss estimation.
_EPHEMERAL_ONLY_SENSORS = {
    'e_day_exp',
    'e_day_imp',
    'e_load_day',
    'e_bat_charge_day',
    'e_bat_discharge_day',
}

# The subset of SELECTED_SENSORS actually persisted to data.db - see
# _EPHEMERAL_ONLY_SENSORS above for what's excluded and why.
DB_SENSORS = [name for name in SELECTED_SENSORS if name not in _EPHEMERAL_ONLY_SENSORS]

# Columns whose values are text labels/codes, not continuous numeric
# measurements. Everything else in SELECTED_SENSORS is stored as REAL.
TEXT_SENSOR_COLUMNS = {
    'timestamp',
    'pv1_mode_label',
    'pv2_mode_label',
    'grid_mode_label',
    'grid_in_out_label',
    'battery_mode_label',
    'diagnose_result_label',
    'work_mode_label',
    'error_codes',
    'errors',
}

CALCULATED_VALUE_HEADERS = [
    '_hour_start_timestamp',
    '_hourly_meter_export',
    '_hourly_meter_import',
    '_hourly_load',
    '_day_start_timestamp',
    '_daily_meter_export',
    '_daily_meter_import',
    '_daily_load',
]
TEXT_CALCULATED_COLUMNS = {'_hour_start_timestamp', '_day_start_timestamp'}


def sensor_columns() -> list:
    """Ordered (column_name, sql_type) pairs for the inverter_history table,
    in the same order as DB_SENSORS + CalculatedValuesEvaluator.headers().
    """
    columns = []
    for name in DB_SENSORS:
        columns.append((name, 'TEXT' if name in TEXT_SENSOR_COLUMNS else 'REAL'))
    for name in CALCULATED_VALUE_HEADERS:
        columns.append((name, 'TEXT' if name in TEXT_CALCULATED_COLUMNS else 'REAL'))
    return columns


def db_row(sensors_data_with_calculated: Mapping[str, Any]) -> dict:
    """Narrows a full sensors_data_with_calculated dict (SELECTED_SENSORS +
    calculated fields, as published in MQTT telemetry/SSE) down to just the
    columns actually persisted in data.db (DB_SENSORS + calculated fields) -
    see DB_SENSORS for what's excluded and why."""
    return {name: sensors_data_with_calculated[name] for name in DB_SENSORS + CALCULATED_VALUE_HEADERS}


class CalculatedValuesEvaluator:
    def __init__(self):
        self._hour_start_sensors = None
        self._day_start_sensors = None

    def calculate_values(self, sensors_data: Mapping[str, Any]) -> dict:
        if self._hour_start_sensors is None or sensors_data['timestamp'][:13] != self._hour_start_sensors['timestamp'][
                                                                                 :13]:
            self._hour_start_sensors = sensors_data
        if self._day_start_sensors is None or sensors_data['timestamp'][:10] != self._day_start_sensors['timestamp'][:10]:
            self._day_start_sensors = sensors_data
        calculated_values = {
            '_hour_start_timestamp': self._hour_start_sensors['timestamp'],
            '_hourly_meter_export': f"{float(sensors_data['meter_e_total_exp']) - float(self._hour_start_sensors['meter_e_total_exp']):.2f}",
            '_hourly_meter_import': f"{float(sensors_data['meter_e_total_imp']) - float(self._hour_start_sensors['meter_e_total_imp']):.2f}",
            '_hourly_load': f"{float(sensors_data['e_load_total']) - float(self._hour_start_sensors['e_load_total']):.1f}",
            '_day_start_timestamp': self._day_start_sensors['timestamp'],
            '_daily_meter_export': f"{float(sensors_data['meter_e_total_exp']) - float(self._day_start_sensors['meter_e_total_exp']):.2f}",
            '_daily_meter_import': f"{float(sensors_data['meter_e_total_imp']) - float(self._day_start_sensors['meter_e_total_imp']):.2f}",
            '_daily_load': f"{float(sensors_data['e_load_total']) - float(self._day_start_sensors['e_load_total']):.1f}",
        }
        self._verify_header(calculated_values)
        return calculated_values

    def seed_hour_start(self, sensors_data: Optional[Mapping[str, Any]]) -> None:
        """Restores the hour-start baseline from a previously stored sample
        (see storage.get_current_hour_start_sample*), typically called once
        at startup. Passing None leaves the evaluator in its cold-start
        state, where the next incoming sample becomes the new baseline -
        the correct behavior when no sample exists for the current hour
        yet (empty DB, or the last sample predates the current hour).
        """
        self._hour_start_sensors = dict(sensors_data) if sensors_data is not None else None

    def seed_day_start(self, sensors_data: Optional[Mapping[str, Any]]) -> None:
        """Same restore-from-a-prior-sample role as seed_hour_start, but
        for the midnight-anchored daily baseline - see that method's
        docstring."""
        self._day_start_sensors = dict(sensors_data) if sensors_data is not None else None

    @staticmethod
    def headers():
        return CALCULATED_VALUE_HEADERS

    def _verify_header(self, calculated_values):
        for header, key in zip(self.headers(), calculated_values.keys()):
            if header != key:
                raise AssertionError(f"Implementation error: headers do not correspond to set keys: {key} != {header}, "
                                     f"{self.headers()} != {calculated_values.keys()}")
