import asyncio
import concurrent.futures
import contextlib
import io
import json
import logging
import logging.handlers
import os
import re
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta
from enum import Enum
from typing import Optional, Any, Mapping, Tuple
from zoneinfo import ZoneInfo

import aiosqlite
import dotenv
import flask
import goodwe
import matplotlib
from flask import request
from goodwe.sensor import EcoModeV2

import bms_poller
import bms_storage
import control
import control_runtime
import eco_encoder
import export_price
import forecast
import forecast_history
import history
import mqtt_bridge
import pv_forecast_payload
import runtime_raw
import settlement
import shadow_scan_guard
import storage
import tariff_engine
from announcer import MessageAnnouncer
from error_logging import install_uncaught_exception_logging
from forecast_prefetch import ForecastPrefetchThread
from rce import parse_date, plot_rce, setup_plot_style, get_rce_15min
from rce_prefetch import RcePrefetchThread
from sensors import SELECTED_SENSORS, CalculatedValuesEvaluator, sensor_columns, db_row

dotenv.load_dotenv()
INVERTER_IP = os.environ.get('INVERTER_IP')
assert INVERTER_IP, "INVERTER_IP environment variable is not set, copy .env.example to .env and set it"
APP_PORT = int(os.environ.get('APP_PORT', 5000))
# Backup output above this is treated as real usage rather than CT-crosstalk
# noise (see docs/superpowers/notes/2026-09-08-backup-threshold-investigation.md -
# a flat constant for now, pending the adaptive-threshold formula explored
# there).
# Replies take 90-300 ms (by size), so a lost packet is noticed after
# 0.6 s instead of 1 s; a reply slower than that is still accepted, since
# the forked goodwe keeps the socket open across retries. Each retry waits
# longer (0.6, 0.9, 1.35, then 1.8 s), so 5 retries give up after ~8 s -
# longer than the loss bursts seen on the Wi-Fi link (a few s), short
# enough that a dead link doesn't stall the 1 Hz loop (and control writes)
# for minutes before reconnecting.
INVERTER_TIMEOUT_S = 0.6
INVERTER_RETRIES = 5
BACKUP_ACTIVE_THRESHOLD_W = float(os.environ.get('BACKUP_ACTIVE_THRESHOLD_W', 35))
MQTT_HOST = os.environ.get('MQTT_HOST') or None
MQTT_PORT = int(os.environ.get('MQTT_PORT', 1883))
MQTT_USERNAME = os.environ.get('MQTT_USERNAME')
MQTT_PASSWORD = os.environ.get('MQTT_PASSWORD')
MQTT_TOPIC_PREFIX = os.environ.get('MQTT_TOPIC_PREFIX', 'goodwe')
# Optional Pylontech BMS poller (read through its SolarMan logger) - None
# unless BMS_LOGGER_HOST and BMS_LOGGER_SERIAL are set; see bms_poller.py.
# Set by _load_bms_config() in main(), after logging is configured, so its
# "disabled" / invalid-config lines reach manager.log.
BMS_CONFIG: Optional[bms_poller.BmsConfig] = None
TARIFF_IMPORT_CONFIG = os.environ.get('TARIFF_IMPORT_CONFIG')
RCE_EXPORT_GRANULARITY = os.environ.get('RCE_EXPORT_GRANULARITY', '15min')
RCE_EXPORT_NEGATIVE_PRICES = os.environ.get('RCE_EXPORT_NEGATIVE_PRICES', 'zero')
# Net investment for the /stats payback line, zl (0 hides it); dated extra
# investments as 'YYYY-MM-DD:amount', e.g. '29300,2026-12-08:8000'.
try:
    INVESTMENT_NET_PLN = settlement.parse_investments(os.environ.get('INVESTMENT_NET_PLN'))
except ValueError as e:
    logging.getLogger(__name__).warning(f"Ignoring INVESTMENT_NET_PLN: {e}")
    INVESTMENT_NET_PLN = []
# Invalid CONTROL_* values fail startup on purpose - better than silently
# running without the control the user configured.
CONTROL_CONFIG = control.config_from_env(os.environ)
# Today's control write count (control_runtime), next to data.db, so the
# CONTROL_MAX_WRITES_PER_DAY warning keeps counting across restarts.
CONTROL_WRITES_PATH = 'control_writes.json'
# The active control command and dashboard override, so a restart keeps them
# until they expire instead of dropping to auto until Predbat's next call.
CONTROL_STATE_PATH = 'control_state.json'
# Shadow scan off while off-grid, previous value back after an on-grid
# cooldown - independent of CONTROL_MODE. Invalid values fail startup.
SHADOW_SCAN_GUARD_CONFIG = shadow_scan_guard.config_from_env(os.environ)
# Whether the guard is holding shadow scan off and what to restore, so a
# restart mid-outage still puts it back.
SHADOW_SCAN_GUARD_STATE_PATH = 'shadow_scan_guard.json'
WARSAW_TZ = ZoneInfo('Europe/Warsaw')
# manager.log rotation: normal DEBUG output is ~50KB/day, so this keeps
# months of history while capping disk use at ~60MB even if something
# starts spamming the log.
LOG_MAX_BYTES = 10 * 1024 * 1024
LOG_BACKUP_COUNT = 5

# https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events/Using_server-sent_events#event_stream_format
# https://gist.github.com/werediver/4358735?permalink_comment_id=3421708

logger = logging.getLogger(__name__)
announcer = MessageAnnouncer()
dry_run = False

EVERY_DAY = 0b1111111
EVERY_DAY_STR = 'all'


@contextlib.contextmanager
def _data_db_connection():
    """A short-lived, synchronous connection to data.db, always closed on
    the way out - every route/helper here that isn't using the shared
    aiosqlite connection needs exactly this (connect, use, close), which
    was previously duplicated as its own try/finally at each call site.
    Note this only closes the connection, unlike sqlite3.Connection's own
    `with conn:` context manager, which manages the transaction (commit/
    rollback) but doesn't close anything.
    """
    conn = sqlite3.connect(storage.DATA_DB_PATH)
    try:
        yield conn
    finally:
        conn.close()


@contextlib.contextmanager
def _forecast_history_connection():
    """Short-lived, synchronous connection to forecast_history.db, same
    connect/use/close shape as _data_db_connection - see that function's
    docstring."""
    conn = forecast_history.init_db()
    try:
        yield conn
    finally:
        conn.close()


class AsyncioThread(threading.Thread):
    _asyncio_loop: Optional[asyncio.AbstractEventLoop] = None
    _inverter: Optional[goodwe.Inverter] = None
    _db_conn: Optional[aiosqlite.Connection] = None
    # Raw running-data block capture (runtime_raw.py); None while off.
    _raw_capture: Optional[runtime_raw.RawBlockCapture] = None
    _raw_conn: Optional[aiosqlite.Connection] = None
    _should_stop = threading.Event()
    _calculated_values_evaluator = CalculatedValuesEvaluator()
    # Safety valve for the hour-rollover backfill retry loop (see
    # _get_inverter_data): normally a pending hour verifies within a retry
    # or two, but if it never can (e.g. a whole hour got silently skipped -
    # its own next-hour proof-bucket then never exists either), retrying
    # every ~1s forever would be an unbounded cost for a gap that was never
    # going to be recoverable anyway. ~5 minutes at the loop's ~1s cadence
    # is generous - past that, give up and move on instead of spinning.
    _PENDING_BACKFILL_RETRY_LIMIT = 300
    # A failed price publish otherwise only gets retried at the next
    # natural trigger point (startup, or the next midnight rollover) -
    # up to 24h of Predbat silently planning against a stale/empty
    # retained payload with no signal anything is wrong. These track
    # when to retry sooner instead; None means no retry is pending.
    _export_price_retry_due_at: Optional[float] = None
    _import_price_retry_due_at: Optional[float] = None
    _PRICE_PUBLISH_RETRY_INTERVAL_SECONDS = 300

    def __init__(self,
                 group=None,
                 target=None,
                 name=None,
                 args=(),
                 kwargs=None,
                 *,
                 daemon=None,
                 inverter_address: str) -> None:
        super().__init__(group, target, name if name is not None else 'AsyncioThread', args, kwargs, daemon=daemon)
        self._inverter_address = inverter_address

    def run(self):
        loop = asyncio.new_event_loop()
        self._asyncio_loop = loop
        asyncio.set_event_loop(loop)
        try:
            self._create_loop_tasks(loop)
            loop.run_forever()
        finally:
            self._drain_and_close_loop(loop)
            logger.info("Finished the asyncio loop")

    def _create_loop_tasks(self, loop) -> None:
        if dry_run:
            return
        loop.create_task(self._get_inverter_data_with_retry())
        if BMS_CONFIG is not None:
            loop.create_task(self._run_bms_poller(BMS_CONFIG))

    async def _run_bms_poller(self, config: bms_poller.BmsConfig) -> None:
        """Runs until the loop shuts down (cancelled by _drain_and_close_loop).
        Any failure here stays here - the BMS is optional, the inverter poll
        on the same loop is not."""
        try:
            conn = await bms_storage.init_db_async()
        except Exception as e:
            logger.error(f'BMS poller disabled: cannot open {bms_storage.BMS_DB_PATH}: {e!r}')
            return
        logger.info(f'BMS poller started ({config.host}:{config.port}, every {config.poll_seconds} s)')
        try:
            await bms_poller.BmsPoller(config, _bms_sample_handler(conn)).run()
        finally:
            await conn.close()

    @property
    def loop(self):
        return self._asyncio_loop

    @property
    def inverter(self):
        return self._inverter

    def run_coroutine_threadsafe(self, coro) -> concurrent.futures.Future:
        """Run a coroutine from another thread in the asyncio loop and return a Future"""
        loop = self._asyncio_loop
        if loop is None:
            raise RuntimeError('The asyncio loop is not running')
        return asyncio.run_coroutine_threadsafe(coro, loop)

    def finish(self):
        """Called from another thread to finish and stop the asyncio loop"""
        logger.info("Finishing asyncio loop...")
        self._should_stop.set()
        loop = self._asyncio_loop
        if loop is None:
            return
        try:
            offline_future = asyncio.run_coroutine_threadsafe(mqtt.publish_offline_and_disconnect(), loop)
            offline_future.result(timeout=5)
        except Exception as e:
            logger.warning(f"Could not publish MQTT offline status cleanly: {e}")
        try:
            stop_future = asyncio.run_coroutine_threadsafe(self._stop_event_loop(), loop)
            stop_future.result(timeout=5)
        except concurrent.futures.TimeoutError:
            logger.warning("Timed out while requesting asyncio loop stop")
        except RuntimeError:
            # Loop is already closed or closing.
            return
        logger.info("Waiting for the asyncio loop finish result...")
        self.join(timeout=30)
        if self.is_alive():
            logger.warning("Asyncio thread did not stop within timeout")

    @staticmethod
    async def _stop_event_loop():
        asyncio.get_running_loop().stop()

    @staticmethod
    def _drain_and_close_loop(loop: asyncio.AbstractEventLoop):
        logger.info("Waiting for the asyncio tasks to finish...")
        pending = asyncio.all_tasks(loop)
        if pending:
            for task in pending:
                task.cancel()
            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        loop.run_until_complete(loop.shutdown_asyncgens())
        loop.run_until_complete(loop.shutdown_default_executor())
        logger.info("Stopping and closing the asyncio loop")
        loop.close()

    async def _get_inverter_data_with_retry(self):
        while True:
            try:
                if self._should_stop.is_set():
                    logger.info("Stopping the inverter communication routine")
                    return
                await self._get_inverter_data()
                logger.info("Finished the inverter communication routine")
                return
            except Exception as e:
                self._inverter = None
                logger.error(f'Error in the inverter communication routine: {e}')
                await asyncio.sleep(5)

    async def _get_inverter_data(self):
        logger.info(f'Connecting to {self._inverter_address}')
        self._inverter = await goodwe.connect(self._inverter_address, family='ET', timeout=INVERTER_TIMEOUT_S,
                                              retries=INVERTER_RETRIES)
        logger.info(f'Connected to the inverter')
        if control_runtime_instance is not None:
            control_runtime_instance.attach(self._inverter)
        self._db_conn = await storage.init_db_async(storage.DATA_DB_PATH, sensor_columns())
        await self._start_raw_capture()
        try:
            await mqtt.connect()
        except Exception as e:
            # MQTT being down must never stop inverter polling - this
            # method's caller (_get_inverter_data_with_retry) wraps the
            # whole method in a broad retry-on-any-exception loop meant for
            # INVERTER connection failures; letting an unreachable MQTT
            # broker's exception propagate through that same path would
            # needlessly tear down and retry the entire inverter connection
            # just because MQTT was down. mqtt_bridge.connect() deliberately
            # doesn't catch its own __aenter__() failure (it surfaces
            # failures to its caller by design), so main.py is responsible
            # for handling that here.
            logger.warning(f"Could not connect to MQTT broker: {e}")
        try:
            await self._seed_hour_start_baseline()
            await self._seed_day_start_baseline()
            if mqtt.enabled:
                await self._publish_export_prices_safely()
                self._publish_import_prices_safely()
                try:
                    _publish_pv_forecast()
                except Exception as e:
                    # Same rationale as the export-price/tariff blocks
                    # above - a missing/malformed forecast_history.db
                    # snapshot must not propagate into the inverter
                    # retry loop.
                    logger.warning(f"Could not publish PV forecast: {e}")
            await self._backfill_hourly_summary()
            current_hour_start, _ = storage.current_hour_bounds(datetime.now())
            current_day_start, _ = storage.current_day_bounds(datetime.now())
            pending_backfill_retries = 0
            while True:
                read_start = time.monotonic()
                inverter_runtime = await self._inverter.read_runtime_data()
                read_done = time.monotonic()
                server_received_at = time.time()
                sensors_data = {sid: (None if (v := inverter_runtime.get(sid)) is None else str(v)) for sid in SELECTED_SENSORS}
                sensors_data_with_calculated = sensors_data | self._calculated_values_evaluator.calculate_values(sensors_data)
                await storage.insert_sample_async(self._db_conn, db_row(sensors_data_with_calculated))
                await self._store_raw_block(sensors_data['timestamp'])
                # Freshness/lag fields for the UI only - deliberately not
                # persisted (would need a schema/migration change), just
                # attached to the SSE payload. `_read_duration_seconds` isolates
                # how long the inverter itself took to answer (the wifi link
                # to it is the likely culprit for slow updates), separately
                # from `_server_received_at`, which the client uses to measure
                # its own delivery/render lag on top of that.
                announce_payload = sensors_data_with_calculated | {
                    '_read_duration_seconds': round(read_done - read_start, 3),
                    '_server_received_at': server_received_at,
                }
                if control_runtime_instance is not None and control_runtime_instance.last_state is not None:
                    # Previous iteration's state - running the control step
                    # before announcing would delay every SSE update by its
                    # register reads.
                    announce_payload['_control'] = control_runtime_instance.last_state
                announcer.announce(json.dumps(announce_payload))
                new_hour_start, _ = storage.current_hour_bounds(datetime.now())
                if new_hour_start != current_hour_start:
                    current_hour_start, pending_backfill_retries = await self._advance_hour_or_retry_backfill(
                        current_hour_start, new_hour_start, pending_backfill_retries)
                if mqtt.enabled:
                    try:
                        # Bounds how long a half-open broker socket can
                        # stall this 1Hz polling loop - aiomqtt's own
                        # publish timeout defaults to 10s, which would
                        # otherwise silently become this loop's de facto
                        # per-iteration bound. A TimeoutError here isn't a
                        # real inverter failure, so it must be caught
                        # rather than left to propagate into
                        # _get_inverter_data_with_retry's broad retry loop.
                        await asyncio.wait_for(mqtt.publish_telemetry(sensors_data_with_calculated), timeout=5)
                    except Exception as e:
                        logger.warning(f"Could not publish telemetry: {e}")
                if control_runtime_instance is not None:
                    await control_runtime_instance.step(inverter_runtime)
                if shadow_scan_guard_instance is not None:
                    await shadow_scan_guard_instance.step(self._inverter, control.is_off_grid(inverter_runtime))
                new_day_start, _ = storage.current_day_bounds(datetime.now())
                if new_day_start != current_day_start:
                    current_day_start = new_day_start
                    if mqtt.enabled:
                        await self._publish_export_prices_safely()
                        self._publish_import_prices_safely()
                if mqtt.enabled:
                    now_monotonic = time.monotonic()
                    if (self._export_price_retry_due_at is not None
                            and now_monotonic >= self._export_price_retry_due_at):
                        await self._publish_export_prices_safely()
                    if (self._import_price_retry_due_at is not None
                            and now_monotonic >= self._import_price_retry_due_at):
                        self._publish_import_prices_safely()
                await asyncio.sleep(1)
                if self._should_stop.is_set():
                    logger.info("Stopping the inverter communication routine")
                    return
        finally:
            await self._db_conn.close()
            if self._raw_conn is not None:
                await self._raw_conn.close()
                self._raw_conn = None

    async def _start_raw_capture(self) -> None:
        """Wraps the (new) inverter connection for runtime_raw.py. Any failure
        only turns the capture off: it must never stop inverter polling (this
        runs inside _get_inverter_data_with_retry's reconnect loop)."""
        self._raw_capture = None
        if not runtime_raw.enabled():
            return
        try:
            capture = runtime_raw.RawBlockCapture()
            if capture.attach(self._inverter):
                if self._raw_conn is None:
                    self._raw_conn = await runtime_raw.init_db_async()
                self._raw_capture = capture
                logger.info("Raw runtime block capture on (runtime_raw.db)")
        except Exception as e:
            logger.warning(f"Raw runtime capture off: {e}")
            self._raw_capture = None

    async def _store_raw_block(self, timestamp: str) -> None:
        if self._raw_capture is None or self._raw_conn is None:
            return
        block = self._raw_capture.take()
        if block is None:
            return
        try:
            await runtime_raw.insert_async(self._raw_conn, storage.parse_timestamp_epoch(timestamp), block)
        except Exception as e:
            logger.warning(f"Could not store the raw runtime block: {e}")

    async def _publish_export_prices_safely(self) -> None:
        """A locked rce_prices.db (RcePrefetchThread writing concurrently)
        or a malformed cached period must never bounce the inverter
        connection - this whole method is wrapped by
        _get_inverter_data_with_retry's broad retry-on-any-exception
        loop, which is meant for INVERTER failures, not price-publish
        problems. On failure, schedules a retry sooner than the next
        natural trigger (day rollover) - see _PRICE_PUBLISH_RETRY_INTERVAL_SECONDS."""
        try:
            await mqtt.publish_export_prices(export_price.build_export_price_payload(
                datetime.now().date(), WARSAW_TZ, RCE_EXPORT_GRANULARITY, RCE_EXPORT_NEGATIVE_PRICES))
            self._export_price_retry_due_at = None
        except Exception as e:
            logger.warning(f"Could not publish export prices: {e}")
            self._export_price_retry_due_at = time.monotonic() + self._PRICE_PUBLISH_RETRY_INTERVAL_SECONDS

    def _publish_import_prices_safely(self) -> None:
        """Same rationale as _publish_export_prices_safely - a bad
        TARIFF_IMPORT_CONFIG (missing file, malformed/incomplete YAML)
        must never bounce the inverter connection, and a failure gets a
        sooner retry than the next natural trigger."""
        if not TARIFF_IMPORT_CONFIG:
            return
        try:
            _publish_import_prices()
            self._import_price_retry_due_at = None
        except Exception as e:
            logger.warning(f"Could not publish import prices from TARIFF_IMPORT_CONFIG: {e}")
            self._import_price_retry_due_at = time.monotonic() + self._PRICE_PUBLISH_RETRY_INTERVAL_SECONDS

    async def _seed_hour_start_baseline(self):
        hour_start_epoch, hour_end_epoch = storage.current_hour_bounds(datetime.now())
        baseline = await storage.get_current_hour_start_sample_async(self._db_conn, hour_start_epoch, hour_end_epoch)
        self._calculated_values_evaluator.seed_hour_start(baseline)

    async def _seed_day_start_baseline(self):
        day_start_epoch, day_end_epoch = storage.current_day_bounds(datetime.now())
        baseline = await storage.get_current_hour_start_sample_async(self._db_conn, day_start_epoch, day_end_epoch)
        self._calculated_values_evaluator.seed_day_start(baseline)

    @staticmethod
    async def _backfill_hourly_summary(verify_hour_start: Optional[int] = None) -> bool:
        """Derives any newly-completed hourly_summary rows from
        inverter_history. Runs on a plain sqlite3 connection (not the shared
        aiosqlite one) via a worker thread, since storage.backfill_hourly_summary
        is synchronous and issues several queries per hour - a short-lived
        connection here avoids sharing sqlite3's not-thread-safe-by-default
        connection object with the asyncio loop's own aiosqlite connection.

        If verify_hour_start is given, returns whether that specific hour has
        a hourly_summary row now (whether this call just inserted it or it
        was already there beforehand) - used by the polling loop to know
        whether an hour-rollover's backfill attempt actually succeeded, since
        it can legitimately find nothing to do yet (see the loop's comment).
        Without verify_hour_start, always returns True.
        """
        def _run():
            with _data_db_connection() as conn:
                backfilled = storage.backfill_hourly_summary(conn)
                if backfilled:
                    _update_settlement(conn)
                if verify_hour_start is None:
                    return backfilled, True
                row = conn.execute("SELECT 1 FROM hourly_summary WHERE hour_start = ?", (verify_hour_start,)).fetchone()
                return backfilled, row is not None

        backfilled, verified = await asyncio.to_thread(_run)
        if backfilled:
            logger.info(f"Backfilled {backfilled} hourly_summary row(s)")
        return verified

    async def _advance_hour_or_retry_backfill(self, current_hour_start: int, new_hour_start: int, pending_retries: int) -> tuple:
        """Called once per polling-loop iteration where the wall clock has
        rolled past current_hour_start. Returns the (current_hour_start,
        pending_retries) the loop should carry into its next iteration.

        current_hour_start's hour can be backfilled once inverter_history
        has a sample in the new hour, proving the old one is complete. On
        the very first iteration after the boundary that proof doesn't
        always exist yet: the sample inserted a few lines up in the caller
        can still belong to the *old* hour (insert happens a moment before
        the hour check), so backfill_hourly_summary correctly finds nothing
        to do. In that case current_hour_start is deliberately *not*
        adopted as new_hour_start, so the caller keeps calling this again
        on every following iteration (a couple of seconds) instead of only
        retrying at the *next* hour's rollover, up to an hour later, which
        is what an unconditional update used to do.

        pending_retries caps that retrying: if current_hour_start's hour can
        never be proven complete (e.g. it was itself silently skipped
        entirely - a single read_runtime_data() stall spanning more than an
        hour - so it can never gain its own proof-bucket), retrying forever
        would be an unbounded cost for a gap that was never recoverable
        anyway. Past _PENDING_BACKFILL_RETRY_LIMIT retries, give up and
        move on instead of spinning.
        """
        if await self._backfill_hourly_summary(verify_hour_start=current_hour_start):
            return new_hour_start, 0
        pending_retries += 1
        if pending_retries >= self._PENDING_BACKFILL_RETRY_LIMIT:
            logger.warning(
                f"Giving up waiting for hour {current_hour_start} to become "
                f"backfillable after {pending_retries} retries - moving on"
            )
            return new_hour_start, 0
        return current_hour_start, pending_retries

    def ensure_inverter_ready(self):
        if self._asyncio_loop is None:
            raise RuntimeError('The asyncio loop is not running')
        while self._inverter is None:
            logger.warning("The inverter is not connected yet")
            time.sleep(1)


mqtt = mqtt_bridge.MqttBridge(host=MQTT_HOST, port=MQTT_PORT, username=MQTT_USERNAME,
                              password=MQTT_PASSWORD, topic_prefix=MQTT_TOPIC_PREFIX)


def _update_settlement(conn) -> None:
    """Recomputes today's and yesterday's daily_settlement rows (plus any
    older day still missing export prices) after new hourly_summary rows.
    Never raises: stats must not break the hourly backfill."""
    try:
        tariffs = settlement.tariff_history_from_env()
        if tariffs is None:
            return
        settlement.init_table(conn)
        factor = settlement.pv_extra_load_factor_from_env()
        for day in settlement.days_needing_update(conn, datetime.now().date()):
            settlement.update_day(conn, day, tariffs, get_rce_15min, factor,
                                  settlement.battery_capacity_from_env())
    except Exception as e:
        logger.warning(f"Could not update daily settlement: {e}")


def _bms_sample_handler(conn):
    async def on_sample(sample: bms_poller.BmsSample) -> None:
        try:
            await bms_storage.insert_sample(conn, sample)
        except Exception as e:
            logger.warning(f'BMS sample not stored: {e!r}')
        payload = bms_poller.sample_to_payload(sample)
        await mqtt.publish_bms(payload)
        # Dashboard: sent once per sample (not with every 1 Hz update) and
        # replayed to browsers that connect in between.
        announcer.announce(json.dumps(payload), event='bms', sticky=True)
    return on_sample


control_runtime_instance: Optional[control_runtime.ControlRuntime] = None
if CONTROL_CONFIG is not None:
    control_runtime_instance = control_runtime.ControlRuntime(CONTROL_CONFIG, mqtt,
                                                                counter_path=CONTROL_WRITES_PATH,
                                                                state_path=CONTROL_STATE_PATH)
    mqtt.set_control_handler(control_runtime_instance.on_mqtt_message)

shadow_scan_guard_instance: Optional[shadow_scan_guard.ShadowScanGuard] = None
if SHADOW_SCAN_GUARD_CONFIG is not None:
    shadow_scan_guard_instance = shadow_scan_guard.ShadowScanGuard(SHADOW_SCAN_GUARD_CONFIG,
                                                                   state_path=SHADOW_SCAN_GUARD_STATE_PATH)


def _fire_and_forget(coro) -> None:
    """run_coroutine_threadsafe's Future is otherwise never inspected by
    these prefetch-thread callbacks (unlike the Flask-route call sites
    elsewhere in this file, which call .result() right away) - without a
    done-callback, an exception raised inside the coroutine (e.g. a
    genuine MqttBridge bug, not the broker-down case _publish already
    catches) would be silently swallowed instead of ever reaching a log."""
    future = asyncio_thread.run_coroutine_threadsafe(coro)
    future.add_done_callback(_log_fire_and_forget_exception)


def _log_fire_and_forget_exception(future: concurrent.futures.Future) -> None:
    exception = future.exception()
    if exception is not None:
        logger.error(f"Unhandled exception in a fire-and-forget MQTT publish: {exception}")


def _publish_export_prices():
    # In --dry-run, asyncio_thread's loop never starts _get_inverter_data
    # (see main.run()'s `if not dry_run`), so mqtt.connect() never runs -
    # without this guard, RcePrefetchThread's on_success callback would
    # still reach mqtt._publish's opportunistic-reconnect path and
    # attempt a real connection/publish to whatever broker is configured,
    # defeating the point of dry-run.
    if dry_run:
        return
    payload = export_price.build_export_price_payload(datetime.now().date(), WARSAW_TZ, RCE_EXPORT_GRANULARITY, RCE_EXPORT_NEGATIVE_PRICES)
    _fire_and_forget(mqtt.publish_export_prices(payload))


def _publish_import_prices():
    if not TARIFF_IMPORT_CONFIG:
        return
    config = tariff_engine.load_config(TARIFF_IMPORT_CONFIG)
    today = datetime.now().date()
    payload = {
        'raw_today': tariff_engine.bands_for_day(config, today, WARSAW_TZ),
        'raw_tomorrow': tariff_engine.bands_for_day(config, today + timedelta(days=1), WARSAW_TZ),
    }
    _fire_and_forget(mqtt.publish_import_prices(payload))


def _publish_pv_forecast():
    # Same dry-run guard as _publish_export_prices - this is also
    # ForecastPrefetchThread's on_solcast_updated callback, which starts
    # unconditionally regardless of dry_run.
    if dry_run:
        return
    # Reuses whatever ForecastPrefetchThread already just fetched and
    # stored (forecast_history.db) rather than calling Solcast again -
    # see MQTT_TOPICS.md's `forecast/pv` section. Predbat needs a 48h
    # horizon (today + tomorrow)
    # to plan around tonight's cheap-rate charge, and expects each half as
    # a separate detailedForecast-shaped list (pv_forecast_today /
    # pv_forecast_tomorrow), not one flat HH:MM map - see
    # pv_forecast_payload.build_detailed_forecast.
    today_date = datetime.now().date()
    tomorrow_date = today_date + timedelta(days=1)
    with _forecast_history_connection() as conn:
        today_periods = forecast_history.get_latest_merged(conn, 'solcast', today_date.strftime('%Y-%m-%d'))
        tomorrow_periods = forecast_history.get_latest_merged(conn, 'solcast', tomorrow_date.strftime('%Y-%m-%d'))
    payload = {
        'today': pv_forecast_payload.build_detailed_forecast(today_periods, today_date, WARSAW_TZ),
        'tomorrow': pv_forecast_payload.build_detailed_forecast(tomorrow_periods, tomorrow_date, WARSAW_TZ),
    }
    _fire_and_forget(mqtt.publish_pv_forecast(payload))


app = flask.Flask(__name__, static_url_path='/static')
asyncio_thread = AsyncioThread(inverter_address=INVERTER_IP, daemon=False)
rce_prefetch_thread = RcePrefetchThread(on_success=lambda target_date: _publish_export_prices())
forecast_prefetch_thread = ForecastPrefetchThread(on_solcast_updated=_publish_pv_forecast)


@app.route('/')
def serve_index():
    return flask.render_template('index.html', backup_active_threshold_w=BACKUP_ACTIVE_THRESHOLD_W)


class EcoMode(Enum):
    CHARGE = 'charge'
    DISCHARGE = 'discharge'


class EcoSlot:
    TIME_PATTERN = re.compile(r'(\d|[01]\d|2[0-3]):([0-5]\d)')

    def __init__(self, index: int, on_off: bool, start_time: str, end_time: str, days: int, mode: EcoMode, power: int):
        if not self.TIME_PATTERN.fullmatch(start_time):
            raise ValueError(f'Invalid start time: {start_time}')
        if not self.TIME_PATTERN.fullmatch(end_time):
            raise ValueError(f'Invalid end time: {end_time}')
        if not days & 0b1111111:
            raise ValueError(f'Invalid days: {days:08b}')
        self.index = index
        self.on_off = on_off
        self.start_time = start_time
        self.end_time = end_time
        self.days = days
        self.mode = mode
        self.power = power

    @staticmethod
    def from_goodwe_eco(index: int, gw_eco: EcoModeV2) -> 'EcoSlot':
        return EcoSlot(index,
                       gw_eco.on_off < 0,
                       f'{gw_eco.start_h:02}:{gw_eco.start_m:02}',
                       f'{gw_eco.end_h:02}:{gw_eco.end_m:02}',
                       gw_eco.day_bits,
                       EcoMode.DISCHARGE if gw_eco.power >= 0 else EcoMode.CHARGE,
                       abs(gw_eco.get_power()))

    def to_goodwe_eco(self) -> EcoModeV2:
        gw_eco = EcoModeV2(f'eco_mode_{self.index}', -1, 'eco_mode')
        gw_eco.start_h, gw_eco.start_m = map(int, self.start_time.split(':'))
        gw_eco.end_h, gw_eco.end_m = map(int, self.end_time.split(':'))
        gw_eco.on_off = -1 if self.on_off else 0
        gw_eco.day_bits = self.days
        gw_eco.soc = 100
        gw_eco.power = self.power if self.mode == EcoMode.DISCHARGE else -self.power
        gw_eco.month_bits = 0
        return gw_eco

    def is_charge(self) -> bool:
        return self.mode == EcoMode.CHARGE

    def is_discharge(self) -> bool:
        return self.mode == EcoMode.DISCHARGE

    def get_days(self) -> str:
        if self.days == EVERY_DAY:
            return EVERY_DAY_STR
        return f'0b{self.days:07b}'

    def __str__(self):
        return f"{self.index}: {'ON' if self.on_off else 'OFF'} {self.start_time}-{self.end_time} {self.mode} {self.power}% on {self.days}"

    @staticmethod
    def to_days_int(s: str) -> int:
        s = s.strip().lower()
        if s == EVERY_DAY_STR:
            return EVERY_DAY
        elif s.startswith('0b'):
            return int(s, 2)
        elif s.startswith('0x'):
            return int(s, 16)
        else:
            return int(s)


@app.get('/eco')
def get_eco():
    logger.debug('Serving the eco page')
    asyncio_thread.ensure_inverter_ready()
    eco_mode_future: concurrent.futures.Future = asyncio_thread.run_coroutine_threadsafe(read_eco_settings())
    logger.debug('Waiting for the response from the inverter')
    eco_configs: list[EcoModeV2] = eco_mode_future.result(timeout=60)
    return flask.render_template('eco.html',
                                 eco_slots=[EcoSlot.from_goodwe_eco(i, cfg) for i, cfg in
                                            enumerate(eco_configs, start=1)])



@app.post('/eco/<int:index>')
def update_eco(index: int):
    logger.debug('Updating eco settings')
    asyncio_thread.ensure_inverter_ready()
    slot = EcoSlot(index,
                   'on_off' in request.form,
                   request.form['start_time'],
                   request.form['end_time'],
                   EcoSlot.to_days_int(request.form['days']),
                   EcoMode(request.form['mode']),
                   int(request.form['power']))
    logger.info(f"Updating eco mode {index}: {slot}")
    write_future = asyncio_thread.run_coroutine_threadsafe(write_eco_setting(slot))
    write_future.result(timeout=60)
    return flask.redirect('/eco')


async def read_eco_settings():
    logger.info('Reading the eco settings')
    return await asyncio.gather(*[asyncio_thread.inverter.read_setting(f'eco_mode_{i}') for i in range(1, 5)])


async def write_eco_setting(setting: EcoSlot):
    gw_eco: EcoModeV2 = setting.to_goodwe_eco()
    logger.info(f"Writing eco mode {gw_eco.id_}: {gw_eco}")
    encoded_bytes = eco_encoder.encode_schedule(gw_eco)
    await asyncio_thread.inverter.write_setting(gw_eco.id_, encoded_bytes)


_SETTING_KEY_TO_TYPE = {
    'unbalanced_output': bool,
    'shadow_scan': bool,
    'grid_export': bool,
    'grid_export_limit': int,
    'battery_discharge_depth': int,
    'battery_discharge_depth_offline': int,
    'dod_holding': bool,
    'fast_charging': bool,
    'fast_charging_power': int,
    'fast_charging_soc': int,
}


async def read_inverter_settings() -> dict:
    logger.info('Reading inverter config')
    setting_keys = _SETTING_KEY_TO_TYPE.keys()
    setting_values = await asyncio.gather(*[asyncio_thread.inverter.read_setting(c) for c in setting_keys])
    return {k: v for k, v in zip(setting_keys, setting_values)}


async def write_inverter_setting(setting: str, value: Any):
    logger.info(f"Writing setting {setting} with '{value}'")
    await asyncio_thread.inverter.write_setting(setting, value)


@app.get('/config')
def get_config():
    logger.debug('Serving the config page')
    asyncio_thread.ensure_inverter_ready()
    settings_future: concurrent.futures.Future[dict] = asyncio_thread.run_coroutine_threadsafe(read_inverter_settings())
    logger.debug('Waiting for the response from the inverter')
    settings: dict[str, Any] = settings_future.result(timeout=60)
    logger.info(settings)
    return flask.render_template('config.html', settings=settings,
                                 control_state=control_runtime_instance.last_state if control_runtime_instance else None)


@app.post('/config/<setting>')
def update_config(setting: str):
    logger.debug(f'Updating setting: {setting}')
    asyncio_thread.ensure_inverter_ready()
    value_type = _SETTING_KEY_TO_TYPE.get(setting)
    if value_type is None:
        raise ValueError(f"Unsupported setting: {setting}")
    if value_type == bool:
        value = 1 if 'on_off' in request.form else 0
    elif value_type == int:
        value = int(request.form['value'])
    else:
        raise ValueError(f"Unknown setting type: {value_type}")
    write_future = asyncio_thread.run_coroutine_threadsafe(write_inverter_setting(setting, value))
    write_future.result(timeout=60)
    return flask.redirect('/config')


async def restart_inverter():
    logger.warning('Restarting the inverter (requested from the config page)')
    await asyncio_thread.inverter.restart()


@app.post('/inverter/restart')
def post_inverter_restart():
    asyncio_thread.ensure_inverter_ready()
    restart_future = asyncio_thread.run_coroutine_threadsafe(restart_inverter())
    restart_future.result(timeout=60)
    return flask.redirect('/config')


CONTROL_CALL_TIMEOUT_S = 10


async def _control_call(fn, *args):
    return fn(*args)


def _run_control_call(fn, *args):
    """Run fn on the asyncio loop; a timeout doesn't cancel it - the call
    may still land once the loop catches up."""
    try:
        asyncio_thread.run_coroutine_threadsafe(_control_call(fn, *args)).result(timeout=CONTROL_CALL_TIMEOUT_S)
    except concurrent.futures.TimeoutError:
        return flask.Response('Control loop busy - the change may still apply in a moment', status=504)
    return flask.redirect('/')


def _require_control():
    if control_runtime_instance is None:
        flask.abort(404)


@app.get('/control/state')
def get_control_state():
    _require_control()
    return flask.jsonify(control_runtime_instance.last_state or {})


@app.post('/control/override')
def set_control_override():
    _require_control()
    try:
        cmd = control.make_override(request.form.get('mode', ''), request.form.get('power_w'),
                                    request.form.get('target_soc'), request.form.get('duration_min'),
                                    datetime.now().astimezone())
    except (control.CommandError, ValueError) as e:
        return flask.Response(f'Invalid override: {e}', status=400)
    logger.info(f'Dashboard override: {cmd}')
    return _run_control_call(control_runtime_instance.set_override, cmd)


@app.post('/control/override/clear')
def clear_control_override():
    _require_control()
    logger.info('Dashboard override cleared')
    return _run_control_call(control_runtime_instance.clear_override)


@app.post('/control/floors')
def set_control_floors():
    _require_control()
    try:
        fo = control.make_floor_override(request.form.get('min_soc'), request.form.get('reserve'),
                                         request.form.get('duration_min'), datetime.now().astimezone())
    except control.CommandError as e:
        return flask.Response(f'Invalid floor override: {e}', status=400)
    return _run_control_call(control_runtime_instance.set_floor_override, fo)


@app.post('/control/floors/clear')
def clear_control_floors():
    _require_control()
    return _run_control_call(control_runtime_instance.clear_floor_override)


@app.get('/prices')
def get_prices():
    date_param = request.args.get('date', default='t')
    date = parse_date(date_param)
    date_yyyymmdd = date.strftime('%Y-%m-%d')
    logger.debug(f'Serving the RCE prices page for date: {date_yyyymmdd}')
    return flask.render_template('prices.html', date=date_yyyymmdd)


@app.get('/prices/rce.json')
def get_prices_json():
    date_param = request.args.get('date', default='t')
    date = parse_date(date_param)
    date_yyyymmdd = date.strftime('%Y-%m-%d')
    logger.debug(f'Serving RCE prices JSON for date: {date_yyyymmdd}')
    rce = get_rce_15min(date)
    return flask.jsonify({
        'date': date_yyyymmdd,
        'series': [{'time': time, 'price': price} for time, price in rce],
    })


@app.get('/prices/rce.png')
def get_prices_image():
    date_param = request.args.get('date', default='t')
    date = parse_date(date_param)
    date_yyyymmdd = date.strftime('%Y-%m-%d')
    logger.debug('Generating RCE prices images for date: {date_yyyymmdd}')
    rce = get_rce_15min(date)
    logger.debug(rce)
    fig = plot_rce(rce, date_yyyymmdd)
    output_io = io.BytesIO()
    fig.savefig(output_io, format='png')
    fig.clear()
    return flask.Response(output_io.getvalue(), mimetype='image/png')


def _read_forecast_payload(conn, source, date_yyyymmdd, fetched_at):
    """Reads a forecast payload for `source`/`date_yyyymmdd`: the merged
    "latest" view (forecast_history.get_latest_merged) if `fetched_at` is
    None, else that exact snapshot (gaps included). Falls back to a live
    Meteosource fetch - the only source that can answer an arbitrary date
    on demand, see forecast_prefetch.py's docstring and the design spec
    section 7 - when there's nothing in history yet for that date, and
    persists the result so future reads for that date hit history too.
    """
    if fetched_at is not None:
        return forecast_history.get_snapshot(conn, source, date_yyyymmdd, fetched_at) or {}
    payload = forecast_history.get_latest_merged(conn, source, date_yyyymmdd)
    if not payload and source == 'meteosource':
        payload = forecast.fetch_pv_production_forecast_combined_hourly_kwh(date_yyyymmdd)
        forecast_history.write_snapshot(conn, source, date_yyyymmdd, payload)
    return payload


def _solcast_daily_totals(periods_dict):
    """periods_dict: {"HH:MM": {"c10":.., "c50":.., "c90":..}}. Returns
    (c10_total, c50_total, c90_total) day sums, rounded to 1 decimal to
    match the existing summary line's precision."""
    c10 = sum(v['c10'] for v in periods_dict.values())
    c50 = sum(v['c50'] for v in periods_dict.values())
    c90 = sum(v['c90'] for v in periods_dict.values())
    return round(c10, 1), round(c50, 1), round(c90, 1)


def _accuracy_delta_pct(forecast_total, actual_total):
    """Δ = round((forecast_total - actual_total) / actual_total * 100),
    signed - positive means the forecast overestimated, negative means it
    underestimated. None if actual_total is falsy (0 or None) - a real
    zero-production day (e.g. total snow cover) can't be divided into, and
    get_forecast() already only passes a real actual_total when one is
    computable (see its own gating logic)."""
    if not actual_total:
        return None
    return round((forecast_total - actual_total) / actual_total * 100)


def _build_forecast_summary(meteosource_total, solcast_totals, actual_total):
    r"""meteosource_total: day-total Meteosource kWh. solcast_totals:
    (c10_total, c50_total, c90_total) tuple, or None if Solcast has no data
    for this date. actual_total: day-total real Actual kWh if the accuracy
    delta is computable for this date (a fully elapsed past day with all 24
    hours recorded - see get_forecast's gating), else None to omit deltas
    entirely. Returns the summary string - one line if Solcast has no data,
    two `\n`-joined lines otherwise; forecast.html renders it with CSS
    `white-space: pre-line` so the `\n` becomes a real line break without
    needing `| safe` + `<br>`.
    """
    meteosource_line = f"Meteosource: {meteosource_total} kWh"
    meteosource_delta = _accuracy_delta_pct(meteosource_total, actual_total)
    if meteosource_delta is not None:
        meteosource_line += f" (Δ {meteosource_delta:+d}% vs actual)"
    lines = [meteosource_line]

    if solcast_totals is not None:
        c10_total, c50_total, c90_total = solcast_totals
        solcast_line = f"Solcast: {c50_total} ({c10_total}-{c90_total}) kWh"
        solcast_delta = _accuracy_delta_pct(c50_total, actual_total)
        if solcast_delta is not None:
            solcast_line += f" (Δ {solcast_delta:+d}% vs actual)"
        lines.append(solcast_line)

    return "\n".join(lines)


@app.get('/forecast')
def get_forecast():
    date_param = request.args.get('date', default='t')
    date = parse_date(date_param)
    date_yyyymmdd = date.strftime('%Y-%m-%d')
    fetched_at = request.args.get('fetched_at', type=int)
    logger.debug(f"Fetching forecast for {date_yyyymmdd} (fetched_at={fetched_at})")

    with _forecast_history_connection() as conn:
        meteosource = _read_forecast_payload(conn, 'meteosource', date_yyyymmdd, fetched_at)
        solcast_periods = _read_forecast_payload(conn, 'solcast', date_yyyymmdd, fetched_at)

    meteosource_total = round(sum(meteosource.values()), 1)
    solcast_totals = _solcast_daily_totals(solcast_periods) if solcast_periods else None

    # Accuracy delta only for a fully elapsed past date with complete
    # telemetry - see this plan's Global Constraints and spec §3's
    # amendment for why (a partial/incomplete actual total would make the
    # delta misleading, not informative). Also only for the merged "Latest"
    # view (fetched_at is None): a specific historical snapshot may only
    # cover part of the day (Solcast/Meteosource fetches are forward-looking),
    # so its forecast total is itself partial and comparing it to the full-day
    # actual total would be just as misleading.
    is_past_date = date_yyyymmdd < datetime.now().strftime('%Y-%m-%d')
    actual_by_hour = _get_actual_hourly_pv_kwh(date_yyyymmdd) if is_past_date else {}
    actual_total = (
        round(sum(actual_by_hour.values()), 1)
        if fetched_at is None and is_past_date and len(actual_by_hour) == 24
        else None
    )

    summary = _build_forecast_summary(meteosource_total, solcast_totals, actual_total)
    return flask.render_template('forecast.html', date=date_yyyymmdd, fetched_at=fetched_at, summary=summary)


def _get_actual_hourly_pv_kwh(date_yyyymmdd):
    """Actual measured PV production per hour for `date_yyyymmdd`, read from
    the inverter's own hourly_summary table (pv_kwh column) - the only
    figure reliable enough to compare against the forecast, since telemetry
    doesn't track production per string/orientation. Returns {'HH:00': kwh}
    for hours that have a recorded sample; hours with no data yet (e.g.
    later today, or a future date) are simply absent from the dict.
    Queried fresh on every call (unlike the scraped forecast) since it's a
    cheap local SQLite read and the data changes hour to hour.
    """
    day = datetime.strptime(date_yyyymmdd, '%Y-%m-%d').date()
    start_epoch, end_epoch = history.date_range_to_epoch(day, day)
    try:
        with _data_db_connection() as conn:
            rows, _ = history.fetch_hourly_rows(conn, start_epoch, end_epoch, limit=24, offset=0)
    except sqlite3.Error as e:
        # Optional/supplementary data - e.g. a fresh checkout (--dry-run,
        # never connected to the inverter) has no hourly_summary table yet.
        # Fail soft: the forecast chart itself doesn't depend on this.
        logger.warning(f"Couldn't read actual hourly PV production for {date_yyyymmdd}: {e}")
        return {}
    return {row['hour_start'][-5:]: row['pv_kwh'] for row in rows if row['pv_kwh'] is not None}


def _get_actual_pv_kwh_so_far_this_hour(now):
    """Live, partial-hour counterpart to _get_actual_hourly_pv_kwh: how much
    the currently in-progress hour has produced so far (not yet a full
    hour's worth, unlike hourly_summary's completed-hour rows). None if
    unavailable (fresh DB, no samples yet this hour, etc.) - fails soft for
    the same reasons _get_actual_hourly_pv_kwh does.
    """
    hour_start_epoch, _ = storage.current_hour_bounds(now)
    try:
        with _data_db_connection() as conn:
            value = storage.get_pv_kwh_so_far(conn, hour_start_epoch, int(now.timestamp()))
    except sqlite3.Error as e:
        logger.warning(f"Couldn't read this hour's partial PV production: {e}")
        return None
    return round(value, 2) if value is not None else None


@app.get('/forecast/hourly.json')
def get_forecast_hourly_json():
    date_param = request.args.get('date', default='t')
    date = parse_date(date_param)
    date_yyyymmdd = date.strftime('%Y-%m-%d')
    fetched_at = request.args.get('fetched_at', type=int)
    logger.debug(f"Fetching hourly forecast JSON for {date_yyyymmdd} (fetched_at={fetched_at})")

    now = datetime.now()
    is_past_date = date_yyyymmdd < now.strftime('%Y-%m-%d')

    with _forecast_history_connection() as conn:
        meteosource = _read_forecast_payload(conn, 'meteosource', date_yyyymmdd, fetched_at)
        solcast_periods = _read_forecast_payload(conn, 'solcast', date_yyyymmdd, fetched_at)
        # Solcast's estimated_actuals is only ever meaningful for a fully
        # elapsed past day (see
        # https://github.com/piomar123/goodwe_manager/pull/26 for the
        # design rationale - the design spec doc itself was removed from
        # the tree, but is still visible in that PR's history) - skip the
        # read entirely for today/future dates rather than showing an
        # estimate of an estimate next to the real Actual line.
        #
        # Unlike meteosource/solcast, a selected fetched_at is not an
        # exact-match lookup here: actuals are fetched once/day and don't
        # change once measured, so pinning them to the exact selected
        # fetched_at would only produce a spurious "unavailable" gap for
        # any viewing time earlier in the day than that day's once-daily
        # actuals fetch. Instead, show whatever's freshest from that
        # fetched_at's calendar day onward (forecast_history.get_merged_since).
        if not is_past_date:
            solcast_actuals_periods = {}
        elif fetched_at is None:
            solcast_actuals_periods = forecast_history.get_latest_merged(conn, 'solcast_actuals', date_yyyymmdd)
        else:
            since = datetime.fromtimestamp(fetched_at).replace(hour=0, minute=0, second=0, microsecond=0)
            solcast_actuals_periods = forecast_history.get_merged_since(
                conn, 'solcast_actuals', date_yyyymmdd, int(since.timestamp()))
        fetch_times = forecast_history.get_fetch_times(conn, date_yyyymmdd)

    actual_by_hour = _get_actual_hourly_pv_kwh(date_yyyymmdd)
    is_today = date_yyyymmdd == now.strftime('%Y-%m-%d')
    current_hour = now.strftime('%H:00') if is_today else None
    partial_kwh = _get_actual_pv_kwh_so_far_this_hour(now) if is_today else None

    return flask.jsonify({
        'meteosource': {
            'available': bool(meteosource),
            'hours': [{'time': t, 'kwh': kwh} for t, kwh in sorted(meteosource.items())],
        },
        'solcast': {
            'available': bool(solcast_periods),
            'periods': [{'time': t, **v} for t, v in sorted(solcast_periods.items())],
        },
        'solcast_actuals': {
            'available': bool(solcast_actuals_periods),
            'periods': [{'time': t, 'kwh': kwh} for t, kwh in sorted(solcast_actuals_periods.items())],
        },
        'actual': {
            'hours': [{'time': t, 'kwh': kwh} for t, kwh in sorted(actual_by_hour.items())],
            'current_hour': current_hour,
            'current_hour_actual_partial_kwh': partial_kwh,
        },
        'fetch_times': fetch_times,
        'selected_fetched_at': fetched_at,
    })


@app.get('/stats')
def get_stats_page():
    with _data_db_connection() as conn:
        settlement.init_table(conn)
        months = settlement.monthly(conn)
        month = request.args.get('month') or (months[-1]['period'] if months else datetime.now().strftime('%Y-%m'))
        days = settlement.daily(conn, month)
        cumulative = settlement.cumulative(conn)
    today = datetime.now().date()
    payback = settlement.payback(cumulative, INVESTMENT_NET_PLN, today)
    for row in months:
        row['expected_days'] = settlement.expected_days(row['period'], today, cumulative[0][0] if cumulative else None)
    for row in days:
        row['expected_days'] = 1
    years = {}
    for row in months:
        year = years.setdefault(row['period'][:4], {'period': row['period'][:4]})
        for key, value in row.items():
            if key != 'period' and value is not None:
                year[key] = year.get(key, 0) + value
    return flask.render_template('stats.html', months=months, years=list(years.values()), days=days,
                                 month=month, payback=payback,
                                 cumulative=[{'day': d, 'savings': s} for d, s in cumulative])


@app.get('/stats/daily.csv')
def get_stats_csv():
    """All daily_settlement rows as CSV, for a spreadsheet next to the bills."""
    with _data_db_connection() as conn:
        settlement.init_table(conn)
        cursor = conn.execute("SELECT * FROM daily_settlement ORDER BY day")
        names = [d[0] for d in cursor.description]
        lines = [','.join(names)] + [','.join('' if v is None else str(v) for v in row) for row in cursor]
    return flask.Response('\n'.join(lines) + '\n', mimetype='text/csv',
                          headers={'Content-Disposition': 'attachment; filename=daily_settlement.csv'})


@app.get('/history')
def get_history_page():
    default_start, default_end = history.default_date_range(datetime.now().date())
    start_date = history.parse_date_or_default(request.args.get('start'), default_start)
    end_date = history.parse_date_or_default(request.args.get('end'), default_end)
    start_time = history.parse_time_or_default(request.args.get('start_time'), None)
    end_time = history.parse_time_or_default(request.args.get('end_time'), None)
    return flask.render_template(
        'history.html',
        raw_columns=history.RAW_COLUMNS,
        default_raw_columns=history.DEFAULT_RAW_COLUMNS,
        default_start=start_date.strftime('%Y-%m-%d'),
        default_end=end_date.strftime('%Y-%m-%d'),
        default_start_time=start_time.strftime('%H:%M') if start_time else '',
        default_end_time=end_time.strftime('%H:%M') if end_time else '',
    )


def _parse_history_range_params():
    default_start, default_end = history.default_date_range(datetime.now().date())
    start_date = history.parse_date_or_default(request.args.get('start'), default_start)
    end_date = history.parse_date_or_default(request.args.get('end'), default_end)
    # start_time/end_time are optional (only the raw-samples tab's UI sends
    # them - hourly_summary is already bucketed at hour granularity, so
    # narrowing it further by time-of-day wouldn't mean anything extra) -
    # a missing or unparseable value falls back to None, which preserves
    # date_range_to_epoch()'s original whole-day behavior
    start_time = history.parse_time_or_default(request.args.get('start_time'), None)
    end_time = history.parse_time_or_default(request.args.get('end_time'), None)
    start_epoch, end_epoch = history.date_range_to_epoch(start_date, end_date, start_time, end_time)
    limit = history.resolve_limit(request.args.get('limit'))
    offset = history.resolve_offset(request.args.get('offset'))
    return start_date, end_date, start_time, end_time, start_epoch, end_epoch, limit, offset


@app.get('/history/inverter.json')
def get_history_inverter_json():
    start_date, end_date, start_time, end_time, start_epoch, end_epoch, limit, offset = _parse_history_range_params()
    columns_param = request.args.get('columns')
    requested_columns = columns_param.split(',') if columns_param else None
    columns = history.resolve_raw_columns(requested_columns)
    with _data_db_connection() as conn:
        rows, has_more = history.fetch_inverter_rows(conn, columns, start_epoch, end_epoch, limit, offset)
    return flask.jsonify({
        'start': start_date.strftime('%Y-%m-%d'),
        'end': end_date.strftime('%Y-%m-%d'),
        'start_time': start_time.strftime('%H:%M') if start_time else None,
        'end_time': end_time.strftime('%H:%M') if end_time else None,
        'columns': columns,
        'limit': limit,
        'offset': offset,
        'rows': rows,
        'has_more': has_more,
    })


@app.get('/history/hourly.json')
def get_history_hourly_json():
    start_date, end_date, _start_time, _end_time, start_epoch, end_epoch, limit, offset = _parse_history_range_params()
    with _data_db_connection() as conn:
        rows, has_more = history.fetch_hourly_rows(conn, start_epoch, end_epoch, limit, offset)
    return flask.jsonify({
        'start': start_date.strftime('%Y-%m-%d'),
        'end': end_date.strftime('%Y-%m-%d'),
        'columns': list(history.HOURLY_COLUMNS),
        'limit': limit,
        'offset': offset,
        'rows': rows,
        'has_more': has_more,
    })


@app.get('/listen')
def listen():
    def stream_messages(remote_addr):
        messages = announcer.listen()  # returns a queue.Queue
        try:
            while True:
                msg = messages.get()  # blocks until a new message arrives
                if msg is None:
                    break
                yield str(msg)
        finally:
            logger.info(f'Listener disconnected {remote_addr}')
            announcer.unsubscribe(messages)

    return flask.Response(stream_messages(flask.request.remote_addr), mimetype='text/event-stream')


def configure_logging(log_path: str = 'manager.log') -> None:
    file_handler = logging.handlers.RotatingFileHandler(
        log_path, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUP_COUNT)
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(logging.INFO)
    logging.basicConfig(level=logging.DEBUG,
                        format='%(asctime)s - %(name)s - %(threadName)s - %(levelname)s - %(message)s',
                        handlers=[file_handler, console_handler],
                        force=True)
    logging.getLogger('goodwe.protocol').setLevel(logging.INFO)
    # aiosqlite logs two DEBUG lines per DB operation - ~350MB/day of noise
    logging.getLogger('aiosqlite').setLevel(logging.INFO)
    # pysolarmanv5 dumps every V5 frame at DEBUG - ~3MB/day with the BMS poller
    logging.getLogger('pysolarmanv5').setLevel(logging.INFO)


def _load_bms_config() -> None:
    global BMS_CONFIG
    BMS_CONFIG = bms_poller.load_bms_config(os.environ)


def main():
    global dry_run
    setup_plot_style()
    matplotlib.use('agg')
    configure_logging()
    install_uncaught_exception_logging(logger)
    if CONTROL_CONFIG is not None:
        # Logged here, not at import - logging isn't configured until now.
        logger.info(f'Battery control enabled in {CONTROL_CONFIG.mode} mode')
    if SHADOW_SCAN_GUARD_CONFIG is not None:
        logger.info(f'Off-grid shadow scan guard enabled, '
                    f'cooldown {SHADOW_SCAN_GUARD_CONFIG.cooldown.total_seconds() / 60:g} min')
    _load_bms_config()
    if len(sys.argv) > 1 and sys.argv[1] == '--dry-run':
        logger.warning("Running in dry-run mode without inverter connection")
        dry_run = True

    asyncio_thread.start()
    rce_prefetch_thread.start()
    forecast_prefetch_thread.start()
    # atexit.register(stop_threads)
    try:
        # threaded=True is Flask's own default (Flask.run() sets it via
        # options.setdefault before handing off to Werkzeug, whose raw
        # run_simple() defaults to False) - passed explicitly here so a
        # long-lived /listen SSE connection can never be mistaken for the
        # reason other requests stall behind it.
        app.run('0.0.0.0', port=APP_PORT, debug=True, use_reloader=False, threaded=True)
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received, shutting down")
    finally:
        logger.info("Finishing the application...")
        asyncio_thread.finish()
        rce_prefetch_thread.finish()
        forecast_prefetch_thread.finish()
        logger.info("Finished all threads")


if __name__ == '__main__':
    main()
