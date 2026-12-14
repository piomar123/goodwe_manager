"""
tests/test_mqtt_bridge.py
MqttBridge is tested against a FakeMqttClient rather than a real broker -
it records every publish call (topic, payload, retain) so tests can
assert on exact topic names and retain flags without any network I/O.
"""
import asyncio
import json
import unittest

import mqtt_bridge


class FakeMessage:
    def __init__(self, topic, payload):
        self.topic = topic
        self.payload = payload


class FakeMqttClient:
    def __init__(self):
        self.published = []
        self.connected = False
        self.disconnected = False
        self.aenter_count = 0
        self.subscribed = []
        self._inbox = None

    @property
    def inbox(self):
        # Created lazily inside the running loop - asyncio.Queue() at
        # construction time fails on Python < 3.10 (no current event loop).
        if self._inbox is None:
            self._inbox = asyncio.Queue()
        return self._inbox

    async def __aenter__(self):
        self.connected = True
        self.aenter_count += 1
        return self

    async def __aexit__(self, *exc_info):
        self.disconnected = True

    async def publish(self, topic, payload, retain=False):
        self.published.append((topic, payload, retain))

    async def subscribe(self, topic, qos=0):
        self.subscribed.append((topic, qos))

    @property
    def messages(self):
        return self._iterate()

    async def _iterate(self):
        while True:
            item = await self.inbox.get()
            if isinstance(item, Exception):
                raise item
            yield item


class MqttBridgeDisabledTest(unittest.TestCase):
    def test_disabled_when_no_host_given(self):
        bridge = mqtt_bridge.MqttBridge(host=None)
        self.assertFalse(bridge.enabled)

    def test_publish_is_a_no_op_when_disabled(self):
        bridge = mqtt_bridge.MqttBridge(host=None)
        asyncio.run(bridge.connect())
        asyncio.run(bridge.publish_telemetry({'ppv': '100'}))  # must not raise


class FailingAenterMqttClient:
    """Simulates a client whose connection attempt fails inside __aenter__
    (e.g. an invalid host/port) - used to verify that MqttBridge.connect()
    doesn't leave self._client pointing at a client that never actually
    connected, which would make every later publish_* call think it's
    connected and log a spurious "not currently connected" warning per
    call instead of quietly no-op'ing via the `self._client is None` check."""
    async def __aenter__(self):
        raise ValueError("Invalid host.")

    async def __aexit__(self, *exc_info):
        pass

    async def publish(self, topic, payload, retain=False):
        raise AssertionError("publish should never be called on a client that failed to connect")


class MqttBridgeFailedConnectTest(unittest.TestCase):
    def setUp(self):
        self.bridge = mqtt_bridge.MqttBridge(host='localhost', client_factory=lambda **kwargs: FailingAenterMqttClient())

    def test_connect_raises_but_leaves_client_none(self):
        with self.assertRaises(ValueError):
            asyncio.run(self.bridge.connect())
        self.assertIsNone(self.bridge._client)

    def test_publish_after_failed_connect_is_a_silent_no_op(self):
        with self.assertRaises(ValueError):
            asyncio.run(self.bridge.connect())
        asyncio.run(self.bridge.publish_telemetry({'ppv': '100'}))  # must not raise, and must not touch the failed client


class MqttBridgeEnabledTest(unittest.TestCase):
    def setUp(self):
        self.fake_client = FakeMqttClient()
        self.captured_factory_kwargs = {}

        def capturing_client_factory(**kwargs):
            self.captured_factory_kwargs.update(kwargs)
            return self.fake_client

        self.bridge = mqtt_bridge.MqttBridge(host='localhost', port=1884,
                                             username='u', password='p',
                                             topic_prefix='goodwe',
                                             client_factory=capturing_client_factory)

    def test_connect_passes_host_port_credentials_and_will_to_client_factory(self):
        asyncio.run(self.bridge.connect())

        self.assertEqual(self.captured_factory_kwargs['hostname'], 'localhost')
        self.assertEqual(self.captured_factory_kwargs['port'], 1884)
        self.assertEqual(self.captured_factory_kwargs['username'], 'u')
        self.assertEqual(self.captured_factory_kwargs['password'], 'p')

        will = self.captured_factory_kwargs['will']
        self.assertEqual(will.topic, 'goodwe/bridge/status')
        self.assertEqual(will.payload, 'offline')
        self.assertTrue(will.retain)

    def test_connect_publishes_online_status_retained(self):
        asyncio.run(self.bridge.connect())

        self.assertTrue(self.fake_client.connected)
        self.assertIn(('goodwe/bridge/status', 'online', True), self.fake_client.published)

    def test_publish_offline_and_disconnect_publishes_offline_status_retained(self):
        asyncio.run(self.bridge.connect())
        asyncio.run(self.bridge.publish_offline_and_disconnect())

        self.assertIn(('goodwe/bridge/status', 'offline', True), self.fake_client.published)
        self.assertTrue(self.fake_client.disconnected)

    def test_publish_telemetry_is_not_retained(self):
        asyncio.run(self.bridge.connect())
        asyncio.run(self.bridge.publish_telemetry({'ppv': '100'}))

        topic, payload, retain = self.fake_client.published[-1]
        self.assertEqual(topic, 'goodwe/telemetry')
        self.assertEqual(json.loads(payload), {'ppv': '100'})
        self.assertFalse(retain)


    def test_publish_bms_is_not_retained_and_keeps_numbers(self):
        asyncio.run(self.bridge.connect())
        asyncio.run(self.bridge.publish_bms({'soh': 97, 'cell_temp_max': 27.2, 'cell_mv': [3276, 3275]}))

        topic, payload, retain = self.fake_client.published[-1]
        self.assertEqual(topic, 'goodwe/bms')
        self.assertFalse(retain)
        self.assertEqual(json.loads(payload), {'soh': 97, 'cell_temp_max': 27.2, 'cell_mv': [3276, 3275]})
    def test_publish_export_prices_is_retained(self):
        asyncio.run(self.bridge.connect())
        asyncio.run(self.bridge.publish_export_prices({'raw_today': [], 'raw_tomorrow': []}))

        topic, payload, retain = self.fake_client.published[-1]
        self.assertEqual(topic, 'goodwe/prices/export')
        self.assertTrue(retain)

    def test_publish_import_prices_is_retained(self):
        asyncio.run(self.bridge.connect())
        asyncio.run(self.bridge.publish_import_prices({'raw_today': [], 'raw_tomorrow': []}))

        topic, payload, retain = self.fake_client.published[-1]
        self.assertEqual(topic, 'goodwe/prices/import')
        self.assertTrue(retain)

    def test_publish_pv_forecast_is_retained(self):
        asyncio.run(self.bridge.connect())
        asyncio.run(self.bridge.publish_pv_forecast({'12:00': 1.5}))

        topic, payload, retain = self.fake_client.published[-1]
        self.assertEqual(topic, 'goodwe/forecast/pv')
        self.assertTrue(retain)

    def test_second_connect_when_already_connected_does_not_rebuild_client(self):
        # Regression test for a client leak: main.py's inverter polling
        # loop calls mqtt.connect() again on every inverter reconnect
        # (every 5s while the inverter is unreachable, which is normal
        # per this project's README). Before the idempotence guard, each
        # call built a brand-new client and __aenter__'d it without ever
        # __aexit__'ing the previous one, leaking a socket/thread per
        # reconnect. connect() should be a no-op once already connected.
        asyncio.run(self.bridge.connect())
        asyncio.run(self.bridge.connect())

        self.assertEqual(self.fake_client.aenter_count, 1)
        self.assertEqual(self.fake_client.published.count(('goodwe/bridge/status', 'online', True)), 1)

    def test_a_publish_failure_is_swallowed_not_raised(self):
        async def raising_publish(*args, **kwargs):
            raise ConnectionError("broker unreachable")
        self.fake_client.publish = raising_publish
        asyncio.run(self.bridge.connect())

        asyncio.run(self.bridge.publish_telemetry({'ppv': '100'}))  # must not raise

    def test_a_publish_failure_marks_the_client_as_disconnected(self):
        async def raising_publish(*args, **kwargs):
            raise ConnectionError("broker unreachable")
        self.fake_client.publish = raising_publish
        asyncio.run(self.bridge.connect())

        asyncio.run(self.bridge.publish_telemetry({'ppv': '100'}))

        self.assertIsNone(self.bridge._client)


class FakeClock:
    """Controllable clock injected as MqttBridge's now_fn, so reconnect
    rate-limiting tests can advance time without a real sleep."""
    def __init__(self, start: float = 0.0):
        self._now = start

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


class MqttBridgeReconnectTest(unittest.TestCase):
    def setUp(self):
        self.fake_client = FakeMqttClient()
        self.factory_call_count = 0

        def counting_client_factory(**kwargs):
            self.factory_call_count += 1
            return self.fake_client

        self.clock = FakeClock()
        self.bridge = mqtt_bridge.MqttBridge(
            host='localhost', client_factory=counting_client_factory,
            reconnect_interval_seconds=30.0, now_fn=self.clock,
        )

    def _break_publish(self):
        async def raising_publish(*args, **kwargs):
            raise ConnectionError("broker unreachable")
        self.fake_client.publish = raising_publish

    def _fix_publish(self):
        async def working_publish(topic, payload, retain=False):
            self.fake_client.published.append((topic, payload, retain))
        self.fake_client.publish = working_publish

    def test_publish_before_reconnect_interval_elapsed_does_not_reconnect(self):
        asyncio.run(self.bridge.connect())
        self.assertEqual(self.factory_call_count, 1)
        self._break_publish()
        asyncio.run(self.bridge.publish_telemetry({'ppv': '100'}))  # fails, client -> None

        self.clock.advance(10.0)  # less than the 30s reconnect_interval_seconds
        asyncio.run(self.bridge.publish_telemetry({'ppv': '100'}))

        self.assertEqual(self.factory_call_count, 1)  # no new client built
        self.assertIsNone(self.bridge._client)

    def test_publish_after_reconnect_interval_elapsed_reconnects_and_publish_succeeds(self):
        asyncio.run(self.bridge.connect())
        self.assertEqual(self.factory_call_count, 1)
        self._break_publish()
        asyncio.run(self.bridge.publish_telemetry({'ppv': '100'}))  # fails, client -> None

        self.clock.advance(31.0)  # past the 30s reconnect_interval_seconds
        self._fix_publish()
        asyncio.run(self.bridge.publish_telemetry({'ppv': '200'}))

        self.assertEqual(self.factory_call_count, 2)  # reconnected
        self.assertIsNotNone(self.bridge._client)
        topic, payload, retain = self.fake_client.published[-1]
        self.assertEqual(topic, 'goodwe/telemetry')
        self.assertEqual(json.loads(payload), {'ppv': '200'})

    def test_failed_reconnect_attempt_is_swallowed_not_raised(self):
        asyncio.run(self.bridge.connect())
        self._break_publish()
        asyncio.run(self.bridge.publish_telemetry({'ppv': '100'}))  # fails, client -> None

        self.clock.advance(31.0)

        async def failing_aenter(*args, **kwargs):
            raise ConnectionError("still unreachable")
        self.fake_client.__aenter__ = failing_aenter

        asyncio.run(self.bridge.publish_telemetry({'ppv': '300'}))  # must not raise

        self.assertIsNone(self.bridge._client)

    def test_explicit_connect_still_raises_on_failure_after_reconnect_fix(self):
        # Regression test: the new opportunistic reconnect path inside
        # _publish must not change connect()'s documented behavior of
        # raising on failure so main.py's startup try/except can log it.
        failing_bridge = mqtt_bridge.MqttBridge(
            host='localhost',
            client_factory=lambda **kwargs: FailingAenterMqttClient(),
        )
        with self.assertRaises(ValueError):
            asyncio.run(failing_bridge.connect())
        self.assertIsNone(failing_bridge._client)


class MqttBridgeControlTest(unittest.TestCase):
    def test_subscribes_and_dispatches_control_messages(self):
        async def go():
            client = FakeMqttClient()
            bridge = mqtt_bridge.MqttBridge(host='broker', client_factory=lambda **kw: client)
            received = []
            bridge.set_control_handler(lambda suffix, payload: received.append((suffix, payload)))
            await bridge.connect()
            self.assertEqual(client.subscribed, [('goodwe/control/set', 1), ('goodwe/control/reserve/set', 1),
                                                ('goodwe/control/floors/set', 1)])
            await client.inbox.put(FakeMessage('goodwe/control/set', b'{"mode":"auto"}'))
            await client.inbox.put(FakeMessage('goodwe/control/reserve/set', b'25'))
            await asyncio.sleep(0.01)
            self.assertEqual(received, [('control/set', b'{"mode":"auto"}'), ('control/reserve/set', b'25')])
            await bridge.publish_offline_and_disconnect()
        asyncio.run(go())

    def test_no_subscription_without_handler(self):
        async def go():
            client = FakeMqttClient()
            bridge = mqtt_bridge.MqttBridge(host='broker', client_factory=lambda **kw: client)
            await bridge.connect()
            self.assertEqual(client.subscribed, [])
        asyncio.run(go())

    def test_handler_exception_does_not_stop_reader(self):
        async def go():
            client = FakeMqttClient()
            bridge = mqtt_bridge.MqttBridge(host='broker', client_factory=lambda **kw: client)
            received = []

            def handler(suffix, payload):
                if payload == b'boom':
                    raise ValueError('boom')
                received.append(payload)
            bridge.set_control_handler(handler)
            await bridge.connect()
            await client.inbox.put(FakeMessage('goodwe/control/set', b'boom'))
            await client.inbox.put(FakeMessage('goodwe/control/set', b'ok'))
            await asyncio.sleep(0.01)
            self.assertEqual(received, [b'ok'])
            await bridge.publish_offline_and_disconnect()
        asyncio.run(go())

    def test_resubscribes_after_reconnect(self):
        async def go():
            clients = [FakeMqttClient(), FakeMqttClient()]
            factory = iter(clients)
            now = [0.0]
            bridge = mqtt_bridge.MqttBridge(host='broker', client_factory=lambda **kw: next(factory),
                                            reconnect_interval_seconds=0, now_fn=lambda: now[0])
            received = []
            bridge.set_control_handler(lambda s, p: received.append((s, p)))
            await bridge.connect()
            await clients[0].inbox.put(ConnectionError('broker gone'))
            await asyncio.sleep(0.01)
            now[0] = 100.0
            await bridge.publish_telemetry({'x': '1'})  # triggers the reconnect path
            self.assertEqual(clients[1].subscribed[0], ('goodwe/control/set', 1))
            await clients[1].inbox.put(FakeMessage('goodwe/control/reserve/set', b'30'))
            await asyncio.sleep(0.01)
            self.assertEqual(received, [('control/reserve/set', b'30')])
            await bridge.publish_offline_and_disconnect()
        asyncio.run(go())

    def test_no_subscription_when_status_publish_fails(self):
        async def go():
            client = FakeMqttClient()

            async def broken(*a, **kw):
                raise ConnectionError('gone')
            client.publish = broken
            bridge = mqtt_bridge.MqttBridge(host='broker', client_factory=lambda **kw: client)
            bridge.set_control_handler(lambda s, p: None)
            await bridge.connect()
            self.assertEqual(client.subscribed, [])
        asyncio.run(go())

    def test_failed_subscribe_closes_the_client(self):
        async def go():
            client = FakeMqttClient()

            async def broken(*a, **kw):
                raise ConnectionError('gone')
            client.subscribe = broken
            bridge = mqtt_bridge.MqttBridge(host='broker', client_factory=lambda **kw: client)
            bridge.set_control_handler(lambda s, p: None)
            await bridge.connect()
            self.assertTrue(client.disconnected)
            self.assertIsNone(bridge._client)
        asyncio.run(go())

    def test_cancelled_subscribe_drops_the_client(self):
        async def go():
            client = FakeMqttClient()

            async def slow(*a, **kw):
                await asyncio.sleep(10)
            client.subscribe = slow
            bridge = mqtt_bridge.MqttBridge(host='broker', client_factory=lambda **kw: client)
            bridge.set_control_handler(lambda s, p: None)
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(bridge.connect(), timeout=0.01)
            self.assertIsNone(bridge._client)  # next publish reconnects and re-subscribes
            self.assertTrue(client.disconnected)
        asyncio.run(go())

    def test_publish_control_state_is_retained(self):
        async def go():
            client = FakeMqttClient()
            bridge = mqtt_bridge.MqttBridge(host='broker', client_factory=lambda **kw: client)
            await bridge.connect()
            await bridge.publish_control_state({'mode': 'auto'})
            self.assertIn(('goodwe/control/state', '{"mode": "auto"}', True), client.published)
        asyncio.run(go())


if __name__ == '__main__':
    unittest.main()
