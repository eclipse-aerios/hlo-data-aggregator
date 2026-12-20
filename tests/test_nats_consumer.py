"""Offline JetStream consumer tests using real protobuf parsing and Msg.ack()."""
import asyncio
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.errors import ConnectionClosedError, NoServersError, TimeoutError as NatsTimeoutError
from nats.js import JetStreamContext
from nats.js.api import AckPolicy, DeliverPolicy, RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import NotFoundError

from test_helm_deployment import CONFIG, ERRORS, LOOP, NATS, NGSI, ROOT


SERVICE = "urn:ngsi-ld:Service:abc123"
WIRE = NATS.aggregator.HLOFEInput(service={"id": SERVICE}).SerializeToString()


class ConsumerStartupTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_consumer_thread_per_application_startup(self):
        # Exercise the included router as well as FastAPI's application lifespan.
        log = SimpleNamespace(get_app_logger=Mock())
        with patch.object(sys, "path", [str(ROOT / "src"), *sys.path]), \
                patch.dict(sys.modules, {"app.utils.log": log}):
            from app import app
            with patch("threading.Thread") as thread:
                async with app.router.lifespan_context(app):
                    thread.return_value.start.assert_called_once_with()


class JetStreamConsumerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.nc = Mock(spec=Client)
        self.js = Mock(spec=JetStreamContext)
        self.nc.jetstream.return_value = self.js
        self.fetch = self.js.pull_subscribe.return_value.fetch
        self.connect = self.enterContext(patch.object(LOOP.nats, "connect", return_value=self.nc))
        self.aggregate = self.enterContext(patch.object(NGSI, "create_hlo_allocator_py"))
        self.produce = self.enterContext(patch.object(LOOP, "produce_message"))
        self.rollback = self.enterContext(patch.object(LOOP, "set_service_failed"))

    def message(self, data=WIRE, reply="ack.1"):
        return Msg(self.nc, subject="fe2data", reply=reply, data=data)

    async def test_durable_consumer_processes_repeated_service_ids_in_order(self):
        self.js.stream_info.side_effect = NotFoundError()
        self.fetch.side_effect = [NatsTimeoutError(), [self.message()],
                                  [self.message(reply="ack.2")], asyncio.CancelledError()]
        first, second = [object()], [object()]
        self.aggregate.side_effect = [first, second]
        events = Mock()
        events.attach_mock(self.produce, "produce")
        events.attach_mock(self.nc.publish, "ack")
        with self.assertRaises(asyncio.CancelledError):
            await LOOP._consume_forever()

        self.connect.assert_awaited_once()
        self.assertEqual(self.connect.await_args.kwargs["servers"], CONFIG.consumer_config["bootstrap.servers"])
        self.js.add_stream.assert_awaited_once()
        stream = self.js.add_stream.await_args.args[0]
        self.assertEqual((stream.name, stream.retention, stream.storage),
                         ("HLO", RetentionPolicy.WORK_QUEUE, StorageType.FILE))
        self.assertIn("fe2data", stream.subjects)
        self.assertIn("data2allocator", stream.subjects)
        self.js.pull_subscribe.assert_awaited_once()
        subscription = self.js.pull_subscribe.await_args
        self.assertEqual(subscription.args, ("fe2data",))
        self.assertEqual(subscription.kwargs["durable"], "fe2data-consumer")
        self.assertEqual(subscription.kwargs["stream"], "HLO")
        policy = subscription.kwargs["config"]
        self.assertEqual((policy.ack_policy, policy.deliver_policy), (AckPolicy.EXPLICIT, DeliverPolicy.ALL))
        self.assertEqual(self.fetch.await_args_list, [call(1, timeout=1)] * 4)
        self.assertEqual(self.aggregate.call_args_list, [call(SERVICE), call(SERVICE)])
        self.assertEqual(events.mock_calls, [call.produce(first), call.ack("ack.1"),
                                             call.produce(second), call.ack("ack.2")])
        self.rollback.assert_not_called()
        self.nc.drain.assert_awaited_once()

    async def test_existing_stream_preserves_subjects_and_drains_on_fetch_error(self):
        stream = StreamConfig(name="HLO", subjects=["data2allocator", "allocator2deployment"])
        self.js.stream_info.return_value = SimpleNamespace(config=stream)
        self.fetch.side_effect = ConnectionClosedError()
        with self.assertRaises(ConnectionClosedError):
            await LOOP._consume_forever()
        await LOOP._ensure_stream(self.js)
        self.assertEqual(stream.subjects, ["data2allocator", "allocator2deployment", "fe2data"])
        self.js.update_stream.assert_awaited_once_with(stream)
        self.js.add_stream.assert_not_awaited()
        self.nc.drain.assert_awaited_once()
        self.aggregate.assert_not_called()

    async def test_connection_failure_retries_but_cancellation_exits(self):
        self.connect.side_effect = [NoServersError(), asyncio.CancelledError()]
        with patch.object(asyncio, "sleep", side_effect=[None, asyncio.CancelledError()]) as sleep:
            with self.assertRaises(asyncio.CancelledError):
                await LOOP.run()
        sleep.assert_awaited_once_with(1)
        self.assertEqual(self.connect.await_count, 2)
        self.nc.drain.assert_not_awaited()
        self.aggregate.assert_not_called()

    async def test_empty_truncated_and_missing_service_id_are_acknowledged_without_lookup(self):
        for data in (b"", b"\x0a\x05x", b"\x0a\x00"):
            with self.subTest(data=data):
                msg = self.message(data)
                await LOOP._process_message(msg)
                self.assertTrue(msg.is_acked)
        self.aggregate.assert_not_called()
        self.produce.assert_not_called()
        self.rollback.assert_not_called()

    async def test_no_allocator_output_is_acknowledged_without_service_rollback(self):
        self.aggregate.return_value = None
        await LOOP._process_message(self.message())
        self.nc.publish.assert_awaited_once_with("ack.1")
        self.produce.assert_not_called()
        self.rollback.assert_not_called()

    async def test_aggregation_error_attempts_service_rollback_and_leaves_pending_if_write_fails(self):
        self.aggregate.side_effect = ERRORS.ServiceUnavailableError("lookup failed")
        self.rollback.side_effect = ERRORS.ServiceUnavailableError("rollback failed")
        with self.assertRaises(ERRORS.LifecyclePending):
            await LOOP._process_message(self.message())
        self.rollback.assert_called_once_with(SERVICE)
        self.nc.publish.assert_not_awaited()
        self.produce.assert_not_called()

    async def test_permanent_publication_error_is_acknowledged_without_service_rollback(self):
        self.produce.side_effect = ERRORS.ServiceUnavailableError("invalid outbound data")
        await LOOP._process_message(self.message())
        self.produce.assert_called_once_with(self.aggregate.return_value)
        self.nc.publish.assert_awaited_once_with("ack.1")
        self.rollback.assert_not_called()

    async def test_persistent_ack_failure_propagates_without_republishing(self):
        self.nc.publish.side_effect = ConnectionClosedError()
        msg = self.message()
        with self.assertRaises(ConnectionClosedError):
            await LOOP._process_message(msg)
        self.assertFalse(msg.is_acked)
        self.produce.assert_called_once_with(self.aggregate.return_value)
        self.rollback.assert_not_called()
