"""Exercise the allocator publisher with real protobufs and JetStream acknowledgements."""
import asyncio
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from google.protobuf import descriptor_pool, message_factory
from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.errors import NoServersError, TimeoutError as NatsTimeoutError
from nats.js import JetStreamContext
from nats.js.api import PubAck, RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import NotFoundError, ServiceUnavailableError as JetStreamError

from test_helm_deployment import ERRORS, LOOP, NATS, NGSI, ROOT, STATUS, VALUES
from test_helm_patch import updating
from test_native_patch import SERVICE, native_update
from test_shared_contracts import generated_descriptor


def sibling_message(repository, directory, envelope, name):
    # The allocator and DA both define ServiceComponentRequirement. Load the
    # sibling's own generated classes without polluting the default pool.
    root = ROOT.parent / repository / "src/app/app_models" / directory
    pool = descriptor_pool.DescriptorPool()
    for module in ("hlo", envelope):
        pool.Add(generated_descriptor(root / (module + "_pb2.py")))
    return message_factory.GetMessageClass(pool.FindMessageTypeByName(name))


class NatsProducerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.enterClassContext(patch.multiple(
            NATS, _loop=None, _loop_thread=None, _producer=None, _connect_lock=asyncio.Lock()))

    def setUp(self):
        # Keep JetStreamContext.publish and its response parser intact. Only
        # intercept the external connection, stream lookup and request/reply.
        self.nc = Client()
        self.nc.request = AsyncMock(return_value=Msg(self.nc, data=b'{"stream":"HLO","seq":1}'))
        self.nc.drain = AsyncMock()
        self.nc.close = AsyncMock()
        self.connect = self.enterContext(patch.object(NATS.nats, "connect", return_value=self.nc))
        stream = StreamConfig(name="HLO", subjects=["data2allocator"])
        self.stream_info = self.enterContext(patch.object(
            JetStreamContext, "stream_info", return_value=SimpleNamespace(config=stream)))
        self.addCleanup(NATS.reset_producer)
        self.payload = [NGSI.create_service_component_requirement(updating())]

    @classmethod
    def tearDownClass(cls):
        if NATS._loop is not None:
            NATS._loop.call_soon_threadsafe(NATS._loop.stop)
            NATS._loop_thread.join(timeout=5)
            NATS._loop.close()

    def test_mixed_update_preserves_assignments_and_metadata_on_allocator_subject(self):
        for backend in ("Docker", "Kubernetes"):
            target = native_update(backend, id=SERVICE + ":Component:" + backend.lower())
            self.payload.append(NGSI.create_service_component_requirement(target))
        NATS.produce_message(self.payload, timeout=2)

        self.connect.assert_awaited_once()
        self.assertEqual(self.connect.await_args.kwargs["servers"], NATS.producer_config["bootstrap.servers"])
        self.assertEqual(self.connect.await_args.kwargs["name"], NATS.producer_config["client.id"])
        self.stream_info.assert_awaited_once_with("HLO")
        self.nc.request.assert_awaited_once()
        subject, wire = self.nc.request.await_args.args
        self.assertEqual(subject, "data2allocator")
        self.assertEqual(self.nc.request.await_args.kwargs["timeout"], 2)
        self.assertIsInstance(wire, bytes)
        decoded = NATS.aggregator.HLOAllocatorOutput.FromString(wire)
        self.assertEqual(len(decoded.service_component_requirements), 3)
        for actual, expected in zip(decoded.service_component_requirements, self.payload):
            source = expected.service_component_definition
            definition = actual.service_component_definition
            self.assertEqual(definition.service.id, SERVICE)
            self.assertEqual(definition.id, source.id)
            self.assertEqual(definition.infrastructure_element.id, source.infrastructureElement.id)
            self.assertEqual(definition.infrastructure_element.container_technology,
                             source.infrastructureElement.containerTechnology)
            self.assertFalse(actual.infrastructure_element_candidates)
            self.assertFalse(definition.service_component_constraints.constraints)
            if source.containerType == "HelmChart":
                self.assertEqual((definition.containerType, definition.namespace, definition.timeout),
                                 ("HelmChart", "workloads", "120"))
                self.assertEqual(json.loads(definition.envVars[0].value), VALUES)
            else:
                self.assertEqual(definition.image, source.containerImage)
                self.assertEqual(definition.envVars[1].value, "ordinary string")
                self.assertEqual([arg.value for arg in definition.cliArgs], ["one", "two"])

    @unittest.skipUnless(all((ROOT.parent / repo).is_dir() for repo in ("hlo-fe", "hlo-allocator")),
                         "Requires sibling Frontend and Allocator contracts")
    def test_frontend_event_reaches_allocator_with_only_assigned_update_targets(self):
        frontend = sibling_message("hlo-fe", "protobuf/generated", "front_end", "HLODataAggregatorOutput")
        allocator = sibling_message("hlo-allocator", "py_files", "allocator", "HLOAllocatorInput")
        incoming = frontend(service={"id": SERVICE}).SerializeToString()
        msg = Msg(self.nc, subject="fe2data", reply="ack.1", data=incoming)
        records = [updating(), native_update(id=SERVICE + ":Component:docker", containerType=None),
                   native_update("Kubernetes", id=SERVICE + ":Component:k8s"),
                   updating(id=SERVICE + ":Component:untouched", serviceComponentStatus=STATUS.RUNNING)]
        broker = Mock()
        broker.query_entities.return_value = [record.model_dump() for record in records]
        del broker.query_entities.return_value[-1]["containerImage"]
        with patch.object(NGSI, "CBClient", return_value=broker), patch.object(self.nc, "publish") as ack:
            asyncio.run(LOOP._process_message(msg))
            ack.assert_awaited_once_with("ack.1")
        broker.query_entities.assert_called_once_with(
            f'format=simplified&type=ServiceComponent&q=service=="{SERVICE}"')
        broker.query_entity.assert_not_called()
        self.nc.request.assert_awaited_once()
        subject, wire = self.nc.request.await_args.args
        self.assertEqual(subject, "data2allocator")
        requirements = allocator.FromString(wire).service_component_requirements
        self.assertEqual(len(requirements), 3)
        for requirement, source in zip(requirements, records):
            definition = requirement.service_component_definition
            self.assertFalse(requirement.infrastructure_element_candidates)
            self.assertFalse(definition.HasField("service_component_constraints"))
            self.assertEqual(definition.infrastructure_element.id, source.infrastructureElement.id)
            self.assertEqual(definition.SerializeToString(), NATS.get_service_components(source).SerializeToString())

    def test_private_helm_values_and_credentials_are_not_logged(self):
        self.payload[0].service_component_definition.repoPassword = "private-helm-password"
        with patch.object(NATS, "logger") as logger, patch.object(NATS, "DEV", True):
            NATS.produce_message(self.payload)
        for marker in ("private-helm-password", "replicaCount"):
            self.assertNotIn(marker, str(logger.mock_calls))

    def test_concurrent_repeated_updates_share_connection_but_receive_separate_acks(self):
        async def connect(**kwargs):
            await asyncio.sleep(0)
            return self.nc

        async def publish_pair():
            return await asyncio.gather(NATS._publish_async(self.payload, 2),
                                        NATS._publish_async(self.payload, 2))

        self.connect.side_effect = connect
        self.nc.request.side_effect = [Msg(self.nc, data=b'{"stream":"HLO","seq":1}'),
                                       Msg(self.nc, data=b'{"stream":"HLO","seq":2}')]
        acks = NATS._run(publish_pair(), timeout=5)
        self.assertCountEqual(acks, [PubAck(stream="HLO", seq=1), PubAck(stream="HLO", seq=2)])
        self.connect.assert_awaited_once()
        first, second = self.nc.request.await_args_list
        self.assertEqual(first, second)
        self.assertNotIn("Nats-Msg-Id", first.kwargs.get("headers") or {})

    def test_connection_failure_propagates_and_next_event_can_connect(self):
        self.connect.side_effect = [NoServersError(), self.nc]
        with self.assertRaises(ERRORS.ServiceUnavailableError) as caught:
            NATS.produce_message(self.payload)
        self.assertIsInstance(caught.exception.__cause__, NoServersError)
        self.nc.request.assert_not_awaited()
        NATS.produce_message(self.payload)
        self.assertEqual(self.connect.await_count, 2)
        self.nc.request.assert_awaited_once()

    def test_stream_lookup_failure_closes_uncached_connection(self):
        self.stream_info.side_effect = NatsTimeoutError()
        with self.assertRaises(ERRORS.ServiceUnavailableError) as caught:
            NATS.produce_message(self.payload)
        self.assertIsInstance(caught.exception.__cause__, NatsTimeoutError)
        self.nc.close.assert_awaited_once()
        self.nc.request.assert_not_awaited()
        self.assertIsNone(NATS._producer)

    def test_rejection_or_missing_ack_propagates_and_resets_connection(self):
        rejected = Msg(self.nc, data=b'{"error":{"code":503,"description":"storage unavailable"}}')
        self.nc.request.side_effect = [rejected, NatsTimeoutError()]
        for cause in (JetStreamError, NatsTimeoutError):
            with self.subTest(cause=cause):
                with self.assertRaises(ERRORS.ServiceUnavailableError) as caught:
                    NATS.produce_message(self.payload)
                self.assertIsInstance(caught.exception.__cause__, cause)
                self.nc.drain.assert_awaited_once()
                self.nc.drain.reset_mock()
                self.assertIsNone(NATS._producer)
        self.assertEqual(self.connect.await_count, 2)

    def test_transport_failures_leave_delivery_pending_then_recover(self):
        incoming = NATS.aggregator.HLOFEInput(service={"id": SERVICE}).SerializeToString()
        for kind in ("connection", "timeout", "rejection"):
            with self.subTest(kind=kind), patch.object(LOOP.ngsild, "create_hlo_allocator_py", return_value=self.payload), patch.object(LOOP, "set_service_failed") as rollback, patch.object(self.nc, "publish") as ack:
                NATS.reset_producer()
                self.nc.request.reset_mock()
                if kind == "connection":
                    self.connect.side_effect = [NoServersError(), self.nc]
                else:
                    self.nc.request.side_effect = [NatsTimeoutError() if kind == "timeout" else
                        Msg(self.nc, data=b'{"error":{"code":400,"err_code":10054}}'), self.nc.request.return_value]
                msg = Msg(self.nc, subject="fe2data", reply="ack.1", data=incoming)
                with self.assertRaises(NATS.RetryablePublicationError):
                    asyncio.run(LOOP._process_message(msg))
                ack.assert_not_awaited()
                self.assertFalse(msg.is_acked)
                asyncio.run(LOOP._process_message(msg))
                ack.assert_awaited_once_with("ack.1")
                rollback.assert_not_called()
                self.assertEqual(self.nc.request.await_args.args, ("data2allocator",
                    NATS.create_hloallocator_output(self.payload).SerializeToString()))
                self.nc.request.side_effect = self.connect.side_effect = None

    def test_missing_stream_is_file_backed_work_queue_with_all_hlo_subjects(self):
        js = AsyncMock()
        js.stream_info.side_effect = NotFoundError()
        asyncio.run(NATS._ensure_stream(js))
        js.add_stream.assert_awaited_once()
        config, = js.add_stream.await_args.args
        self.assertEqual(config.name, "HLO")
        self.assertEqual(config.storage, StorageType.FILE)
        self.assertEqual(config.retention, RetentionPolicy.WORK_QUEUE)
        self.assertCountEqual(config.subjects, ["fe2data", "data2allocator", "allocator2deployment"])
        js.update_stream.assert_not_awaited()

    def test_existing_stream_keeps_other_subjects_and_adds_allocator_subject_once(self):
        js = AsyncMock()
        config = StreamConfig(name="HLO", subjects=["fe2data", "custom"])
        js.stream_info.return_value = SimpleNamespace(config=config)
        asyncio.run(NATS._ensure_stream(js))
        asyncio.run(NATS._ensure_stream(js))
        self.assertEqual(config.subjects, ["fe2data", "custom", "data2allocator"])
        js.update_stream.assert_awaited_once_with(config)
        js.add_stream.assert_not_awaited()
