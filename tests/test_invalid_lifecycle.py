"""Replay invalid identified operations through the production DA message handler."""
import asyncio
import copy
import importlib.util
import sys
import types
import unittest
from unittest.mock import Mock, patch

from test_helm_deployment import NGSI, ROOT, STATUS
from test_helm_patch import updating
from test_nats_consumer import Client, ERRORS, LOOP, Msg, SERVICE, WIRE


class InvalidLifecycleTests(unittest.TestCase):
    def setUp(self):
        # The shared offline loader stubs continuum. Load its real write helpers
        # with just the Orion client boundary replaced for this test.
        spec = importlib.util.spec_from_file_location("lifecycle_writes", ROOT / "src/app/services/continuum.py")
        writers = importlib.util.module_from_spec(spec)
        cb = Mock()
        modules = {"app.clients.cb_client": types.SimpleNamespace(CBClient=lambda: cb),
                   "app.utils": types.SimpleNamespace(errors=ERRORS),
                   "app.app_models.api.aeros_continuum": NGSI.aeros_C}
        with patch.dict(sys.modules, modules):
            spec.loader.exec_module(writers)
        self.enterContext(patch.object(NGSI, "c_utils", writers))
        self.enterContext(patch.object(NGSI, "CBClient", return_value=cb))
        self.pub = self.enterContext(patch.object(LOOP, "produce_message"))
        self.cb = cb
        self.service = {"id": SERVICE, "type": "Service", "actionType": "DEPLOYED"}
        cb.query_entity.side_effect = lambda **kw: copy.deepcopy(self.service)
        cb.query_entities.side_effect = lambda *a: copy.deepcopy(self.rows)
        self.responses = []
        cb.patch_entity.side_effect = self.write

    def write(self, entity_id, upd_object):
        result = self.responses.pop(0) if self.responses else 204
        if isinstance(result, Exception):
            raise result
        if result == 204:
            row = next((r for r in self.rows if r["id"] == entity_id), self.service)
            for key, attr in upd_object.items():
                row[key] = attr.get("value", attr.get("object"))
        return result

    def prepare(self, state):
        self.rows = [updating(id=SERVICE + ":Component:" + name, service=SERVICE,
                              serviceComponentStatus=status).model_dump()
                     for name, status in (("bad", state), ("peer", state), ("other", STATUS.RUNNING))]
        del self.rows[0]["containerImage"]
        if state == STATUS.REMOVING:
            self.rows[0]["infrastructureElement"] = None
        self.service["actionType"] = {STATUS.STARTING: "DEPLOYING", STATUS.UPDATING: "DEPLOYED",
                                      STATUS.REMOVING: "DESTROYING"}[state]

    def deliver(self):
        self.msg = Msg(Mock(spec=Client), reply="ack", data=WIRE)
        asyncio.run(LOOP._process_message(self.msg))

    def test_scoped_failures(self):
        for state in (STATUS.STARTING, STATUS.UPDATING, STATUS.REMOVING):
            with self.subTest(state=state):
                self.prepare(state)
                untouched = copy.deepcopy(self.rows[-1])
                self.deliver()
                self.assertTrue(self.msg.is_acked)
                self.pub.assert_not_called()
                self.assertEqual(self.rows[-1], untouched)
                self.assertEqual([r["serviceComponentStatus"] for r in self.rows[:2]], [STATUS.FAILED]*2)
                self.assertEqual(self.service["actionType"], "FINISHED" if state == STATUS.STARTING else "DEPLOYED")

    def test_partial_writes_redeliver_and_finish(self):
        for state in (STATUS.STARTING, STATUS.UPDATING, STATUS.REMOVING):
            for error in (400, 503, TimeoutError()):
                with self.subTest(state=state, error=error):
                    self.prepare(state)
                    self.responses = [204, error]
                    with self.assertRaises(ERRORS.LifecyclePending):
                        self.deliver()
                    self.assertFalse(self.msg.is_acked)
                    self.assertEqual(self.rows[1]["serviceComponentStatus"], STATUS.FAILED)
                    self.deliver()
                    self.assertTrue(self.msg.is_acked)
                    self.assertEqual(self.rows[0]["serviceComponentStatus"], STATUS.FAILED)
                    self.pub.assert_not_called()

    def test_final_component_write_can_be_repaired_after_parent_write(self):
        for state in (STATUS.STARTING, STATUS.REMOVING):
            with self.subTest(state=state):
                self.prepare(state)
                self.responses = [204, 204, 500]
                with self.assertRaises(ERRORS.LifecyclePending):
                    self.deliver()
                self.assertFalse(self.msg.is_acked)
                self.assertEqual(self.rows[0]["serviceComponentStatus"], state)
                self.deliver()
                self.assertTrue(self.msg.is_acked)
                self.assertEqual(self.rows[0]["serviceComponentStatus"], STATUS.FAILED)
                self.pub.assert_not_called()

    def test_untrusted_participant_is_never_written_or_acknowledged(self):
        self.prepare(STATUS.STARTING)
        self.rows[0]["service"] = "urn:ngsi-ld:Service:other"
        with self.assertRaises(ERRORS.LifecyclePending):
            self.deliver()
        self.assertFalse(self.msg.is_acked)
        self.cb.patch_entity.assert_not_called()
        self.pub.assert_not_called()

    def test_removal_without_image_or_requirements_keeps_assignment(self):
        self.prepare(STATUS.REMOVING)
        self.rows[0]["infrastructureElement"] = self.rows[1]["infrastructureElement"]
        del self.rows[0]["infrastructureElementRequirements"]
        self.deliver()
        self.assertTrue(self.msg.is_acked)
        self.pub.assert_called_once()
        wire = LOOP.produce_message.call_args.args[0]
        self.assertEqual([r.service_component_definition.id for r in wire], [r["id"] for r in self.rows[:2]])
        self.assertEqual(wire[0].service_component_definition.infrastructureElement.id,
                         self.rows[0]["infrastructureElement"]["id"])
        self.assertFalse(wire[0].infrastructure_element_candidates)
        self.cb.patch_entity.assert_not_called()
