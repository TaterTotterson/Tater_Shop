from __future__ import annotations

from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from test_weather_location_sources import load_environment_core


class EcowittCoreBridgeTests(unittest.TestCase):
    def test_legacy_url_delegates_to_integration_and_records_the_snapshot(self):
        core = load_environment_core()
        snapshot = {"provider": "ecowitt", "source_id": "ecowitt:station", "readings": [{"key": "tempf"}]}
        receiver = Mock(return_value=snapshot)
        core.integration_store_module.integration_module = Mock(return_value=SimpleNamespace(receive_upload=receiver))
        client = object()
        payload = {"tempf": "68", "PASSKEY": "station-key"}
        with patch.object(core, "_store_snapshot") as store:
            result = core.handle_core_webhook(webhook="ecowitt", payload=payload, redis_client=client)

        core.integration_store_module.integration_module.assert_called_once_with("ecowitt", auto_restore=False)
        receiver.assert_called_once_with(payload=payload, query=None, body="", client=client)
        store.assert_called_once_with(snapshot, client, provider_key="ecowitt")
        self.assertEqual(result["source_id"], "ecowitt:station")

    def test_missing_integration_or_rejected_passkey_does_not_write(self):
        core = load_environment_core()
        receiver = Mock(side_effect=PermissionError("Wrong PASSKEY"))
        core.integration_store_module.integration_module = Mock(side_effect=[None, SimpleNamespace(receive_upload=receiver)])
        with patch.object(core, "_store_snapshot") as store:
            with self.assertRaisesRegex(ValueError, "Install and enable Ecowitt"):
                core.handle_core_webhook(webhook="ecowitt", payload={})
            with self.assertRaisesRegex(ValueError, "Wrong PASSKEY"):
                core.handle_core_webhook(webhook="ecowitt", payload={})
            store.assert_not_called()
