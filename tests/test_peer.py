"""核查演练资料和设备接口。"""
import base64
import json
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from support.peer import serve

ROOT = Path(__file__).resolve().parents[1]


class PeerInterfaceTest(unittest.TestCase):
    def test_peer_observation_and_receipt(self):
        fixture = json.loads((ROOT / "data" / "peer.json").read_text())
        with serve(ROOT / "data" / "peer.json", 0) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_port}"

                def call(path, payload=None):
                    request = Request(base + path)
                    if payload is not None:
                        request.data = json.dumps(payload).encode("utf-8")
                    try:
                        response = urlopen(request, timeout=4)
                    except HTTPError as error:
                        response = error
                    with response:
                        content = response.read()
                        return response.status, json.loads(content) if content else None

                self.assertEqual(call("/health"), (200, {"actions": fixture["actions"]}))
                for name, records in fixture["facts"].items():
                    self.assertEqual(call(f"/facts/{name}"), (200, records))
                    self.assertIsInstance(records, list)
                    self.assertTrue(records)
                for name, resource in fixture["resources"].items():
                    self.assertEqual(call(f"/resources/{name}"), (200, resource))
                    base64.b64decode(resource["body"], validate=True)
                action = fixture["actions"][0]
                self.assertEqual(call(f"/control/hold/{action}", {}), (204, None))
                command = {
                    "action": action, "resource": "smoke-only", "expected_revision": 0,
                    "body": base64.b64encode(b"local smoke test").decode(),
                }
                self.assertEqual(call("/actions/smoke", command)[0], 202)
                self.assertEqual(call("/resources/smoke-only")[0], 404)
                self.assertEqual(call("/receipts/smoke")[1]["state"], "waiting")
                self.assertEqual(call("/control/complete/smoke", {})[1]["state"], "applied")
                self.assertEqual(call("/actions/smoke", command)[1]["revision"], 1)
                self.assertEqual(call(f"/control/unhold/{action}", {}), (204, None))
                self.assertEqual(call("/actions/another", command)[1]["state"], "conflict")
                self.assertEqual(call("/resources/smoke-only")[1]["body"], command["body"])
                for action in fixture.get("delete_actions", []):
                    deletion = dict(command, action=action, expected_revision=1, body="")
                    self.assertEqual(call("/actions/delete-smoke", deletion)[1]["state"], "applied")
                    self.assertEqual(call("/resources/smoke-only"), (410, {"revision": 2, "deleted": True}))
            finally:
                server.shutdown()
                thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
