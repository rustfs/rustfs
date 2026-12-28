"""Loopback routing and registration checks for the local site replication lab."""

import io
import json
import unittest
import urllib.error
import uuid
from unittest.mock import patch

import site_replication_smoke as smoke


class SiteRoutingTests(unittest.TestCase):
    def setUp(self):
        self.sites = (
            smoke.Site("a", 9010, 9017, "local-a", "test-secret-a"),
            smoke.Site("b", 9020, 9029, "local-b", "test-secret-b"),
        )
        self.ids = {s.name: str(uuid.uuid4()) for s in self.sites}

    def test_ports_are_independent_of_data_port_overrides(self):
        argv = ["lab", "up", "--port-a", "17701", "--port-b", "17705", "--admin-port-b", "19841"]
        with patch("sys.argv", argv), patch.object(smoke, "cmd_up") as start:
            smoke.main()
            a, b = start.call_args.args[0]
            self.assertEqual(a.admin_endpoint, "http://127.0.0.1:9001")
            self.assertEqual(b.admin_endpoint, "http://127.0.0.1:19841")
            self.assertFalse(start.call_args.args[2])

    def test_admin_uses_its_own_authority_without_fallback(self):
        site = self.sites[0]
        with patch.object(smoke.LOCAL_HTTP, "open") as send:
            response = send.return_value.__enter__.return_value
            response.status, response.read.return_value = 200, b"{}"
            smoke.signed_request(site, "GET", "/")
            self.assertEqual(send.call_args.args[0].full_url, site.endpoint + "/")
            send.reset_mock()
            send.side_effect = urllib.error.HTTPError(site.admin_endpoint, 403, "", {}, io.BytesIO())
            self.assertEqual(smoke.admin(site, "GET", "info")[0], 403)
            send.assert_called_once()
            request = send.call_args.args[0]
            self.assertEqual(request.full_url, site.admin_endpoint + "/rustfs/admin/v3/info")
            self.assertIn("SignedHeaders=host;", request.get_header("Authorization"))

    def test_legacy_shared_does_not_probe_registrations(self):
        for site in self.sites:
            site.legacy_shared = True
            self.assertEqual(site.admin_endpoint, site.endpoint)
        with patch.object(smoke, "admin", return_value=(200, b'{"success": true}')) as send:
            smoke.add_pair(*self.sites)
            send.assert_called_once()
            self.assertEqual(send.call_args.args[2], "site-replication/add")

    def test_both_owners_register_once_and_add_only_s3_origins(self):
        saved = {}

        def send(owner, method, path, query="", payload=None):
            if path.endswith("/metainfo"):
                self.assertEqual(query, "peer-state=true")
                return 200, json.dumps({"deploymentID": self.ids[owner.name]})
            if path.endswith("/add"):
                self.assertEqual(len(saved), 4)
                self.assertEqual([p["endpoints"] for p in payload], [s.endpoint for s in self.sites])
                return 200, b'{"success": true}'
            self.assertEqual(path, "site-replication/admin-endpoint")
            if method == "GET":
                key = owner.name, query.removeprefix("deploymentId=")
                if key in saved:
                    return 200, json.dumps(saved[key])
                return 404, b"<Error><Code>NoSuchKey</Code></Error>"
            self.assertEqual(method, "PUT")
            peer = next(s for s in self.sites if s.endpoint == payload["dataEndpoint"])
            key = owner.name, self.ids[peer.name]
            self.assertNotIn(key, saved)
            self.assertEqual(payload["adminEndpoint"], peer.admin_endpoint)
            self.assertEqual(payload["expectedDeploymentId"], key[1])
            self.assertEqual(payload["expectedRevision"], 0)
            receipt = {"deploymentId": key[1], "revision": 1}
            saved[key] = dict(receipt, dataEndpoint=peer.endpoint, adminEndpoint=peer.admin_endpoint)
            return 200, json.dumps(receipt)

        with patch.object(smoke, "admin", send):
            smoke.add_pair(*self.sites)
            smoke.register_endpoints(self.sites)
            self.sites[1].console_port = 9039
            with self.assertRaisesRegex(SystemExit, "conflicting registration"):
                smoke.add_pair(*self.sites)

    def test_rejected_lookup_aborts_before_any_registration_or_add(self):
        ids = [(200, json.dumps({"deploymentID": value})) for value in self.ids.values()]
        for response in [(403, b""), (404, b"")]:
            with patch.object(smoke, "admin", side_effect=[*ids, response]) as send:
                with self.assertRaisesRegex(SystemExit, "lookup"):
                    smoke.add_pair(*self.sites)
                self.assertEqual([c.args[1] for c in send.call_args_list], ["GET"] * 3)


if __name__ == "__main__":
    unittest.main()
