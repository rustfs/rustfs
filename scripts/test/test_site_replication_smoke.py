"""Loopback routing and registration checks for the local site replication lab."""

import hashlib
import http.client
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
            self.assertEqual(smoke.admin(site, "GET", "siteReplication")[0], 403)
            send.assert_called_once()
            request = send.call_args.args[0]
            self.assertEqual(request.full_url, site.admin_endpoint + "/rustfs/admin/v5/siteReplication")
            self.assertIn("SignedHeaders=host;", request.get_header("Authorization"))

    def test_custom_verb_and_signed_json_use_management_origin(self):
        site = self.sites[0]
        with patch.object(smoke.LOCAL_HTTP, "open") as send:
            response = send.return_value.__enter__.return_value
            response.status, response.read.return_value = 200, b"{}"
            smoke.admin(site, "POST", "siteReplication:addSites", payload={"sites": []})
            request = send.call_args.args[0]
            self.assertEqual(request.full_url, site.admin_endpoint + "/rustfs/admin/v5/siteReplication:addSites")
            self.assertEqual(request.get_header("X-amz-content-sha256"), hashlib.sha256(request.data).hexdigest())

    def test_uncertain_response_only_reads_the_original_operation(self):
        for first in [TimeoutError(), http.client.IncompleteRead(b'{"done":'), (503, b"")]:
            with self.subTest(first=first), patch.object(smoke, "admin", side_effect=[first, (404, b"")]) as send:
                with self.assertRaisesRegex(SystemExit, "HTTP 404"):
                    smoke.site_change(self.sites[0], "rotateServiceAccount", {"sites": []})
                post, lookup = send.call_args_list
                self.assertEqual(post.args[1:], ("POST", "siteReplication:rotateServiceAccount"))
                request_id = post.kwargs["payload"]["requestId"]
                self.assertEqual(lookup.args[1:], ("GET", "operations/rotate-site-service-account-" + request_id))

    def test_rejections_and_partial_receipts_do_not_repeat_writes(self):
        for response in [(403, b""), (409, b""), (200, b'{"done":true,"metadata":{"state":"PARTIAL"}}')]:
            with self.subTest(response=response), patch.object(smoke, "admin", return_value=response) as send:
                with self.assertRaises(SystemExit):
                    smoke.site_change(self.sites[0], "addSites", {})
                send.assert_called_once()

    def test_both_owners_register_once_and_add_verified_origins(self):
        saved = {}

        def send(owner, method, path, query="", payload=None):
            if path == "cluster":
                self.assertEqual(method, "GET")
                return 200, json.dumps({"deploymentId": self.ids[owner.name]})
            if path == "siteReplication":
                return 200, b'{"name":"siteReplication","enabled":false,"etag":"revision","sites":[]}'
            if path == "siteReplication:addSites":
                self.assertEqual(method, "POST")
                self.assertEqual(len(saved), 4)
                self.assertEqual(payload["etag"], "revision")
                peers = payload["sites"]
                for peer, site in zip(peers, self.sites, strict=True):
                    self.assertEqual(peer["s3Endpoint"], site.endpoint)
                    self.assertEqual(peer["adminEndpoint"], site.admin_endpoint)
                    self.assertEqual(peer["credentials"]["accessKey"], site.access_key)
                return 200, json.dumps({
                    "name": "operations/add-replication-sites-" + payload["requestId"],
                    "done": True, "metadata": {"state": "SUCCEEDED"},
                    "response": {"enabled": True, "sites": peers},
                })
            self.assertEqual(path, "siteReplication/adminEndpoint")
            if method == "GET":
                key = owner.name, query.removeprefix("deploymentId=")
                if key in saved:
                    return 200, json.dumps(saved[key])
                return 404, b'{"error":{"details":[{"reason":"SITE_ADMIN_ENDPOINT_NOT_FOUND"}]}}'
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

    def test_remove_uses_bound_preview_and_same_remote(self):
        owner, peer = self.sites
        topology = {
            "enabled": True, "etag": "revision",
            "sites": [{"name": s.name, "s3Endpoint": s.endpoint, "adminEndpoint": s.admin_endpoint} for s in self.sites],
        }
        preview = dict(topology, planId="approval", removalProtocol="DURABLE_ALL_PEERS_V2")
        with patch.object(smoke, "pair_state", return_value=topology):
            with patch.object(smoke, "site_change", side_effect=[preview, dict(preview, enabled=False)]) as submit:
                smoke.remove_pair(owner, peer)
                check, apply = submit.call_args_list
                self.assertEqual(check.args[2], {"sites": ["b"], "etag": "revision", "validateOnly": True})
                self.assertEqual(apply.args[2], dict(check.args[2], validateOnly=False, planId="approval"))
            for invalid in [dict(preview, etag="stale"), dict(preview, sites=[]), dict(preview, removalProtocol="unknown"), {}]:
                with self.subTest(preview=invalid), patch.object(smoke, "site_change", return_value=invalid) as submit:
                    with self.assertRaisesRegex(SystemExit, "preview"):
                        smoke.remove_pair(owner, peer)
                    submit.assert_called_once()

    def test_reachable_peers_with_pending_rotation_are_not_settled(self):
        info = {
            "enabled": True, "etag": "revision",
            "sites": [{"name": s.name, "s3Endpoint": s.endpoint, "adminEndpoint": s.admin_endpoint} for s in self.sites],
        }
        health = {"health": {"peers": [{"state": "REACHABLE"}, {"state": "REACHABLE"}]}}
        checks = []

        def read(site, method, path, query=""):
            self.assertEqual(method, "GET")
            if path == "siteReplication":
                self.assertEqual(query, "view=HEALTH")
                return 200, json.dumps(health)
            self.assertEqual(path, "siteReplication/removalCapabilities")
            checks.append(site.name)
            if site == self.sites[1]:
                return 200, json.dumps({"name": path, "supported": False, "blockers": [{"reason": "TOPOLOGY_CHANGED"}]})
            return 200, json.dumps({"name": path, "supported": True})

        def check_once(description, probe, timeout):
            if not probe():
                raise SystemExit(description)

        with (
            patch.object(smoke, "pair_state", return_value=info),
            patch.object(smoke, "site_change", return_value={"state": "ROTATED"}),
            patch.object(smoke, "admin", read),
            patch.object(smoke, "smoke") as verify,
            patch.object(smoke, "wait_for", check_once),
        ):
            with self.assertRaisesRegex(SystemExit, "b .*rotation"):
                smoke.rotate(*self.sites, timeout=1)
            self.assertEqual(checks[:2], ["a", "b"])
            verify.assert_not_called()

    def test_rejected_lookup_aborts_before_any_registration_or_add(self):
        ids = [(200, json.dumps({"deploymentId": value})) for value in self.ids.values()]
        for response in [(403, b""), (404, b""), (404, b"<Error><Code>NoSuchKey</Code></Error>")]:
            with patch.object(smoke, "admin", side_effect=[*ids, response]) as send:
                with self.assertRaisesRegex(SystemExit, "lookup"):
                    smoke.add_pair(*self.sites)
                self.assertEqual([c.args[1] for c in send.call_args_list], ["GET"] * 3)


if __name__ == "__main__":
    unittest.main()
