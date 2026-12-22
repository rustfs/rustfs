#!/usr/bin/env python3
# Copyright 2026 RustFS Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Check the forwarding boundary in the documented single-proxy deployment."""

from pathlib import Path
import unittest


class ReverseProxyDocsTests(unittest.TestCase):
    def test_ghsa_485h_nginx_sets_forwarded_identity(self):
        guide = Path(__file__).resolve().parents[2] / "docs/operations/reverse-proxy.md"
        example = guide.read_text(encoding="utf-8").split("```nginx\n", 1)[1].split("```", 1)[0]
        directives = [line.split() for line in example.splitlines() if line.strip().startswith("proxy_set_header ")]
        for header, value in (("X-Forwarded-For", "$remote_addr"), ("X-Forwarded-Proto", "$scheme"), ("X-Forwarded-Host", "$host")):
            with self.subTest(header=header):
                self.assertEqual([d[2:] for d in directives if d[1].lower() == header.lower()], [[value + ";"]])
