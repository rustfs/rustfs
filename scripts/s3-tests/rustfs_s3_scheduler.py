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
"""Keep form POST cases together without adding xdist group suffixes to JUnit names."""

from xdist.scheduler import LoadGroupScheduling


class RustFSGroupScheduling(LoadGroupScheduling):
    def _split_scope(self, nodeid: str) -> str:
        # Independent POST assertions share a server with two staging slots.
        if nodeid.startswith("s3tests/functional/test_s3.py::test_post_object_"):
            return "rustfs-post-object"
        return super()._split_scope(nodeid)


def pytest_xdist_make_scheduler(config, log):
    if config.getvalue("dist") == "loadgroup":
        return RustFSGroupScheduling(config, log)
