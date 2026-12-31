"""Provision the Ceph suite's alternate account on the trusted V5 listener."""

import json
import os
import subprocess
import sys
from urllib.parse import quote
from uuid import uuid4


def request(method, path, body=None):
    args = [
        "curl", "--disable", "--silent", "--max-time", "30", "--write-out", "%{http_code}",
        "--aws-sigv4", f"aws:amz:{os.environ['S3_REGION']}:s3",
        "--user", f"{os.environ['S3_ACCESS_KEY']}:{os.environ['S3_SECRET_KEY']}", "-X", method,
    ]
    if os.environ.get("S3_TLS_DIR"):
        args.extend(["--cacert", os.path.join(os.environ["S3_TLS_DIR"], "rustfs_cert.pem")])
    if body is not None:
        args.extend(["-H", "Content-Type: application/json", "--data-binary", "@-"])
    args.append(os.environ["ADMIN_ENDPOINT"] + "/rustfs/admin/v5/" + path)
    result = subprocess.run(args, input=json.dumps(body).encode() if body else None, capture_output=True)
    if result.returncode:
        sys.exit("Admin V5 request failed. Check the original request before retrying.")
    try:
        status = int(result.stdout[-3:])
        document = json.loads(result.stdout[:-3])
    except ValueError:
        sys.exit("Invalid Admin V5 response")
    if not isinstance(document, dict):
        sys.exit("Invalid Admin V5 document")
    return status, document


def provision():
    user = os.environ["S3_ALT_ACCESS_KEY"]
    if user in ("", ".", "..", os.environ["S3_ACCESS_KEY"]):
        sys.exit("Set a distinct alternate user ID")
    encoded = quote(user, safe="")
    status, capabilities = request("GET", "apiCapabilities")
    methods = capabilities.get("methods", [])
    features = capabilities.get("features", [])
    if not isinstance(features, list) or not isinstance(methods, list) or not all(isinstance(m, str) for m in methods):
        sys.exit("Invalid Admin V5 capabilities")
    initial = "CREATE_USER_INITIAL_ACCESS" in features
    needed = {"CreateUser"} if initial else {"CreateUser", "GetUser", "SetUserAccess"}
    if status != 200 or capabilities.get("apiVersion") != "v5" or not needed.issubset(methods):
        sys.exit("Admin V5 user provisioning is unavailable")

    policies = ["policies/readwrite"]
    payload = {"secretKey": os.environ["S3_ALT_SECRET_KEY"]}
    if initial:
        payload["initialAccess"] = {"policies": policies}
    request_id = uuid4()
    print(f"CreateUser request {request_id}", flush=True)
    status, created = request("POST", f"users?requestId={request_id}&userId={encoded}", payload)
    error = created.get("error")
    details = error.get("details") if isinstance(error, dict) else None
    existing = status == 409 and isinstance(details, list) and any(
        isinstance(item, dict) and item.get("reason") == "USER_ALREADY_EXISTS" for item in details
    )
    if not existing and (status != 200 or created.get("accessKey") != user or created.get("status") != "ENABLED"
                         or not created.get("etag")):
        sys.exit(f"Failed to create alt user (HTTP {status})")
    if initial and not existing:
        return

    # A repeated suite may reuse a matching account. Never rotate or grant
    # permissions to an account that predates this invocation.
    status, current = request("GET", f"users/{encoded}?view=DETAIL")
    if status != 200 or current.get("accessKey") != user or current.get("status") != "ENABLED":
        sys.exit("Failed to verify alt user")
    if existing:
        if current.get("policies") != policies:
            sys.exit("Existing alt user does not have the expected direct policy")
        return

    # Multi-node servers create the user first. Verify its generation before
    # applying the conditional direct grant, leaving memberships unchanged.
    if current.get("etag") != created["etag"] or not current.get("accessEtag") or current.get("policies") != []:
        sys.exit("Alt user changed before its initial policy assignment")
    request_id = str(uuid4())
    print(f"SetUserAccess request {request_id}", flush=True)
    status, updated = request("POST", f"users/{encoded}:setAccess", {
        "etag": current["accessEtag"], "policies": policies, "requestId": request_id,
    })
    if (status != 200 or updated.get("accessKey") != user or updated.get("etag") != created["etag"]
            or not updated.get("accessEtag") or updated["accessEtag"] == current["accessEtag"]):
        sys.exit(f"Failed to set alt user policy (HTTP {status})")


if __name__ == "__main__":
    provision()
