import json
import unittest
from pathlib import Path

from jsonschema import Draft202012Validator

OPENAPI = Path(__file__).resolve().parents[1] / "rustfs/src/admin/openapi.v5.json"


class UploadSchemaTests(unittest.TestCase):
    def test_bucket_scope_is_optional_only_for_metadata_imports(self):
        schemas = json.loads(OPENAPI.read_text(encoding="utf-8"))["components"]["schemas"]
        purposes = {
            "IAM_IMPORT": "iamImports",
            "BUCKET_METADATA_IMPORT": "bucketMetadataImports",
            "KMS_RESTORE": "kmsRestores",
            "TLS_CERTIFICATE_PUBLISH": "tlsCertificate",
            "INSPECTION_PUBLIC_KEY": "inspectionArchives",
        }
        upload = dict(name="uploads/test", state="READY", expireTime="2026-06-01T00:00:00Z", etag='"e1"')
        for name, fields in [("UploadBinding", {}), ("Upload", upload)]:
            schema = schemas[name]
            Draft202012Validator.check_schema(schema)
            validator = Draft202012Validator(schema)
            for purpose, target in purposes.items():
                with self.subTest(schema=name, purpose=purpose):
                    binding = dict(fields, purpose=purpose, target=target, sizeBytes="32", sha256="a" * 64)
                    validator.validate(binding)
                    for other in purposes.values():
                        if other != target:
                            self.assertFalse(validator.is_valid(dict(binding, target=other)))
                    if purpose == "BUCKET_METADATA_IMPORT":
                        validator.validate(dict(binding, bucket="reports-archive"))
                        for invalid in (None, "", " ", "ab", "buckets/photos", "a" * 64, 123):
                            self.assertFalse(validator.is_valid(dict(binding, bucket=invalid)))
                    else:
                        self.assertFalse(validator.is_valid(dict(binding, bucket="reports-archive")))


class OperationMetadataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        components = json.loads(OPENAPI.read_text(encoding="utf-8"))["components"]
        Draft202012Validator.check_schema(components["schemas"]["OperationMetadata"])
        cls.validator = Draft202012Validator({"components": components, "$ref": "#/components/schemas/OperationMetadata"})

    def test_import_and_batch_counts(self):
        for target, lower, upper in [
            ("iamImports", 0, 4096),
            ("groups", 1, 100),
            ("users", 1, 100),
            ("serviceAccounts", 1, 100),
            ("policyBindings", 1, 100),
        ]:
            metadata = dict(target=target, state="RUNNING", resultsAvailable=False, cancelable=False)
            for count in (-1, 0, 1, 100, 101, 4096, 4097):
                with self.subTest(target=target, count=count):
                    valid = self.validator.is_valid(dict(metadata, totalCount=count))
                    self.assertEqual(valid, lower <= count <= upper)

    def test_quota_migration_metadata(self):
        metadata = dict(target="buckets", state="SUCCEEDED", resultsAvailable=False, cancelable=False)
        self.validator.validate(metadata)
        bucket = {"bucket": "photos", "outcome": "WOULD_MIGRATE"}
        preview = dict(metadata, validateOnly=True, targetProtocol=2, buckets=[bucket])
        self.validator.validate(preview)
        self.assertFalse(self.validator.is_valid(dict(preview, targetProtocol=1)))
        self.assertFalse(self.validator.is_valid(dict(preview, buckets=[{"bucket": "photos"}])))
        self.assertFalse(self.validator.is_valid(dict(preview, buckets=[dict(bucket, outcome="UNKNOWN")])))
        buckets = [dict(bucket, bucket=f"photos-{i}") for i in range(1001)]
        self.validator.validate(dict(preview, buckets=buckets[:1000]))
        self.assertFalse(self.validator.is_valid(dict(preview, buckets=buckets)))


if __name__ == "__main__":
    unittest.main()
