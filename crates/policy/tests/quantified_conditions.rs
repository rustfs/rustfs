// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Quantifier regression coverage for non-string IAM condition operators (GHSA-fgc6-4x78-7235).

use std::collections::HashMap;

use rustfs_policy::policy::{Args, Functions, Policy, action::Action, action::S3Action};
use serde_json::Value;

fn ctx(key: &str, vals: &[&str]) -> HashMap<String, Vec<String>> {
    let mut m = HashMap::new();
    m.insert(key.to_owned(), vals.iter().map(|s| (*s).to_owned()).collect());
    m
}

fn eval(json: &str, values: &HashMap<String, Vec<String>>) -> bool {
    let f: Functions = serde_json::from_str(json).expect("condition JSON should parse");
    pollster::block_on(f.evaluate(values))
}

fn eval_policy(policy_json: &str, conditions: &HashMap<String, Vec<String>>) -> bool {
    let policy: Policy = serde_json::from_str(policy_json).expect("policy JSON should parse");
    let claims: HashMap<String, Value> = HashMap::new();
    let groups: Option<Vec<String>> = None;
    pollster::block_on(policy.is_allowed(&Args {
        account: "alice",
        groups: &groups,
        action: Action::S3Action(S3Action::GetObjectAction),
        bucket: "corp-bucket",
        conditions,
        is_owner: false,
        object: "secret.txt",
        claims: &claims,
        deny_only: false,
    }))
}

#[test]
fn ghsa_fgc6_ip_address_respects_all_and_any_quantifiers() {
    let mixed_in_first = ctx("SourceIp", &["203.0.113.5", "198.51.100.7"]);
    let mixed_out_first = ctx("SourceIp", &["198.51.100.7", "203.0.113.5"]);
    let all = r#"{"ForAllValues:IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#;
    let any = r#"{"ForAnyValue:IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#;
    let bare = r#"{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#;

    for mixed in [&mixed_in_first, &mixed_out_first] {
        assert!(!eval(all, mixed), "ForAllValues:IpAddress must reject a mixed list");
        assert!(eval(any, mixed), "ForAnyValue:IpAddress accepts one matching value");
        assert!(eval(bare, mixed), "unqualified IpAddress accepts one matching value");
    }

    let allow_all_policy = r#"{
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:GetObject"],
            "Resource": ["arn:aws:s3:::corp-bucket/*"],
            "Condition": {"ForAllValues:IpAddress": {"aws:SourceIp": "203.0.113.0/24"}}
        }]
    }"#;
    assert!(
        !eval_policy(allow_all_policy, &mixed_in_first),
        "Allow policy with ForAllValues:IpAddress must reject mixed SourceIp list"
    );

    let allowed = ctx("SourceIp", &["203.0.113.5", "::ffff:203.0.113.6"]);
    assert!(eval(all, &allowed), "ForAllValues:IpAddress accepts all matching values");
    assert!(eval_policy(allow_all_policy, &allowed), "Allow policy permits all-matching IPs");

    let missing = HashMap::new();
    let empty = ctx("SourceIp", &[]);
    for absent in [&missing, &empty] {
        assert!(eval(all, absent), "ForAllValues:IpAddress is vacuously true when absent");
        assert!(!eval(any, absent), "ForAnyValue:IpAddress is false when absent");
        assert!(!eval(bare, absent), "IpAddress is false when absent");
    }

    let malformed_mixed = ctx("SourceIp", &["203.0.113.5", "not-an-ip"]);
    assert!(!eval(all, &malformed_mixed), "ForAllValues:IpAddress rejects malformed value");
    assert!(eval(any, &malformed_mixed), "ForAnyValue:IpAddress matches valid element");
}

#[test]
fn ghsa_fgc6_not_ip_address_negates_per_value_before_quantifying() {
    let mixed_in_first = ctx("SourceIp", &["203.0.113.5", "198.51.100.7"]);
    let mixed_out_first = ctx("SourceIp", &["198.51.100.7", "203.0.113.5"]);
    let any = r#"{"ForAnyValue:NotIpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#;
    let all = r#"{"ForAllValues:NotIpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#;
    let bare = r#"{"NotIpAddress":{"aws:SourceIp":"203.0.113.0/24"}}"#;

    for mixed in [&mixed_in_first, &mixed_out_first] {
        assert!(eval(any, mixed), "ForAnyValue:NotIpAddress accepts a list with one outside value");
        assert!(!eval(all, mixed), "ForAllValues:NotIpAddress rejects a list with one matching value");
        assert!(!eval(bare, mixed), "unqualified NotIpAddress is false when any value matches");
    }

    let deny_any_outside_policy = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]},
            {
                "Effect": "Deny",
                "Action": ["s3:GetObject"],
                "Resource": ["arn:aws:s3:::corp-bucket/*"],
                "Condition": {"ForAnyValue:NotIpAddress": {"aws:SourceIp": "203.0.113.0/24"}}
            }
        ]
    }"#;
    assert!(
        !eval_policy(deny_any_outside_policy, &mixed_in_first),
        "Deny with ForAnyValue:NotIpAddress must block mixed SourceIp containing an outside IP"
    );

    let multi_cidr_any = r#"{"ForAnyValue:NotIpAddress":{"aws:SourceIp":["203.0.113.0/24","198.51.100.0/24"]}}"#;
    assert!(
        !eval(multi_cidr_any, &mixed_in_first),
        "ForAnyValue:NotIpAddress across two CIDRs must reject when every IP falls into at least one CIDR"
    );

    let outside = ctx("SourceIp", &["198.51.100.7", "192.0.2.8"]);
    assert!(eval(all, &outside), "ForAllValues:NotIpAddress accepts all outside values");

    let missing = HashMap::new();
    let empty = ctx("SourceIp", &[]);
    for absent in [&missing, &empty] {
        assert!(eval(bare, absent), "unqualified NotIpAddress is true when the key is absent");
        assert!(eval(all, absent), "ForAllValues:NotIpAddress is vacuously true when absent");
        assert!(!eval(any, absent), "ForAnyValue:NotIpAddress is false when absent");
    }

    let malformed_only = ctx("SourceIp", &["not-an-ip"]);
    assert!(!eval(any, &malformed_only), "ForAnyValue:NotIpAddress rejects malformed IP");
    assert!(!eval(all, &malformed_only), "ForAllValues:NotIpAddress rejects malformed IP");
    assert!(!eval(bare, &malformed_only), "NotIpAddress rejects malformed IP");
}

#[test]
fn ghsa_fgc6_binary_equals_respects_quantifiers_and_missing_keys() {
    // base64("hello") = aGVsbG8=, base64("world") = d29ybGQ=
    let mixed_a = ctx("username", &["aGVsbG8=", "d29ybGQ="]);
    let mixed_b = ctx("username", &["d29ybGQ=", "aGVsbG8="]);
    let all = r#"{"ForAllValues:BinaryEquals":{"aws:username":"aGVsbG8="}}"#;
    let any = r#"{"ForAnyValue:BinaryEquals":{"aws:username":"aGVsbG8="}}"#;
    let bare = r#"{"BinaryEquals":{"aws:username":"aGVsbG8="}}"#;

    for mixed in [&mixed_a, &mixed_b] {
        assert!(!eval(all, mixed), "ForAllValues:BinaryEquals rejects a non-matching value");
        assert!(eval(any, mixed), "ForAnyValue:BinaryEquals accepts a matching value");
        assert!(eval(bare, mixed), "unqualified BinaryEquals accepts a matching value");
    }

    let matching = ctx("username", &["aGVsbG8=", "aGVsbG8="]);
    assert!(eval(all, &matching), "ForAllValues:BinaryEquals accepts all matching values");

    let missing = HashMap::new();
    let empty = ctx("username", &[]);
    for absent in [&missing, &empty] {
        assert!(eval(all, absent), "ForAllValues:BinaryEquals is vacuously true when absent");
        assert!(!eval(any, absent), "ForAnyValue:BinaryEquals is false when absent");
        assert!(!eval(bare, absent), "BinaryEquals is false when absent");
    }

    let invalid_base64 = ctx("username", &["aGVsbG8=", "!!!not-base64!!!"]);
    assert!(!eval(all, &invalid_base64), "ForAllValues:BinaryEquals fails closed on invalid base64");
    assert!(!eval(any, &invalid_base64), "ForAnyValue:BinaryEquals fails closed on invalid base64");
    assert!(!eval(bare, &invalid_base64), "BinaryEquals fails closed on invalid base64");
}

#[test]
fn ghsa_fgc6_numeric_conditions_respect_quantifiers_over_all_values() {
    // Place the matching value second (`["15", "5"]`) and first (`["5", "15"]`) to guard
    // against implementations that only inspect `values.first()`.
    let mixed_second = ctx("max-keys", &["15", "5"]);
    let mixed_first = ctx("max-keys", &["5", "15"]);
    let all = r#"{"ForAllValues:NumericLessThan":{"s3:max-keys":10}}"#;
    let any = r#"{"ForAnyValue:NumericLessThan":{"s3:max-keys":10}}"#;
    let bare = r#"{"NumericLessThan":{"s3:max-keys":10}}"#;

    for mixed in [&mixed_second, &mixed_first] {
        assert!(!eval(all, mixed), "ForAllValues:NumericLessThan rejects a value at or above the limit");
        assert!(eval(any, mixed), "ForAnyValue:NumericLessThan accepts one value below the limit");
        assert!(eval(bare, mixed), "unqualified NumericLessThan accepts one value below the limit");
    }

    assert!(!eval(r#"{"ForAllValues:NumericEquals":{"s3:max-keys":5}}"#, &mixed_second));
    assert!(eval(r#"{"ForAnyValue:NumericEquals":{"s3:max-keys":5}}"#, &mixed_second));
    assert!(!eval(r#"{"ForAllValues:NumericLessThanEquals":{"s3:max-keys":5}}"#, &mixed_first));
    assert!(eval(r#"{"ForAnyValue:NumericLessThanEquals":{"s3:max-keys":5}}"#, &mixed_second));
    assert!(!eval(r#"{"ForAllValues:NumericGreaterThan":{"s3:max-keys":10}}"#, &mixed_second));
    assert!(eval(r#"{"ForAnyValue:NumericGreaterThan":{"s3:max-keys":10}}"#, &mixed_first));
    assert!(!eval(r#"{"ForAllValues:NumericGreaterThanEquals":{"s3:max-keys":15}}"#, &mixed_second));
    assert!(eval(r#"{"ForAnyValue:NumericGreaterThanEquals":{"s3:max-keys":15}}"#, &mixed_first));

    let below = ctx("max-keys", &["5", "7"]);
    assert!(eval(all, &below), "ForAllValues:NumericLessThan accepts all values below the limit");

    let missing = HashMap::new();
    let empty = ctx("max-keys", &[]);
    for absent in [&missing, &empty] {
        assert!(eval(all, absent), "ForAllValues:NumericLessThan is vacuously true when absent");
        assert!(!eval(any, absent), "ForAnyValue:NumericLessThan is false when absent");
        assert!(!eval(bare, absent), "NumericLessThan is false when absent");
    }

    let gt_if_exists_all = r#"{"ForAllValues:NumericGreaterThanIfExists":{"s3:max-keys":10}}"#;
    let gt_if_exists_any = r#"{"ForAnyValue:NumericGreaterThanIfExists":{"s3:max-keys":10}}"#;
    assert!(
        !eval(gt_if_exists_all, &mixed_second),
        "ForAllValues:NumericGreaterThanIfExists rejects 5 <= 10"
    );
    assert!(
        eval(gt_if_exists_any, &mixed_first),
        "ForAnyValue:NumericGreaterThanIfExists accepts 15 > 10"
    );
    assert!(
        eval(gt_if_exists_all, &missing),
        "ForAllValues:NumericGreaterThanIfExists is true when absent"
    );
    assert!(
        eval(gt_if_exists_any, &missing),
        "ForAnyValue:NumericGreaterThanIfExists is true when absent"
    );

    for mixed_eq in [&ctx("max-keys", &["11", "10"]), &ctx("max-keys", &["10", "11"])] {
        assert!(
            !eval(r#"{"ForAllValues:NumericNotEquals":{"s3:max-keys":10}}"#, mixed_eq),
            "ForAllValues:NumericNotEquals rejects one equal value"
        );
        assert!(
            eval(r#"{"ForAnyValue:NumericNotEquals":{"s3:max-keys":10}}"#, mixed_eq),
            "ForAnyValue:NumericNotEquals accepts one unequal value"
        );
        assert!(
            !eval(r#"{"NumericNotEquals":{"s3:max-keys":10}}"#, mixed_eq),
            "unqualified NumericNotEquals rejects any equal value"
        );
    }
    assert!(eval(r#"{"ForAllValues:NumericNotEquals":{"s3:max-keys":10}}"#, &missing));
    assert!(!eval(r#"{"ForAnyValue:NumericNotEquals":{"s3:max-keys":10}}"#, &missing));
    assert!(eval(r#"{"NumericNotEquals":{"s3:max-keys":10}}"#, &missing));
}

#[test]
fn ghsa_fgc6_date_conditions_respect_quantifiers_over_all_values() {
    let mixed_second = ctx("CurrentTime", &["2020-01-01T00:00:00Z", "2035-01-01T00:00:00Z"]);
    let mixed_first = ctx("CurrentTime", &["2035-01-01T00:00:00Z", "2020-01-01T00:00:00Z"]);
    let all = r#"{"ForAllValues:DateGreaterThan":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#;
    let any = r#"{"ForAnyValue:DateGreaterThan":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#;
    let bare = r#"{"DateGreaterThan":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#;

    for mixed in [&mixed_second, &mixed_first] {
        assert!(!eval(all, mixed), "ForAllValues:DateGreaterThan rejects an earlier value");
        assert!(eval(any, mixed), "ForAnyValue:DateGreaterThan accepts a later value");
        assert!(eval(bare, mixed), "unqualified DateGreaterThan accepts one later value");
    }

    assert!(!eval(
        r#"{"ForAllValues:DateEquals":{"aws:CurrentTime":"2035-01-01T00:00:00Z"}}"#,
        &mixed_second
    ));
    assert!(eval(
        r#"{"ForAnyValue:DateEquals":{"aws:CurrentTime":"2035-01-01T00:00:00Z"}}"#,
        &mixed_second
    ));
    assert!(!eval(
        r#"{"ForAllValues:DateLessThan":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#,
        &mixed_second
    ));
    assert!(eval(
        r#"{"ForAnyValue:DateLessThan":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#,
        &mixed_first
    ));
    assert!(!eval(
        r#"{"ForAllValues:DateLessThanEquals":{"aws:CurrentTime":"2020-01-01T00:00:00Z"}}"#,
        &mixed_second
    ));
    assert!(eval(
        r#"{"ForAnyValue:DateLessThanEquals":{"aws:CurrentTime":"2020-01-01T00:00:00Z"}}"#,
        &mixed_first
    ));
    assert!(!eval(
        r#"{"ForAllValues:DateGreaterThanEquals":{"aws:CurrentTime":"2035-01-01T00:00:00Z"}}"#,
        &mixed_second
    ));
    assert!(eval(
        r#"{"ForAnyValue:DateGreaterThanEquals":{"aws:CurrentTime":"2035-01-01T00:00:00Z"}}"#,
        &mixed_second
    ));

    let epoch_mixed = ctx("EpochTime", &["1577836799", "1577836801"]);
    assert!(!eval(
        r#"{"ForAllValues:DateGreaterThan":{"aws:EpochTime":"2020-01-01T00:00:00Z"}}"#,
        &epoch_mixed
    ));
    assert!(eval(
        r#"{"ForAnyValue:DateGreaterThan":{"aws:EpochTime":"2020-01-01T00:00:00Z"}}"#,
        &epoch_mixed
    ));

    let later = ctx("CurrentTime", &["2035-01-01T00:00:00Z", "2036-01-01T00:00:00Z"]);
    assert!(eval(all, &later), "ForAllValues:DateGreaterThan accepts all later values");

    let missing = HashMap::new();
    let empty = ctx("CurrentTime", &[]);
    for absent in [&missing, &empty] {
        assert!(eval(all, absent), "ForAllValues:DateGreaterThan is vacuously true when absent");
        assert!(!eval(any, absent), "ForAnyValue:DateGreaterThan is false when absent");
        assert!(!eval(bare, absent), "DateGreaterThan is false when absent");
    }

    for mixed_ne in [
        &ctx("CurrentTime", &["2035-01-01T00:00:00Z", "2030-01-01T00:00:00Z"]),
        &ctx("CurrentTime", &["2030-01-01T00:00:00Z", "2035-01-01T00:00:00Z"]),
    ] {
        assert!(
            !eval(r#"{"ForAllValues:DateNotEquals":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#, mixed_ne),
            "ForAllValues:DateNotEquals rejects one equal value"
        );
        assert!(
            eval(r#"{"ForAnyValue:DateNotEquals":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#, mixed_ne),
            "ForAnyValue:DateNotEquals accepts one unequal value"
        );
        assert!(
            !eval(r#"{"DateNotEquals":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#, mixed_ne),
            "unqualified DateNotEquals rejects any equal value"
        );
    }
    assert!(eval(
        r#"{"ForAllValues:DateNotEquals":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#,
        &missing
    ));
    assert!(!eval(
        r#"{"ForAnyValue:DateNotEquals":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#,
        &missing
    ));
    assert!(eval(r#"{"DateNotEquals":{"aws:CurrentTime":"2030-01-01T00:00:00Z"}}"#, &missing));
}

#[test]
fn ghsa_fgc6_bool_and_null_preserve_presence_and_empty_source_ip_semantics() {
    let all_mixed = ctx("SecureTransport", &["true", "false"]);
    let any_mixed = ctx("SecureTransport", &["false", "true"]);
    let all = r#"{"ForAllValues:Bool":{"aws:SecureTransport":"true"}}"#;
    let any = r#"{"ForAnyValue:Bool":{"aws:SecureTransport":"true"}}"#;
    let bare = r#"{"Bool":{"aws:SecureTransport":"true"}}"#;

    assert!(!eval(all, &all_mixed), "ForAllValues:Bool rejects a false value");
    assert!(eval(any, &any_mixed), "ForAnyValue:Bool accepts a true value after a false value");
    assert!(eval(bare, &any_mixed), "unqualified Bool iterates beyond values.first()");
    assert!(eval(all, &ctx("SecureTransport", &["true", "true"])));

    let missing = HashMap::new();
    let empty = ctx("SecureTransport", &[]);
    for absent in [&missing, &empty] {
        assert!(eval(all, absent), "ForAllValues:Bool is vacuously true when absent");
        assert!(!eval(any, absent), "ForAnyValue:Bool is false when absent");
        assert!(!eval(bare, absent), "Bool is false when absent");
    }

    // Null explicitly tests key presence across quantifiers: ForAllValues:Null:false
    // must NOT vacuously pass when the key is missing, and ForAnyValue:Null:true
    // must still match when the key is absent.
    let null_true_all = r#"{"ForAllValues:Null":{"aws:Referer":"true"}}"#;
    let null_true_any = r#"{"ForAnyValue:Null":{"aws:Referer":"true"}}"#;
    let null_false_all = r#"{"ForAllValues:Null":{"aws:Referer":"false"}}"#;
    let null_false_any = r#"{"ForAnyValue:Null":{"aws:Referer":"false"}}"#;
    let present = ctx("Referer", &["https://example.test"]);

    assert!(!eval(null_true_all, &present), "ForAllValues:Null:true is false when present");
    assert!(!eval(null_true_any, &present), "ForAnyValue:Null:true is false when present");
    assert!(eval(null_true_all, &missing), "ForAllValues:Null:true is true when absent");
    assert!(eval(null_true_any, &missing), "ForAnyValue:Null:true is true when absent");

    assert!(eval(null_false_all, &present), "ForAllValues:Null:false is true when present");
    assert!(eval(null_false_any, &present), "ForAnyValue:Null:false is true when present");
    assert!(
        !eval(null_false_all, &missing),
        "ForAllValues:Null:false must be false (not vacuously true) when the key is absent"
    );
    assert!(!eval(null_false_any, &missing), "ForAnyValue:Null:false is false when absent");

    // Preserve #10898 (c4f19bb6d): empty aws:SourceIp counts as absent for Null and IfExists,
    // while empty strings on other keys remain present.
    let empty_source_ip = ctx("SourceIp", &[""]);
    assert!(eval(r#"{"ForAllValues:Null":{"aws:SourceIp":"true"}}"#, &empty_source_ip));
    assert!(eval(r#"{"ForAnyValue:Null":{"aws:SourceIp":"true"}}"#, &empty_source_ip));
    assert!(!eval(r#"{"ForAllValues:Null":{"aws:SourceIp":"false"}}"#, &empty_source_ip));
    assert!(!eval(r#"{"ForAnyValue:Null":{"aws:SourceIp":"false"}}"#, &empty_source_ip));

    let empty_user_agent = ctx("UserAgent", &[""]);
    assert!(!eval(r#"{"ForAllValues:Null":{"aws:UserAgent":"true"}}"#, &empty_user_agent));
    assert!(eval(r#"{"ForAllValues:Null":{"aws:UserAgent":"false"}}"#, &empty_user_agent));

    // Preserve Condition::IfExists wrapper with quantifiers and empty aws:SourceIp.
    let ip_if_exists_all = r#"{"ForAllValues:IpAddressIfExists":{"aws:SourceIp":"203.0.113.0/24"}}"#;
    let ip_if_exists_any = r#"{"ForAnyValue:IpAddressIfExists":{"aws:SourceIp":"203.0.113.0/24"}}"#;
    assert!(eval(ip_if_exists_all, &empty_source_ip), "empty SourceIp is absent for IfExists");
    assert!(eval(ip_if_exists_any, &empty_source_ip), "empty SourceIp is absent for IfExists");
    assert!(
        !eval(ip_if_exists_all, &ctx("SourceIp", &["203.0.113.5", "198.51.100.7"])),
        "ForAllValues:IpAddressIfExists enforces ForAllValues when SourceIp is present"
    );
    assert!(
        eval(ip_if_exists_any, &ctx("SourceIp", &["203.0.113.5", "198.51.100.7"])),
        "ForAnyValue:IpAddressIfExists enforces ForAnyValue when SourceIp is present"
    );
}

#[test]
fn ghsa_fgc6_empty_and_malformed_source_ip_fail_closed_across_allow_and_deny() {
    use rustfs_policy::policy::{BucketPolicy, BucketPolicyArgs};

    let eval_bucket_policy = |policy_json: &str, conditions: &HashMap<String, Vec<String>>| -> bool {
        let policy: BucketPolicy = serde_json::from_str(policy_json).expect("bucket policy JSON should parse");
        pollster::block_on(policy.is_allowed(&BucketPolicyArgs {
            account: "alice",
            groups: &None,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "corp-bucket",
            conditions,
            is_owner: false,
            object: "secret.txt",
        }))
    };

    let empty_source_ip = ctx("SourceIp", &[""]);
    let malformed_source_ip = ctx("SourceIp", &["not-an-ip"]);
    let mixed_malformed = ctx("SourceIp", &["198.51.100.7", "not-an-ip"]);
    let allowed_ip = ctx("SourceIp", &["198.51.100.7"]);

    for op in ["NotIpAddress", "ForAllValues:NotIpAddress", "ForAnyValue:NotIpAddress"] {
        let deny_iam = format!(
            r#"{{
                "Version": "2012-10-17",
                "Statement": [
                    {{"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]}},
                    {{
                        "Effect": "Deny",
                        "Action": ["s3:GetObject"],
                        "Resource": ["arn:aws:s3:::corp-bucket/*"],
                        "Condition": {{"{op}": {{"aws:SourceIp": "198.51.100.0/24"}}}}
                    }}
                ]
            }}"#
        );
        let deny_bp = format!(
            r#"{{
                "Version": "2012-10-17",
                "Statement": [
                    {{"Effect": "Allow", "Principal": {{"AWS": ["*"]}}, "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]}},
                    {{
                        "Effect": "Deny",
                        "Principal": {{"AWS": ["*"]}},
                        "Action": ["s3:GetObject"],
                        "Resource": ["arn:aws:s3:::corp-bucket/*"],
                        "Condition": {{"{op}": {{"aws:SourceIp": "198.51.100.0/24"}}}}
                    }}
                ]
            }}"#
        );
        assert!(eval_policy(&deny_iam, &allowed_ip), "{op} Deny permits corporate IP");
        assert!(eval_bucket_policy(&deny_bp, &allowed_ip), "{op} bucket Deny permits corporate IP");
        for unknown in [&empty_source_ip, &malformed_source_ip] {
            assert!(
                !eval_policy(&deny_iam, unknown),
                "IAM Deny with {op} must fail closed on unknown/malformed SourceIp {unknown:?}"
            );
            assert!(
                !eval_bucket_policy(&deny_bp, unknown),
                "Bucket Deny with {op} must fail closed on unknown/malformed SourceIp {unknown:?}"
            );
        }

        let allow_not_ip = format!(
            r#"{{
                "Version": "2012-10-17",
                "Statement": [{{
                    "Effect": "Allow",
                    "Action": ["s3:GetObject"],
                    "Resource": ["arn:aws:s3:::corp-bucket/*"],
                    "Condition": {{"{op}": {{"aws:SourceIp": "203.0.113.0/24"}}}}
                }}]
            }}"#
        );
        for unknown in [&empty_source_ip, &malformed_source_ip] {
            assert!(
                !eval_policy(&allow_not_ip, unknown),
                "Allow with {op} must not grant access on unknown/malformed SourceIp {unknown:?}"
            );
        }
    }

    // ForAnyValue:NotIpAddress on Deny must also block a mixed list containing a malformed value.
    let deny_any = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]},
            {
                "Effect": "Deny",
                "Action": ["s3:GetObject"],
                "Resource": ["arn:aws:s3:::corp-bucket/*"],
                "Condition": {"ForAnyValue:NotIpAddress": {"aws:SourceIp": "198.51.100.0/24"}}
            }
        ]
    }"#;
    assert!(!eval_policy(deny_any, &mixed_malformed));

    for op in ["IpAddress", "ForAllValues:IpAddress", "ForAnyValue:IpAddress"] {
        let allow_ip = format!(
            r#"{{
                "Version": "2012-10-17",
                "Statement": [{{
                    "Effect": "Allow",
                    "Action": ["s3:GetObject"],
                    "Resource": ["arn:aws:s3:::corp-bucket/*"],
                    "Condition": {{"{op}": {{"aws:SourceIp": "198.51.100.0/24"}}}}
                }}]
            }}"#
        );
        for unknown in [&empty_source_ip, &malformed_source_ip] {
            assert!(
                !eval_policy(&allow_ip, unknown),
                "Allow with {op} must fail closed on unknown/malformed SourceIp {unknown:?}"
            );
        }
    }
}

#[test]
fn multi_key_if_exists_enforces_per_key_presence_on_allow_deny_and_quantifiers() {
    use rustfs_policy::policy::{BucketPolicy, BucketPolicyArgs};

    let eval_bucket_policy = |policy_json: &str, conditions: &HashMap<String, Vec<String>>| -> bool {
        let policy: BucketPolicy = serde_json::from_str(policy_json).expect("bucket policy JSON should parse");
        pollster::block_on(policy.is_allowed(&BucketPolicyArgs {
            account: "alice",
            groups: &None,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "corp-bucket",
            conditions,
            is_owner: false,
            object: "secret.txt",
        }))
    };

    // Explicit Deny with multi-key StringEqualsIfExists must trigger when the present
    // key matches and the second key is absent (and regardless of key order).
    for condition in [
        r#"{"StringEqualsIfExists": {"s3:x-amz-acl": "public-read", "s3:x-amz-storage-class": "GLACIER"}}"#,
        r#"{"StringEqualsIfExists": {"s3:x-amz-storage-class": "GLACIER", "s3:x-amz-acl": "public-read"}}"#,
    ] {
        let deny_iam = format!(
            r#"{{
                "Version": "2012-10-17",
                "Statement": [
                    {{"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]}},
                    {{
                        "Effect": "Deny",
                        "Action": ["s3:GetObject"],
                        "Resource": ["arn:aws:s3:::corp-bucket/*"],
                        "Condition": {condition}
                    }}
                ]
            }}"#
        );
        let deny_bp = format!(
            r#"{{
                "Version": "2012-10-17",
                "Statement": [
                    {{"Effect": "Allow", "Principal": {{"AWS": ["*"]}}, "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]}},
                    {{
                        "Effect": "Deny",
                        "Principal": {{"AWS": ["*"]}},
                        "Action": ["s3:GetObject"],
                        "Resource": ["arn:aws:s3:::corp-bucket/*"],
                        "Condition": {condition}
                    }}
                ]
            }}"#
        );

        let public_acl_only = ctx("x-amz-acl", &["public-read"]);
        let private_acl_only = ctx("x-amz-acl", &["private"]);
        let mut public_with_empty_class = ctx("x-amz-acl", &["public-read"]);
        public_with_empty_class.insert("x-amz-storage-class".to_owned(), Vec::new());

        assert!(
            !eval_policy(&deny_iam, &public_acl_only),
            "IAM Deny must not be bypassed when second key is absent"
        );
        assert!(
            !eval_bucket_policy(&deny_bp, &public_acl_only),
            "Bucket Deny must not be bypassed when second key is absent"
        );
        assert!(
            !eval_policy(&deny_iam, &public_with_empty_class),
            "IAM Deny must treat empty Vec as absent"
        );
        assert!(
            eval_policy(&deny_iam, &private_acl_only),
            "IAM Deny must not match when present key differs"
        );
        assert!(
            eval_bucket_policy(&deny_bp, &private_acl_only),
            "Bucket Deny must not match when present key differs"
        );
    }

    // Allow with multi-key StringEqualsIfExists must allow when the present key matches
    // and the second key is absent, and reject when the present key mismatches.
    let allow_iam = r#"{
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:GetObject"],
            "Resource": ["arn:aws:s3:::corp-bucket/*"],
            "Condition": {
                "StringEqualsIfExists": {
                    "s3:x-amz-server-side-encryption": "aws:kms",
                    "s3:x-amz-acl": "private"
                }
            }
        }]
    }"#;
    assert!(eval_policy(allow_iam, &ctx("x-amz-server-side-encryption", &["aws:kms"])));
    assert!(!eval_policy(allow_iam, &ctx("x-amz-server-side-encryption", &["AES256"])));

    // Quantifiers with multi-key *IfExists: absent key is skipped, present key enforces quantifier.
    let all_str = r#"{"ForAllValues:StringEqualsIfExists":{"s3:x-amz-acl":"private","s3:x-amz-storage-class":"STANDARD"}}"#;
    let any_str = r#"{"ForAnyValue:StringEqualsIfExists":{"s3:x-amz-acl":"private","s3:x-amz-storage-class":"STANDARD"}}"#;
    let all_not = r#"{"ForAllValues:StringNotEqualsIfExists":{"s3:x-amz-acl":"public-read","s3:x-amz-storage-class":"GLACIER"}}"#;
    let any_not = r#"{"ForAnyValue:StringNotEqualsIfExists":{"s3:x-amz-acl":"public-read","s3:x-amz-storage-class":"GLACIER"}}"#;

    assert!(eval(all_str, &ctx("x-amz-acl", &["private"])));
    assert!(!eval(all_str, &ctx("x-amz-acl", &["private", "public-read"])));
    assert!(eval(any_str, &ctx("x-amz-acl", &["private", "public-read"])));
    assert!(!eval(any_str, &ctx("x-amz-acl", &["public-read"])));

    assert!(eval(all_not, &ctx("x-amz-acl", &["private"])));
    assert!(!eval(all_not, &ctx("x-amz-acl", &["private", "public-read"])));
    assert!(eval(any_not, &ctx("x-amz-acl", &["private", "public-read"])));
    assert!(!eval(any_not, &ctx("x-amz-acl", &["public-read"])));

    // Multi-key IpAddressIfExists / NotIpAddressIfExists when aws:SourceIp is [""] (absent)
    // and another key is present, plus Deny fail-closed when aws:SourceIp is malformed.
    let multi_ip = r#"{"IpAddressIfExists":{"aws:SourceIp":"203.0.113.0/24","aws:SourceIp/a":"198.51.100.0/24"}}"#;
    let mut empty_ip_plus_present_a = ctx("SourceIp", &[""]);
    empty_ip_plus_present_a.insert("SourceIp/a".to_owned(), vec!["198.51.100.9".to_owned()]);
    let mut empty_ip_plus_bad_a = ctx("SourceIp", &[""]);
    empty_ip_plus_bad_a.insert("SourceIp/a".to_owned(), vec!["203.0.113.9".to_owned()]);
    assert!(eval(multi_ip, &empty_ip_plus_present_a));
    assert!(!eval(multi_ip, &empty_ip_plus_bad_a));

    let deny_malformed_ip = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]},
            {
                "Effect": "Deny",
                "Action": ["s3:GetObject"],
                "Resource": ["arn:aws:s3:::corp-bucket/*"],
                "Condition": {
                    "ForAnyValue:NotIpAddressIfExists": {
                        "aws:SourceIp": "198.51.100.0/24",
                        "aws:SourceIp/a": "203.0.113.0/24"
                    }
                }
            }
        ]
    }"#;
    // Malformed aws:SourceIp triggers fail-closed Deny while absent aws:SourceIp/a is skipped.
    assert!(!eval_policy(deny_malformed_ip, &ctx("SourceIp", &["not-an-ip"])));
    // Valid IP inside the allowed CIDR does not trigger the Deny.
    assert!(eval_policy(deny_malformed_ip, &ctx("SourceIp", &["198.51.100.9"])));

    // Absent key in StringLikeIfExists / StringNotLikeIfExists with an unresolved variable
    // must short-circuit to true for that key on both Allow and Deny, while a present key
    // with an unresolved variable must still fail closed on Deny even when a sibling key is absent.
    let allow_like_var = r#"{
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:GetObject"],
            "Resource": ["arn:aws:s3:::corp-bucket/*"],
            "Condition": {
                "StringLikeIfExists": {
                    "s3:prefix": "${aws:MissingVar}/*",
                    "s3:x-amz-acl": "private"
                }
            }
        }]
    }"#;
    assert!(eval_policy(allow_like_var, &ctx("x-amz-acl", &["private"])));
    assert!(!eval_policy(allow_like_var, &ctx("x-amz-acl", &["public-read"])));

    let deny_like_unresolved_present = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]},
            {
                "Effect": "Deny",
                "Action": ["s3:GetObject"],
                "Resource": ["arn:aws:s3:::corp-bucket/*"],
                "Condition": {
                    "StringLikeIfExists": {
                        "s3:prefix": "${aws:MissingVar}/*",
                        "s3:delimiter": "/"
                    }
                }
            }
        ]
    }"#;
    // Present s3:prefix fails closed (true) on unresolved variable; absent s3:delimiter is skipped => Deny fires.
    assert!(!eval_policy(deny_like_unresolved_present, &ctx("prefix", &["logs/a"])));
    let mut present_prefix_wrong_delim = ctx("prefix", &["logs/a"]);
    present_prefix_wrong_delim.insert("delimiter".to_owned(), vec!["-".to_owned()]);
    assert!(eval_policy(deny_like_unresolved_present, &present_prefix_wrong_delim));

    let deny_not_like_var = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::corp-bucket/*"]},
            {
                "Effect": "Deny",
                "Action": ["s3:GetObject"],
                "Resource": ["arn:aws:s3:::corp-bucket/*"],
                "Condition": {
                    "StringNotLikeIfExists": {
                        "s3:prefix": "${aws:MissingVar}/*",
                        "s3:x-amz-acl": "private"
                    }
                }
            }
        ]
    }"#;
    // s3:prefix is absent (skipped -> true), x-amz-acl="public-read" != "private" (-> true) => Deny fires!
    assert!(!eval_policy(deny_not_like_var, &ctx("x-amz-acl", &["public-read"])));
    // s3:prefix is absent (skipped -> true), x-amz-acl="private" matches "private" (not-like -> false) => Deny does not fire!
    assert!(eval_policy(deny_not_like_var, &ctx("x-amz-acl", &["private"])));
}
