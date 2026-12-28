// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::policy::Error::{self, InvalidKeyName};
use serde::{Deserialize, Serialize};
use strum::{EnumString, IntoStaticStr};

#[derive(Clone, Eq, PartialEq, Debug, Serialize, Deserialize)]
#[serde(try_from = "&str", untagged)]
pub enum KeyName {
    Aws(AwsKeyName),
    Jwt(JwtKeyName),
    Ldap(LdapKeyName),
    Sts(StsKeyName),
    Svc(SvcKeyName),
    S3(S3KeyName),
    S3Express(S3ExpressKeyName),
    S3Vectors(S3VectorsKeyName),
}

impl TryFrom<&str> for KeyName {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Ok(if value.starts_with("s3:") {
            Self::S3(S3KeyName::try_from(value).map_err(|_| InvalidKeyName(value.into()))?)
        } else if value.starts_with("s3express:") {
            Self::S3Express(S3ExpressKeyName::try_from(value).map_err(|_| InvalidKeyName(value.into()))?)
        } else if value.starts_with("s3vectors:") {
            Self::S3Vectors(S3VectorsKeyName::try_from(value).map_err(|_| InvalidKeyName(value.into()))?)
        } else if value.starts_with("aws:") {
            Self::Aws(AwsKeyName::try_from(value).map_err(|_| InvalidKeyName(value.into()))?)
        } else if value.starts_with("ldap:") {
            Self::Ldap(LdapKeyName::try_from(value).map_err(|_| InvalidKeyName(value.into()))?)
        } else if value.starts_with("sts:") {
            Self::Sts(StsKeyName::try_from(value).map_err(|_| InvalidKeyName(value.into()))?)
        } else if value.starts_with("jwt:") {
            Self::Jwt(JwtKeyName::try_from(value).map_err(|_| InvalidKeyName(value.into()))?)
        } else if value.starts_with("svc:") {
            Self::Svc(SvcKeyName::try_from(value).map_err(|_| InvalidKeyName(value.into()))?)
        } else {
            Err(InvalidKeyName(value.into()))?
        })
    }
}

impl std::str::FromStr for KeyName {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_from(value)
    }
}

/// Canonical condition-map key for the resolved service-account parent.
pub const SVC_TARGET_USER: &str = "TargetUser";

impl KeyName {
    pub const COMMON_KEYS: &'static [KeyName] = &[
        // s3
        KeyName::S3(S3KeyName::S3SignatureVersion),
        KeyName::S3(S3KeyName::S3AuthType),
        KeyName::S3(S3KeyName::S3SignatureAge),
        KeyName::S3(S3KeyName::S3XAmzContentSha256),
        KeyName::S3(S3KeyName::S3LocationConstraint),
        KeyName::S3(S3KeyName::S3VersionId),
        KeyName::S3(S3KeyName::S3ObjectCreationOperation),
        //aws
        KeyName::Aws(AwsKeyName::AWSReferer),
        KeyName::Aws(AwsKeyName::AWSSourceIP),
        KeyName::Aws(AwsKeyName::AWSUserAgent),
        KeyName::Aws(AwsKeyName::AWSSecureTransport),
        KeyName::Aws(AwsKeyName::AWSMultiFactorAuthPresent),
        KeyName::Aws(AwsKeyName::AWSCurrentTime),
        KeyName::Aws(AwsKeyName::AWSEpochTime),
        KeyName::Aws(AwsKeyName::AWSPrincipalType),
        KeyName::Aws(AwsKeyName::AWSUserID),
        KeyName::Aws(AwsKeyName::AWSUsername),
        KeyName::Aws(AwsKeyName::AWSGroups),
        // ldap
        KeyName::Ldap(LdapKeyName::User),
        KeyName::Ldap(LdapKeyName::Username),
        KeyName::Ldap(LdapKeyName::Groups),
        // jwt
        KeyName::Jwt(JwtKeyName::JWTSub),
        KeyName::Jwt(JwtKeyName::JWTIss),
        KeyName::Jwt(JwtKeyName::JWTAud),
        KeyName::Jwt(JwtKeyName::JWTJti),
        KeyName::Jwt(JwtKeyName::JWTName),
        KeyName::Jwt(JwtKeyName::JWTUpn),
        KeyName::Jwt(JwtKeyName::JWTGroups),
        KeyName::Jwt(JwtKeyName::JWTRoles),
        KeyName::Jwt(JwtKeyName::JWTGivenName),
        KeyName::Jwt(JwtKeyName::JWTFamilyName),
        KeyName::Jwt(JwtKeyName::JWTMiddleName),
        KeyName::Jwt(JwtKeyName::JWTNickName),
        KeyName::Jwt(JwtKeyName::JWTPrefUsername),
        KeyName::Jwt(JwtKeyName::JWTProfile),
        KeyName::Jwt(JwtKeyName::JWTPicture),
        KeyName::Jwt(JwtKeyName::JWTWebsite),
        KeyName::Jwt(JwtKeyName::JWTEmail),
        KeyName::Jwt(JwtKeyName::JWTGender),
        KeyName::Jwt(JwtKeyName::JWTBirthdate),
        KeyName::Jwt(JwtKeyName::JWTPhoneNumber),
        KeyName::Jwt(JwtKeyName::JWTAddress),
        KeyName::Jwt(JwtKeyName::JWTScope),
        KeyName::Jwt(JwtKeyName::JWTClientID),
    ];

    pub const fn prefix(&self) -> usize {
        match self {
            KeyName::Aws(_) => "aws:".len(),
            KeyName::Jwt(_) => "jwt:".len(),
            KeyName::Ldap(_) => "ldap:".len(),
            KeyName::Sts(_) => "sts:".len(),
            KeyName::Svc(_) => "svc:".len(),
            KeyName::S3(_) => "s3:".len(),
            KeyName::S3Express(_) => "s3express:".len(),
            KeyName::S3Vectors(_) => "s3vectors:".len(),
        }
    }

    pub fn name(&self) -> &str {
        &Into::<&str>::into(self)[self.prefix()..]
    }

    /// True when the value of this condition key must come from server-verified
    /// state -- the authenticated identity, its validated claims, or the connection
    /// itself -- rather than from raw request input.
    ///
    /// Callers assembling the policy condition map use this to refuse request-supplied
    /// values for these keys. Without that check a caller could satisfy conditions such
    /// as `aws:userid` or `jwt:groups` simply by sending a header of the same name.
    ///
    /// The `s3:` namespace is mixed: `s3:x-amz-*`, `s3:if-match` and `s3:if-none-match`
    /// mirror request headers by design, while the rest (`s3:authType`,
    /// `s3:LocationConstraint`, ...) are computed by the server.
    pub fn is_server_derived(&self) -> bool {
        match self {
            KeyName::Aws(_)
            | KeyName::Jwt(_)
            | KeyName::Ldap(_)
            | KeyName::Sts(_)
            | KeyName::Svc(_)
            | KeyName::S3Express(_)
            | KeyName::S3Vectors(_) => true,
            KeyName::S3(S3KeyName::S3IfMatch | S3KeyName::S3IfNoneMatch) => false,
            KeyName::S3(_) => !self.name().starts_with("x-amz-"),
        }
    }

    /// Names (prefix stripped) of the well-known condition keys that request input
    /// must never populate. See [`KeyName::is_server_derived`].
    pub fn server_derived_key_names() -> impl Iterator<Item = &'static str> {
        Self::COMMON_KEYS
            .iter()
            .filter(|k| k.is_server_derived())
            .map(|k| k.name())
            .chain([SVC_TARGET_USER])
    }

    /// Returns the policy variable form of the key, e.g. `${jwt:sub}`.
    pub fn var_name(&self) -> String {
        format!("${{{}}}", Into::<&str>::into(self))
    }
}

impl From<&KeyName> for &'static str {
    fn from(k: &KeyName) -> Self {
        match k {
            KeyName::Aws(aws) => aws.into(),
            KeyName::Jwt(jwt) => jwt.into(),
            KeyName::Ldap(ldap) => ldap.into(),
            KeyName::Sts(sts) => sts.into(),
            KeyName::Svc(svc) => svc.into(),
            KeyName::S3(s3) => s3.into(),
            KeyName::S3Express(s3express) => s3express.into(),
            KeyName::S3Vectors(s3vectors) => s3vectors.into(),
        }
    }
}

/// S3 Express One Zone server-derived condition keys.
#[derive(Clone, EnumString, Debug, IntoStaticStr, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "&str", into = "&str")]
pub enum S3ExpressKeyName {
    #[strum(serialize = "s3express:SessionMode")]
    SessionMode,
    #[strum(serialize = "s3express:LocationName")]
    LocationName,
    #[strum(serialize = "s3express:AccessPointArn")]
    AccessPointArn,
}

/// S3 Vectors conditions populated from validated requests and resource metadata.
#[derive(Clone, EnumString, Debug, IntoStaticStr, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "&str", into = "&str")]
pub enum S3VectorsKeyName {
    #[strum(serialize = "s3vectors:VectorBucketTag")]
    VectorBucketTag,
    #[strum(serialize = "s3vectors:kmsKeyArn")]
    KmsKeyArn,
    #[strum(serialize = "s3vectors:sseType")]
    SseType,
}

#[derive(Clone, EnumString, Debug, IntoStaticStr, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "&str", into = "&str")]
pub enum S3KeyName {
    #[strum(serialize = "s3:ObjectCreationOperation")]
    S3ObjectCreationOperation,

    #[strum(serialize = "s3:x-amz-copy-source")]
    S3XAmzCopySource,

    #[strum(serialize = "s3:x-amz-server-side-encryption")]
    S3XAmzServerSideEncryption,

    #[strum(serialize = "s3:x-amz-server-side-encryption-customer-algorithm")]
    S3XAmzServerSideEncryptionCustomerAlgorithm,

    #[strum(serialize = "s3:x-amz-server-side-encryption-aws-kms-key-id")]
    S3XAmzServerSideEncryptionAwsKmsKeyId,

    #[strum(serialize = "s3:x-amz-server-side-encryption-bucket-key-enabled")]
    S3XAmzServerSideEncryptionBucketKeyEnabled,

    #[strum(serialize = "s3:signatureversion")]
    S3SignatureVersion,

    #[strum(serialize = "s3:authType")]
    S3AuthType,

    #[strum(serialize = "s3:signatureAge")]
    S3SignatureAge,

    #[strum(serialize = "s3:x-amz-content-sha256")]
    S3XAmzContentSha256,

    #[strum(serialize = "s3:x-amz-acl")]
    S3XAmzAcl,

    #[strum(serialize = "s3:LocationConstraint")]
    S3LocationConstraint,

    #[strum(to_string = "s3:versionid", serialize = "s3:VersionId")]
    S3VersionId,

    #[strum(serialize = "s3:object-lock-retain-until-date")]
    S3ObjectLockRetainUntilDate,

    #[strum(serialize = "s3:object-lock-remaining-retention-days")]
    S3ObjectLockRemainingRetentionDays,

    #[strum(serialize = "s3:object-lock-legal-hold")]
    S3ObjectLockLegalHold,

    #[strum(serialize = "s3:object-lock-mode")]
    S3ObjectLockMode,

    #[strum(serialize = "s3:max-keys")]
    S3MaxKeys,

    #[strum(serialize = "s3:x-amz-metadata-directive")]
    S3XAmzMetadataDirective,

    #[strum(serialize = "s3:x-amz-storage-class")]
    S3XAmzStorageClass,

    #[strum(serialize = "s3:prefix")]
    S3Prefix,

    #[strum(serialize = "s3:delimiter")]
    S3Delimiter,

    #[strum(serialize = "s3:x-amz-grant-full-control")]
    S3XAmzGrantFullControl,

    #[strum(serialize = "s3:x-amz-grant-read")]
    S3XAmzGrantRead,

    #[strum(serialize = "s3:x-amz-grant-write")]
    S3XAmzGrantWrite,

    #[strum(serialize = "s3:x-amz-grant-read-acp")]
    S3XAmzGrantReadAcp,

    #[strum(serialize = "s3:x-amz-grant-write-acp")]
    S3XAmzGrantWriteAcp,

    #[strum(serialize = "s3:if-match")]
    S3IfMatch,

    #[strum(serialize = "s3:if-none-match")]
    S3IfNoneMatch,

    #[strum(serialize = "s3:ExistingObjectTag")]
    S3ExistingObjectTag,
    #[strum(serialize = "s3:RequestObjectTagKeys")]
    S3RequestObjectTagKeys,
    #[strum(serialize = "s3:RequestObjectTag")]
    S3RequestObjectTag,
}

#[derive(Clone, EnumString, Debug, IntoStaticStr, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "&str", into = "&str")]
pub enum JwtKeyName {
    #[strum(serialize = "jwt:sub")]
    JWTSub,

    #[strum(serialize = "jwt:iss")]
    JWTIss,

    #[strum(serialize = "jwt:aud")]
    JWTAud,

    #[strum(serialize = "jwt:jti")]
    JWTJti,

    #[strum(serialize = "jwt:name")]
    JWTName,

    #[strum(serialize = "jwt:upn")]
    JWTUpn,

    #[strum(serialize = "jwt:groups")]
    JWTGroups,

    #[strum(serialize = "jwt:roles")]
    JWTRoles,

    #[strum(serialize = "jwt:given_name")]
    JWTGivenName,

    #[strum(serialize = "jwt:family_name")]
    JWTFamilyName,

    #[strum(serialize = "jwt:middle_name")]
    JWTMiddleName,

    #[strum(serialize = "jwt:nickname")]
    JWTNickName,

    #[strum(serialize = "jwt:preferred_username")]
    JWTPrefUsername,

    #[strum(serialize = "jwt:profile")]
    JWTProfile,

    #[strum(serialize = "jwt:picture")]
    JWTPicture,

    #[strum(serialize = "jwt:website")]
    JWTWebsite,

    #[strum(serialize = "jwt:email")]
    JWTEmail,

    #[strum(serialize = "jwt:gender")]
    JWTGender,

    #[strum(serialize = "jwt:birthdate")]
    JWTBirthdate,

    #[strum(serialize = "jwt:phone_number")]
    JWTPhoneNumber,

    #[strum(serialize = "jwt:address")]
    JWTAddress,

    #[strum(serialize = "jwt:scope")]
    JWTScope,

    #[strum(serialize = "jwt:client_id")]
    JWTClientID,
}

#[derive(Clone, EnumString, Debug, IntoStaticStr, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "&str", into = "&str")]
pub enum SvcKeyName {
    #[strum(serialize = "svc:DurationSeconds")]
    SVCDurationSeconds,
    #[strum(serialize = "svc:TargetUser")]
    TargetUser,
}

#[derive(Clone, EnumString, Debug, IntoStaticStr, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "&str", into = "&str")]
pub enum LdapKeyName {
    #[strum(serialize = "ldap:user")]
    User,

    #[strum(serialize = "ldap:username")]
    Username,

    #[strum(serialize = "ldap:groups")]
    Groups,
}

#[derive(Clone, EnumString, Debug, IntoStaticStr, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "&str", into = "&str")]
pub enum StsKeyName {
    #[strum(serialize = "sts:DurationSeconds")]
    STSDurationSeconds,
}

#[derive(Clone, EnumString, Debug, IntoStaticStr, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "&str", into = "&str")]
pub enum AwsKeyName {
    #[strum(serialize = "aws:RequestTag")]
    AWSRequestTag,

    #[strum(serialize = "aws:ResourceTag")]
    AWSResourceTag,

    #[strum(serialize = "aws:TagKeys")]
    AWSTagKeys,

    #[strum(serialize = "aws:RequestedRegion")]
    AWSRequestedRegion,

    #[strum(serialize = "aws:Referer")]
    AWSReferer,

    #[strum(serialize = "aws:SourceIp")]
    AWSSourceIP,

    #[strum(serialize = "aws:UserAgent")]
    AWSUserAgent,

    #[strum(serialize = "aws:SecureTransport")]
    AWSSecureTransport,

    #[strum(serialize = "aws:MultiFactorAuthPresent")]
    AWSMultiFactorAuthPresent,

    #[strum(serialize = "aws:CurrentTime")]
    AWSCurrentTime,

    #[strum(serialize = "aws:EpochTime")]
    AWSEpochTime,

    #[strum(serialize = "aws:principaltype")]
    AWSPrincipalType,

    #[strum(serialize = "aws:userid")]
    AWSUserID,

    #[strum(serialize = "aws:username")]
    AWSUsername,

    #[strum(serialize = "aws:groups")]
    AWSGroups,

    #[strum(to_string = "aws:SourceArn", serialize = "aws:SourceARN")]
    AWSSourceArn,

    #[strum(serialize = "aws:SourceAccount")]
    AWSSourceAccount,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use test_case::test_case;

    #[test]
    fn object_creation_operation_is_registered_as_server_derived() {
        let key = KeyName::try_from("s3:ObjectCreationOperation").expect("AWS object creation condition key should parse");
        assert_eq!(key.name(), "ObjectCreationOperation");
        assert!(key.is_server_derived());
        assert!(KeyName::server_derived_key_names().any(|name| name == "ObjectCreationOperation"));
        assert_eq!(
            serde_json::to_string(&key).expect("condition key should serialize"),
            "\"s3:ObjectCreationOperation\""
        );
    }

    #[test_case(KeyName::Aws(AwsKeyName::AWSSourceIP), "${aws:SourceIp}")]
    #[test_case(KeyName::Aws(AwsKeyName::AWSMultiFactorAuthPresent), "${aws:MultiFactorAuthPresent}")]
    #[test_case(KeyName::Jwt(JwtKeyName::JWTPrefUsername), "${jwt:preferred_username}")]
    #[test_case(KeyName::Ldap(LdapKeyName::Username), "${ldap:username}")]
    #[test_case(KeyName::S3(S3KeyName::S3LocationConstraint), "${s3:LocationConstraint}")]
    fn var_name_matches_policy_variable_syntax(key: KeyName, expected: &str) {
        assert_eq!(key.var_name(), expected);
    }

    #[test_case("s3:x-amz-copy-source", KeyName::S3(S3KeyName::S3XAmzCopySource))]
    #[test_case("s3:VersionId", KeyName::S3(S3KeyName::S3VersionId) ; "aws_version_id")]
    #[test_case("s3:versionid", KeyName::S3(S3KeyName::S3VersionId) ; "minio_version_id")]
    #[test_case("s3:object-lock-mode", KeyName::S3(S3KeyName::S3ObjectLockMode))]
    #[test_case("s3:object-lock-legal-hold", KeyName::S3(S3KeyName::S3ObjectLockLegalHold))]
    #[test_case(
        "s3:object-lock-remaining-retention-days",
        KeyName::S3(S3KeyName::S3ObjectLockRemainingRetentionDays)
    )]
    #[test_case("s3:if-match", KeyName::S3(S3KeyName::S3IfMatch))]
    #[test_case("s3:if-none-match", KeyName::S3(S3KeyName::S3IfNoneMatch))]
    #[test_case("aws:SecureTransport", KeyName::Aws(AwsKeyName::AWSSecureTransport))]
    #[test_case("aws:MultiFactorAuthPresent", KeyName::Aws(AwsKeyName::AWSMultiFactorAuthPresent))]
    #[test_case("jwt:sub", KeyName::Jwt(JwtKeyName::JWTSub))]
    #[test_case("ldap:user", KeyName::Ldap(LdapKeyName::User))]
    #[test_case("sts:DurationSeconds", KeyName::Sts(StsKeyName::STSDurationSeconds))]
    #[test_case("svc:DurationSeconds", KeyName::Svc(SvcKeyName::SVCDurationSeconds))]
    fn key_name_from_str_successful(val: &str, except: KeyName) {
        let key_name = KeyName::try_from(val);
        assert_eq!(key_name, Ok(except));
    }

    #[test_case("S3:x-amz-copy-source")]
    #[test_case("aWs:SecureTransport")]
    #[test_case("jwt:suB")]
    #[test_case("ldap:us")]
    #[test_case("DurationSeconds")]
    fn key_name_from_str_failed(val: &str) {
        assert_eq!(KeyName::try_from(val), Err(InvalidKeyName(val.to_string())));
    }

    #[test_case("s3:x-amz-copy-source", KeyName::S3(S3KeyName::S3XAmzCopySource))]
    #[test_case("s3:VersionId", KeyName::S3(S3KeyName::S3VersionId) ; "aws_version_id")]
    #[test_case("s3:versionid", KeyName::S3(S3KeyName::S3VersionId) ; "minio_version_id")]
    #[test_case("s3:object-lock-mode", KeyName::S3(S3KeyName::S3ObjectLockMode))]
    #[test_case("s3:object-lock-legal-hold", KeyName::S3(S3KeyName::S3ObjectLockLegalHold))]
    #[test_case(
        "s3:object-lock-remaining-retention-days",
        KeyName::S3(S3KeyName::S3ObjectLockRemainingRetentionDays)
    )]
    #[test_case("s3:if-match", KeyName::S3(S3KeyName::S3IfMatch))]
    #[test_case("s3:if-none-match", KeyName::S3(S3KeyName::S3IfNoneMatch))]
    #[test_case("aws:SecureTransport", KeyName::Aws(AwsKeyName::AWSSecureTransport))]
    #[test_case("aws:MultiFactorAuthPresent", KeyName::Aws(AwsKeyName::AWSMultiFactorAuthPresent))]
    #[test_case("jwt:sub", KeyName::Jwt(JwtKeyName::JWTSub))]
    #[test_case("ldap:user", KeyName::Ldap(LdapKeyName::User))]
    #[test_case("sts:DurationSeconds", KeyName::Sts(StsKeyName::STSDurationSeconds))]
    #[test_case("svc:DurationSeconds", KeyName::Svc(SvcKeyName::SVCDurationSeconds))]
    fn key_name_deserialize(val: &str, except: KeyName) {
        #[derive(Deserialize)]
        struct TestCase {
            data: KeyName,
        }

        let data = format!("{{\"data\":\"{val}\"}}");
        let data: TestCase = serde_json::from_str(data.as_str()).expect("unmarshal failed");
        assert_eq!(data.data, except);
    }

    #[test_case("s3:x-amz-copy-source", KeyName::S3(S3KeyName::S3XAmzCopySource))]
    #[test_case("s3:versionid", KeyName::S3(S3KeyName::S3VersionId))]
    #[test_case("s3:object-lock-mode", KeyName::S3(S3KeyName::S3ObjectLockMode))]
    #[test_case("s3:object-lock-legal-hold", KeyName::S3(S3KeyName::S3ObjectLockLegalHold))]
    #[test_case(
        "s3:object-lock-remaining-retention-days",
        KeyName::S3(S3KeyName::S3ObjectLockRemainingRetentionDays)
    )]
    #[test_case("s3:if-match", KeyName::S3(S3KeyName::S3IfMatch))]
    #[test_case("s3:if-none-match", KeyName::S3(S3KeyName::S3IfNoneMatch))]
    #[test_case("aws:SecureTransport", KeyName::Aws(AwsKeyName::AWSSecureTransport))]
    #[test_case("aws:MultiFactorAuthPresent", KeyName::Aws(AwsKeyName::AWSMultiFactorAuthPresent))]
    #[test_case("jwt:sub", KeyName::Jwt(JwtKeyName::JWTSub))]
    #[test_case("ldap:user", KeyName::Ldap(LdapKeyName::User))]
    #[test_case("sts:DurationSeconds", KeyName::Sts(StsKeyName::STSDurationSeconds))]
    #[test_case("svc:DurationSeconds", KeyName::Svc(SvcKeyName::SVCDurationSeconds))]
    fn key_name_serialize(except: &str, value: KeyName) {
        #[derive(Serialize)]
        struct TestCase {
            data: KeyName,
        }

        let except = format!("{{\"data\":\"{except}\"}}");
        let data = serde_json::to_string(&TestCase { data: value }).expect("marshal failed");
        assert_eq!(data, except);
    }

    #[test_case("s3:if-match", "if-match")]
    #[test_case("s3:if-none-match", "if-none-match")]
    fn conditional_write_key_names_match_request_header_names(key: &str, header: &str) {
        let key_name = KeyName::try_from(key).expect("conditional write key must parse");
        assert_eq!(key_name.name(), header);
        assert!(!key_name.is_server_derived(), "{key} is filled from a request header");
    }

    #[test]
    fn key_name_from_str_supports_jwt_roles() {
        assert!(KeyName::try_from("jwt:roles").is_ok());
    }

    #[test_case(
        "s3:x-amz-server-side-encryption-aws-kms-key-id",
        "x-amz-server-side-encryption-aws-kms-key-id"
    )]
    #[test_case(
        "s3:x-amz-server-side-encryption-bucket-key-enabled",
        "x-amz-server-side-encryption-bucket-key-enabled"
    )]
    fn sse_kms_condition_keys_match_request_header_names(key: &str, header: &str) {
        let key_name = KeyName::try_from(key).expect("SSE-KMS condition key must parse");
        assert_eq!(key_name.name(), header);
        assert!(!key_name.is_server_derived(), "{key} is filled from a request header");
    }
}
