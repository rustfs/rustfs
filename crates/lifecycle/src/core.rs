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

use rustfs_config::{DEFAULT_ILM_DAY_SECS, ENV_ILM_DEBUG_DAY_SECS, ENV_ILM_PROCESS_TIME, ENV_ILM_PROCESS_TIME_DEPRECATED};
use rustfs_gateway_types::persistence::PersistedObjectLockConfiguration as ObjectLockConfiguration;
use rustfs_gateway_types::persistence::{
    PersistedLifecycleConfiguration, PersistedLifecycleExpiration, PersistedLifecycleFilter, PersistedLifecycleRule,
    PersistedNoncurrentVersionTransition, PersistedTransition, PersistedTransitionMinimum,
};
use rustfs_replication::{ReplicationStatusType, VersionPurgeStatusType};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use time::macros::offset;
use time::{self, Duration, OffsetDateTime};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::rule::{Filter, NoncurrentVersionTransitionOps, TransitionOps, is_midnight};

pub const TRANSITION_COMPLETE: &str = "complete";
pub const TRANSITION_PENDING: &str = "pending";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_LIFECYCLE: &str = "lifecycle";
const EVENT_LIFECYCLE_EXPIRY_COMPUTED: &str = "lifecycle_expiry_computed";
const EVENT_LIFECYCLE_DEBUG_DAY_SECS: &str = "lifecycle_debug_day_secs";
const EVENT_LIFECYCLE_NONCURRENT_EXPIRY_SKIPPED: &str = "lifecycle_noncurrent_expiry_skipped";
const METRIC_LIFECYCLE_INVALID_MOD_TIME_TOTAL: &str = "rustfs_lifecycle_invalid_mod_time_total";
const ERR_LIFECYCLE_NO_RULE: &str = "Lifecycle configuration should have at least one rule";
const ERR_LIFECYCLE_DUPLICATE_ID: &str = "Rule ID must be unique. Found same ID for more than one rule";
const _ERR_XML_NOT_WELL_FORMED: &str =
    "The XML you provided was not well-formed or did not validate against our published schema";
const ERR_LIFECYCLE_BUCKET_LOCKED: &str =
    "ExpiredObjectAllVersions element and DelMarkerExpiration action cannot be used on an object locked bucket";
const ERR_LIFECYCLE_TOO_MANY_RULES: &str = "Lifecycle configuration should have at most 1000 rules";
const ERR_LIFECYCLE_INVALID_EXPIRATION_DAYS: &str = "'Days' for Expiration action must be a positive integer";
const ERR_LIFECYCLE_EXPIRATION_DAYS_DATE_CONFLICT: &str = "Expiration cannot specify both Days and Date";
const ERR_LIFECYCLE_MULTIPLE_TRANSITIONS: &str = "Only one Transition action per lifecycle rule is supported";
const ERR_LIFECYCLE_MULTIPLE_NONCURRENT_TRANSITIONS: &str =
    "Only one NoncurrentVersionTransition action per lifecycle rule is supported";
const ERR_LIFECYCLE_INVALID_NONCURRENT_EXPIRATION_DAYS: &str =
    "'NoncurrentDays' for NoncurrentVersionExpiration action must be a positive integer";
const ERR_LIFECYCLE_INVALID_ABORT_INCOMPLETE_MPU_DAYS: &str =
    "'DaysAfterInitiation' for AbortIncompleteMultipartUpload action must be a positive integer";
const ERR_LIFECYCLE_INVALID_EXPIRATION_DATE_NOT_MIDNIGHT: &str = "Expiration.Date must be at midnight UTC";
const ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_DELETE_MARKER: &str =
    "ExpiredObjectDeleteMarker cannot be specified with Days or Date";
const ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_ALL_VERSIONS: &str =
    "Days must be a positive integer and Date must not be specified inside Expiration with ExpiredObjectAllVersions";
const ERR_LIFECYCLE_INVALID_DEL_MARKER_EXPIRATION_DAYS: &str = "Days must be a positive integer with DelMarkerExpiration";
const ERR_LIFECYCLE_INVALID_RULE_ID_TOO_LONG: &str = "Rule ID must be at most 255 characters";
const ERR_LIFECYCLE_INVALID_RULE_ID_CHARS: &str = "Lifecycle rule ID must not contain control characters";
const ERR_LIFECYCLE_INVALID_RULE_ID_EMPTY: &str = "Rule ID must not be empty";
const ERR_LIFECYCLE_INVALID_RULE_STATUS: &str = "Rule status must be either Enabled or Disabled";
const ERR_LIFECYCLE_DEL_MARKER_WITH_TAGS: &str = "Rule with DelMarkerExpiration cannot have tags based filtering";
const ERR_LIFECYCLE_EXPIRED_OBJECT_DELETE_MARKER_WITH_TAGS: &str =
    "Rule with ExpiredObjectDeleteMarker cannot have tags based filtering";
const ERR_LIFECYCLE_RULE_MUST_HAVE_ACTION: &str = "Rule must have at least one of Expiration, Transition, NoncurrentVersionExpiration, NoncurrentVersionTransition, or DelMarkerExpiration";
const ERR_LIFECYCLE_PREFIX_FILTER_CONFLICT: &str = "Legacy Prefix and Filter cannot both be present in a lifecycle rule. Use Filter.Prefix instead of the top-level Prefix element.";
const ERR_LIFECYCLE_INVALID_NEWER_NONCURRENT_VERSIONS: &str = "'NewerNoncurrentVersions' must be a non-negative integer";
const ERR_LIFECYCLE_FILTER_AND_TOO_FEW_PREDICATES: &str = "Filter And must contain at least two predicates";
const ERR_LIFECYCLE_FILTER_TOO_MANY_PREDICATES: &str = "Filter has too many predicates";
const ERR_LIFECYCLE_FILTER_DUPLICATE_TAG_KEY: &str = "Filter must not repeat a tag key";
const ERR_LIFECYCLE_FILTER_MISSING_TAG_KEY: &str = "Lifecycle filter Tag requires a Key";
const ERR_LIFECYCLE_FILTER_INVALID_TAG: &str = "Tag key must be 1-128 characters and tag value must be at most 256 characters";
const ERR_LIFECYCLE_FILTER_NEGATIVE_SIZE: &str = "ObjectSizeGreaterThan and ObjectSizeLessThan must not be negative";
const ERR_LIFECYCLE_FILTER_SIZE_RANGE: &str = "ObjectSizeGreaterThan must be smaller than ObjectSizeLessThan";
/// Longest tag key S3 accepts.
const MAX_TAG_KEY_LEN: usize = 128;
/// Longest tag value S3 accepts.
const MAX_TAG_VALUE_LEN: usize = 256;

/// A validation failure that the S3 boundary must answer with `MalformedXML`
/// rather than `InvalidArgument`: the document does not match the published
/// schema shape (wrong number of `Filter` predicates, a one-member `And`).
///
/// Everything else stays [`std::io::ErrorKind::Other`], which the boundary
/// already maps to `InvalidArgument`.
pub const LIFECYCLE_MALFORMED_XML_ERROR_KIND: std::io::ErrorKind = std::io::ErrorKind::InvalidData;

/// A persisted rule that could never have passed validation. Callers that can
/// report an error surface it; evaluation itself stays fail-closed and takes
/// no action for the rule.
pub const LIFECYCLE_CORRUPT_RULE_ERROR_KIND: std::io::ErrorKind = std::io::ErrorKind::InvalidData;

/// Parses a lifecycle date without truncating its precision or offset.
pub fn parse_lifecycle_date(value: &str) -> Result<OffsetDateTime, std::io::Error> {
    OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
        .map_err(|error| std::io::Error::new(LIFECYCLE_CORRUPT_RULE_ERROR_KIND, error))
}

/// Keeps the original date precision until the persistence or wire encoder runs.
pub fn format_lifecycle_date(value: OffsetDateTime) -> Result<String, std::io::Error> {
    value
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|error| std::io::Error::new(LIFECYCLE_CORRUPT_RULE_ERROR_KIND, error))
}

fn evaluation_date(value: &str) -> Option<OffsetDateTime> {
    match parse_lifecycle_date(value) {
        Ok(date) => Some(date),
        Err(error) => {
            warn!(event = "lifecycle_invalid_date", error = %error, "Refusing an unreadable lifecycle date");
            None
        }
    }
}

fn malformed_xml_error(message: &'static str) -> std::io::Error {
    std::io::Error::new(LIFECYCLE_MALFORMED_XML_ERROR_KIND, message)
}

/// The retention count a rule keeps, or `None` when the persisted value is
/// negative — a shape PUT validation rejects, so reaching it means the rule
/// came from older persistence or an import.
///
/// A negative count must never be read as "retain everything": that is how an
/// invalid configuration silently stopped deleting versions (backlog#2201).
pub fn retained_noncurrent_versions(count: i32) -> Option<usize> {
    usize::try_from(count).ok()
}

/// Does any rule carry a retention count that validation would have rejected?
pub fn lifecycle_has_corrupt_retention_count(lc: &PersistedLifecycleConfiguration) -> bool {
    lc.rules.iter().any(rule_has_corrupt_retention_count)
}

fn rule_has_corrupt_retention_count(rule: &PersistedLifecycleRule) -> bool {
    let expiration_count = rule
        .noncurrent_version_expiration
        .as_ref()
        .and_then(|expiration| expiration.newer_noncurrent_versions);
    let transition_counts = rule
        .noncurrent_version_transitions
        .iter()
        .flatten()
        .filter_map(|transition| transition.newer_noncurrent_versions);
    expiration_count
        .into_iter()
        .chain(transition_counts)
        .any(|count| retained_noncurrent_versions(count).is_none())
}

pub use rustfs_scanner_metrics::metrics::IlmAction;

#[async_trait::async_trait]
pub trait RuleValidate {
    fn validate(&self) -> Result<(), std::io::Error>;
}

#[async_trait::async_trait]
impl RuleValidate for PersistedLifecycleRule {
    /*fn validate_id(&self) -> Result<()> {
        if self.id.len() > 255 {
            return errInvalidRuleID;
        }
        Ok(())
    }

    fn validate_status(&self) -> Result<()> {
        if self.status.len() == 0 {
            return ErrEmptyRuleStatus;
        }

        if self.status != Enabled && self.status != Disabled {
            return ErrInvalidRuleStatus;
        }
        Ok(())
    }

    fn validate_expiration(&self) -> Result<()> {
        self.expiration.validate();
    }

    fn validate_noncurrent_expiration(&self) -> Result<()> {
        self.noncurrent_version_expiration.validate()
    }

    fn validate_prefix_and_filter(&self) -> Result<()> {
        if !self.prefix.set && self.Filter.isempty() || self.prefix.set && !self.filter.isempty() {
            return ErrXMLNotWellFormed;
        }
        if !self.prefix.set {
            return self.filter.validate();
        }
        Ok(())
    }

    fn validate_transition(&self) -> Result<()> {
        self.Transition.Validate()
    }

    fn validate_noncurrent_transition(&self) -> Result<()> {
        self.NoncurrentVersionTransition.Validate()
    }

    fn get_prefix(&self) -> String {
        if p := self.Prefix.String(); p != "" {
          return p
        }
        if p := self.Filter.Prefix.String(); p != "" {
          return p
        }
        if p := self.Filter.And.Prefix.String(); p != "" {
          return p
        }
        "".to_string()
    }*/

    fn validate(&self) -> Result<(), std::io::Error> {
        // S3 standard: Legacy Prefix and Filter cannot both be present.
        // An empty prefix is treated as "not set" and is allowed with a Filter.
        let has_legacy_prefix = self.prefix.as_deref().is_some_and(|p| !p.is_empty());
        let has_filter = self.filter.is_some();
        if has_legacy_prefix && has_filter {
            return Err(std::io::Error::other(ERR_LIFECYCLE_PREFIX_FILTER_CONFLICT));
        }

        if let Some(filter) = self.filter.as_ref() {
            validate_lifecycle_filter(filter)?;
        }

        // A negative retention count was accepted and then read as "retain
        // (almost) everything" during evaluation, so an HTTP-accepted rule
        // silently stopped deleting versions (backlog#2201).
        if rule_has_corrupt_retention_count(self) {
            return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_NEWER_NONCURRENT_VERSIONS));
        }

        // Rule with DelMarkerExpiration cannot have tags based filtering
        let has_tag_filter = self
            .filter
            .as_ref()
            .is_some_and(|f| f.tag.is_some() || f.and.as_ref().and_then(|a| a.tags.as_ref()).is_some());
        if has_tag_filter && self.del_marker_expiration.is_some() {
            return Err(std::io::Error::other(ERR_LIFECYCLE_DEL_MARKER_WITH_TAGS));
        }
        if has_tag_filter
            && self
                .expiration
                .as_ref()
                .is_some_and(|expiration| expiration.expired_object_delete_marker.is_some_and(|v| v))
        {
            return Err(std::io::Error::other(ERR_LIFECYCLE_EXPIRED_OBJECT_DELETE_MARKER_WITH_TAGS));
        }
        if let Some(expiration) = &self.expiration
            && expiration.expired_object_delete_marker.is_some()
            && (expiration.days.is_some() || expiration.date.is_some())
        {
            return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_DELETE_MARKER));
        }
        if self
            .del_marker_expiration
            .as_ref()
            .is_some_and(|expiration| expiration.days.is_none_or(|days| days < 1))
        {
            return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_DEL_MARKER_EXPIRATION_DAYS));
        }
        // Rule must have at least one action
        let has_expiration = self.expiration.as_ref().is_some_and(|expiration| {
            expiration.days.is_some() || expiration.date.is_some() || expiration.expired_object_delete_marker.is_some()
        });
        let has_transition = self.transitions.as_ref().is_some_and(|t| !t.is_empty());
        // `NewerNoncurrentVersions` on its own is a MinIO extension, not an AWS
        // form: it keeps the newest N noncurrent versions and expires the rest
        // with no age condition. RustFS accepts it for MinIO compatibility, so
        // it has to count as an action here — otherwise a count-only rule was
        // rejected as actionless (backlog#2201).
        let has_noncurrent_expiration = self.noncurrent_version_expiration.as_ref().is_some_and(|expiration| {
            expiration.noncurrent_days.is_some() || expiration.newer_noncurrent_versions.is_some_and(|count| count > 0)
        });
        let has_noncurrent_transition = self
            .noncurrent_version_transitions
            .as_ref()
            .and_then(|t| t.first())
            .and_then(|t| t.storage_class.as_ref())
            .is_some();
        let has_abort_incomplete_multipart_upload = self.abort_incomplete_multipart_upload.is_some();
        let has_del_marker_expiration = self
            .del_marker_expiration
            .as_ref()
            .and_then(|d| d.days)
            .is_some_and(|d| d > 0);
        if !has_expiration
            && !has_transition
            && !has_noncurrent_expiration
            && !has_noncurrent_transition
            && !has_abort_incomplete_multipart_upload
            && !has_del_marker_expiration
        {
            return Err(std::io::Error::other(ERR_LIFECYCLE_RULE_MUST_HAVE_ACTION));
        }
        Ok(())
    }
}

/// Structural validation for `PersistedLifecycleFilter`.
///
/// The optional persistence fields still need the S3 schema constraints to be
/// checked here: at most one top-level predicate, an `And` that actually
/// combines at least two, no repeated tag key, tag key/value limits, and a
/// coherent non-negative size range (backlog#2201).
///
/// A filter with no predicate at all stays valid: AWS documents an empty
/// `Filter` as "applies to every object in the bucket", and rejecting it would
/// break the most common way to write an unconditional rule.
fn validate_lifecycle_filter(filter: &PersistedLifecycleFilter) -> Result<(), std::io::Error> {
    let top_level_predicates = usize::from(filter.prefix.is_some())
        + usize::from(filter.tag.is_some())
        + usize::from(filter.object_size_greater_than.is_some())
        + usize::from(filter.object_size_less_than.is_some())
        + usize::from(filter.and.is_some());
    if top_level_predicates > 1 {
        return Err(malformed_xml_error(ERR_LIFECYCLE_FILTER_TOO_MANY_PREDICATES));
    }

    if let Some(tag) = filter.tag.as_ref() {
        validate_lifecycle_tag(tag)?;
    }

    if let Some(and) = filter.and.as_ref() {
        let tags = and.tags.as_deref().unwrap_or(&[]);
        let and_predicates = usize::from(and.prefix.is_some())
            + tags.len()
            + usize::from(and.object_size_greater_than.is_some())
            + usize::from(and.object_size_less_than.is_some());
        if and_predicates < 2 {
            return Err(malformed_xml_error(ERR_LIFECYCLE_FILTER_AND_TOO_FEW_PREDICATES));
        }
        let mut seen_keys = HashSet::with_capacity(tags.len());
        for tag in tags {
            validate_lifecycle_tag(tag)?;
            let key = tag.key.as_deref().unwrap_or_default();
            if !seen_keys.insert(key) {
                return Err(std::io::Error::other(ERR_LIFECYCLE_FILTER_DUPLICATE_TAG_KEY));
            }
        }
        validate_lifecycle_size_bounds(and.object_size_greater_than, and.object_size_less_than)?;
    }

    validate_lifecycle_size_bounds(filter.object_size_greater_than, filter.object_size_less_than)?;

    Ok(())
}

/// A missing Key violates the XML schema. An explicit empty Key is a value error.
fn validate_lifecycle_tag(tag: &rustfs_gateway_types::persistence::PersistedLifecycleTag) -> Result<(), std::io::Error> {
    let Some(key) = tag.key.as_deref() else {
        return Err(malformed_xml_error(ERR_LIFECYCLE_FILTER_MISSING_TAG_KEY));
    };
    let Some(value) = tag.value.as_deref() else {
        return Err(std::io::Error::other(ERR_LIFECYCLE_FILTER_INVALID_TAG));
    };
    if key.is_empty() || key.chars().count() > MAX_TAG_KEY_LEN || value.chars().count() > MAX_TAG_VALUE_LEN {
        return Err(std::io::Error::other(ERR_LIFECYCLE_FILTER_INVALID_TAG));
    }
    Ok(())
}

pub(crate) fn validate_lifecycle_size_bounds(greater_than: Option<i64>, less_than: Option<i64>) -> Result<(), std::io::Error> {
    if greater_than.is_some_and(|size| size < 0) || less_than.is_some_and(|size| size < 0) {
        return Err(std::io::Error::other(ERR_LIFECYCLE_FILTER_NEGATIVE_SIZE));
    }
    if let (Some(greater_than), Some(less_than)) = (greater_than, less_than)
        && greater_than >= less_than
    {
        return Err(std::io::Error::other(ERR_LIFECYCLE_FILTER_SIZE_RANGE));
    }
    Ok(())
}

fn lifecycle_rule_prefix(rule: &PersistedLifecycleRule) -> Option<&str> {
    // Prefer a non-empty legacy prefix; treat an empty legacy prefix as if it were not set
    if let Some(p) = rule.prefix.as_deref()
        && !p.is_empty()
    {
        return Some(p);
    }

    let filter = rule.filter.as_ref()?;

    if let Some(p) = filter.prefix.as_deref() {
        return Some(p);
    }

    filter.and.as_ref().and_then(|and| and.prefix.as_deref())
}

pub(crate) fn lifecycle_mod_time(obj: &ObjectOpts) -> Option<OffsetDateTime> {
    let reason = match obj.mod_time {
        None => "missing",
        Some(mod_time) if mod_time < OffsetDateTime::UNIX_EPOCH => "before_unix_epoch",
        Some(mod_time) if mod_time == OffsetDateTime::UNIX_EPOCH => "unix_epoch",
        Some(mod_time) => return Some(mod_time),
    };
    metrics::counter!(
        METRIC_LIFECYCLE_INVALID_MOD_TIME_TOTAL,
        "reason" => reason
    )
    .increment(1);
    None
}

fn has_size_filter(filter: &PersistedLifecycleFilter) -> bool {
    filter.object_size_greater_than.is_some()
        || filter.object_size_less_than.is_some()
        || filter
            .and
            .as_ref()
            .is_some_and(|and| and.object_size_greater_than.is_some() || and.object_size_less_than.is_some())
}

// The transition header must not change which objects an expiration can delete.
fn matches_size(rule: &PersistedLifecycleRule, obj: &ObjectOpts) -> bool {
    obj.delete_marker
        || rule
            .filter
            .as_ref()
            .is_none_or(|filter| filter.by_size(i64::try_from(obj.size).unwrap_or(i64::MAX)))
}

fn transition_allowed(
    minimum: Option<PersistedTransitionMinimum>,
    rule: &PersistedLifecycleRule,
    obj: &ObjectOpts,
    storage_class: &str,
) -> bool {
    let Some(minimum) = minimum else {
        return matches_size(rule, obj);
    };
    if let Some(filter) = rule.filter.as_ref().filter(|filter| has_size_filter(filter)) {
        return obj.hourly_logical_size.is_some_and(|size| size >= 0 && filter.by_size(size));
    }
    obj.hourly_logical_size.is_some_and(|size| size >= 128 * 1024)
        || (minimum == PersistedTransitionMinimum::VariesByStorageClass && matches!(storage_class, "GLACIER" | "DEEP_ARCHIVE"))
}

// Share the prefix and tag pass. Only transition evaluation can override the size test.
#[inline]
fn matches_rule(rule: &PersistedLifecycleRule, obj: &ObjectOpts, decoded_tags: &mut Option<HashMap<String, String>>) -> bool {
    if rule.status.as_str() == "Disabled" {
        return false;
    }
    if let Some(prefix) = lifecycle_rule_prefix(rule)
        && !obj.name.starts_with(prefix)
    {
        return false;
    }
    if let Some(filter) = rule.filter.as_ref()
        && crate::rule::requires_tag_matching(filter)
    {
        let tags = decoded_tags.get_or_insert_with(|| crate::tagging::decode_tags_to_map(&obj.user_tags));
        return crate::rule::test_tags_with_map(filter, tags);
    }
    true
}

fn filter_rules_refs<'a>(
    config: &'a PersistedLifecycleConfiguration,
    obj: &ObjectOpts,
) -> Option<impl Iterator<Item = &'a PersistedLifecycleRule>> {
    if obj.name.is_empty() {
        return None;
    }
    let mut decoded_tags = None;
    Some(
        config
            .rules
            .iter()
            .filter(move |rule| matches_rule(rule, obj, &mut decoded_tags) && matches_size(rule, obj)),
    )
}

#[async_trait::async_trait]
pub trait Lifecycle {
    async fn has_transition(&self) -> bool;
    fn has_expiry(&self) -> bool;
    /// Whether every rule that is not disabled carries only transition
    /// actions, so a completed transition leaves nothing to evaluate.
    fn has_only_transition_actions(&self) -> bool;
    fn has_active_rules(&self, prefix: &str) -> bool;
    async fn validate(&self, lr: &ObjectLockConfiguration) -> Result<(), std::io::Error>;
    async fn filter_rules(&self, obj: &ObjectOpts) -> Option<Vec<PersistedLifecycleRule>>;
    async fn eval(&self, obj: &ObjectOpts) -> Event;
    async fn predict_expiration(&self, obj: &ObjectOpts) -> Event;
    async fn eval_inner(&self, obj: &ObjectOpts, now: OffsetDateTime, newer_noncurrent_versions: usize) -> Event;
    //fn set_prediction_headers(&self, w: http.ResponseWriter, obj: ObjectOpts);
    async fn noncurrent_versions_expiration_limit(self: Arc<Self>, obj: &ObjectOpts) -> Event;
}

#[async_trait::async_trait]
impl Lifecycle for PersistedLifecycleConfiguration {
    async fn has_transition(&self) -> bool {
        for rule in self.rules.iter() {
            if rule.transitions.as_ref().is_some_and(|transitions| !transitions.is_empty()) {
                return true;
            }
        }
        false
    }

    fn has_expiry(&self) -> bool {
        for rule in self.rules.iter() {
            if rule.expiration.is_some() || rule.noncurrent_version_expiration.is_some() {
                return true;
            }
        }
        false
    }

    fn has_only_transition_actions(&self) -> bool {
        self.rules.iter().all(|rule| {
            // `filter_rules_refs` treats every status except "Disabled" as
            // active, so an unknown status must keep the conservative answer.
            rule.status.as_str() == "Disabled"
                || (rule.expiration.is_none()
                    && rule.noncurrent_version_expiration.is_none()
                    && rule.del_marker_expiration.is_none())
        })
    }

    fn has_active_rules(&self, prefix: &str) -> bool {
        if self.rules.is_empty() {
            return false;
        }
        for rule in self.rules.iter() {
            if rule.status.as_str() == "Disabled" {
                continue;
            }

            let rule_prefix = lifecycle_rule_prefix(rule).unwrap_or("");
            if !prefix.is_empty()
                && !rule_prefix.is_empty()
                && !prefix.starts_with(rule_prefix)
                && !rule_prefix.starts_with(prefix)
            {
                continue;
            }

            if let Some(rule_noncurrent_version_expiration) = &rule.noncurrent_version_expiration {
                if let Some(noncurrent_days) = rule_noncurrent_version_expiration.noncurrent_days
                    && noncurrent_days >= 0
                {
                    return true;
                }
                // A positive count is an action on its own (the MinIO count-only
                // form). Zero means "no count constraint" here, exactly as the
                // batch limit path reads it, and a negative count is corrupt —
                // neither makes the rule active (backlog#2201).
                if let Some(newer_noncurrent_versions) = rule_noncurrent_version_expiration.newer_noncurrent_versions
                    && newer_noncurrent_versions > 0
                {
                    return true;
                }
            }
            if rule
                .noncurrent_version_transitions
                .as_ref()
                .is_some_and(|transitions| !transitions.is_empty())
            {
                return true;
            }
            if rule
                .del_marker_expiration
                .as_ref()
                .and_then(|expiration| expiration.days)
                .is_some_and(|days| days > 0)
            {
                return true;
            }
            if let Some(rule_expiration) = &rule.expiration {
                if let Some(date1) = rule_expiration.date.as_deref()
                    && evaluation_date(date1)
                        .is_some_and(|date| date.unix_timestamp() < OffsetDateTime::now_utc().unix_timestamp())
                {
                    return true;
                }
                if let Some(date) = rule_expiration.date.as_deref() {
                    if evaluation_date(date).is_some() {
                        return true;
                    }
                    continue;
                }
                if rule_expiration.days.is_some() {
                    return true;
                }
                if let Some(expired_object_delete_marker) = rule_expiration.expired_object_delete_marker
                    && expired_object_delete_marker
                {
                    return true;
                }
            }
            if let Some(rule_transition) = rule.transitions.as_ref().and_then(|transitions| transitions.first()) {
                if let Some(date) = rule_transition.date.as_deref()
                    && evaluation_date(date).is_none()
                {
                    continue;
                }
                return true;
            }
        }
        false
    }

    async fn validate(&self, lr: &ObjectLockConfiguration) -> Result<(), std::io::Error> {
        if self.rules.len() > 1000 {
            return Err(std::io::Error::other(ERR_LIFECYCLE_TOO_MANY_RULES));
        }
        if self.rules.is_empty() {
            return Err(std::io::Error::other(ERR_LIFECYCLE_NO_RULE));
        }

        for r in &self.rules {
            if r.status != "Enabled" && r.status != "Disabled" {
                return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_RULE_STATUS));
            }

            if let Some(expiration) = &r.expiration {
                if expiration.expired_object_all_versions.is_some()
                    && (expiration.days.is_none_or(|days| days < 1) || expiration.date.is_some())
                {
                    return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_ALL_VERSIONS));
                }
                if expiration.days.is_some() && expiration.date.is_some() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        ERR_LIFECYCLE_EXPIRATION_DAYS_DATE_CONFLICT,
                    ));
                }
                if let Some(expiration_date) = &expiration.date {
                    let date = parse_lifecycle_date(expiration_date)?;
                    if !is_midnight(date) {
                        return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_EXPIRATION_DATE_NOT_MIDNIGHT));
                    }
                }
                // S3 requires Expiration.Days to be a positive integer (>= 1). AWS and the
                // ceph s3-tests `test_lifecycle_expiration_days0` case reject Days == 0 with
                // InvalidArgument; only Date-based rules may omit Days entirely.
                if let Some(days) = expiration.days
                    && days < 1
                {
                    return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_EXPIRATION_DAYS));
                }
            }
            // S3 requires NoncurrentVersionExpiration.NoncurrentDays to be a positive
            // integer (>= 1); AWS rejects 0 with InvalidArgument.
            if let Some(noncurrent_version_expiration) = &r.noncurrent_version_expiration
                && let Some(noncurrent_days) = noncurrent_version_expiration.noncurrent_days
                && noncurrent_days < 1
            {
                return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_NONCURRENT_EXPIRATION_DAYS));
            }
            // S3 requires AbortIncompleteMultipartUpload.DaysAfterInitiation to be present
            // and a positive integer (>= 1); AWS rejects 0 (and a missing value) with
            // InvalidArgument.
            if let Some(abort_incomplete_multipart_upload) = &r.abort_incomplete_multipart_upload {
                match abort_incomplete_multipart_upload.days_after_initiation {
                    Some(days) if days >= 1 => {}
                    _ => return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_ABORT_INCOMPLETE_MPU_DAYS)),
                }
            }
            if let Some(transitions) = &r.transitions {
                if transitions.len() > 1 {
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, ERR_LIFECYCLE_MULTIPLE_TRANSITIONS));
                }
                for transition in transitions {
                    TransitionOps::validate(transition)?;
                }
            }
            if let Some(noncurrent_transitions) = &r.noncurrent_version_transitions {
                if noncurrent_transitions.len() > 1 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        ERR_LIFECYCLE_MULTIPLE_NONCURRENT_TRANSITIONS,
                    ));
                }
                for transition in noncurrent_transitions {
                    NoncurrentVersionTransitionOps::validate(transition)?;
                }
            }
            if let Some(id) = &r.id {
                if id.is_empty() {
                    return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_RULE_ID_EMPTY));
                }
                if id.len() > 255 {
                    return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_RULE_ID_TOO_LONG));
                }
                // The ID is echoed in the x-amz-expiration header; a control
                // character there would make every object GET, HEAD and PUT fail.
                if id.chars().any(char::is_control) {
                    return Err(std::io::Error::other(ERR_LIFECYCLE_INVALID_RULE_ID_CHARS));
                }
            }
            r.validate()?;
            if let Some(object_lock_enabled) = lr.object_lock_enabled.as_ref()
                && object_lock_enabled == "Enabled"
            {
                if let Some(expiration) = r.expiration.as_ref() {
                    // Object Lock + ExpiredObjectAllVersions conflict (MinIO extension)
                    if expiration.expired_object_all_versions.is_some_and(|v| v) {
                        return Err(std::io::Error::other(ERR_LIFECYCLE_BUCKET_LOCKED));
                    }
                }
                // Object Lock + DelMarkerExpiration conflict
                if r.del_marker_expiration.is_some() {
                    return Err(std::io::Error::other(ERR_LIFECYCLE_BUCKET_LOCKED));
                }
            }
        }
        for (i, _) in self.rules.iter().enumerate() {
            if i == self.rules.len() - 1 {
                break;
            }
            let other_rules = &self.rules[i + 1..];
            for other_rule in other_rules {
                if let (Some(id1), Some(id2)) = (&self.rules[i].id, &other_rule.id)
                    && id1 == id2
                {
                    return Err(std::io::Error::other(ERR_LIFECYCLE_DUPLICATE_ID));
                }
            }
        }
        Ok(())
    }

    async fn filter_rules(&self, obj: &ObjectOpts) -> Option<Vec<PersistedLifecycleRule>> {
        filter_rules_refs(self, obj).map(|rules| rules.cloned().collect())
    }

    async fn eval(&self, obj: &ObjectOpts) -> Event {
        // A single-object lookup cannot prove how many newer historical versions
        // survive. Count-dependent actions wait for the complete-group evaluator.
        let mut event = self.eval_inner(obj, OffsetDateTime::now_utc(), 0).await;
        if event.requires_expiry_policy() {
            event.expiry_policy = Some(Arc::new(self.clone()).into());
        }
        event
    }

    async fn predict_expiration(&self, obj: &ObjectOpts) -> Event {
        let Some(mod_time) = lifecycle_mod_time(obj) else {
            return Event::default();
        };

        if obj.delete_marker || !obj.is_latest {
            return Event::default();
        }

        let Some(lc_rules) = filter_rules_refs(self, obj) else {
            return Event::default();
        };

        let mut event: Option<Event> = None;
        for rule in lc_rules {
            let Some(expiration) = rule.expiration.as_ref() else {
                continue;
            };
            if expiration.expired_object_delete_marker.is_some_and(|v| v) {
                continue;
            }
            let Some(due) = (match (&expiration.date, expiration.days) {
                (Some(date), _) => evaluation_date(date),
                (None, Some(days)) => Some(expected_expiry_time(mod_time, days)),
                _ => None,
            }) else {
                continue;
            };

            let predicted = Event {
                action: IlmAction::DeleteAction,
                rule_id: rule.id.clone().unwrap_or_default(),
                due: Some(due),
                noncurrent_days: 0,
                newer_noncurrent_versions: 0,
                storage_class: "".into(),
                expiry_policy: None,
            };
            let predicted_due = predicted.due.unwrap_or(OffsetDateTime::UNIX_EPOCH).unix_timestamp();
            let should_replace = event
                .as_ref()
                .is_none_or(|e| predicted_due < e.due.unwrap_or(OffsetDateTime::UNIX_EPOCH).unix_timestamp());
            if should_replace {
                event = Some(predicted);
            }
        }

        event.unwrap_or_default()
    }

    async fn eval_inner(&self, obj: &ObjectOpts, now: OffsetDateTime, newer_noncurrent_versions: usize) -> Event {
        let mut events = Vec::<Event>::new();
        debug!(
            "eval_inner: object={}, mod_time={:?}, successor_mod_time={:?}, now={:?}, is_latest={}, delete_marker={}",
            obj.name, obj.mod_time, obj.successor_mod_time, now, obj.is_latest, obj.delete_marker
        );

        let Some(mod_time) = lifecycle_mod_time(obj) else {
            return Event::default();
        };

        if let Some(event) = obj.restored_copy_expiry(now) {
            events.push(event);
        }

        if !obj.name.is_empty() {
            let mut decoded_tags = None;
            for rule in &self.rules {
                if !matches_rule(rule, obj, &mut decoded_tags) {
                    continue;
                }
                // A retention count that PUT validation would have rejected can
                // only come from older persistence or an import. Take no action
                // for the rule instead of allowing another action on the same
                // corrupt rule to delete or transition an object (backlog#2201).
                if rule_has_corrupt_retention_count(rule) {
                    debug!(
                        event = EVENT_LIFECYCLE_NONCURRENT_EXPIRY_SKIPPED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                        object = %obj.name,
                        rule_id = %rule.id.as_deref().unwrap_or_default(),
                        reason = "corrupt_newer_noncurrent_versions",
                        "Skipped lifecycle evaluation for a rule with an invalid retention count"
                    );
                    continue;
                }

                if obj.is_latest && obj.expired_object_deletemarker() {
                    if let Some(expiration) = rule.expiration.as_ref()
                        && expiration.expired_object_delete_marker.is_some_and(|v| v)
                    {
                        // Preserve explicit date/days scheduling when configured.
                        // If only ExpiredObjectDeleteMarker=true is set, delete immediately.
                        let due = expiration.next_due(obj).unwrap_or(now);
                        if now.unix_timestamp() >= due.unix_timestamp() {
                            events.push(Event {
                                action: IlmAction::DeleteVersionAction,
                                rule_id: rule.id.clone().unwrap_or_default(),
                                due: Some(due),
                                noncurrent_days: 0,
                                newer_noncurrent_versions: 0,
                                storage_class: "".into(),
                                expiry_policy: None,
                            });
                            // Stop after scheduling an expired delete-marker event.
                            break;
                        }
                    }
                    if let Some(days) = rule.expiration.as_ref().and_then(|expiration| expiration.days) {
                        let due = expected_expiry_time(mod_time, days);
                        if now.unix_timestamp() >= due.unix_timestamp() {
                            events.push(Event {
                                action: IlmAction::DeleteVersionAction,
                                rule_id: rule.id.clone().unwrap_or_default(),
                                due: Some(due),
                                noncurrent_days: 0,
                                newer_noncurrent_versions: 0,
                                storage_class: "".into(),
                                expiry_policy: None,
                            });
                        }
                    }
                }

                if obj.is_latest
                    && obj.delete_marker
                    && let Some(days) = rule.del_marker_expiration.as_ref().and_then(|expiration| expiration.days)
                    && days > 0
                {
                    let due = expected_expiry_time(mod_time, days);
                    if now.unix_timestamp() >= due.unix_timestamp() {
                        events.push(Event {
                            action: IlmAction::DelMarkerDeleteAllVersionsAction,
                            rule_id: rule.id.clone().unwrap_or_default(),
                            due: Some(due),
                            noncurrent_days: 0,
                            newer_noncurrent_versions: 0,
                            storage_class: "".into(),
                            expiry_policy: None,
                        });
                    }
                    continue;
                }

                if !obj.is_latest
                    && let Some(ref noncurrent_version_expiration) = rule.noncurrent_version_expiration
                    && matches_size(rule, obj)
                    && (noncurrent_version_expiration.noncurrent_days.is_some()
                        || noncurrent_version_expiration
                            .newer_noncurrent_versions
                            .is_some_and(|count| count > 0))
                    && noncurrent_version_expiration
                        .newer_noncurrent_versions
                        .is_none_or(|retain| usize::try_from(retain).is_ok_and(|retain| newer_noncurrent_versions >= retain))
                {
                    // A count-only rule (MinIO extension) has no age condition:
                    // every version past the retained count is due as soon as it
                    // became noncurrent, i.e. zero days after the successor.
                    let noncurrent_days = noncurrent_version_expiration.noncurrent_days.unwrap_or(0);
                    if let Some(successor_mod_time) = obj.successor_mod_time {
                        let expected_expiry = expected_expiry_time(successor_mod_time, noncurrent_days);
                        if now.unix_timestamp() >= expected_expiry.unix_timestamp() {
                            events.push(Event {
                                action: IlmAction::DeleteVersionAction,
                                rule_id: rule.id.clone().unwrap_or_default(),
                                due: Some(expected_expiry),
                                noncurrent_days: 0,
                                newer_noncurrent_versions: 0,
                                storage_class: "".into(),
                                expiry_policy: None,
                            });
                        }
                    } else {
                        debug!(
                            event = EVENT_LIFECYCLE_NONCURRENT_EXPIRY_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                            object = %obj.name,
                            reason = "missing_successor_mod_time",
                            "Skipped noncurrent expiration for incomplete version chain"
                        );
                    }
                }

                if !obj.is_latest
                    && let Some(noncurrent_version_transition) = rule
                        .noncurrent_version_transitions
                        .as_ref()
                        .filter(|transitions| transitions.len() == 1)
                        .and_then(|transitions| transitions.first())
                    && noncurrent_version_transition
                        .newer_noncurrent_versions
                        .is_none_or(|retain| usize::try_from(retain).is_ok_and(|retain| newer_noncurrent_versions >= retain))
                    && let Some(storage_class) = noncurrent_version_transition.storage_class.as_ref()
                    && !storage_class.as_str().is_empty()
                    && transition_allowed(self.transition_default_minimum_object_size, rule, obj, storage_class)
                    && !obj.delete_marker
                    && !obj.restore_ongoing
                    && obj.transition_status != TRANSITION_COMPLETE
                {
                    let due = noncurrent_version_transition.next_due(obj);
                    if let Some(due0) = due
                        && (now.unix_timestamp() == 0 || now.unix_timestamp() > due0.unix_timestamp())
                    {
                        events.push(Event {
                            action: IlmAction::TransitionVersionAction,
                            rule_id: rule.id.clone().unwrap_or_default(),
                            due,
                            storage_class: storage_class.as_str().to_string(),
                            ..Default::default()
                        });
                    }
                }

                debug!(
                    "eval_inner: checking expiration condition - is_latest={}, delete_marker={}, version_id={:?}, condition_met={}",
                    obj.is_latest,
                    obj.delete_marker,
                    obj.version_id,
                    obj.is_latest && !obj.delete_marker
                );
                // Current-version expiration is selected by the authoritative
                // latest flag. An explicit null version can also be historical.
                if obj.is_latest && !obj.delete_marker {
                    debug!("eval_inner: entering expiration check");
                    if let Some(ref expiration) = rule.expiration
                        && matches_size(rule, obj)
                    {
                        if let Some(ref date) = expiration.date {
                            let Some(date0) = evaluation_date(date) else {
                                continue;
                            };
                            if date0.unix_timestamp() != 0 && (now.unix_timestamp() >= date0.unix_timestamp()) {
                                debug!("eval_inner: expiration by date - date0={:?}", date0);
                                events.push(Event {
                                    action: IlmAction::DeleteAction,
                                    rule_id: rule.id.clone().unwrap_or_default(),
                                    due: Some(date0),
                                    noncurrent_days: 0,
                                    newer_noncurrent_versions: 0,
                                    storage_class: "".into(),
                                    expiry_policy: None,
                                });
                            }
                        } else if let Some(days) = expiration.days {
                            let expected_expiry: OffsetDateTime = expected_expiry_time(mod_time, days);
                            debug!(
                                "eval_inner: expiration check - days={}, obj_time={:?}, expiry_time={:?}, now={:?}, should_expire={}",
                                days,
                                mod_time,
                                expected_expiry,
                                now,
                                now.unix_timestamp() > expected_expiry.unix_timestamp()
                            );
                            if now.unix_timestamp() >= expected_expiry.unix_timestamp() {
                                debug!("eval_inner: object should expire, adding DeleteAction");
                                let mut event = Event {
                                    action: IlmAction::DeleteAction,
                                    rule_id: rule.id.clone().unwrap_or_default(),
                                    due: Some(expected_expiry),
                                    noncurrent_days: 0,
                                    newer_noncurrent_versions: 0,
                                    storage_class: "".into(),
                                    expiry_policy: None,
                                };
                                // MinIO extension: ExpiredObjectAllVersions deletes all versions
                                if rule
                                    .expiration
                                    .as_ref()
                                    .and_then(|e| e.expired_object_all_versions)
                                    .unwrap_or(false)
                                {
                                    event.action = IlmAction::DeleteAllVersionsAction;
                                }
                                events.push(event);
                            }
                        } else {
                            debug!("eval_inner: expiration.days is None");
                        }
                    } else {
                        debug!("eval_inner: no matching expiration");
                    }

                    if !obj.restore_ongoing
                        && obj.transition_status != TRANSITION_COMPLETE
                        && let Some(transition) = rule
                            .transitions
                            .as_ref()
                            .filter(|transitions| transitions.len() == 1)
                            .and_then(|transitions| transitions.first())
                        && let Some(storage_class) = transition.storage_class.as_ref()
                        && !storage_class.as_str().is_empty()
                        && transition_allowed(self.transition_default_minimum_object_size, rule, obj, storage_class)
                    {
                        let due = transition.next_due(obj);
                        if let Some(due0) = due
                            && (now.unix_timestamp() == 0 || now.unix_timestamp() > due0.unix_timestamp())
                        {
                            events.push(Event {
                                action: IlmAction::TransitionAction,
                                rule_id: rule.id.clone().unwrap_or_default(),
                                due,
                                storage_class: storage_class.as_str().to_string(),
                                expiry_policy: None,
                                noncurrent_days: 0,
                                newer_noncurrent_versions: 0,
                            });
                        }
                    }
                }
            }
        }

        if !events.is_empty() {
            // Eligible expiration takes precedence over transition, even when a
            // failed transition has an earlier deadline. Within each action class,
            // prefer the earliest deadline using a deterministic total order.
            let event = events
                .into_iter()
                .min_by_key(|event| {
                    (
                        ilm_action_priority_rank(&event.action),
                        event.due.unwrap_or(OffsetDateTime::UNIX_EPOCH).unix_timestamp(),
                    )
                })
                .unwrap_or_default();
            return event;
        }

        Event::default()
    }

    async fn noncurrent_versions_expiration_limit(self: Arc<Self>, obj: &ObjectOpts) -> Event {
        if let Some(filter_rules) = filter_rules_refs(&self, obj) {
            for rule in filter_rules {
                if let Some(ref noncurrent_version_expiration) = rule.noncurrent_version_expiration {
                    return if let Some(newer_noncurrent_versions) = noncurrent_version_expiration.newer_noncurrent_versions {
                        // Zero means "no count constraint"; a negative count is
                        // corrupt and must not be read as "retain everything"
                        // (backlog#2201). Neither yields a limit event.
                        let Some(retained) = retained_noncurrent_versions(newer_noncurrent_versions).filter(|c| *c > 0) else {
                            continue;
                        };
                        Event {
                            action: IlmAction::DeleteVersionAction,
                            rule_id: rule.id.clone().unwrap_or_default(),
                            noncurrent_days: u32::try_from(noncurrent_version_expiration.noncurrent_days.unwrap_or(0))
                                .unwrap_or(u32::MAX),
                            newer_noncurrent_versions: retained,
                            due: Some(OffsetDateTime::UNIX_EPOCH),
                            storage_class: "".into(),
                            expiry_policy: Some(Arc::clone(&self).into()),
                        }
                    } else {
                        Event {
                            action: IlmAction::DeleteVersionAction,
                            rule_id: rule.id.clone().unwrap_or_default(),
                            noncurrent_days: u32::try_from(noncurrent_version_expiration.noncurrent_days.unwrap_or(0))
                                .unwrap_or(u32::MAX),
                            newer_noncurrent_versions: 0,
                            due: Some(OffsetDateTime::UNIX_EPOCH),
                            storage_class: "".into(),
                            expiry_policy: Some(Arc::clone(&self).into()),
                        }
                    };
                }
            }
        }
        Event::default()
    }
}

#[async_trait::async_trait]
pub trait LifecycleCalculate {
    fn next_due(&self, obj: &ObjectOpts) -> Option<OffsetDateTime>;
}

#[async_trait::async_trait]
impl LifecycleCalculate for PersistedLifecycleExpiration {
    fn next_due(&self, obj: &ObjectOpts) -> Option<OffsetDateTime> {
        if !obj.is_latest || !obj.delete_marker {
            return None;
        }
        // Check date first (date-based expiration takes priority over days).
        // A zero unix timestamp means "not set" (default value) and is skipped.
        if let Some(ref date) = self.date {
            let expiry_date = evaluation_date(date)?;
            if expiry_date.unix_timestamp() != 0 {
                return Some(expiry_date);
            }
        }
        match self.days {
            Some(days) => obj.mod_time.map(|mod_time| expected_expiry_time(mod_time, days)),
            None => None,
        }
    }
}

#[async_trait::async_trait]
impl LifecycleCalculate for PersistedNoncurrentVersionTransition {
    fn next_due(&self, obj: &ObjectOpts) -> Option<OffsetDateTime> {
        if obj.is_latest || self.storage_class.is_none() {
            return None;
        }
        match self.noncurrent_days {
            Some(noncurrent_days) => {
                if let Some(successor_mod_time) = obj.successor_mod_time {
                    Some(expected_expiry_time(successor_mod_time, noncurrent_days))
                } else {
                    Some(expected_expiry_time(OffsetDateTime::now_utc(), noncurrent_days))
                }
            }
            None => obj.successor_mod_time,
        }
    }
}

#[async_trait::async_trait]
impl LifecycleCalculate for PersistedTransition {
    fn next_due(&self, obj: &ObjectOpts) -> Option<OffsetDateTime> {
        if !obj.is_latest {
            return None;
        }

        if let Some(date) = self.date.clone() {
            return evaluation_date(&date);
        }

        match (self.days, obj.mod_time) {
            (Some(days), Some(mod_time)) => Some(expected_expiry_time(mod_time, days)),
            (Some(_), None) => None,
            (None, mod_time) => mod_time,
        }
    }
}

pub fn expected_expiry_time(mod_time: OffsetDateTime, days: i32) -> OffsetDateTime {
    if days == 0 {
        debug!(
            event = EVENT_LIFECYCLE_EXPIRY_COMPUTED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_LIFECYCLE,
            days,
            result = "unix_epoch",
            "Computed immediate lifecycle expiry time"
        );
        return OffsetDateTime::UNIX_EPOCH; // Return epoch time to ensure immediate expiry
    }
    // One "day" is normally 86400 seconds; RUSTFS_ILM_DEBUG_DAY_SECS (test/debug
    // only) can shrink it so Days-based rules become testable in seconds. Unset =>
    // ilm_day_secs() == 86400, byte-identical to `Duration::days(days)`.
    let offset_secs = i64::from(days).saturating_mul(i64::from(ilm_day_secs()));
    let t = mod_time
        .to_offset(offset!(-0:00:00))
        .saturating_add(Duration::seconds(offset_secs));

    // Round up to the next processing boundary per S3-compatible Days semantics.
    // Canonical key: RUSTFS_ILM_PROCESS_TIME; deprecated alias: _RUSTFS_ILM_PROCESS_TIME.
    // When RUSTFS_ILM_PROCESS_TIME is unset the boundary defaults to the (possibly
    // debug-accelerated) day length, so RUSTFS_ILM_DEBUG_DAY_SECS scales rounding too.
    // TODO(GA): Remove ENV_ILM_PROCESS_TIME_DEPRECATED compatibility during GA release.
    let process_interval_secs = ilm_process_interval_secs();

    let boundary_nanos = i128::from(process_interval_secs) * 1_000_000_000;
    let timestamp_nanos = t.unix_timestamp_nanos();
    let remainder = timestamp_nanos.rem_euclid(boundary_nanos);
    let rounded_nanos = if remainder == 0 {
        timestamp_nanos
    } else {
        timestamp_nanos + (boundary_nanos - remainder)
    };
    OffsetDateTime::from_unix_timestamp_nanos(rounded_nanos).unwrap_or(t)
}

fn ilm_process_interval_secs() -> u32 {
    // An explicit RUSTFS_ILM_PROCESS_TIME (or its deprecated alias) always wins.
    // Otherwise fall back to the lifecycle day length so the debug day-length
    // override rescales the rounding boundary consistently with the deadline.
    std::env::var(ENV_ILM_PROCESS_TIME)
        .ok()
        .or_else(|| std::env::var(ENV_ILM_PROCESS_TIME_DEPRECATED).ok())
        .and_then(|value| value.parse::<i32>().ok())
        .filter(|value| *value > 0)
        .and_then(|value| u32::try_from(value).ok())
        .unwrap_or_else(ilm_day_secs)
}

/// Number of seconds treated as one lifecycle "day".
///
/// **TEST/DEBUG ONLY override.** Returns [`DEFAULT_ILM_DAY_SECS`] (86400) unless
/// the `RUSTFS_ILM_DEBUG_DAY_SECS` environment variable is set to a positive
/// integer, modeled on Ceph RGW's `rgw_lc_debug_interval`. When set, one
/// Days-based lifecycle "day" is compressed to that many seconds, making
/// expiration / transition / noncurrent Days rules exercisable in seconds.
///
/// A missing / zero / non-numeric value falls back to 86400, so with the
/// variable unset the behavior is byte-for-byte identical to production.
/// Enabling it emits a `WARN` because it accelerates data deletion and must
/// never be set in a production deployment. Only relative `Days` deadlines are
/// rescaled; absolute `Date`-based rules are unaffected.
///
/// In production the value is parsed once (via `OnceLock`) so there is no
/// per-object environment read on the scanner evaluation path. Under `#[cfg(test)]`
/// the environment is re-read on every call so `temp_env`-style tests remain
/// deterministic and cannot poison each other across a shared process.
fn ilm_day_secs() -> u32 {
    #[cfg(test)]
    {
        resolve_ilm_day_secs()
    }
    #[cfg(not(test))]
    {
        use std::sync::OnceLock;
        static CACHE: OnceLock<u32> = OnceLock::new();
        *CACHE.get_or_init(resolve_ilm_day_secs)
    }
}

fn resolve_ilm_day_secs() -> u32 {
    match std::env::var(ENV_ILM_DEBUG_DAY_SECS) {
        Ok(raw) => parse_ilm_day_secs(&raw),
        Err(_) => DEFAULT_ILM_DAY_SECS,
    }
}

/// Parse a `RUSTFS_ILM_DEBUG_DAY_SECS` value. Positive integers activate the
/// override (with a `WARN`); anything else warns and falls back to 86400.
fn parse_ilm_day_secs(raw: &str) -> u32 {
    match raw.trim().parse::<u32>() {
        Ok(secs) if secs > 0 => {
            warn!(
                event = EVENT_LIFECYCLE_DEBUG_DAY_SECS,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                day_secs = secs,
                "RUSTFS_ILM_DEBUG_DAY_SECS is set: lifecycle Days are accelerated to {secs}s/day. \
                 TEST/DEBUG ONLY - this accelerates object deletion and must never be enabled in production."
            );
            secs
        }
        _ => {
            warn!(
                event = EVENT_LIFECYCLE_DEBUG_DAY_SECS,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                raw = raw,
                fallback_day_secs = DEFAULT_ILM_DAY_SECS,
                "Ignoring invalid RUSTFS_ILM_DEBUG_DAY_SECS value; falling back to 86400s/day."
            );
            DEFAULT_ILM_DAY_SECS
        }
    }
}

pub async fn abort_incomplete_multipart_upload_due(
    lc: &PersistedLifecycleConfiguration,
    obj: &ObjectOpts,
) -> Option<(OffsetDateTime, String)> {
    let initiated = obj.mod_time?;
    let rules = lc.filter_rules(obj).await?;

    rules
        .into_iter()
        .filter_map(|rule| {
            let days = rule
                .abort_incomplete_multipart_upload
                .as_ref()?
                .days_after_initiation
                .filter(|days| *days >= 0)?;
            Some((expected_expiry_time(initiated, days), rule.id.unwrap_or_default()))
        })
        .min_by_key(|(due, _)| due.unix_timestamp_nanos())
}

#[derive(Debug, Default)]
pub struct ObjectOpts {
    /// Verified logical size for native expiry filters and size-aware transition policies.
    pub hourly_logical_size: Option<i64>,
    pub name: String,
    pub user_tags: String,
    pub mod_time: Option<OffsetDateTime>,
    pub size: usize,
    pub version_id: Option<Uuid>,
    pub is_latest: bool,
    pub delete_marker: bool,
    pub num_versions: usize,
    pub successor_mod_time: Option<OffsetDateTime>,
    pub transition_status: String,
    pub restore_ongoing: bool,
    pub restore_expires: Option<OffsetDateTime>,
    pub versioned: bool,
    pub version_suspended: bool,
    pub user_defined: HashMap<String, String>,
    pub version_purge_status: VersionPurgeStatusType,
    pub replication_status: ReplicationStatusType,
}

impl ObjectOpts {
    pub fn expired_object_deletemarker(&self) -> bool {
        self.delete_marker && self.is_latest && self.num_versions == 1
    }

    pub(crate) fn restored_copy_expiry(&self, now: OffsetDateTime) -> Option<Event> {
        let restore_expires = self.restore_expires?;
        // Restore metadata alone does not prove that a durable remote copy exists.
        if self.transition_status != TRANSITION_COMPLETE
            || restore_expires.unix_timestamp() == 0
            || now.unix_timestamp() <= restore_expires.unix_timestamp()
        {
            return None;
        }
        let action = if self.is_latest {
            IlmAction::DeleteRestoredAction
        } else {
            IlmAction::DeleteRestoredVersionAction
        };
        expiration_action_has_valid_target(action, self.version_id, self.is_latest, self.delete_marker).then(|| Event {
            action,
            due: Some(now),
            ..Default::default()
        })
    }
}

/// Returns whether an expiry action has enough identity to target the object
/// it was evaluated against. A nil UUID is an explicit S3 null-version
/// identity; only an absent version ID is ambiguous for an exact-version
/// action.
pub fn expiration_action_has_valid_target(
    action: IlmAction,
    version_id: Option<Uuid>,
    is_latest: bool,
    delete_marker: bool,
) -> bool {
    match action {
        IlmAction::DeleteAction | IlmAction::DeleteRestoredAction => is_latest && !delete_marker,
        IlmAction::DeleteVersionAction => version_id.is_some() && (!is_latest || delete_marker),
        IlmAction::DeleteRestoredVersionAction => version_id.is_some() && !is_latest && !delete_marker,
        IlmAction::DeleteAllVersionsAction => is_latest && !delete_marker,
        IlmAction::DelMarkerDeleteAllVersionsAction => is_latest && delete_marker,
        _ => true,
    }
}

/// Eligible logical expiration takes precedence over transition and restore-copy
/// cleanup. Deadlines break ties within an action class.
pub(crate) fn ilm_action_priority_rank(action: &IlmAction) -> u8 {
    match action {
        IlmAction::DeleteAllVersionsAction
        | IlmAction::DelMarkerDeleteAllVersionsAction
        | IlmAction::DeleteAction
        | IlmAction::DeleteVersionAction => 0,
        _ => 1,
    }
}

/// Immutable policy identity carried from lifecycle evaluation to deletion.
/// Consumers can compare authoritative metadata without exposing the policy's
/// wire representation in storage operation options. Clones share the policy.
#[derive(Clone)]
pub struct ExpiryPolicySnapshot {
    configuration: Arc<PersistedLifecycleConfiguration>,
    hourly_revision: Option<Uuid>,
    hourly_size_filtered: bool,
}

impl From<Arc<PersistedLifecycleConfiguration>> for ExpiryPolicySnapshot {
    fn from(configuration: Arc<PersistedLifecycleConfiguration>) -> Self {
        Self {
            configuration,
            hourly_revision: None,
            hourly_size_filtered: false,
        }
    }
}

impl ExpiryPolicySnapshot {
    pub(crate) fn hourly(configuration: Arc<PersistedLifecycleConfiguration>, revision: Uuid, size_filtered: bool) -> Self {
        Self {
            configuration,
            hourly_revision: Some(revision),
            hourly_size_filtered: size_filtered,
        }
    }

    /// Revision of the RustFS policy that authorized this deletion.
    pub fn hourly_revision(&self) -> Option<Uuid> {
        self.hourly_revision
    }

    /// An hour-based size predicate requires a trusted logical size.
    pub fn hourly_size_filtered(&self) -> bool {
        self.hourly_size_filtered
    }

    pub fn matches_configuration(&self, current: Option<&PersistedLifecycleConfiguration>) -> bool {
        current == Some(self.configuration.as_ref())
            || (self.hourly_revision.is_some() && current.is_none() && self.configuration.rules.is_empty())
    }
}

#[derive(Clone)]
pub struct Event {
    pub action: IlmAction,
    pub rule_id: String,
    pub due: Option<OffsetDateTime>,
    pub noncurrent_days: u32,
    pub newer_noncurrent_versions: usize,
    pub storage_class: String,
    /// In-memory policy that authorized logical expiration. Execution must
    /// compare it with authoritative bucket metadata under the transaction lock.
    pub expiry_policy: Option<ExpiryPolicySnapshot>,
}

impl Event {
    pub fn requires_expiry_policy(&self) -> bool {
        matches!(
            self.action,
            IlmAction::DeleteAction
                | IlmAction::DeleteVersionAction
                | IlmAction::DeleteAllVersionsAction
                | IlmAction::DelMarkerDeleteAllVersionsAction
        )
    }
}

impl std::fmt::Debug for Event {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Event")
            .field("action", &self.action)
            .field("rule_id", &self.rule_id)
            .field("due", &self.due)
            .field("noncurrent_days", &self.noncurrent_days)
            .field("newer_noncurrent_versions", &self.newer_noncurrent_versions)
            .field("storage_class", &self.storage_class)
            .field("has_expiry_policy", &self.expiry_policy.is_some())
            .finish()
    }
}

impl Default for Event {
    fn default() -> Self {
        Self {
            action: IlmAction::NoneAction,
            rule_id: "".into(),
            due: Some(OffsetDateTime::UNIX_EPOCH),
            noncurrent_days: 0,
            newer_noncurrent_versions: 0,
            storage_class: "".into(),
            expiry_policy: None,
        }
    }
}

pub use rustfs_storage_api::ExpirationOptions;

/// Restore inputs retain values that the storage validator decides whether to accept.
#[derive(Debug, Clone, Default)]
pub struct RestoreRequest {
    pub days: Option<i32>,
    pub description: Option<String>,
    pub glacier_job_parameters: Option<rustfs_gateway_types::dto::GlacierJobParameters>,
    pub output_location: Option<RestoreOutputLocation>,
    pub select_parameters: Option<rustfs_gateway_types::dto::SelectParameters>,
    pub tier: Option<rustfs_gateway_types::dto::Tier>,
    pub type_: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct RestoreOutputLocation {
    pub s3: Option<RestoreS3Location>,
}

/// Output bucket names remain unvalidated until a supported restore path consumes them.
#[derive(Debug, Clone, Default)]
pub struct RestoreS3Location {
    pub access_control_list: Option<Vec<rustfs_gateway_types::dto::Grant>>,
    pub bucket_name: String,
    pub canned_acl: Option<rustfs_gateway_types::dto::CannedAcl>,
    pub encryption: Option<rustfs_gateway_types::dto::Encryption>,
    pub prefix: String,
    pub storage_class: Option<rustfs_gateway_types::dto::StorageClass>,
    pub tagging: Option<RestoreTagging>,
    pub user_metadata: Option<Vec<rustfs_gateway_types::dto::MetadataEntry>>,
}

#[derive(Debug, Clone, Default)]
pub struct RestoreTagging {
    pub tag_set: Vec<RestoreTag>,
}

/// Missing tag members must stay distinct from explicitly empty members.
#[derive(Debug, Clone, Default)]
pub struct RestoreTag {
    pub key: Option<String>,
    pub value: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TransitionOptions {
    pub status: String,
    pub tier: String,
    pub etag: String,
    pub expected_data_dir: Option<Uuid>,
    pub expected_remote_name: String,
    pub expected_remote_version_id: String,
    pub restore_request: RestoreRequest,
    pub restore_expiry: OffsetDateTime,
    pub expire_restored: bool,
}

impl Default for TransitionOptions {
    fn default() -> Self {
        Self {
            status: Default::default(),
            tier: Default::default(),
            etag: Default::default(),
            expected_data_dir: Default::default(),
            expected_remote_name: Default::default(),
            expected_remote_version_id: Default::default(),
            restore_request: Default::default(),
            restore_expiry: OffsetDateTime::now_utc(),
            expire_restored: Default::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    fn date_text(value: OffsetDateTime) -> String {
        format_lifecycle_date(value).expect("fixed lifecycle date is representable")
    }

    use super::*;
    use metrics_util::MetricKind;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use rustfs_gateway_types::persistence::{
        PersistedLifecycleAnd, PersistedLifecycleFilter, PersistedNoncurrentVersionExpiration,
        PersistedNoncurrentVersionTransition,
    };

    use serial_test::serial;
    use std::sync::Arc;
    use time::macros::datetime;

    fn with_default_ilm_process_time(test: impl FnOnce()) {
        // Also neutralize the debug day-length override so these boundary tests
        // stay hermetic against an ambient RUSTFS_ILM_DEBUG_DAY_SECS.
        temp_env::with_var_unset(ENV_ILM_DEBUG_DAY_SECS, || {
            temp_env::with_var_unset(ENV_ILM_PROCESS_TIME, || {
                temp_env::with_var_unset(ENV_ILM_PROCESS_TIME_DEPRECATED, test);
            });
        });
    }

    fn enabled_rule(
        expiration: Option<PersistedLifecycleExpiration>,
        del_marker_expiration: Option<rustfs_gateway_types::persistence::PersistedDelMarkerExpiration>,
        id: Option<&str>,
    ) -> PersistedLifecycleRule {
        PersistedLifecycleRule {
            status: "Enabled".to_owned(),
            expiration,
            abort_incomplete_multipart_upload: None,
            del_marker_expiration,
            filter: None,
            id: id.map(str::to_string),
            noncurrent_version_expiration: None,
            noncurrent_version_transitions: None,
            prefix: None,
            transitions: None,
        }
    }

    #[test]
    fn eval_inner_reports_invalid_mod_time_without_expiring_object() {
        let lifecycle = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expire-after-one-day".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("current-thread runtime should build");

        let actions = metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let now = OffsetDateTime::from_unix_timestamp(10 * 86_400).expect("fixed timestamp should be valid");
                let mut opts = ObjectOpts {
                    name: "legacy-object".to_string(),
                    is_latest: true,
                    ..Default::default()
                };
                let mut actions = Vec::new();
                for mod_time in [
                    None,
                    Some(OffsetDateTime::UNIX_EPOCH),
                    Some(OffsetDateTime::UNIX_EPOCH - Duration::nanoseconds(1)),
                    Some(OffsetDateTime::UNIX_EPOCH + Duration::nanoseconds(1)),
                ] {
                    opts.mod_time = mod_time;
                    actions.push((
                        lifecycle.eval_inner(&opts, now, 0).await.action,
                        lifecycle.predict_expiration(&opts).await.action,
                    ));
                }
                actions
            })
        });

        assert_eq!(
            actions,
            [
                (IlmAction::NoneAction, IlmAction::NoneAction),
                (IlmAction::NoneAction, IlmAction::NoneAction),
                (IlmAction::NoneAction, IlmAction::NoneAction),
                (IlmAction::DeleteAction, IlmAction::DeleteAction)
            ]
        );

        let invalid_mod_time_metrics = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter_map(|(composite, _unit, _description, value)| {
                (composite.kind() == MetricKind::Counter && composite.key().name() == METRIC_LIFECYCLE_INVALID_MOD_TIME_TOTAL)
                    .then(|| {
                        let reason = composite
                            .key()
                            .labels()
                            .find(|label| label.key() == "reason")
                            .map(|label| label.value().to_string())
                            .expect("invalid mod_time metric should have a reason");
                        (reason, value)
                    })
            })
            .collect::<Vec<_>>();
        assert_eq!(invalid_mod_time_metrics.len(), 3);
        assert!(
            invalid_mod_time_metrics
                .iter()
                .all(|(_, value)| matches!(value, DebugValue::Counter(2)))
        );
        assert!(invalid_mod_time_metrics.iter().any(|(reason, _)| reason == "missing"));
        assert!(invalid_mod_time_metrics.iter().any(|(reason, _)| reason == "unix_epoch"));
        assert!(
            invalid_mod_time_metrics
                .iter()
                .any(|(reason, _)| reason == "before_unix_epoch")
        );
    }

    #[tokio::test]
    async fn validate_rejects_zero_expiration_days() {
        // S3 compatibility: Expiration.Days must be a positive integer (>= 1). AWS and
        // the ceph s3-tests `test_lifecycle_expiration_days0` case reject Days == 0 with
        // InvalidArgument. The PutBucketLifecycleConfiguration path maps this io::Error
        // to an InvalidArgument S3 error (see execute_put_bucket_lifecycle_configuration).
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(0),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: None,
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let err = lc
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("zero-day expiration should be rejected");

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRATION_DAYS);
    }

    #[tokio::test]
    async fn validate_rejects_negative_expiration_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(-1),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: None,
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let err = lc
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("expected validation error");

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRATION_DAYS);
    }

    #[tokio::test]
    async fn validate_accepts_positive_expiration_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: None,
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("expected validation to pass");
    }

    #[tokio::test]
    async fn validate_accepts_one_day_boundary_values() {
        // Pin the exact >= 1 boundary: a value of 1 is the smallest legal positive
        // integer and must be accepted for every day-count field tightened for S3
        // compatibility. This catches an off-by-one that would reject Days == 1.
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: Some(
                    rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                        days_after_initiation: Some(1),
                    },
                ),
                del_marker_expiration: None,
                filter: None,
                id: Some("one-day-boundary".to_string()),
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: Some("boundary/".to_string()),
                transitions: None,
            }],
        };

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("one-day boundary values should be accepted");
    }

    #[tokio::test]
    async fn has_active_rules_accepts_zero_day_expiration() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(0),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("zero-day-active".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("test/".to_string()),
                transitions: None,
            }],
        };

        assert!(lc.has_active_rules("test/"));
    }

    #[test]
    fn has_active_rules_requires_valid_del_marker_expiration_days() {
        let lifecycle = |days| PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![enabled_rule(
                None,
                Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days }),
                None,
            )],
        };

        assert!(lifecycle(Some(1)).has_active_rules(""));
        assert!(!lifecycle(Some(0)).has_active_rules(""));
        assert!(!lifecycle(None).has_active_rules(""));
    }

    #[tokio::test]
    async fn validate_rejects_zero_noncurrent_expiration_days() {
        // S3 compatibility: NoncurrentVersionExpiration.NoncurrentDays must be a positive
        // integer (>= 1); AWS rejects 0 with InvalidArgument.
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: None,
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(0),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let err = lc
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("zero-day noncurrent expiration should be rejected");

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_NONCURRENT_EXPIRATION_DAYS);
    }

    #[tokio::test]
    async fn validate_rejects_negative_noncurrent_expiration_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: None,
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(-1),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let err = lc
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("expected validation error");

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_NONCURRENT_EXPIRATION_DAYS);
    }

    #[tokio::test]
    async fn validate_accepts_abort_incomplete_multipart_upload_only_rule() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: Some(
                    rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                        days_after_initiation: Some(2),
                    },
                ),
                del_marker_expiration: None,
                filter: None,
                id: Some("abort-only".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("test/".to_string()),
                transitions: None,
            }],
        };

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("expected validation to pass");
    }

    #[tokio::test]
    async fn validate_rejects_zero_abort_incomplete_multipart_upload_days() {
        // S3 compatibility: AbortIncompleteMultipartUpload.DaysAfterInitiation must be a
        // positive integer (>= 1); AWS rejects 0 with InvalidArgument.
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: Some(
                    rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                        days_after_initiation: Some(0),
                    },
                ),
                del_marker_expiration: None,
                filter: None,
                id: Some("abort-zero".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("test/".to_string()),
                transitions: None,
            }],
        };

        let err = lc
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("zero-day abort incomplete multipart upload should be rejected");

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_ABORT_INCOMPLETE_MPU_DAYS);
    }

    #[tokio::test]
    async fn validate_rejects_missing_abort_incomplete_multipart_upload_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: Some(
                    rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                        days_after_initiation: None,
                    },
                ),
                del_marker_expiration: None,
                filter: None,
                id: Some("abort-missing".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("test/".to_string()),
                transitions: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_ABORT_INCOMPLETE_MPU_DAYS);
    }

    #[tokio::test]
    async fn validate_rejects_negative_abort_incomplete_multipart_upload_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: Some(
                    rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                        days_after_initiation: Some(-1),
                    },
                ),
                del_marker_expiration: None,
                filter: None,
                id: Some("abort-negative".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("test/".to_string()),
                transitions: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_ABORT_INCOMPLETE_MPU_DAYS);
    }

    #[tokio::test]
    #[serial]
    async fn abort_incomplete_multipart_upload_due_accepts_zero_days() {
        let initiated = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: Some(
                    rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                        days_after_initiation: Some(0),
                    },
                ),
                del_marker_expiration: None,
                filter: None,
                id: Some("abort-zero".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("test/".to_string()),
                transitions: None,
            }],
        };
        let opts = ObjectOpts {
            name: "test/object".to_string(),
            mod_time: Some(initiated),
            ..Default::default()
        };

        let (due, rule_id) = abort_incomplete_multipart_upload_due(&lc, &opts)
            .await
            .expect("zero-day abort rule should be due");

        assert_eq!(rule_id, "abort-zero");
        assert_eq!(due, OffsetDateTime::UNIX_EPOCH);
    }

    #[tokio::test]
    async fn validate_rejects_non_midnight_expiration_date() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    date: Some(date_text(OffsetDateTime::from_unix_timestamp(20_000_101).unwrap())),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: None,
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRATION_DATE_NOT_MIDNIGHT);
    }

    #[tokio::test]
    async fn validate_requires_expiration_and_transition_dates_at_midnight_utc() {
        use crate::rule::TransitionOps as _;

        let expiration_rule = |date: &str| PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    date: Some(date.to_owned()),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: None,
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };
        for offset_date in [
            "2026-01-01T00:00:00+05:00",
            "2026-01-01T00:00:00-05:00",
            "2026-01-01T01:00:00Z",
        ] {
            let err = expiration_rule(offset_date)
                .validate(&ObjectLockConfiguration::default())
                .await
                .expect_err("non-midnight UTC instant must be rejected");
            assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRATION_DATE_NOT_MIDNIGHT, "{offset_date}");
        }
        for utc_date in [
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00+00:00",
            "2026-01-01T05:00:00+05:00",
            "2025-12-31T19:00:00-05:00",
        ] {
            expiration_rule(utc_date)
                .validate(&ObjectLockConfiguration::default())
                .await
                .expect("midnight UTC instant must be accepted");
        }

        let transition = |date: &str| PersistedTransition {
            days: None,
            storage_class: Some("STANDARD".to_owned()),
            date: Some(date.to_owned()),
        };
        for offset_date in ["2026-01-01T00:00:00+05:00", "2026-01-01T00:00:00-05:00"] {
            assert!(transition(offset_date).validate().is_err(), "{offset_date}");
        }
        for utc_date in [
            "2026-01-01T00:00:00Z",
            "2026-01-01T00:00:00+00:00",
            "2026-01-01T05:00:00+05:00",
        ] {
            transition(utc_date)
                .validate()
                .expect("midnight UTC transition instant must be accepted");
        }
    }

    #[tokio::test]
    #[serial]
    async fn predict_expiration_selects_closest_expiry_for_put_object() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(30),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: Some("rule-days".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                },
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        date: Some(date_text(base_time + Duration::days(1))),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: Some("rule-date".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                },
            ],
        };
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            version_id: None,
            ..Default::default()
        };

        let event = lc.predict_expiration(&opts).await;
        let expected = base_time + Duration::days(1);

        assert_eq!(event.action, IlmAction::DeleteAction);
        assert_eq!(event.rule_id, "rule-date");
        assert_eq!(event.due, Some(expected));
    }

    #[tokio::test]
    async fn validate_accepts_multiple_rules_without_ids() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(30),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: None,
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                },
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(31),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: None,
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                },
            ],
        };

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("expected validation to pass");
    }

    #[tokio::test]
    async fn validate_rejects_rule_id_too_long() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("a".repeat(256)),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_RULE_ID_TOO_LONG);
    }

    #[tokio::test]
    async fn validate_rejects_rule_id_with_control_characters() {
        for id in ["rule\nid", "rule\rid", "rule\tid", "rule\u{1b}id"] {
            let lc = PersistedLifecycleConfiguration {
                transition_default_minimum_object_size: None,
                expiry_updated_at: None,
                rules: vec![PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(30),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: Some(id.to_owned()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                }],
            };

            let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

            assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_RULE_ID_CHARS, "{id:?}");
        }
    }

    #[tokio::test]
    async fn validate_rejects_duplicate_rule_ids() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(1),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: Some("dup-rule".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                },
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(2),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    filter: None,
                    id: Some("dup-rule".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                    del_marker_expiration: None,
                },
            ],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();
        assert_eq!(err.to_string(), ERR_LIFECYCLE_DUPLICATE_ID);
    }

    #[tokio::test]
    async fn validate_rejects_transition_without_storage_class() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("transition-no-storage".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: Some(vec![PersistedTransition {
                    days: Some(1),
                    date: None,
                    storage_class: None,
                }]),
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), "ERR_XML_NOT_WELL_FORMED");
    }

    #[tokio::test]
    async fn validate_rejects_transition_without_date_or_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("transition-no-schedule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: Some(vec![PersistedTransition {
                    days: None,
                    date: None,
                    storage_class: Some("WARM".to_owned()),
                }]),
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert!(err.to_string().contains("Exactly one of Days"));
    }

    #[tokio::test]
    async fn validate_rejects_noncurrent_transition_without_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-transition-no-days".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: Some(vec![PersistedNoncurrentVersionTransition {
                    noncurrent_days: None,
                    newer_noncurrent_versions: None,
                    storage_class: Some("COLD".to_owned()),
                }]),
                prefix: None,
                transitions: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert!(err.to_string().contains("Exactly one of Days"));
    }

    #[tokio::test]
    #[serial]
    async fn empty_transition_vectors_are_not_active_or_due() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("empty-transition".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: Some(vec![]),
                prefix: None,
                transitions: Some(vec![]),
            }],
        };
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
            is_latest: true,
            ..Default::default()
        };

        assert!(!lc.has_transition().await);
        assert!(!lc.has_active_rules("obj"));
        assert_eq!(lc.eval_inner(&opts, OffsetDateTime::now_utc(), 0).await.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_expires_latest_object_after_days_due() {
        let base_time = datetime!(2025-01-15 10:30:45 UTC);
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expire-days".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, datetime!(2025-01-17 00:00:00 UTC), 0).await;

        assert_eq!(event.action, IlmAction::DeleteAction);
        assert_eq!(event.rule_id, "expire-days");
        assert_eq!(event.due, Some(datetime!(2025-01-17 00:00:00 UTC)));
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_keeps_latest_object_before_days_due() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(2),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expire-days".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time + Duration::hours(12), 0).await;

        assert_eq!(event.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    #[serial]
    async fn stored_transition_minimum_respects_version_class_size_and_custom_filters() {
        use rustfs_gateway_types::persistence::parse_lifecycle_legacy_dates;

        let base = datetime!(2026-01-01 0:00 UTC);
        let all = "all_storage_classes_128K";
        let varies = "varies_by_storage_class";
        let above = "<Filter><ObjectSizeGreaterThan>0</ObjectSizeGreaterThan></Filter>";
        let below = "<Filter><And><Prefix>obj</Prefix><ObjectSizeLessThan>500</ObjectSizeLessThan></And></Filter>";
        for (minimum, class, filter, size, allowed) in [
            ("", "WARM", "", 1, true),
            (all, "GLACIER", "", 131_071, false),
            (all, "WARM", "", 131_072, true),
            (all, "DEEP_ARCHIVE", "", 0, false),
            (varies, "GLACIER", "", 1, true),
            (varies, "DEEP_ARCHIVE", "", 1, true),
            (varies, "GLACIER_IR", "", 1, false),
            (varies, "WARM", "", 131_071, false),
            (varies, "WARM", "", 131_072, true),
            (all, "WARM", above, 1, true),
            (all, "WARM", above, 0, false),
            (all, "WARM", below, 499, true),
            (all, "WARM", below, 500, false),
            (all, "WARM", "<Filter><Prefix>obj</Prefix></Filter>", 1, false),
        ] {
            let setting = if minimum.is_empty() {
                String::new()
            } else {
                format!("<TransitionDefaultMinimumObjectSize>{minimum}</TransitionDefaultMinimumObjectSize>")
            };
            let xml = format!(
                "<LifecycleConfiguration>{setting}<Rule><ID>size</ID><Status>Enabled</Status>{filter}\
                 <Transition><Days>1</Days><StorageClass>{class}</StorageClass></Transition>\
                 <NoncurrentVersionTransition><NoncurrentDays>1</NoncurrentDays><StorageClass>{class}</StorageClass></NoncurrentVersionTransition>\
                 </Rule></LifecycleConfiguration>"
            );
            let config = parse_lifecycle_legacy_dates(xml.as_bytes()).expect("stored lifecycle policy");
            for (is_latest, transition) in [
                (true, IlmAction::TransitionAction),
                (false, IlmAction::TransitionVersionAction),
            ] {
                let obj = ObjectOpts {
                    name: "obj".into(),
                    mod_time: Some(base),
                    successor_mod_time: (!is_latest).then_some(base),
                    is_latest,
                    version_id: Some(Uuid::new_v4()),
                    size: 1_000_000,
                    hourly_logical_size: Some(size),
                    ..Default::default()
                };
                let event = config.eval_inner(&obj, base + Duration::days(3), 0).await;
                assert_eq!(
                    event.action,
                    if allowed { transition } else { IlmAction::NoneAction },
                    "{minimum} {class} {filter} size={size} latest={is_latest}"
                );
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn stored_transition_minimum_does_not_change_size_filtered_expiration() {
        let base = datetime!(2026-01-01 0:00 UTC);
        let config = rustfs_gateway_types::persistence::parse_lifecycle_legacy_dates(
            b"<LifecycleConfiguration><TransitionDefaultMinimumObjectSize>all_storage_classes_128K</TransitionDefaultMinimumObjectSize>\
              <Rule><ID>mixed</ID><Status>Enabled</Status><Filter><ObjectSizeLessThan>500</ObjectSizeLessThan></Filter>\
              <Expiration><Days>3</Days></Expiration><Transition><Days>1</Days><StorageClass>WARM</StorageClass></Transition></Rule></LifecycleConfiguration>",
        ).expect("stored size filter");
        for (size, logical, expected) in [
            (499, None, IlmAction::DeleteAction),
            (499, Some(600), IlmAction::DeleteAction),
            (600, Some(499), IlmAction::TransitionAction),
            (600, None, IlmAction::NoneAction),
        ] {
            let obj = ObjectOpts {
                name: "obj".into(),
                mod_time: Some(base),
                is_latest: true,
                size,
                hourly_logical_size: logical,
                ..Default::default()
            };
            assert_eq!(
                config.eval_inner(&obj, base + Duration::days(5), 0).await.action,
                expected,
                "size={size} logical={logical:?}"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn stored_transition_minimum_never_suppresses_expiration() {
        let base = datetime!(2026-01-01 0:00 UTC);
        let config = rustfs_gateway_types::persistence::parse_lifecycle_legacy_dates(
            b"<LifecycleConfiguration><TransitionDefaultMinimumObjectSize>all_storage_classes_128K</TransitionDefaultMinimumObjectSize>\
              <Rule><ID>mixed</ID><Status>Enabled</Status><Expiration><Days>3</Days></Expiration>\
              <Transition><Days>1</Days><StorageClass>WARM</StorageClass></Transition></Rule></LifecycleConfiguration>",
        ).expect("stored mixed lifecycle policy");
        let obj = ObjectOpts {
            name: "obj".into(),
            mod_time: Some(base),
            is_latest: true,
            size: 1,
            ..Default::default()
        };
        assert_eq!(config.eval_inner(&obj, base + Duration::days(5), 0).await.action, IlmAction::DeleteAction);
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_transitions_latest_object_after_days_due() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("transition-days".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: Some(vec![PersistedTransition {
                    days: Some(1),
                    date: None,
                    storage_class: Some("COLDTIER44".to_owned()),
                }]),
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            transition_status: "".to_string(),
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time + Duration::days(2), 0).await;

        assert_eq!(event.action, IlmAction::TransitionAction);
        assert_eq!(event.rule_id, "transition-days");
        assert_eq!(event.storage_class, "COLDTIER44");
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_does_not_transition_while_restore_is_ongoing() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("transition-during-restore".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: Some(vec![PersistedTransition {
                    days: Some(1),
                    date: None,
                    storage_class: Some("COLDTIER44".to_owned()),
                }]),
            }],
        };
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            transition_status: TRANSITION_PENDING.to_string(),
            restore_ongoing: true,
            ..Default::default()
        };

        let event = lc.eval_inner(&opts, base_time + Duration::days(2), 0).await;
        assert_eq!(event.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_does_not_transition_noncurrent_version_while_restore_is_ongoing() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-transition-during-restore".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: Some(vec![PersistedNoncurrentVersionTransition {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                    storage_class: Some("COLDTIER44".to_owned()),
                }]),
                prefix: None,
                transitions: None,
            }],
        };
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time - Duration::days(2)),
            successor_mod_time: Some(base_time - Duration::days(2)),
            is_latest: false,
            transition_status: TRANSITION_PENDING.to_string(),
            restore_ongoing: true,
            ..Default::default()
        };

        let event = lc.eval_inner(&opts, base_time, 0).await;
        assert_eq!(event.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_transitions_latest_object_after_date_due() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let transition_date = base_time - Duration::days(1);
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("transition-date".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: Some(vec![PersistedTransition {
                    days: None,
                    date: Some(date_text(transition_date)),
                    storage_class: Some("WARM".to_owned()),
                }]),
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            transition_status: "".to_string(),
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time + Duration::days(1), 0).await;

        assert_eq!(event.action, IlmAction::TransitionAction);
        assert_eq!(event.rule_id, "transition-date");
        assert_eq!(event.storage_class, "WARM");
        assert_eq!(event.due, Some(transition_date));
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_selects_earliest_due_among_multiple_past_due_events() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        // Two enabled rules both yield a past-due DeleteAction and a third yields a
        // past-due TransitionAction. The rule with the shortest expiration (earliest
        // `due`) must win deterministically.
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(5),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: Some("delete-late".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                },
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(1),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: Some("delete-early".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                },
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: None,
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: None,
                    filter: None,
                    id: Some("transition-mid".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: Some(vec![PersistedTransition {
                        days: Some(3),
                        date: None,
                        storage_class: Some("COLDTIER".to_owned()),
                    }]),
                },
            ],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            transition_status: "".to_string(),
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time + Duration::days(10), 0).await;

        assert_eq!(event.action, IlmAction::DeleteAction);
        assert_eq!(event.rule_id, "delete-early");
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_does_not_panic_on_many_equal_due_events() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        // Many enabled rules that all yield a DeleteAction with an identical `due`.
        // The previous hand-written comparator was not a strict weak ordering and
        // panicked on the repository toolchain; the total-order selection must not
        // panic and must return a deterministic winner (the first rule).
        let rules: Vec<PersistedLifecycleRule> = (0..25)
            .map(|i| PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some(format!("rule-{i:02}")),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            })
            .collect();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules,
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time + Duration::days(10), 0).await;

        assert_eq!(event.action, IlmAction::DeleteAction);
        assert_eq!(event.rule_id, "rule-00");
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_expires_noncurrent_version_after_due() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-expire".to_string()),
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            successor_mod_time: Some(base_time),
            is_latest: false,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time + Duration::days(2), 0).await;

        assert_eq!(event.action, IlmAction::DeleteVersionAction);
        assert_eq!(event.rule_id, "noncurrent-expire");
        assert_eq!(event.due, Some(expected_expiry_time(base_time, 1)));
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_skips_noncurrent_expiration_without_successor() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).expect("valid fixed test timestamp");
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-expire".to_string()),
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            successor_mod_time: None,
            is_latest: false,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time + Duration::days(2), 0).await;

        assert_eq!(event.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_missing_successor_does_not_skip_noncurrent_transition() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).expect("valid fixed test timestamp");
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-expire-and-transition".to_string()),
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: Some(vec![PersistedNoncurrentVersionTransition {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                    storage_class: Some("COLDTIER44".to_owned()),
                }]),
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            successor_mod_time: None,
            is_latest: false,
            transition_status: "".to_string(),
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, datetime!(2100-01-01 00:00:00 UTC), 0).await;

        assert_eq!(event.action, IlmAction::TransitionVersionAction);
        assert_eq!(event.rule_id, "noncurrent-expire-and-transition");
        assert_eq!(event.storage_class, "COLDTIER44");
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_noncurrent_expiration_one_day_respects_due_boundary() {
        let successor_time = datetime!(2025-06-15 12:00:00 UTC);
        let due = expected_expiry_time(successor_time, 1);
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-one-day".to_string()),
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(successor_time - Duration::seconds(1)),
            successor_mod_time: Some(successor_time),
            is_latest: false,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        let before_due = lc.eval_inner(&opts, due - Duration::seconds(1), 0).await;
        let at_due = lc.eval_inner(&opts, due, 0).await;

        assert_eq!(before_due.action, IlmAction::NoneAction);
        assert_eq!(at_due.action, IlmAction::DeleteVersionAction);
        assert_eq!(at_due.rule_id, "noncurrent-one-day");
        assert_eq!(at_due.due, Some(due));
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_expires_noncurrent_version_immediately_when_zero_days() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-expire-immediate".to_string()),
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(0),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            successor_mod_time: Some(base_time),
            is_latest: false,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time, 0).await;

        assert_eq!(event.action, IlmAction::DeleteVersionAction);
        assert_eq!(event.rule_id, "noncurrent-expire-immediate");
        assert_eq!(event.due, Some(expected_expiry_time(base_time, 0)));
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_transitions_noncurrent_version_after_due() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-transition".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: Some(vec![PersistedNoncurrentVersionTransition {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                    storage_class: Some("COLDTIER44".to_owned()),
                }]),
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            successor_mod_time: Some(base_time),
            is_latest: false,
            transition_status: "".to_string(),
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let event = lc.eval_inner(&opts, base_time + Duration::days(2), 0).await;

        assert_eq!(event.action, IlmAction::TransitionVersionAction);
        assert_eq!(event.rule_id, "noncurrent-transition");
        assert_eq!(event.storage_class, "COLDTIER44");
    }

    #[tokio::test]
    async fn noncurrent_versions_expiration_limit_returns_configured_limits() {
        let lc = Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("noncurrent-limit".to_string()),
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(7),
                    newer_noncurrent_versions: Some(3),
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        });

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
            is_latest: false,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let event = lc.noncurrent_versions_expiration_limit(&opts).await;

        assert_eq!(event.action, IlmAction::DeleteVersionAction);
        assert_eq!(event.rule_id, "noncurrent-limit");
        assert_eq!(event.noncurrent_days, 7);
        assert_eq!(event.newer_noncurrent_versions, 3);
    }

    #[tokio::test]
    #[serial]
    async fn evaluator_honors_newer_noncurrent_versions_retention_count() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("retain-two-noncurrent".to_string()),
                noncurrent_version_expiration: Some(rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: Some(2),
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        });
        let mut objs = vec![ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time + Duration::days(4)),
            successor_mod_time: None,
            is_latest: true,
            version_id: Some(Uuid::new_v4()),
            num_versions: 5,
            ..Default::default()
        }];
        for days_ago in (0..4).rev() {
            objs.push(ObjectOpts {
                name: "obj".to_string(),
                mod_time: Some(base_time + Duration::days(days_ago)),
                successor_mod_time: Some(base_time + Duration::days(days_ago + 1)),
                is_latest: false,
                version_id: Some(Uuid::new_v4()),
                num_versions: 5,
                ..Default::default()
            });
        }

        let events = crate::evaluator::Evaluator::new(lc)
            .eval(&objs)
            .await
            .expect("version group should evaluate");

        assert_eq!(events[1].action, IlmAction::NoneAction);
        assert_eq!(events[2].action, IlmAction::NoneAction);
        assert_eq!(events[3].action, IlmAction::DeleteVersionAction);
        assert_eq!(events[4].action, IlmAction::DeleteVersionAction);
    }

    #[tokio::test]
    async fn validate_rejects_invalid_status_case_sensitive() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: None,
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_RULE_STATUS);
    }

    #[tokio::test]
    async fn filter_rules_respects_filter_prefix() {
        let filter = PersistedLifecycleFilter {
            prefix: Some("prefix".to_string()),
            ..Default::default()
        };
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: Some(filter),
                id: Some("rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let match_obj = ObjectOpts {
            name: "prefix/file".to_string(),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
            is_latest: true,
            ..Default::default()
        };
        let matched = lc.filter_rules(&match_obj).await.unwrap();
        assert_eq!(matched.len(), 1);

        let non_match_obj = ObjectOpts {
            name: "other/file".to_string(),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
            is_latest: true,
            ..Default::default()
        };
        let not_matched = lc.filter_rules(&non_match_obj).await.unwrap();
        assert_eq!(not_matched.len(), 0);
    }

    #[tokio::test]
    async fn filter_rules_respects_filter_and_prefix() {
        let and = rustfs_gateway_types::persistence::PersistedLifecycleAnd {
            prefix: Some("prefix".to_string()),
            ..Default::default()
        };
        let filter = PersistedLifecycleFilter {
            and: Some(and),
            ..Default::default()
        };

        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: Some(filter),
                id: Some("rule-and-prefix".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let match_obj = ObjectOpts {
            name: "prefix/file".to_string(),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
            is_latest: true,
            ..Default::default()
        };
        let matched = lc.filter_rules(&match_obj).await.unwrap();
        assert_eq!(matched.len(), 1);

        let non_match_obj = ObjectOpts {
            name: "other/file".to_string(),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
            is_latest: true,
            ..Default::default()
        };
        let not_matched = lc.filter_rules(&non_match_obj).await.unwrap();
        assert_eq!(not_matched.len(), 0);
    }

    #[tokio::test]
    async fn filter_rules_respects_filter_tag() {
        let filter = PersistedLifecycleFilter {
            tag: Some(rustfs_gateway_types::persistence::PersistedLifecycleTag {
                key: Some("env".to_string()),
                value: Some("prod".to_string()),
            }),
            ..Default::default()
        };
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: Some(filter),
                id: Some("rule-tag".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let matched = lc
            .filter_rules(&ObjectOpts {
                name: "obj".to_string(),
                user_tags: "env=prod&team=storage".to_string(),
                mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
                is_latest: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(matched.len(), 1);

        let not_matched = lc
            .filter_rules(&ObjectOpts {
                name: "obj".to_string(),
                user_tags: "env=dev&team=storage".to_string(),
                mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
                is_latest: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(not_matched.len(), 0);
    }

    #[tokio::test]
    async fn filter_rules_respects_filter_and_tags() {
        let filter = PersistedLifecycleFilter {
            and: Some(rustfs_gateway_types::persistence::PersistedLifecycleAnd {
                tags: Some(vec![
                    rustfs_gateway_types::persistence::PersistedLifecycleTag {
                        key: Some("env".to_string()),
                        value: Some("prod".to_string()),
                    },
                    rustfs_gateway_types::persistence::PersistedLifecycleTag {
                        key: Some("team".to_string()),
                        value: Some("storage".to_string()),
                    },
                ]),
                ..Default::default()
            }),
            ..Default::default()
        };

        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: Some(filter),
                id: Some("rule-and-tags".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let matched = lc
            .filter_rules(&ObjectOpts {
                name: "obj".to_string(),
                user_tags: "env=prod&team=storage".to_string(),
                mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
                is_latest: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(matched.len(), 1);

        let not_matched = lc
            .filter_rules(&ObjectOpts {
                name: "obj".to_string(),
                user_tags: "env=prod&team=platform".to_string(),
                mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).unwrap()),
                is_latest: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(not_matched.len(), 0);
    }

    #[tokio::test]
    #[serial]
    async fn expired_object_delete_marker_ignores_marker_with_noncurrent_versions_present() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-expired-del-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            delete_marker: true,
            num_versions: 2,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        let now = base_time + Duration::days(2);
        let event = lc.eval_inner(&opts, now, 0).await;
        assert_eq!(event.action, IlmAction::NoneAction);
        assert_eq!(event.due, Some(OffsetDateTime::UNIX_EPOCH));
    }

    #[tokio::test]
    async fn expired_object_delete_marker_ignores_unknown_version_count() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-expired-del-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            delete_marker: true,
            num_versions: 0,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        let now = base_time + Duration::days(2);
        let event = lc.eval_inner(&opts, now, 0).await;
        assert_eq!(event.action, IlmAction::NoneAction);
        assert_eq!(event.due, Some(OffsetDateTime::UNIX_EPOCH));
    }

    #[tokio::test]
    #[serial]
    async fn expired_object_delete_marker_deletes_only_delete_marker_immediately() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-expired-del-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            delete_marker: true,
            num_versions: 1,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        let now = base_time + Duration::days(2);
        let event = lc.eval_inner(&opts, now, 0).await;

        assert_eq!(event.action, IlmAction::DeleteVersionAction);
        assert_eq!(event.due, Some(now));
    }

    #[tokio::test]
    async fn expired_object_delete_marker_without_date_or_days_deletes_immediately() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-expired-del-marker-immediate".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            delete_marker: true,
            num_versions: 1,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        let now = base_time + Duration::days(2);
        let event = lc.eval_inner(&opts, now, 0).await;
        assert_eq!(event.action, IlmAction::DeleteVersionAction);
        assert_eq!(event.due, Some(now));
    }

    #[tokio::test]
    #[serial]
    async fn expiration_days_deletes_only_expired_delete_marker_when_due() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(3),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-expiration-days".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };
        let only_delete_marker = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            delete_marker: true,
            num_versions: 1,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let due = expected_expiry_time(base_time, 3);

        let before_due = lc.eval_inner(&only_delete_marker, due - Duration::seconds(1), 0).await;
        assert_eq!(before_due.action, IlmAction::NoneAction);

        let at_due = lc.eval_inner(&only_delete_marker, due, 0).await;
        assert_eq!(at_due.action, IlmAction::DeleteVersionAction);
        assert_eq!(at_due.rule_id, "rule-expiration-days");
        assert_eq!(at_due.due, Some(due));

        let marker_with_older_version = ObjectOpts {
            num_versions: 2,
            ..only_delete_marker
        };
        let not_expired = lc
            .eval_inner(&marker_with_older_version, base_time + Duration::days(4), 0)
            .await;
        assert_eq!(not_expired.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    #[serial]
    async fn expiration_days_uses_earliest_due_rule_for_expired_delete_marker() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let make_rule = |id: &str, days| PersistedLifecycleRule {
            status: "Enabled".to_owned(),
            expiration: Some(PersistedLifecycleExpiration {
                days: Some(days),
                ..Default::default()
            }),
            abort_incomplete_multipart_upload: None,
            filter: None,
            id: Some(id.to_string()),
            noncurrent_version_expiration: None,
            noncurrent_version_transitions: None,
            prefix: None,
            transitions: None,
            del_marker_expiration: None,
        };
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![make_rule("rule-30-days", 30), make_rule("rule-3-days", 3)],
        };
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            delete_marker: true,
            num_versions: 1,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        let event = lc.eval_inner(&opts, base_time + Duration::days(31), 0).await;

        assert_eq!(event.action, IlmAction::DeleteVersionAction);
        assert_eq!(event.rule_id, "rule-3-days");
        assert_eq!(event.due, Some(expected_expiry_time(base_time, 3)));
    }

    #[tokio::test]
    async fn validate_rejects_expired_object_delete_marker_with_date() {
        let future_date = OffsetDateTime::from_unix_timestamp(86_400 * 10).expect("valid midnight UTC test timestamp");
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    date: Some(date_text(future_date)),
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-date-del-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_DELETE_MARKER);
    }

    #[tokio::test]
    async fn validate_rejects_expired_object_delete_marker_with_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-days-del-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_DELETE_MARKER);
    }

    #[tokio::test]
    async fn validate_rejects_false_expired_object_delete_marker_with_date() {
        let date = OffsetDateTime::from_unix_timestamp(86_400 * 10).expect("valid midnight UTC test timestamp");
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    date: Some(date_text(date)),
                    expired_object_delete_marker: Some(false),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-date-false-del-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_DELETE_MARKER);
    }

    #[tokio::test]
    async fn validate_rejects_false_expired_object_delete_marker_with_days() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    expired_object_delete_marker: Some(false),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: None,
                id: Some("rule-days-false-del-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_DELETE_MARKER);
    }

    #[tokio::test]
    async fn validate_rejects_expired_object_delete_marker_with_tag_filter() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                filter: Some(PersistedLifecycleFilter {
                    tag: Some(rustfs_gateway_types::persistence::PersistedLifecycleTag {
                        key: Some("env".to_string()),
                        value: Some("prod".to_string()),
                    }),
                    ..Default::default()
                }),
                id: Some("rule-tag-del-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
                del_marker_expiration: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();

        assert_eq!(err.to_string(), ERR_LIFECYCLE_EXPIRED_OBJECT_DELETE_MARKER_WITH_TAGS);
    }

    // --- TASK-002 tests: Object Lock + ExpiredObjectDeleteMarker compatibility ---

    #[tokio::test]
    async fn validate_allows_expired_object_delete_marker_on_locked_bucket() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("test-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let locked_config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            ..Default::default()
        };

        lc.validate(&locked_config)
            .await
            .expect("expected validation to pass for ExpiredObjectDeleteMarker on locked bucket");
    }

    #[tokio::test]
    async fn validate_allows_expired_object_delete_marker_on_unlocked_bucket() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("test-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        // Default ObjectLockConfiguration (no lock enabled) should pass
        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("expected validation to pass on unlocked bucket");
    }

    #[tokio::test]
    async fn validate_allows_non_delete_marker_expiration_on_locked_bucket() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("test-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let locked_config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            ..Default::default()
        };

        // Days-based expiration (not DeleteMarker) should be allowed on locked bucket
        lc.validate(&locked_config)
            .await
            .expect("expected days-based expiration to pass on locked bucket");
    }

    #[tokio::test]
    async fn validate_rejects_del_marker_expiration_on_locked_bucket() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(1) }),
                filter: None,
                id: Some("test-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let locked_config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            ..Default::default()
        };

        let err = lc.validate(&locked_config).await.unwrap_err();
        assert_eq!(err.to_string(), ERR_LIFECYCLE_BUCKET_LOCKED);
    }

    #[tokio::test]
    async fn validate_rejects_invalid_del_marker_expiration_days_even_with_another_action() {
        for days in [None, Some(0), Some(-1)] {
            let lc = PersistedLifecycleConfiguration {
                transition_default_minimum_object_size: None,
                expiry_updated_at: None,
                rules: vec![PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    expiration: Some(PersistedLifecycleExpiration {
                        days: Some(30),
                        ..Default::default()
                    }),
                    abort_incomplete_multipart_upload: None,
                    del_marker_expiration: Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days }),
                    filter: None,
                    id: Some("test-rule".to_string()),
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    prefix: None,
                    transitions: None,
                }],
            };

            let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();
            assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_DEL_MARKER_EXPIRATION_DAYS);
        }
    }

    #[tokio::test]
    #[serial]
    async fn del_marker_expiration_deletes_marker_and_older_versions_when_due() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).expect("fixed timestamp should be valid");
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![enabled_rule(
                None,
                Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(3) }),
                Some("delete-marker-history"),
            )],
        };
        let marker_with_history = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            delete_marker: true,
            num_versions: 3,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let due = expected_expiry_time(base_time, 3);

        let before_due = lc.eval_inner(&marker_with_history, due - Duration::seconds(1), 0).await;
        assert_eq!(before_due.action, IlmAction::NoneAction);

        let at_due = lc.eval_inner(&marker_with_history, due, 0).await;
        assert_eq!(at_due.action, IlmAction::DelMarkerDeleteAllVersionsAction);
        assert_eq!(at_due.rule_id, "delete-marker-history");
        assert_eq!(at_due.due, Some(due));

        let current_data = ObjectOpts {
            delete_marker: false,
            ..marker_with_history
        };
        assert_eq!(lc.eval_inner(&current_data, due, 0).await.action, IlmAction::NoneAction);
    }

    // --- TASK-003 tests: Round up to next UTC processing boundary ---

    #[test]
    #[serial]
    fn expected_expiry_time_rounds_up_to_next_midnight_utc() {
        with_default_ilm_process_time(|| {
            // Object created at 2025-01-15T10:30:45Z, expire in 30 days
            let mod_time = datetime!(2025-01-15 10:30:45 UTC);
            let result = expected_expiry_time(mod_time, 30);

            // Should round up to the next midnight: 2025-02-15T00:00:00Z
            assert_eq!(result.hour(), 0);
            assert_eq!(result.minute(), 0);
            assert_eq!(result.second(), 0);
            assert_eq!(result, datetime!(2025-02-15 00:00:00 UTC));
        });
    }

    #[test]
    #[serial]
    fn expected_expiry_time_immediate_expiry_returns_epoch() {
        with_default_ilm_process_time(|| {
            let mod_time = datetime!(2025-06-01 12:00:00 UTC);
            let result = expected_expiry_time(mod_time, 0);
            assert_eq!(result, OffsetDateTime::UNIX_EPOCH);
        });
    }

    #[test]
    #[serial]
    fn expected_expiry_time_preserves_exact_midnight_boundary() {
        with_default_ilm_process_time(|| {
            let mod_time = datetime!(2025-03-01 00:00:00 UTC);
            let result = expected_expiry_time(mod_time, 1);
            assert_eq!(result, datetime!(2025-03-02 00:00:00 UTC));
        });
    }

    #[test]
    #[serial]
    fn expected_expiry_time_rounds_end_of_day_to_following_midnight() {
        with_default_ilm_process_time(|| {
            let mod_time = datetime!(2025-06-15 23:59:59 UTC);
            let result = expected_expiry_time(mod_time, 1);
            assert_eq!(result, datetime!(2025-06-17 00:00:00 UTC));
        });
    }

    #[test]
    #[serial]
    fn expected_expiry_time_uses_canonical_process_time_boundary() {
        let mod_time = datetime!(2025-01-15 10:30:45 UTC);

        temp_env::with_var(ENV_ILM_PROCESS_TIME, Some("3600"), || {
            temp_env::with_var_unset(ENV_ILM_PROCESS_TIME_DEPRECATED, || {
                let result = expected_expiry_time(mod_time, 1);
                assert_eq!(result, datetime!(2025-01-16 11:00:00 UTC));
            });
        });
    }

    #[test]
    #[serial]
    fn expected_expiry_time_uses_deprecated_process_time_alias() {
        let mod_time = datetime!(2025-01-15 10:30:45 UTC);

        temp_env::with_var_unset(ENV_ILM_PROCESS_TIME, || {
            temp_env::with_var(ENV_ILM_PROCESS_TIME_DEPRECATED, Some("3600"), || {
                let result = expected_expiry_time(mod_time, 1);
                assert_eq!(result, datetime!(2025-01-16 11:00:00 UTC));
            });
        });
    }

    #[test]
    #[serial]
    fn expected_expiry_time_uses_default_boundary_when_process_time_is_zero_or_invalid() {
        let mod_time = datetime!(2025-01-15 10:30:45 UTC);

        temp_env::with_var(ENV_ILM_PROCESS_TIME, Some("0"), || {
            temp_env::with_var_unset(ENV_ILM_PROCESS_TIME_DEPRECATED, || {
                let result = expected_expiry_time(mod_time, 30);
                assert_eq!(result, datetime!(2025-02-15 00:00:00 UTC));
            });
        });

        temp_env::with_var(ENV_ILM_PROCESS_TIME, Some("not-a-number"), || {
            temp_env::with_var_unset(ENV_ILM_PROCESS_TIME_DEPRECATED, || {
                let result = expected_expiry_time(mod_time, 30);
                assert_eq!(result, datetime!(2025-02-15 00:00:00 UTC));
            });
        });
    }

    // --- ilm-5 tests: RUSTFS_ILM_DEBUG_DAY_SECS time-acceleration switch ---

    // (a) Default path (env unset) is byte-identical: one day == 86400s.
    #[test]
    #[serial]
    fn ilm_day_secs_defaults_to_86400_when_unset() {
        temp_env::with_var_unset(ENV_ILM_DEBUG_DAY_SECS, || {
            assert_eq!(ilm_day_secs(), DEFAULT_ILM_DAY_SECS);
            assert_eq!(ilm_day_secs(), 86400);
        });
    }

    // (b) Pure parse: positive integers activate the override.
    #[test]
    fn parse_ilm_day_secs_accepts_positive_values() {
        assert_eq!(parse_ilm_day_secs("1"), 1);
        assert_eq!(parse_ilm_day_secs("2"), 2);
        assert_eq!(parse_ilm_day_secs("  10 "), 10);
        assert_eq!(parse_ilm_day_secs("3600"), 3600);
    }

    // (c) Pure parse: invalid / zero / negative fall back to 86400.
    #[test]
    fn parse_ilm_day_secs_rejects_invalid_and_zero() {
        assert_eq!(parse_ilm_day_secs("0"), DEFAULT_ILM_DAY_SECS);
        assert_eq!(parse_ilm_day_secs("-5"), DEFAULT_ILM_DAY_SECS);
        assert_eq!(parse_ilm_day_secs("not-a-number"), DEFAULT_ILM_DAY_SECS);
        assert_eq!(parse_ilm_day_secs(""), DEFAULT_ILM_DAY_SECS);
        assert_eq!(parse_ilm_day_secs("1.5"), DEFAULT_ILM_DAY_SECS);
    }

    // (b) End-to-end env read scales the day length.
    #[test]
    #[serial]
    fn ilm_day_secs_scales_when_env_set() {
        temp_env::with_var(ENV_ILM_DEBUG_DAY_SECS, Some("2"), || {
            assert_eq!(ilm_day_secs(), 2);
        });
    }

    // (c) Invalid env value falls back to 86400.
    #[test]
    #[serial]
    fn ilm_day_secs_falls_back_on_invalid_env() {
        temp_env::with_var(ENV_ILM_DEBUG_DAY_SECS, Some("bogus"), || {
            assert_eq!(ilm_day_secs(), DEFAULT_ILM_DAY_SECS);
        });
        temp_env::with_var(ENV_ILM_DEBUG_DAY_SECS, Some("0"), || {
            assert_eq!(ilm_day_secs(), DEFAULT_ILM_DAY_SECS);
        });
    }

    // Deadline math scales: with a 1s day and PROCESS_TIME unset, a Days=1 rule is
    // due 1s after mod_time (rounded up to the next 1s boundary => same instant).
    #[test]
    #[serial]
    fn expected_expiry_time_scales_with_debug_day_secs() {
        let mod_time = datetime!(2025-01-15 10:30:45 UTC);
        temp_env::with_var(ENV_ILM_DEBUG_DAY_SECS, Some("1"), || {
            temp_env::with_var_unset(ENV_ILM_PROCESS_TIME, || {
                temp_env::with_var_unset(ENV_ILM_PROCESS_TIME_DEPRECATED, || {
                    // 1 "day" == 1s; boundary also defaults to 1s so no extra rounding.
                    assert_eq!(expected_expiry_time(mod_time, 1), mod_time + Duration::seconds(1));
                    assert_eq!(expected_expiry_time(mod_time, 5), mod_time + Duration::seconds(5));
                });
            });
        });
    }

    // days == 0 still yields the immediate-expiry sentinel regardless of the switch.
    #[test]
    #[serial]
    fn expected_expiry_time_zero_days_ignores_debug_day_secs() {
        let mod_time = datetime!(2025-06-01 12:00:00 UTC);
        temp_env::with_var(ENV_ILM_DEBUG_DAY_SECS, Some("2"), || {
            assert_eq!(expected_expiry_time(mod_time, 0), OffsetDateTime::UNIX_EPOCH);
        });
    }

    // (③) Interaction with an explicit RUSTFS_ILM_PROCESS_TIME: the deadline offset
    // uses the accelerated day length, but the rounding boundary honors PROCESS_TIME.
    #[test]
    #[serial]
    fn expected_expiry_time_debug_day_secs_respects_explicit_process_time() {
        let mod_time = datetime!(2025-01-15 10:30:00 UTC);
        // day == 10s, but round up to the next 60s (PROCESS_TIME) boundary.
        temp_env::with_var(ENV_ILM_DEBUG_DAY_SECS, Some("10"), || {
            temp_env::with_var(ENV_ILM_PROCESS_TIME, Some("60"), || {
                temp_env::with_var_unset(ENV_ILM_PROCESS_TIME_DEPRECATED, || {
                    // mod_time + 30s = 10:30:30, rounded up to next minute => 10:31:00.
                    let result = expected_expiry_time(mod_time, 3);
                    assert_eq!(result, datetime!(2025-01-15 10:31:00 UTC));
                });
            });
        });
    }

    // (③) With the switch unset, an explicit PROCESS_TIME behaves exactly as before.
    #[test]
    #[serial]
    fn expected_expiry_time_unset_debug_day_secs_matches_legacy_process_time() {
        let mod_time = datetime!(2025-01-15 10:30:45 UTC);
        temp_env::with_var_unset(ENV_ILM_DEBUG_DAY_SECS, || {
            temp_env::with_var(ENV_ILM_PROCESS_TIME, Some("3600"), || {
                temp_env::with_var_unset(ENV_ILM_PROCESS_TIME_DEPRECATED, || {
                    assert_eq!(expected_expiry_time(mod_time, 1), datetime!(2025-01-16 11:00:00 UTC));
                });
            });
        });
    }

    /// Run an async body inside a synchronous `temp_env` scope so the overridden
    /// environment stays set across every `.await`. Uses a fresh current-thread
    /// runtime (no outer runtime => `block_on` is safe) and keeps these tests off
    /// the optional `async_closure` temp-env feature.
    fn block_on_with_env<F: std::future::Future>(vars: &[(&str, Option<&str>)], fut_fn: impl FnOnce() -> F) -> F::Output {
        temp_env::with_vars(vars, || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build runtime");
            rt.block_on(fut_fn())
        })
    }

    // The abort-incomplete-multipart deadline path also scales through the switch.
    #[test]
    #[serial]
    fn abort_incomplete_multipart_due_scales_with_debug_day_secs() {
        use rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload;
        let initiated = datetime!(2025-01-15 10:30:45 UTC);
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: Some(PersistedAbortIncompleteMultipartUpload {
                    days_after_initiation: Some(3),
                }),
                del_marker_expiration: None,
                filter: None,
                id: Some("abort-mpu".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(initiated),
            is_latest: true,
            ..Default::default()
        };

        block_on_with_env(
            &[
                (ENV_ILM_DEBUG_DAY_SECS, Some("1")),
                (ENV_ILM_PROCESS_TIME, None),
                (ENV_ILM_PROCESS_TIME_DEPRECATED, None),
            ],
            || async {
                let (due, id) = abort_incomplete_multipart_upload_due(&lc, &opts).await.expect("due");
                assert_eq!(due, initiated + Duration::seconds(3));
                assert_eq!(id, "abort-mpu");
            },
        );
    }

    // (⑤ evaluator seam) A Days=1 rule fires under RUSTFS_ILM_DEBUG_DAY_SECS=1 once
    // `now` advances a few seconds past a mod_time only ~seconds in the past.
    #[test]
    #[serial]
    fn eval_inner_expires_days_one_rule_under_debug_day_secs() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expire-days".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let mod_time = datetime!(2025-01-15 10:30:00 UTC);
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(mod_time),
            is_latest: true,
            ..Default::default()
        };

        block_on_with_env(
            &[
                (ENV_ILM_DEBUG_DAY_SECS, Some("1")),
                (ENV_ILM_PROCESS_TIME, None),
                (ENV_ILM_PROCESS_TIME_DEPRECATED, None),
            ],
            || async {
                // Only 2s after mod_time: with a real day this would NOT be due, but a
                // 1s day makes the Days=1 deadline (mod_time + 1s) already in the past.
                let now = mod_time + Duration::seconds(2);
                let event = lc.eval_inner(&opts, now, 0).await;
                assert_eq!(event.action, IlmAction::DeleteAction);
                assert_eq!(event.rule_id, "expire-days");
                assert_eq!(event.due, Some(mod_time + Duration::seconds(1)));
            },
        );
    }

    // Absolute Date-based rules must NOT scale with the switch (regression guard).
    #[test]
    #[serial]
    fn eval_inner_date_rule_ignores_debug_day_secs() {
        let expiry_date = datetime!(2025-06-01 00:00:00 UTC);
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    date: Some(date_text(expiry_date)),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expire-date".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(datetime!(2025-01-15 10:30:00 UTC)),
            is_latest: true,
            ..Default::default()
        };

        block_on_with_env(&[(ENV_ILM_DEBUG_DAY_SECS, Some("1"))], || async {
            // A few seconds after mod_time; the absolute June date is still far away.
            let now = datetime!(2025-01-15 10:30:05 UTC);
            let event = lc.eval_inner(&opts, now, 0).await;
            assert_eq!(event.action, IlmAction::NoneAction);
        });
    }

    // --- TASK-007 tests: Legacy Prefix/Filter conflict ---

    #[tokio::test]
    async fn validate_rejects_prefix_and_filter_both_present() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: Some(PersistedLifecycleFilter {
                    prefix: Some("logs/".to_string()),
                    ..Default::default()
                }),
                id: Some("test-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("archive/".to_string()),
                transitions: None,
            }],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();
        assert_eq!(err.to_string(), ERR_LIFECYCLE_PREFIX_FILTER_CONFLICT);
    }

    #[tokio::test]
    async fn validate_allows_prefix_without_filter() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("test-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("logs/".to_string()),
                transitions: None,
            }],
        };

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("prefix without filter should be valid");
    }

    #[tokio::test]
    async fn validate_allows_filter_without_prefix() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: Some(PersistedLifecycleFilter {
                    prefix: Some("logs/".to_string()),
                    ..Default::default()
                }),
                id: Some("test-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("filter without prefix should be valid");
    }

    #[tokio::test]
    async fn validate_allows_empty_prefix_with_filter() {
        // Empty prefix should be treated as "not set"
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: Some(PersistedLifecycleFilter {
                    prefix: Some("logs/".to_string()),
                    ..Default::default()
                }),
                id: Some("test-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: Some("".to_string()), // empty = not set
                transitions: None,
            }],
        };

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("empty prefix with filter should be valid");
    }

    #[tokio::test]
    async fn validate_rejects_empty_rule_id() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some(String::new()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let error = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();
        assert_eq!(error.to_string(), ERR_LIFECYCLE_INVALID_RULE_ID_EMPTY);
    }

    // --- TASK-004 tests: ExpiredObjectAllVersions ---

    #[tokio::test]
    async fn validate_rejects_expired_object_all_versions_on_locked_bucket() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    expired_object_all_versions: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("all-versions-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let locked_config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            ..Default::default()
        };

        let err = lc.validate(&locked_config).await.unwrap_err();
        assert_eq!(err.to_string(), ERR_LIFECYCLE_BUCKET_LOCKED);
    }

    #[tokio::test]
    async fn validate_allows_expired_object_all_versions_on_unlocked_bucket() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    expired_object_all_versions: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("all-versions-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("ExpiredObjectAllVersions should be allowed on unlocked bucket");
    }

    #[tokio::test]
    async fn validate_rejects_expired_object_all_versions_without_days_or_with_date() {
        let expiration_date = datetime!(2025-01-01 00:00:00 UTC);
        let invalid_expirations = [
            PersistedLifecycleExpiration {
                expired_object_all_versions: Some(true),
                ..Default::default()
            },
            PersistedLifecycleExpiration {
                date: Some(date_text(expiration_date)),
                days: Some(1),
                expired_object_all_versions: Some(true),
                ..Default::default()
            },
        ];

        for expiration in invalid_expirations {
            let lc = PersistedLifecycleConfiguration {
                transition_default_minimum_object_size: None,
                expiry_updated_at: None,
                rules: vec![enabled_rule(Some(expiration), None, None)],
            };

            let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();
            assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_ALL_VERSIONS);
        }
    }

    #[tokio::test]
    async fn validate_rejects_false_expired_object_all_versions_with_date() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![enabled_rule(
                Some(PersistedLifecycleExpiration {
                    date: Some(date_text(datetime!(2025-01-01 00:00:00 UTC))),
                    expired_object_all_versions: Some(false),
                    ..Default::default()
                }),
                None,
                None,
            )],
        };

        let err = lc.validate(&ObjectLockConfiguration::default()).await.unwrap_err();
        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_EXPIRED_OBJECT_ALL_VERSIONS);
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_triggers_delete_all_versions_when_expired_object_all_versions_set() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    expired_object_all_versions: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("all-versions-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            version_id: None,
            ..Default::default()
        };

        // now is after the expiry time
        let now = base_time + Duration::days(2);
        let event = lc.eval_inner(&opts, now, 0).await;
        assert_eq!(event.action, IlmAction::DeleteAllVersionsAction);
        assert_eq!(event.rule_id, "all-versions-rule");
    }

    #[tokio::test]
    #[serial]
    async fn expired_object_all_versions_does_not_apply_to_current_delete_marker() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).expect("fixed timestamp should be valid");
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![enabled_rule(
                Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    expired_object_all_versions: Some(true),
                    ..Default::default()
                }),
                None,
                Some("all-versions-rule"),
            )],
        };
        let marker_with_history = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            delete_marker: true,
            num_versions: 2,
            version_id: Some(Uuid::new_v4()),
            ..Default::default()
        };

        let event = lc.eval_inner(&marker_with_history, base_time + Duration::days(2), 0).await;
        assert_eq!(event.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_uses_delete_action_when_all_versions_not_set() {
        let base_time = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    expired_object_all_versions: None, // not set
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("normal-rule".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        };

        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            version_id: None,
            ..Default::default()
        };

        let now = base_time + Duration::days(2);
        let event = lc.eval_inner(&opts, now, 0).await;
        // Without ExpiredObjectAllVersions, should use normal DeleteAction
        assert_eq!(event.action, IlmAction::DeleteAction);
    }

    #[tokio::test]
    async fn current_expiration_requires_latest_even_for_null_version_identity() {
        let base_time = datetime!(2025-01-01 00:00:00 UTC);
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![enabled_rule(
                Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    ..Default::default()
                }),
                None,
                Some("expire-current"),
            )],
        };
        let now = base_time + Duration::days(2);

        let unversioned_current = ObjectOpts {
            name: "object".to_string(),
            mod_time: Some(base_time),
            is_latest: true,
            version_id: None,
            ..Default::default()
        };
        assert_eq!(
            lc.eval_inner(&unversioned_current, now, 0).await.action,
            IlmAction::DeleteAction,
            "a truly unversioned current object must remain eligible"
        );
        assert_eq!(lc.predict_expiration(&unversioned_current).await.action, IlmAction::DeleteAction);
        assert!(expiration_action_has_valid_target(
            IlmAction::DeleteAction,
            unversioned_current.version_id,
            unversioned_current.is_latest,
            unversioned_current.delete_marker,
        ));
        assert!(!expiration_action_has_valid_target(
            IlmAction::DeleteVersionAction,
            unversioned_current.version_id,
            unversioned_current.is_latest,
            unversioned_current.delete_marker,
        ));

        let historical_null = ObjectOpts {
            name: "object".to_string(),
            mod_time: Some(base_time),
            version_id: Some(Uuid::nil()),
            is_latest: false,
            versioned: true,
            ..Default::default()
        };
        assert_eq!(
            lc.eval_inner(&historical_null, now, 0).await.action,
            IlmAction::NoneAction,
            "an explicit null identity does not make a historical version current"
        );
        assert_eq!(lc.predict_expiration(&historical_null).await.action, IlmAction::NoneAction);
        assert!(!expiration_action_has_valid_target(
            IlmAction::DeleteAction,
            historical_null.version_id,
            historical_null.is_latest,
            historical_null.delete_marker,
        ));
        assert!(expiration_action_has_valid_target(
            IlmAction::DeleteVersionAction,
            historical_null.version_id,
            historical_null.is_latest,
            historical_null.delete_marker,
        ));
    }

    /// backlog#1148 ilm-8: once a restored copy's expiry passes, the evaluator
    /// must emit `DeleteRestoredAction` for the current version (and the
    /// `...Version` variant for a noncurrent one) so the scanner removes only
    /// the local restored copy. The restore branch fires independently of any
    /// configured rules.
    #[tokio::test]
    async fn eval_inner_emits_delete_restored_action_when_restore_expired() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![],
        };
        let now = datetime!(2025-06-01 12:00:00 UTC);

        let current = ObjectOpts {
            name: "docs/report.bin".to_string(),
            mod_time: Some(datetime!(2025-05-01 00:00:00 UTC)),
            is_latest: true,
            transition_status: TRANSITION_COMPLETE.to_string(),
            restore_expires: Some(now - Duration::hours(1)),
            ..Default::default()
        };
        let event = lc.eval_inner(&current, now, 0).await;
        assert_eq!(event.action, IlmAction::DeleteRestoredAction);

        let noncurrent = ObjectOpts {
            name: "docs/report.bin".to_string(),
            mod_time: Some(datetime!(2025-05-01 00:00:00 UTC)),
            is_latest: false,
            version_id: Some(Uuid::from_u128(9)),
            successor_mod_time: Some(datetime!(2025-05-02 00:00:00 UTC)),
            transition_status: TRANSITION_COMPLETE.to_string(),
            restore_expires: Some(now - Duration::hours(1)),
            ..Default::default()
        };
        let event = lc.eval_inner(&noncurrent, now, 0).await;
        assert_eq!(event.action, IlmAction::DeleteRestoredVersionAction);
    }

    /// A restored copy whose expiry is still in the future must not be
    /// scheduled for cleanup.
    #[tokio::test]
    async fn eval_inner_keeps_unexpired_restore_copy() {
        let lc = PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![],
        };
        let now = datetime!(2025-06-01 12:00:00 UTC);

        let current = ObjectOpts {
            name: "docs/report.bin".to_string(),
            mod_time: Some(datetime!(2025-05-01 00:00:00 UTC)),
            is_latest: true,
            transition_status: TRANSITION_COMPLETE.to_string(),
            restore_expires: Some(now + Duration::hours(1)),
            ..Default::default()
        };
        let event = lc.eval_inner(&current, now, 0).await;
        assert_eq!(event.action, IlmAction::NoneAction);
    }

    // ---- backlog#2201: retention-count and Filter invariants -----------------

    fn rule_with_noncurrent_expiration(expiration: PersistedNoncurrentVersionExpiration) -> PersistedLifecycleRule {
        PersistedLifecycleRule {
            status: "Enabled".to_owned(),
            expiration: None,
            abort_incomplete_multipart_upload: None,
            del_marker_expiration: None,
            filter: None,
            id: Some("noncurrent".to_string()),
            noncurrent_version_expiration: Some(expiration),
            noncurrent_version_transitions: None,
            prefix: None,
            transitions: None,
        }
    }

    fn rule_with_filter(filter: PersistedLifecycleFilter) -> PersistedLifecycleRule {
        PersistedLifecycleRule {
            status: "Enabled".to_owned(),
            expiration: Some(PersistedLifecycleExpiration {
                days: Some(1),
                ..Default::default()
            }),
            abort_incomplete_multipart_upload: None,
            del_marker_expiration: None,
            filter: Some(filter),
            id: Some("filtered".to_string()),
            noncurrent_version_expiration: None,
            noncurrent_version_transitions: None,
            prefix: None,
            transitions: None,
        }
    }

    fn config_with_rules(rules: Vec<PersistedLifecycleRule>) -> PersistedLifecycleConfiguration {
        PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules,
        }
    }

    fn tag(key: &str, value: &str) -> rustfs_gateway_types::persistence::PersistedLifecycleTag {
        rustfs_gateway_types::persistence::PersistedLifecycleTag {
            key: Some(key.to_string()),
            value: Some(value.to_string()),
        }
    }

    #[tokio::test]
    async fn validate_rejects_negative_newer_noncurrent_versions() {
        // A negative retention count used to be accepted and then read as
        // usize::MAX during evaluation, so the rule silently stopped deleting
        // versions (backlog#2201).
        let lc = config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(30),
            newer_noncurrent_versions: Some(-1),
        })]);

        let err = lc
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("a negative retention count must be rejected");

        assert_eq!(err.to_string(), ERR_LIFECYCLE_INVALID_NEWER_NONCURRENT_VERSIONS);
        assert_ne!(err.kind(), LIFECYCLE_MALFORMED_XML_ERROR_KIND, "value errors stay InvalidArgument");
    }

    #[tokio::test]
    async fn validate_rejects_negative_newer_noncurrent_versions_on_transition() {
        let mut rule = rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(30),
            newer_noncurrent_versions: None,
        });
        rule.noncurrent_version_transitions = Some(vec![PersistedNoncurrentVersionTransition {
            newer_noncurrent_versions: Some(-3),
            noncurrent_days: Some(1),
            storage_class: Some("GLACIER".to_owned()),
        }]);

        // The transition validator already refuses a negative count, and it runs
        // first, so this pins the rejection rather than the message. The gap
        // this PR closes is the expiration side, which had no such check.
        config_with_rules(vec![rule])
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("a negative retention count on a transition must be rejected");
    }

    #[tokio::test]
    async fn validate_rejects_empty_expiration_action() {
        let mut rule = rule_with_filter(PersistedLifecycleFilter::default());
        rule.expiration = Some(PersistedLifecycleExpiration::default());

        let err = config_with_rules(vec![rule])
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("an empty Expiration object must not count as an action");

        assert_eq!(err.to_string(), ERR_LIFECYCLE_RULE_MUST_HAVE_ACTION);
    }

    #[tokio::test]
    async fn zero_newer_noncurrent_versions_means_no_count_constraint() {
        // Zero carries no constraint, matching how the batch limit path has
        // always read it. Alongside an age condition the rule is valid; on its
        // own it says nothing, so the rule has no action.
        config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(30),
            newer_noncurrent_versions: Some(0),
        })])
        .validate(&ObjectLockConfiguration::default())
        .await
        .expect("zero count alongside NoncurrentDays is valid");

        let err = config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: None,
            newer_noncurrent_versions: Some(0),
        })])
        .validate(&ObjectLockConfiguration::default())
        .await
        .expect_err("a zero count on its own is not an action");
        assert_eq!(err.to_string(), ERR_LIFECYCLE_RULE_MUST_HAVE_ACTION);
    }

    #[tokio::test]
    async fn validate_accepts_count_only_noncurrent_expiration() {
        // MinIO extension: NewerNoncurrentVersions with no NoncurrentDays. It
        // used to be rejected as an actionless rule (backlog#2201).
        let lc = config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: None,
            newer_noncurrent_versions: Some(2),
        })]);

        lc.validate(&ObjectLockConfiguration::default())
            .await
            .expect("a count-only noncurrent expiration rule is accepted");
    }

    #[tokio::test]
    async fn eval_inner_expires_versions_beyond_count_only_retention() {
        // Count-only rules have no age condition: everything past the retained
        // count is due as soon as it became noncurrent.
        let lc = config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: None,
            newer_noncurrent_versions: Some(2),
        })]);
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(datetime!(2025-01-15 10:30:45 UTC)),
            successor_mod_time: Some(datetime!(2025-01-15 10:30:45 UTC)),
            is_latest: false,
            num_versions: 5,
            ..Default::default()
        };

        // Rank 2 is the third-newest noncurrent version: past a retention of 2.
        let expired = lc.eval_inner(&opts, datetime!(2025-01-15 10:30:46 UTC), 2).await;
        assert_eq!(expired.action, IlmAction::DeleteVersionAction);
        assert_eq!(expired.rule_id, "noncurrent");

        // Rank 1 is still within the retained count.
        let retained = lc.eval_inner(&opts, datetime!(2025-01-15 10:30:46 UTC), 1).await;
        assert_eq!(retained.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    #[serial]
    async fn eval_inner_keeps_age_condition_when_count_and_days_are_set() {
        // With both set, the count gates which versions are candidates and the
        // age condition still decides when they are due.
        with_default_ilm_process_time(|| {});
        let lc = config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(10),
            newer_noncurrent_versions: Some(1),
        })]);
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(datetime!(2025-01-01 00:00:00 UTC)),
            successor_mod_time: Some(datetime!(2025-01-01 00:00:00 UTC)),
            is_latest: false,
            num_versions: 3,
            ..Default::default()
        };

        let too_young = lc.eval_inner(&opts, datetime!(2025-01-05 00:00:00 UTC), 2).await;
        assert_eq!(too_young.action, IlmAction::NoneAction, "the age condition still applies");

        let due = lc.eval_inner(&opts, datetime!(2025-01-20 00:00:00 UTC), 2).await;
        assert_eq!(due.action, IlmAction::DeleteVersionAction);
    }

    #[tokio::test]
    async fn eval_inner_takes_no_action_for_a_corrupt_retention_count() {
        // Reachable only from older persistence or an import; it must not be
        // read as "retain everything", and it must not delete either.
        let lc = config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(1),
            newer_noncurrent_versions: Some(-1),
        })]);
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(datetime!(2025-01-01 00:00:00 UTC)),
            successor_mod_time: Some(datetime!(2025-01-01 00:00:00 UTC)),
            is_latest: false,
            num_versions: 3,
            ..Default::default()
        };

        let event = lc.eval_inner(&opts, datetime!(2025-06-01 00:00:00 UTC), 2).await;

        assert_eq!(event.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn eval_inner_does_not_expire_latest_object_for_a_corrupt_retention_rule() {
        let mut rule = rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(1),
            newer_noncurrent_versions: Some(-1),
        });
        rule.expiration = Some(PersistedLifecycleExpiration {
            days: Some(1),
            ..Default::default()
        });
        let lc = config_with_rules(vec![rule]);
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(datetime!(2025-01-01 00:00:00 UTC)),
            is_latest: true,
            ..Default::default()
        };

        let event = lc.eval_inner(&opts, datetime!(2025-06-01 00:00:00 UTC), 0).await;

        assert_eq!(event.action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn eval_inner_does_not_delete_latest_marker_for_a_corrupt_retention_rule() {
        let mut expired_marker_rule = rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(1),
            newer_noncurrent_versions: Some(-1),
        });
        expired_marker_rule.expiration = Some(PersistedLifecycleExpiration {
            expired_object_delete_marker: Some(true),
            ..Default::default()
        });

        let mut aged_marker_rule = rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(1),
            newer_noncurrent_versions: Some(-1),
        });
        aged_marker_rule.del_marker_expiration =
            Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(1) });

        for rule in [expired_marker_rule, aged_marker_rule] {
            let lc = config_with_rules(vec![rule]);
            let opts = ObjectOpts {
                name: "obj".to_string(),
                mod_time: Some(datetime!(2025-01-01 00:00:00 UTC)),
                version_id: Some(Uuid::new_v4()),
                is_latest: true,
                delete_marker: true,
                num_versions: 1,
                ..Default::default()
            };

            let event = lc.eval_inner(&opts, datetime!(2025-06-01 00:00:00 UTC), 0).await;

            assert_eq!(event.action, IlmAction::NoneAction);
        }
    }

    #[test]
    fn corrupt_retention_count_is_detected_on_either_action() {
        let mut transition_rule = rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(1),
            newer_noncurrent_versions: Some(0),
        });
        transition_rule.noncurrent_version_transitions = Some(vec![PersistedNoncurrentVersionTransition {
            newer_noncurrent_versions: Some(-1),
            noncurrent_days: Some(1),
            storage_class: Some("GLACIER".to_owned()),
        }]);

        assert!(lifecycle_has_corrupt_retention_count(&config_with_rules(vec![
            rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
                noncurrent_days: Some(1),
                newer_noncurrent_versions: Some(-1),
            })
        ])));
        assert!(lifecycle_has_corrupt_retention_count(&config_with_rules(vec![transition_rule])));
        assert!(!lifecycle_has_corrupt_retention_count(&config_with_rules(vec![
            rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
                noncurrent_days: Some(1),
                newer_noncurrent_versions: Some(3),
            })
        ])));
    }

    #[test]
    fn count_only_rules_are_active_only_for_a_positive_count() {
        let positive = config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: None,
            newer_noncurrent_versions: Some(2),
        })]);
        assert!(positive.has_active_rules(""));

        let corrupt = config_with_rules(vec![rule_with_noncurrent_expiration(PersistedNoncurrentVersionExpiration {
            noncurrent_days: None,
            newer_noncurrent_versions: Some(-1),
        })]);
        assert!(!corrupt.has_active_rules(""), "a corrupt retention count must not make a rule active");
    }

    #[tokio::test]
    async fn noncurrent_versions_expiration_limit_ignores_a_corrupt_count() {
        // The batch path must not read a negative count as "retain everything".
        let lc = Arc::new(config_with_rules(vec![rule_with_noncurrent_expiration(
            PersistedNoncurrentVersionExpiration {
                noncurrent_days: Some(1),
                newer_noncurrent_versions: Some(-1),
            },
        )]));
        let opts = ObjectOpts {
            name: "obj".to_string(),
            mod_time: Some(datetime!(2025-01-01 00:00:00 UTC)),
            is_latest: false,
            ..Default::default()
        };

        let event = lc.noncurrent_versions_expiration_limit(&opts).await;

        assert_eq!(event.action, IlmAction::NoneAction);
        assert_eq!(event.newer_noncurrent_versions, 0);
    }

    #[tokio::test]
    async fn validate_covers_filter_invariants() {
        struct Case {
            name: &'static str,
            filter: PersistedLifecycleFilter,
            expected: Option<(&'static str, std::io::ErrorKind)>,
        }

        let cases = vec![
            Case {
                // AWS documents an empty Filter as "every object in the bucket".
                name: "empty filter applies to all objects",
                filter: PersistedLifecycleFilter::default(),
                expected: None,
            },
            Case {
                name: "single prefix predicate",
                filter: PersistedLifecycleFilter {
                    prefix: Some("logs/".to_string()),
                    ..Default::default()
                },
                expected: None,
            },
            Case {
                name: "two top-level predicates",
                filter: PersistedLifecycleFilter {
                    prefix: Some("logs/".to_string()),
                    tag: Some(tag("env", "prod")),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_TOO_MANY_PREDICATES, LIFECYCLE_MALFORMED_XML_ERROR_KIND)),
            },
            Case {
                name: "prefix alongside And",
                filter: PersistedLifecycleFilter {
                    prefix: Some("logs/".to_string()),
                    and: Some(PersistedLifecycleAnd {
                        prefix: Some("logs/".to_string()),
                        tags: Some(vec![tag("env", "prod")]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_TOO_MANY_PREDICATES, LIFECYCLE_MALFORMED_XML_ERROR_KIND)),
            },
            Case {
                name: "And with a single member",
                filter: PersistedLifecycleFilter {
                    and: Some(PersistedLifecycleAnd {
                        prefix: Some("logs/".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_AND_TOO_FEW_PREDICATES, LIFECYCLE_MALFORMED_XML_ERROR_KIND)),
            },
            Case {
                name: "And with two members",
                filter: PersistedLifecycleFilter {
                    and: Some(PersistedLifecycleAnd {
                        prefix: Some("logs/".to_string()),
                        tags: Some(vec![tag("env", "prod")]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                expected: None,
            },
            Case {
                name: "And with two tags",
                filter: PersistedLifecycleFilter {
                    and: Some(PersistedLifecycleAnd {
                        tags: Some(vec![tag("env", "prod"), tag("team", "storage")]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                expected: None,
            },
            Case {
                name: "And repeating a tag key",
                filter: PersistedLifecycleFilter {
                    and: Some(PersistedLifecycleAnd {
                        tags: Some(vec![tag("env", "prod"), tag("env", "dev")]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_DUPLICATE_TAG_KEY, std::io::ErrorKind::Other)),
            },
            Case {
                name: "empty tag key",
                filter: PersistedLifecycleFilter {
                    tag: Some(tag("", "prod")),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_INVALID_TAG, std::io::ErrorKind::Other)),
            },
            Case {
                name: "missing tag key",
                filter: PersistedLifecycleFilter {
                    tag: Some(rustfs_gateway_types::persistence::PersistedLifecycleTag {
                        key: None,
                        value: Some("prod".to_string()),
                    }),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_MISSING_TAG_KEY, LIFECYCLE_MALFORMED_XML_ERROR_KIND)),
            },
            Case {
                name: "missing tag key inside And",
                filter: PersistedLifecycleFilter {
                    and: Some(PersistedLifecycleAnd {
                        prefix: Some("logs/".to_string()),
                        tags: Some(vec![rustfs_gateway_types::persistence::PersistedLifecycleTag {
                            key: None,
                            value: Some("prod".to_string()),
                        }]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_MISSING_TAG_KEY, LIFECYCLE_MALFORMED_XML_ERROR_KIND)),
            },
            Case {
                name: "missing tag value",
                filter: PersistedLifecycleFilter {
                    tag: Some(rustfs_gateway_types::persistence::PersistedLifecycleTag {
                        key: Some("env".to_string()),
                        value: None,
                    }),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_INVALID_TAG, std::io::ErrorKind::Other)),
            },
            Case {
                name: "empty tag value",
                filter: PersistedLifecycleFilter {
                    tag: Some(tag("env", "")),
                    ..Default::default()
                },
                expected: None,
            },
            Case {
                name: "tag key at the limit",
                filter: PersistedLifecycleFilter {
                    tag: Some(tag(&"k".repeat(MAX_TAG_KEY_LEN), "prod")),
                    ..Default::default()
                },
                expected: None,
            },
            Case {
                name: "tag key past the limit",
                filter: PersistedLifecycleFilter {
                    tag: Some(tag(&"k".repeat(MAX_TAG_KEY_LEN + 1), "prod")),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_INVALID_TAG, std::io::ErrorKind::Other)),
            },
            Case {
                name: "tag value past the limit",
                filter: PersistedLifecycleFilter {
                    tag: Some(tag("env", &"v".repeat(MAX_TAG_VALUE_LEN + 1))),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_INVALID_TAG, std::io::ErrorKind::Other)),
            },
            Case {
                name: "negative ObjectSizeGreaterThan",
                filter: PersistedLifecycleFilter {
                    object_size_greater_than: Some(-1),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_NEGATIVE_SIZE, std::io::ErrorKind::Other)),
            },
            Case {
                name: "negative ObjectSizeLessThan",
                filter: PersistedLifecycleFilter {
                    object_size_less_than: Some(-5),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_NEGATIVE_SIZE, std::io::ErrorKind::Other)),
            },
            Case {
                name: "inverted size range inside And",
                filter: PersistedLifecycleFilter {
                    and: Some(PersistedLifecycleAnd {
                        object_size_greater_than: Some(100),
                        object_size_less_than: Some(100),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                expected: Some((ERR_LIFECYCLE_FILTER_SIZE_RANGE, std::io::ErrorKind::Other)),
            },
            Case {
                name: "valid size range inside And",
                filter: PersistedLifecycleFilter {
                    and: Some(PersistedLifecycleAnd {
                        object_size_greater_than: Some(1),
                        object_size_less_than: Some(2),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                expected: None,
            },
        ];

        for case in cases {
            let result = config_with_rules(vec![rule_with_filter(case.filter)])
                .validate(&ObjectLockConfiguration::default())
                .await;
            match (case.expected, result) {
                (None, Ok(())) => {}
                (None, Err(err)) => panic!("{}: expected acceptance, got {err}", case.name),
                (Some((message, _)), Ok(())) => panic!("{}: expected rejection with {message}", case.name),
                (Some((message, kind)), Err(err)) => {
                    assert_eq!(err.to_string(), message, "{}", case.name);
                    assert_eq!(err.kind(), kind, "{}: wrong S3 error category", case.name);
                }
            }
        }
    }

    #[tokio::test]
    async fn validate_keeps_legacy_prefix_and_filter_mutually_exclusive() {
        let mut rule = rule_with_filter(PersistedLifecycleFilter {
            prefix: Some("logs/".to_string()),
            ..Default::default()
        });
        rule.prefix = Some("legacy/".to_string());

        let err = config_with_rules(vec![rule])
            .validate(&ObjectLockConfiguration::default())
            .await
            .expect_err("legacy Prefix and Filter cannot both be present");

        assert_eq!(err.to_string(), ERR_LIFECYCLE_PREFIX_FILTER_CONFLICT);
    }

    #[test]
    fn count_only_rule_round_trips_through_xml() {
        // The MinIO count-only form has to survive the wire codec, or the rule
        // this PR now accepts could not be persisted and read back.
        let xml = br#"<LifecycleConfiguration><Rule><ID>count-only</ID><Status>Enabled</Status><Filter></Filter><NoncurrentVersionExpiration><NewerNoncurrentVersions>2</NewerNoncurrentVersions></NoncurrentVersionExpiration></Rule></LifecycleConfiguration>"#;
        let parsed = rustfs_gateway_types::persistence::parse_lifecycle(xml).expect("count-only XML parses");

        let expiration = parsed.rules[0]
            .noncurrent_version_expiration
            .as_ref()
            .expect("noncurrent expiration is present");
        assert_eq!(expiration.newer_noncurrent_versions, Some(2));
        assert_eq!(expiration.noncurrent_days, None);

        let buf = rustfs_gateway_types::persistence::serialize_lifecycle(&parsed).expect("count-only config serializes");
        let serialized = String::from_utf8(buf).expect("serialized XML is UTF-8");
        assert!(
            serialized.contains("<NewerNoncurrentVersions>2</NewerNoncurrentVersions>"),
            "retention count survives the round trip: {serialized}"
        );
        assert!(
            !serialized.contains("<NoncurrentDays>"),
            "a count-only rule must not gain an age condition: {serialized}"
        );
    }

    mod adversarial_regressions {
        use super::*;
        use rustfs_gateway_types::persistence::PersistedNoncurrentVersionExpiration;

        fn run(test: impl std::future::Future<Output = ()>) {
            with_default_ilm_process_time(|| {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .expect("lifecycle regression runtime should build")
                    .block_on(test);
            });
        }

        fn noncurrent_object() -> ObjectOpts {
            ObjectOpts {
                name: "logs/object".to_string(),
                mod_time: Some(datetime!(2020-01-01 00:00:00 UTC)),
                successor_mod_time: Some(datetime!(2020-01-02 00:00:00 UTC)),
                version_id: Some(Uuid::from_u128(1)),
                size: 1024 * 1024,
                ..Default::default()
            }
        }

        #[test]
        #[serial]
        fn noncurrent_transition_retains_the_requested_newer_versions() {
            run(async {
                let mut rule = enabled_rule(None, None, Some("retain-two-hot-versions"));
                rule.filter = Some(PersistedLifecycleFilter::default());
                rule.noncurrent_version_transitions = Some(vec![PersistedNoncurrentVersionTransition {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: Some(2),
                    storage_class: Some("WARM".to_owned()),
                }]);
                let lc = Arc::new(PersistedLifecycleConfiguration {
                    rules: vec![rule],
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                });
                lc.validate(&ObjectLockConfiguration::default())
                    .await
                    .expect("valid noncurrent transition policy");
                let objects = (0..4)
                    .map(|index| ObjectOpts {
                        mod_time: Some(datetime!(2020-01-05 00:00:00 UTC) - Duration::days(index)),
                        successor_mod_time: (index > 0).then_some(datetime!(2020-01-06 00:00:00 UTC) - Duration::days(index)),
                        version_id: Some(Uuid::from_u128(u128::try_from(index + 1).expect("small version index"))),
                        is_latest: index == 0,
                        num_versions: 4,
                        ..noncurrent_object()
                    })
                    .collect::<Vec<_>>();
                let actions = crate::Evaluator::new(lc)
                    .eval(&objects)
                    .await
                    .expect("complete version chain should evaluate")
                    .into_iter()
                    .map(|event| event.action)
                    .collect::<Vec<_>>();
                assert_eq!(
                    actions,
                    [
                        IlmAction::NoneAction,
                        IlmAction::NoneAction,
                        IlmAction::NoneAction,
                        IlmAction::TransitionVersionAction
                    ],
                    "the two newest noncurrent versions must remain in their current storage class"
                );
            });
        }

        #[test]
        #[serial]
        fn noncurrent_transition_checks_count_age_and_single_object_context() {
            run(async {
                let mut rule = enabled_rule(None, None, Some("retain-two"));
                rule.filter = Some(PersistedLifecycleFilter::default());
                rule.noncurrent_version_transitions = Some(vec![PersistedNoncurrentVersionTransition {
                    noncurrent_days: Some(3),
                    newer_noncurrent_versions: Some(2),
                    storage_class: Some("WARM".to_owned()),
                }]);
                let mut lc = PersistedLifecycleConfiguration {
                    rules: vec![rule],
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                };
                lc.validate(&ObjectLockConfiguration::default())
                    .await
                    .expect("valid counted transition");
                let object = noncurrent_object();
                let now = datetime!(2020-01-10 00:00:00 UTC);
                for (newer, expected) in [
                    (0, IlmAction::NoneAction),
                    (1, IlmAction::NoneAction),
                    (2, IlmAction::TransitionVersionAction),
                    (3, IlmAction::TransitionVersionAction),
                ] {
                    assert_eq!(lc.eval_inner(&object, now, newer).await.action, expected, "newer count: {newer}");
                }
                assert_eq!(
                    lc.eval_inner(&object, datetime!(2020-01-04 00:00:00 UTC), 2).await.action,
                    IlmAction::NoneAction,
                    "the retention count does not replace the age condition"
                );
                assert_eq!(
                    lc.eval(&object).await.action,
                    IlmAction::NoneAction,
                    "a single-object lookup must not assume a complete version history"
                );
                for retain in [None, Some(0), Some(-1), Some(i32::MAX)] {
                    lc.rules[0]
                        .noncurrent_version_transitions
                        .as_mut()
                        .expect("transition exists")[0]
                        .newer_noncurrent_versions = retain;
                    let expected = if matches!(retain, None | Some(0)) {
                        IlmAction::TransitionVersionAction
                    } else {
                        IlmAction::NoneAction
                    };
                    assert_eq!(lc.eval_inner(&object, now, 2).await.action, expected, "retention: {retain:?}");
                }
            });
        }

        #[test]
        #[serial]
        fn noncurrent_expiration_and_transition_have_independent_retention_counts() {
            run(async {
                let mut rule = enabled_rule(None, None, Some("independent-counts"));
                rule.filter = Some(PersistedLifecycleFilter::default());
                rule.noncurrent_version_expiration = Some(PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(90),
                    newer_noncurrent_versions: Some(4),
                });
                rule.noncurrent_version_transitions = Some(vec![PersistedNoncurrentVersionTransition {
                    noncurrent_days: Some(30),
                    newer_noncurrent_versions: Some(2),
                    storage_class: Some("WARM".to_owned()),
                }]);
                let lc = PersistedLifecycleConfiguration {
                    rules: vec![rule],
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                };
                lc.validate(&ObjectLockConfiguration::default())
                    .await
                    .expect("valid independent retention limits");
                let object = noncurrent_object();
                let now = datetime!(2020-05-01 00:00:00 UTC);
                for (newer, expected) in [
                    (1, IlmAction::NoneAction),
                    (2, IlmAction::TransitionVersionAction),
                    (3, IlmAction::TransitionVersionAction),
                    (4, IlmAction::DeleteVersionAction),
                ] {
                    assert_eq!(lc.eval_inner(&object, now, newer).await.action, expected, "newer count: {newer}");
                }
            });
        }

        #[test]
        #[serial]
        fn expiration_retention_does_not_skip_an_independent_transition() {
            run(async {
                let mut rule = enabled_rule(None, None, Some("transition-then-expire"));
                rule.filter = Some(PersistedLifecycleFilter::default());
                rule.noncurrent_version_transitions = Some(vec![PersistedNoncurrentVersionTransition {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                    storage_class: Some("WARM".to_owned()),
                }]);
                let mut lc = PersistedLifecycleConfiguration {
                    rules: vec![rule],
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                };
                let object = noncurrent_object();
                let now = datetime!(2020-01-10 00:00:00 UTC);
                let transition_only = lc.eval_inner(&object, now, 0).await;
                assert_eq!(transition_only.action, IlmAction::TransitionVersionAction);

                lc.rules[0].noncurrent_version_expiration = Some(PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(90),
                    newer_noncurrent_versions: Some(2),
                });
                lc.validate(&ObjectLockConfiguration::default())
                    .await
                    .expect("valid combined policy");
                let combined = lc.eval_inner(&object, now, 0).await;
                assert_eq!(combined.action, transition_only.action, "retention limits expiration, not transition");
                assert_eq!(combined.storage_class, transition_only.storage_class);
            });
        }

        #[test]
        #[serial]
        fn current_transition_rejects_multiple_stages_in_any_order() {
            run(async {
                let mut rule = enabled_rule(None, None, Some("two-current-transitions"));
                rule.transitions = Some(vec![
                    PersistedTransition {
                        date: Some(date_text(datetime!(2020-03-01 00:00:00 UTC))),
                        days: None,
                        storage_class: Some("COLD".to_owned()),
                    },
                    PersistedTransition {
                        date: Some(date_text(datetime!(2020-01-03 00:00:00 UTC))),
                        days: None,
                        storage_class: Some("WARM".to_owned()),
                    },
                ]);
                let mut lc = PersistedLifecycleConfiguration {
                    rules: vec![rule],
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                };
                let object = ObjectOpts {
                    is_latest: true,
                    ..noncurrent_object()
                };
                let now = datetime!(2020-01-10 00:00:00 UTC);
                for status in ["Enabled", "Disabled"] {
                    lc.rules[0].status = (status).to_owned();
                    for _ in 0..2 {
                        let err = lc
                            .validate(&ObjectLockConfiguration::default())
                            .await
                            .expect_err("multiple transition stages must be rejected");
                        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
                        assert_eq!(err.to_string(), ERR_LIFECYCLE_MULTIPLE_TRANSITIONS);
                        assert_eq!(
                            lc.eval_inner(&object, now, 0).await.action,
                            IlmAction::NoneAction,
                            "legacy multi-stage configurations must not silently execute their first stage"
                        );
                        lc.rules[0]
                            .transitions
                            .as_mut()
                            .expect("transition array is present")
                            .reverse();
                    }
                }
                lc.rules[0]
                    .transitions
                    .as_mut()
                    .expect("transition array is present")
                    .remove(0);
                lc.rules[0].status = "Enabled".to_owned();
                lc.validate(&ObjectLockConfiguration::default())
                    .await
                    .expect("one stage is supported");
                let event = lc.eval_inner(&object, now, 0).await;
                assert_eq!(event.action, IlmAction::TransitionAction);
                assert_eq!(event.storage_class, "WARM");
            });
        }

        #[test]
        #[serial]
        fn noncurrent_transition_rejects_multiple_stages_in_any_order() {
            run(async {
                let mut rule = enabled_rule(None, None, Some("two-noncurrent-transitions"));
                rule.noncurrent_version_transitions = Some(vec![
                    PersistedNoncurrentVersionTransition {
                        noncurrent_days: Some(30),
                        newer_noncurrent_versions: None,
                        storage_class: Some("COLD".to_owned()),
                    },
                    PersistedNoncurrentVersionTransition {
                        noncurrent_days: Some(1),
                        newer_noncurrent_versions: None,
                        storage_class: Some("WARM".to_owned()),
                    },
                ]);
                let mut lc = PersistedLifecycleConfiguration {
                    rules: vec![rule],
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                };
                let object = noncurrent_object();
                let now = datetime!(2020-01-10 00:00:00 UTC);
                for status in ["Enabled", "Disabled"] {
                    lc.rules[0].status = (status).to_owned();
                    for _ in 0..2 {
                        let err = lc
                            .validate(&ObjectLockConfiguration::default())
                            .await
                            .expect_err("multiple noncurrent transition stages must be rejected");
                        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
                        assert_eq!(err.to_string(), ERR_LIFECYCLE_MULTIPLE_NONCURRENT_TRANSITIONS);
                        assert_eq!(
                            lc.eval_inner(&object, now, 0).await.action,
                            IlmAction::NoneAction,
                            "legacy multi-stage configurations must not silently execute their first stage"
                        );
                        lc.rules[0]
                            .noncurrent_version_transitions
                            .as_mut()
                            .expect("transition array is present")
                            .reverse();
                    }
                }
                lc.rules[0]
                    .noncurrent_version_transitions
                    .as_mut()
                    .expect("transition array is present")
                    .remove(0);
                lc.rules[0].status = "Enabled".to_owned();
                lc.validate(&ObjectLockConfiguration::default())
                    .await
                    .expect("one stage is supported");
                let event = lc.eval_inner(&object, now, 0).await;
                assert_eq!(event.action, IlmAction::TransitionVersionAction);
                assert_eq!(event.storage_class, "WARM");
            });
        }

        #[test]
        #[serial]
        fn expiration_rejects_simultaneous_days_and_date() {
            run(async {
                let mut lc = PersistedLifecycleConfiguration {
                    rules: vec![enabled_rule(
                        Some(PersistedLifecycleExpiration {
                            days: Some(1),
                            ..Default::default()
                        }),
                        None,
                        Some("ambiguous-expiry"),
                    )],
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                };
                lc.validate(&ObjectLockConfiguration::default())
                    .await
                    .expect("a single Days expiration is valid");
                lc.rules[0].expiration.as_mut().expect("expiration is present").date =
                    Some(date_text(datetime!(2099-01-01 00:00:00 UTC)));
                let err = lc
                    .validate(&ObjectLockConfiguration::default())
                    .await
                    .expect_err("Days and Date are mutually exclusive; accepting both silently overrides Days");
                assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
                assert_eq!(err.to_string(), ERR_LIFECYCLE_EXPIRATION_DAYS_DATE_CONFLICT);
            });
        }

        #[test]
        #[serial]
        fn overdue_transition_does_not_starve_permanent_expiration() {
            run(async {
                let mut rule = enabled_rule(
                    Some(PersistedLifecycleExpiration {
                        days: Some(90),
                        ..Default::default()
                    }),
                    None,
                    Some("archive-then-delete"),
                );
                rule.transitions = Some(vec![PersistedTransition {
                    days: Some(30),
                    date: None,
                    storage_class: Some("WARM".to_owned()),
                }]);
                let lc = PersistedLifecycleConfiguration {
                    rules: vec![rule],
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                };
                lc.validate(&ObjectLockConfiguration::default())
                    .await
                    .expect("valid transition and expiration policy");
                let object = ObjectOpts {
                    is_latest: true,
                    version_id: None,
                    transition_status: TRANSITION_PENDING.to_string(),
                    ..noncurrent_object()
                };
                let before_expiration = lc.eval_inner(&object, datetime!(2020-02-15 00:00:00 UTC), 0).await;
                assert_eq!(before_expiration.action, IlmAction::TransitionAction);
                let overdue = lc.eval_inner(&object, datetime!(2020-05-01 00:00:00 UTC), 0).await;
                assert_eq!(
                    overdue.action,
                    IlmAction::DeleteAction,
                    "an unavailable tier must not prevent permanent expiration indefinitely"
                );
            });
        }
    }

    /// Property-based tests for the rule evaluator (backlog#1148 ilm-14,
    /// follow-up to backlog#1030 / rustfs#4455).
    ///
    /// backlog#1030 found that the old hand-written winner comparator was not a
    /// strict weak ordering and could panic — proof that enumerated cases do
    /// not cover the space of colliding events. These properties pin, over
    /// randomized rule sets and object states:
    ///
    /// * `eval_inner` never panics and is deterministic for a fixed input;
    /// * the winning event matches an independently recomputed candidate set:
    ///   eligible expiration wins over transition, then earliest `due` wins (the
    ///   `min_by_key` selection that replaced the rustfs#4455 comparator);
    /// * `expected_expiry_time` is monotonically non-decreasing in `days` and
    ///   always lands on the processing boundary, both at production defaults
    ///   and under an explicit `RUSTFS_ILM_PROCESS_TIME`.
    ///
    /// Case counts are tuned so the whole module runs in seconds inside the
    /// default CI test job.
    mod proptests {
        use super::*;
        use proptest::prelude::*;
        use rustfs_gateway_types::persistence::{PersistedLifecycleTag, PersistedNoncurrentVersionExpiration};

        use serial_test::serial;

        const DAY_SECS: i64 = 86400;

        /// Fixed positive anchor so generated instants stay in a realistic
        /// range; strategies explore offsets around it.
        fn base() -> OffsetDateTime {
            datetime!(2025-01-01 00:00:00 UTC)
        }

        fn ts(offset_secs: i64) -> OffsetDateTime {
            base() + Duration::seconds(offset_secs)
        }

        /// Pin the day length and processing boundary to production defaults
        /// for the duration of `f`. `temp_env` also serializes environment
        /// access against the other env-sensitive tests in this file.
        fn with_production_time_env<T>(f: impl FnOnce() -> T) -> T {
            temp_env::with_vars(
                [
                    (ENV_ILM_DEBUG_DAY_SECS, None::<&str>),
                    (ENV_ILM_PROCESS_TIME, None),
                    (ENV_ILM_PROCESS_TIME_DEPRECATED, None),
                ],
                f,
            )
        }

        fn arb_opt_time(window_secs: i64) -> impl Strategy<Value = Option<OffsetDateTime>> {
            prop_oneof![
                2 => Just(None),
                1 => Just(Some(OffsetDateTime::UNIX_EPOCH)),
                5 => (-window_secs..window_secs).prop_map(|s| Some(ts(s))),
            ]
        }

        fn arb_object_name() -> impl Strategy<Value = String> {
            prop_oneof![
                1 => Just(String::new()),
                3 => Just("docs/report.txt".to_string()),
                2 => Just("logs/app.log".to_string()),
                1 => "[a-z]{1,12}",
            ]
        }

        fn arb_user_tags() -> impl Strategy<Value = String> {
            prop_oneof![
                Just(String::new()),
                Just("env=prod".to_string()),
                Just("env=prod&team=storage".to_string()),
                Just("team=storage".to_string()),
            ]
        }

        fn arb_transition_status() -> impl Strategy<Value = String> {
            prop_oneof![
                Just(String::new()),
                Just(TRANSITION_PENDING.to_string()),
                Just(TRANSITION_COMPLETE.to_string()),
            ]
        }

        prop_compose! {
            fn arb_object_identity()(
                name in arb_object_name(),
                user_tags in arb_user_tags(),
                mod_time in arb_opt_time(4 * DAY_SECS),
                size in prop_oneof![Just(0usize), (1usize..1_048_576), Just(usize::MAX >> 1)],
                version_id in prop_oneof![Just(None), Just(Some(Uuid::nil())), Just(Some(Uuid::from_u128(7)))],
                is_latest in any::<bool>(),
                delete_marker in any::<bool>(),
            ) -> (String, String, Option<OffsetDateTime>, usize, Option<Uuid>, bool, bool) {
                (name, user_tags, mod_time, size, version_id, is_latest, delete_marker)
            }
        }

        prop_compose! {
            /// Random object state across the version-chain dimensions: chain
            /// position (`is_latest` / `num_versions` / `successor_mod_time`),
            /// delete markers, suspension, and transition status.
            fn arb_object_opts()(
                (name, user_tags, mod_time, size, version_id, is_latest, delete_marker) in arb_object_identity(),
                num_versions in 0usize..4,
                successor_mod_time in arb_opt_time(4 * DAY_SECS),
                transition_status in arb_transition_status(),
                restore_ongoing in any::<bool>(),
                restore_expires in arb_opt_time(2 * DAY_SECS),
                versioned in any::<bool>(),
                version_suspended in any::<bool>(),
            ) -> ObjectOpts {
                ObjectOpts {
                    name,
                    user_tags,
                    mod_time,
                    size,
                    version_id,
                    is_latest,
                    delete_marker,
                    num_versions,
                    successor_mod_time,
                    transition_status,
                    restore_ongoing,
                    restore_expires,
                    versioned,
                    version_suspended,
                    ..Default::default()
                }
            }
        }

        fn arb_prefix() -> impl Strategy<Value = Option<String>> {
            prop_oneof![
                3 => Just(None),
                1 => Just(Some(String::new())),
                2 => Just(Some("docs/".to_string())),
                1 => Just(Some("logs/".to_string())),
            ]
        }

        fn arb_filter() -> impl Strategy<Value = Option<PersistedLifecycleFilter>> {
            prop_oneof![
                4 => Just(None),
                1 => Just(Some(PersistedLifecycleFilter {
                    prefix: Some("docs/".to_string()),
                    ..Default::default()
                })),
                1 => Just(Some(PersistedLifecycleFilter {
                    tag: Some(PersistedLifecycleTag {
                        key: Some("env".to_string()),
                        value: Some("prod".to_string()),
                    }),
                    ..Default::default()
                })),
                1 => (0i64..2048).prop_map(|gt| Some(PersistedLifecycleFilter {
                    object_size_greater_than: Some(gt),
                    ..Default::default()
                })),
            ]
        }

        prop_compose! {
            fn arb_expiration()(
                date_off in prop::option::of(-2 * DAY_SECS..2 * DAY_SECS),
                days in prop::option::of(0i32..4),
                delete_marker_flag in prop::option::of(any::<bool>()),
                all_versions in prop::option::of(any::<bool>()),
            ) -> PersistedLifecycleExpiration {
                PersistedLifecycleExpiration {
                    date: date_off.map(|s| date_text(ts(s))),
                    days,
                    expired_object_delete_marker: delete_marker_flag,
                    expired_object_all_versions: all_versions,
                }
            }
        }

        prop_compose! {
            fn arb_transition()(
                date_off in prop::option::of(-2 * DAY_SECS..2 * DAY_SECS),
                days in prop::option::of(0i32..4),
                storage_class in prop_oneof![
                    Just(None),
                    Just(Some("".to_owned())),
                    Just(Some("COLD".to_owned())),
                ],
            ) -> PersistedTransition {
                PersistedTransition {
                    date: date_off.map(|s| date_text(ts(s))),
                    days,
                    storage_class,
                }
            }
        }

        prop_compose! {
            /// Fully random rule across every dimension the evaluator reads:
            /// Days/Date expiration and transition, prefix, tag/size filters,
            /// noncurrent actions, delete-marker actions, AllVersions.
            fn arb_rule()(
                enabled in prop::bool::weighted(0.8),
                id in prop::option::of("[a-z]{1,6}"),
                prefix in arb_prefix(),
                filter in arb_filter(),
                expiration in prop::option::of(arb_expiration()),
                transitions in prop::option::of(prop::collection::vec(arb_transition(), 0..2)),
                nc_exp in prop::option::of((prop::option::of(0i32..4), prop::option::of(0i32..3))),
                nc_tr in prop::option::of((prop::option::of(0i32..4), any::<bool>())),
                dme_days in prop::option::of(0i32..3),
                abort_days in prop::option::of(0i32..3),
            ) -> PersistedLifecycleRule {
                PersistedLifecycleRule {
                    status: if enabled {
                        "Enabled".to_owned()
                    } else {
                        "Disabled".to_owned()
                    },
                    id,
                    prefix,
                    filter,
                    expiration,
                    transitions,
                    noncurrent_version_expiration: nc_exp.map(|(noncurrent_days, newer_noncurrent_versions)| {
                        PersistedNoncurrentVersionExpiration {
                            noncurrent_days,
                            newer_noncurrent_versions,
                        }
                    }),
                    noncurrent_version_transitions: nc_tr.map(|(noncurrent_days, has_sc)| {
                        vec![PersistedNoncurrentVersionTransition {
                            noncurrent_days,
                            newer_noncurrent_versions: None,
                            storage_class: has_sc.then(|| "COLD".to_owned()),
                        }]
                    }),
                    del_marker_expiration: dme_days.map(|days| rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(days) }),
                    abort_incomplete_multipart_upload: abort_days.map(|days| {
                        rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                            days_after_initiation: Some(days),
                        }
                    }),
                }
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(96))]

            /// `eval_inner` must never panic on any rule/object/now
            /// combination, and must be deterministic: the same input
            /// evaluated twice yields an identical event.
            #[test]
            #[serial]
            fn eval_inner_never_panics_and_is_deterministic(
                rules in prop::collection::vec(arb_rule(), 0..4),
                obj in arb_object_opts(),
                now_off in (-4 * DAY_SECS)..(8 * DAY_SECS),
                newer_noncurrent in 0usize..4,
            ) {
                let lc = PersistedLifecycleConfiguration {
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                    rules,
                };
                let now = ts(now_off);
                let (first, second) = block_on_with_env(&[], || async {
                    let first = lc.eval_inner(&obj, now, newer_noncurrent).await;
                    let second = lc.eval_inner(&obj, now, newer_noncurrent).await;
                    (first, second)
                });
                prop_assert_eq!(first.action, second.action);
                prop_assert_eq!(&first.rule_id, &second.rule_id);
                prop_assert_eq!(first.due, second.due);
                prop_assert_eq!(&first.storage_class, &second.storage_class);
            }
        }

        /// One oracle candidate: `(due unix timestamp, action rank)` with rank
        /// 0 for delete-class actions and 1 otherwise.
        type Candidate = (i64, u8);

        /// Independent re-statement of the delete-class rank. Deliberately NOT
        /// `ilm_action_priority_rank`: the winner assertion classifies the
        /// actual event with this copy, so a regression in the production rank
        /// function cannot silently re-rank both sides of the comparison.
        fn oracle_rank(action: &IlmAction) -> u8 {
            match action {
                IlmAction::DeleteAllVersionsAction
                | IlmAction::DelMarkerDeleteAllVersionsAction
                | IlmAction::DeleteAction
                | IlmAction::DeleteVersionAction => 0,
                _ => 1,
            }
        }

        /// Independently recompute the eligible event set `eval_inner` should
        /// consider for a live current version under `selection`-shaped rules
        /// (expiration and first-transition only, no filters): expiration
        /// fires when `now >= due`, transition when `now > due` and the object
        /// has not already transitioned. Eligible expiration wins over transition;
        /// the earliest deadline wins within the selected action class.
        fn oracle_candidates(lc: &PersistedLifecycleConfiguration, obj: &ObjectOpts, now: OffsetDateTime) -> Vec<Candidate> {
            let mod_time = obj.mod_time.expect("selection strategy always sets mod_time");
            let mut candidates = Vec::new();
            for rule in &lc.rules {
                if let Some(expiration) = &rule.expiration {
                    // Mirrors the eval branches: a Date-based expiry needs a
                    // non-zero date and fires when `now >= date`; a Days-based
                    // expiry fires when `now >= expected_expiry_time`.
                    if let Some(date) = &expiration.date {
                        let due = parse_lifecycle_date(date).expect("oracle fixture date parses");
                        if due.unix_timestamp() != 0 && now.unix_timestamp() >= due.unix_timestamp() {
                            candidates.push((due.unix_timestamp(), 0));
                        }
                    } else if let Some(days) = expiration.days {
                        let due = expected_expiry_time(mod_time, days);
                        if now.unix_timestamp() >= due.unix_timestamp() {
                            candidates.push((due.unix_timestamp(), 0));
                        }
                    }
                }
                if !obj.restore_ongoing
                    && obj.transition_status != TRANSITION_COMPLETE
                    && let Some(transition) = rule.transitions.as_ref().and_then(|transitions| transitions.first())
                    && transition.storage_class.as_ref().is_some_and(|sc| !sc.as_str().is_empty())
                {
                    let due = if let Some(date) = &transition.date {
                        Some(parse_lifecycle_date(date).expect("oracle fixture date parses"))
                    } else {
                        transition.days.map(|days| expected_expiry_time(mod_time, days))
                    };
                    if let Some(due) = due
                        && now.unix_timestamp() > due.unix_timestamp()
                    {
                        candidates.push((due.unix_timestamp(), 1));
                    }
                }
            }
            candidates
        }

        prop_compose! {
            /// Rules restricted to the shapes the selection oracle models:
            /// enabled, unfiltered, with exactly one of Date/Days per action so
            /// the Date-over-Days precedence inside one action never applies.
            fn arb_selection_rule()(
                kind in 0u8..3,
                exp_by_date in any::<bool>(),
                exp_date_off in (-2 * DAY_SECS)..(2 * DAY_SECS),
                exp_days in 0i32..4,
                all_versions in any::<bool>(),
                tr_by_date in any::<bool>(),
                tr_date_off in (-2 * DAY_SECS)..(2 * DAY_SECS),
                tr_days in 0i32..4,
                id in "[a-z]{1,6}",
            ) -> PersistedLifecycleRule {
                let expiration = (kind != 1).then(|| PersistedLifecycleExpiration {
                    date: exp_by_date.then(|| date_text(ts(exp_date_off))),
                    days: (!exp_by_date).then_some(exp_days),
                    expired_object_delete_marker: None,
                    expired_object_all_versions: all_versions.then_some(true),
                });
                let transitions = (kind != 0).then(|| {
                    vec![PersistedTransition {
                        date: tr_by_date.then(|| date_text(ts(tr_date_off))),
                        days: (!tr_by_date).then_some(tr_days),
                        storage_class: Some("COLD".to_owned()),
                    }]
                });
                PersistedLifecycleRule {
                    status: "Enabled".to_owned(),
                    id: Some(id),
                    prefix: None,
                    filter: None,
                    expiration,
                    transitions,
                    noncurrent_version_expiration: None,
                    noncurrent_version_transitions: None,
                    del_marker_expiration: None,
                    abort_incomplete_multipart_upload: None,
                }
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(128))]

            /// Differential test of winner selection (the rustfs#4455 fix):
            /// for a live current version under randomized expiration and
            /// transition rules, `eval_inner`'s winner must carry the
            /// earliest expiration from the independently recomputed candidate
            /// set, or the earliest transition when no expiration is eligible,
            /// and must be `NoneAction` exactly when that set is empty.
            #[test]
            #[serial]
            fn eval_inner_winner_matches_selection_oracle(
                rules in prop::collection::vec(arb_selection_rule(), 0..5),
                mod_off in 0i64..(2 * DAY_SECS),
                now_off in (-DAY_SECS)..(6 * DAY_SECS),
                already_transitioned in any::<bool>(),
            ) {
                let lc = PersistedLifecycleConfiguration {
                    transition_default_minimum_object_size: None,
                    expiry_updated_at: None,
                    rules,
                };
                let obj = ObjectOpts {
                    name: "docs/report.txt".to_string(),
                    mod_time: Some(ts(mod_off)),
                    is_latest: true,
                    transition_status: if already_transitioned {
                        TRANSITION_COMPLETE.to_string()
                    } else {
                        String::new()
                    },
                    ..Default::default()
                };
                let now = ts(now_off);

                // Oracle and evaluator must observe the same (pinned) time env.
                let (event, expected) = with_production_time_env(|| {
                    let candidates = oracle_candidates(&lc, &obj, now);
                    let expected = candidates
                        .iter()
                        .filter(|(_, rank)| *rank == 0)
                        .min()
                        .copied()
                        .or_else(|| candidates.into_iter().min());
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("build runtime");
                    let event = rt.block_on(lc.eval_inner(&obj, now, 0));
                    (event, expected)
                });

                match expected {
                    None => prop_assert_eq!(event.action, IlmAction::NoneAction),
                    Some((due_ts, rank)) => {
                        prop_assert_ne!(event.action, IlmAction::NoneAction);
                        let actual_due = event.due.expect("winning event carries a due").unix_timestamp();
                        prop_assert_eq!(actual_due, due_ts);
                        prop_assert_eq!(oracle_rank(&event.action), rank);
                    }
                }
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            /// At production defaults `expected_expiry_time` is monotonically
            /// non-decreasing in `days` (days == 0 maps to UNIX_EPOCH, below
            /// any post-1970 deadline).
            #[test]
            #[serial]
            fn expected_expiry_time_is_monotonic_in_days(
                mod_off in 0i64..(3650 * DAY_SECS),
                d1 in 0i32..2000,
                d2 in 0i32..2000,
            ) {
                let (lo, hi) = if d1 <= d2 { (d1, d2) } else { (d2, d1) };
                let mod_time = ts(mod_off);
                let (e_lo, e_hi) = with_production_time_env(|| {
                    (expected_expiry_time(mod_time, lo), expected_expiry_time(mod_time, hi))
                });
                prop_assert!(
                    e_lo <= e_hi,
                    "expected_expiry_time not monotonic: days={} -> {:?}, days={} -> {:?}",
                    lo, e_lo, hi, e_hi
                );
            }

            /// At production defaults every Days-based deadline is rounded up
            /// to the next whole-day boundary: the result is day-aligned, not
            /// before `mod_time + days`, and less than one boundary beyond it.
            #[test]
            #[serial]
            fn expected_expiry_time_lands_on_default_day_boundary(
                mod_off in 0i64..(3650 * DAY_SECS),
                days in 1i32..2000,
            ) {
                let mod_time = ts(mod_off);
                let result = with_production_time_env(|| expected_expiry_time(mod_time, days));
                let boundary_nanos = i128::from(DAY_SECS) * 1_000_000_000;
                prop_assert_eq!(result.unix_timestamp_nanos().rem_euclid(boundary_nanos), 0);
                let raw = mod_time + Duration::seconds(i64::from(days) * DAY_SECS);
                prop_assert!(result >= raw);
                prop_assert!(result - raw < Duration::seconds(DAY_SECS));
            }

            /// With an explicit `RUSTFS_ILM_PROCESS_TIME`, deadlines round up
            /// to that boundary instead: aligned to it, never early, and less
            /// than one boundary late.
            #[test]
            #[serial]
            fn expected_expiry_time_lands_on_explicit_process_boundary(
                mod_off in 0i64..(365 * DAY_SECS),
                days in 1i32..400,
                boundary in 1u32..7200,
            ) {
                let mod_time = ts(mod_off);
                let boundary_str = boundary.to_string();
                let result = temp_env::with_vars(
                    [
                        (ENV_ILM_DEBUG_DAY_SECS, None::<&str>),
                        (ENV_ILM_PROCESS_TIME, Some(boundary_str.as_str())),
                        (ENV_ILM_PROCESS_TIME_DEPRECATED, None),
                    ],
                    || expected_expiry_time(mod_time, days),
                );
                let boundary_nanos = i128::from(boundary) * 1_000_000_000;
                prop_assert_eq!(result.unix_timestamp_nanos().rem_euclid(boundary_nanos), 0);
                let raw = mod_time + Duration::seconds(i64::from(days) * DAY_SECS);
                prop_assert!(result >= raw);
                prop_assert!(result - raw < Duration::seconds(i64::from(boundary)));
            }
        }
    }
}
