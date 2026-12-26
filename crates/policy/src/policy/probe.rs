// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Read-only permission-query facts. Potential is an entry-point hint, never authorization.

use super::action::{Action, S3Action};
use super::function::is_server_derived_condition_key;
use super::resource::{Resource, ResourceToken, resolve_resource_tokens};
use super::statement::{BPStatement, s3vectors_request_is_valid, variable_resolver_for_policy_args};
use super::utils::wildcard;
use super::variables::{PolicyVariableResolver, VariableResolver};
use super::{Args, BucketPolicy, BucketPolicyArgs, Effect, Functions, Policy, ResourceSet};
use std::collections::HashMap;

pub const PROBE_EXISTING_TAGS_RESOLVED: &str = "rustfs-probe-existing-tags-resolved";
pub const PROBE_RETENTION_FACTS_KNOWN: &str = "rustfs-probe-retention-facts-known";
pub const PROBE_COPY_SOURCE_KNOWN: &str = "rustfs-probe-copy-source-known";
pub const PROBE_IF_MATCH_KNOWN: &str = "rustfs-probe-if-match-known";
pub const PROBE_IF_NONE_MATCH_KNOWN: &str = "rustfs-probe-if-none-match-known";

/// Whether all facts referenced by a condition are available to a permission query.
/// Request-body/header conditions are deliberately unknown because the query is not the mutation.
pub fn conditions_known_for_probe(functions: &Functions, conditions: &std::collections::HashMap<String, Vec<String>>) -> bool {
    functions.key_names().all(|name| {
        if name.starts_with("ExistingObjectTag/") {
            return conditions.contains_key(PROBE_EXISTING_TAGS_RESOLVED)
                || conditions.keys().any(|key| key.starts_with("ExistingObjectTag/"));
        }
        if matches!(name.as_str(), "prefix" | "versionid") {
            return conditions.contains_key(&name);
        }
        if matches!(
            name.as_str(),
            "object-lock-mode" | "object-lock-retain-until-date" | "object-lock-remaining-retention-days"
        ) {
            return conditions.contains_key(&name) || conditions.contains_key(PROBE_RETENTION_FACTS_KNOWN);
        }
        if name == "object-lock-legal-hold" {
            return conditions.contains_key(&name);
        }
        if name == "RequestObjectTagKeys" || name.starts_with("RequestObjectTag/") {
            return conditions.contains_key("RequestObjectTagKeys");
        }
        if name == "x-amz-copy-source" {
            return conditions.contains_key(PROBE_COPY_SOURCE_KNOWN) || conditions.contains_key(&name);
        }
        if name == "if-match" {
            return conditions.contains_key(PROBE_IF_MATCH_KNOWN) || conditions.contains_key(&name);
        }
        if name == "if-none-match" {
            return conditions.contains_key(PROBE_IF_NONE_MATCH_KNOWN) || conditions.contains_key(&name);
        }
        is_server_derived_condition_key(&name)
            && !matches!(name.as_str(), "Referer" | "UserAgent" | "signatureAge" | "LocationConstraint")
            && !name.starts_with("x-amz-")
    })
}

/// The decision when every relevant request condition is known, or when unknown
/// conditions cannot change the result. None means more operation facts are required.
pub async fn policy_probe_decision(policy: &Policy, args: &Args<'_>) -> Option<bool> {
    if !s3vectors_request_is_valid(&args.action, args.bucket, args.object, args.conditions) {
        return Some(false);
    }
    let resolver = variable_resolver_for_policy_args(args);
    let mut allow = false;
    let mut unknown_allow = false;
    let mut unknown_deny = false;
    for statement in &policy.statements {
        if !statement.request_reaches_condition_eval(args, &resolver).await {
            continue;
        }
        let deny = matches!(statement.effect, Effect::Deny);
        if conditions_known_for_probe(&statement.conditions, args.conditions) {
            if !statement
                .conditions
                .evaluate_for_effect(args.conditions, Some(&resolver), deny)
                .await
            {
                continue;
            }
            if deny {
                return Some(false);
            }
            allow = true;
        } else if deny {
            unknown_deny = true;
        } else {
            unknown_allow = true;
        }
    }
    if unknown_deny {
        None
    } else if allow || args.is_owner || args.deny_only {
        Some(true)
    } else if unknown_allow {
        None
    } else {
        Some(false)
    }
}

/// Bucket-policy counterpart of policy_probe_decision. Owner queries inspect Deny only.
pub async fn bucket_policy_probe_decision(policy: &BucketPolicy, args: &BucketPolicyArgs<'_>) -> Option<bool> {
    if !s3vectors_request_is_valid(&args.action, args.bucket, args.object, args.conditions) {
        return Some(false);
    }
    let mut allow = false;
    let mut unknown_allow = false;
    let mut unknown_deny = false;
    for statement in &policy.statements {
        if !statement.request_reaches_condition_eval(args).await {
            continue;
        }
        let deny = matches!(statement.effect, Effect::Deny);
        if conditions_known_for_probe(&statement.conditions, args.conditions) {
            if !statement.conditions.evaluate_for_effect(args.conditions, None, deny).await {
                continue;
            }
            if deny {
                return Some(false);
            }
            allow = true;
        } else if deny {
            unknown_deny = true;
        } else {
            unknown_allow = true;
        }
    }
    if unknown_deny {
        None
    } else if allow || args.is_owner {
        Some(true)
    } else if unknown_allow {
        None
    } else {
        Some(false)
    }
}

/// True only when unknown conditions can change this exact policy decision.
pub async fn policy_has_unknown_probe_conditions(policy: &Policy, args: &Args<'_>) -> bool {
    policy_probe_decision(policy, args).await.is_none()
}

/// Bucket-policy counterpart of policy_has_unknown_probe_conditions.
pub async fn bucket_policy_has_unknown_probe_conditions(policy: &BucketPolicy, args: &BucketPolicyArgs<'_>) -> bool {
    bucket_policy_probe_decision(policy, args).await.is_none()
}

fn resource_may_name_bucket(resource: &Resource, bucket: &str) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(pattern) => {
            if bucket.is_empty() || pattern.contains("${") {
                return true;
            }
            let bucket_pattern = pattern.split_once('/').map_or(pattern.as_str(), |(bucket, _)| bucket);
            wildcard::is_match(bucket_pattern, bucket)
        }
        Resource::Kms(_) => bucket.is_empty(),
        Resource::S3Vectors(_) => false,
        Resource::S3Express(arn) => {
            bucket.is_empty()
                || arn.ends_with(":*")
                || arn
                    .split_once(":bucket/")
                    .is_some_and(|(_, pat)| wildcard::is_match(pat, bucket))
        }
    }
}

fn resource_covers_bucket(resource: &Resource, bucket: &str) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(pattern) if !pattern.contains("${") => {
            pattern == "*"
                || pattern.split_once('/').is_some_and(|(bucket_pattern, object_pattern)| {
                    object_pattern == "*" && !bucket.is_empty() && wildcard::is_match(bucket_pattern, bucket)
                })
        }
        _ => false,
    }
}

fn deny_covers_bucket(resources: &ResourceSet, not_resources: &ResourceSet, bucket: &str) -> bool {
    not_resources.is_empty() && resources.iter().any(|resource| resource_covers_bucket(resource, bucket))
}

fn possible_resources(resources: &ResourceSet, not_resources: &ResourceSet, bucket: &str) -> bool {
    (resources.is_empty() || resources.iter().any(|resource| resource_may_name_bucket(resource, bucket)))
        && !not_resources.iter().any(|resource| resource_covers_bucket(resource, bucket))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeTarget {
    Object,
    Bucket,
    Legacy,
}

fn s3_object_target(action: S3Action) -> bool {
    matches!(
        action,
        S3Action::AbortMultipartUploadAction
            | S3Action::ForceDeleteObjectAction
            | S3Action::DeleteObjectAction
            | S3Action::GetObjectAction
            | S3Action::GetIncompleteUploadAction
            | S3Action::GetObjectAclAction
            | S3Action::GetObjectVersionAclAction
            | S3Action::GetObjectAttributesAction
            | S3Action::ListMultipartUploadPartsAction
            | S3Action::PutObjectAction
            | S3Action::PutObjectAclAction
            | S3Action::DeleteObjectVersionAction
            | S3Action::DeleteObjectVersionTaggingAction
            | S3Action::GetObjectVersionAction
            | S3Action::GetObjectVersionAttributesAction
            | S3Action::GetObjectVersionTaggingAction
            | S3Action::PutObjectVersionTaggingAction
            | S3Action::BypassGovernanceRetentionAction
            | S3Action::PutObjectRetentionAction
            | S3Action::GetObjectRetentionAction
            | S3Action::GetObjectLegalHoldAction
            | S3Action::PutObjectLegalHoldAction
            | S3Action::GetObjectTaggingAction
            | S3Action::PutObjectTaggingAction
            | S3Action::DeleteObjectTaggingAction
            | S3Action::ReplicateObjectAction
            | S3Action::ReplicateDeleteAction
            | S3Action::ReplicateTagsAction
            | S3Action::GetObjectVersionForReplicationAction
            | S3Action::RestoreObjectAction
            | S3Action::PutObjectFanOutAction
    )
}

fn probe_target(action: &Action) -> ProbeTarget {
    match action {
        Action::S3Action(action) if s3_object_target(*action) => ProbeTarget::Object,
        Action::S3Action(_) => ProbeTarget::Bucket,
        _ => ProbeTarget::Legacy,
    }
}

#[derive(Clone, Copy, Debug)]
enum ProbeToken<'a> {
    Literal(u8),
    Any,
    Star,
    Values(&'a [String]),
}

fn canonical_probe_tokens(tokens: &[ResourceToken]) -> Vec<ProbeToken<'_>> {
    let mut canonical = Vec::with_capacity(tokens.len());
    for token in tokens {
        let probe = match token {
            ResourceToken::Literal(byte) => ProbeToken::Literal(*byte),
            ResourceToken::Any => ProbeToken::Any,
            ResourceToken::Star => ProbeToken::Star,
            ResourceToken::Values(values) => ProbeToken::Values(values.as_slice()),
        };
        if matches!(probe, ProbeToken::Star) && canonical.last().is_some_and(|token| matches!(token, ProbeToken::Star)) {
            continue;
        }
        canonical.push(probe);
    }
    canonical
}

fn covering_suffix_lengths(tokens: &[ProbeToken<'_>]) -> Vec<Option<usize>> {
    let mut required = vec![None; tokens.len()];
    let mut has_star = false;
    let mut any_count = 0usize;
    for (index, token) in tokens.iter().enumerate().rev() {
        match *token {
            ProbeToken::Star => has_star = true,
            ProbeToken::Any => any_count += 1,
            ProbeToken::Literal(_) | ProbeToken::Values(_) => break,
        }
        if has_star {
            required[index] = Some(any_count);
        }
    }
    required
}

fn token_can_match_something(token: ProbeToken<'_>) -> bool {
    match token {
        ProbeToken::Literal(_) | ProbeToken::Any | ProbeToken::Star => true,
        ProbeToken::Values(values) => !values.is_empty(),
    }
}

fn token_can_match_nonempty(token: ProbeToken<'_>) -> bool {
    match token {
        ProbeToken::Literal(_) | ProbeToken::Any | ProbeToken::Star => true,
        ProbeToken::Values(values) => values.iter().any(|value| !value.is_empty()),
    }
}

fn token_can_match_empty(token: ProbeToken<'_>) -> bool {
    match token {
        ProbeToken::Star => true,
        ProbeToken::Values(values) => values.iter().any(String::is_empty),
        ProbeToken::Literal(_) | ProbeToken::Any => false,
    }
}

fn suffix_capabilities(tokens: &[ProbeToken<'_>]) -> (Vec<bool>, Vec<bool>) {
    let mut can_match = vec![true; tokens.len() + 1];
    let mut can_match_nonempty = vec![false; tokens.len() + 1];
    for index in (0..tokens.len()).rev() {
        let token = tokens[index];
        can_match[index] = token_can_match_something(token) && can_match[index + 1];
        can_match_nonempty[index] = can_match[index + 1] && token_can_match_nonempty(token)
            || can_match_nonempty[index + 1] && token_can_match_empty(token);
    }
    (can_match, can_match_nonempty)
}

fn advance_prefix_positions(token: ProbeToken<'_>, current: &[bool], prefix: &[u8], next: &mut [bool], partial_value: &mut bool) {
    next.fill(false);
    let length = prefix.len();
    match token {
        ProbeToken::Literal(byte) => {
            for position in 0..length {
                if current[position] && prefix[position] == byte {
                    next[position + 1] = true;
                }
            }
        }
        ProbeToken::Any => {
            for position in 0..length {
                if current[position] {
                    next[position + 1] = true;
                }
            }
        }
        ProbeToken::Star => {
            if let Some(first) = current.iter().position(|&reachable| reachable) {
                next[first..=length].fill(true);
            }
        }
        ProbeToken::Values(values) => {
            for position in 0..length {
                if !current[position] {
                    continue;
                }
                let remaining = &prefix[position..];
                for value in values {
                    let bytes = value.as_bytes();
                    if remaining.starts_with(bytes) {
                        next[position + bytes.len()] = true;
                    } else if bytes.len() > remaining.len() && bytes.starts_with(remaining) {
                        *partial_value = true;
                    }
                }
            }
        }
    }
}

fn simple_pattern_counts(tokens: &[ProbeToken<'_>]) -> Option<(usize, bool)> {
    let mut any_count = 0usize;
    let mut has_star = false;
    for token in tokens {
        match token {
            ProbeToken::Star => has_star = true,
            ProbeToken::Any => any_count += 1,
            ProbeToken::Literal(_) | ProbeToken::Values(_) => return None,
        }
    }
    Some((any_count, has_star))
}

fn tokens_overlap_bucket_objects(tokens: &[ResourceToken], bucket: &str) -> bool {
    if bucket.is_empty() {
        return tokens_overlap_any_bucket_objects(tokens);
    }
    let canonical = canonical_probe_tokens(tokens);
    let (suffix_can_match, suffix_can_match_nonempty) = suffix_capabilities(&canonical);
    let prefix = format!("{bucket}/");
    let bytes = prefix.as_bytes();
    let length = bytes.len();
    let mut current = vec![false; length + 1];
    current[0] = true;
    let mut next = vec![false; length + 1];
    for (index, token) in canonical.iter().enumerate() {
        if !current.iter().any(|&reachable| reachable) {
            return false;
        }
        if matches!(token, ProbeToken::Star) && suffix_can_match[index + 1] {
            return true;
        }
        if current[length] && suffix_can_match_nonempty[index] {
            return true;
        }
        let mut partial = false;
        advance_prefix_positions(*token, &current, bytes, &mut next, &mut partial);
        if partial && suffix_can_match[index + 1] {
            return true;
        }
        std::mem::swap(&mut current, &mut next);
    }
    false
}

fn tokens_cover_bucket_objects(tokens: &[ResourceToken], bucket: &str) -> bool {
    if bucket.is_empty() {
        return tokens_cover_any_bucket_objects(tokens);
    }
    let canonical = canonical_probe_tokens(tokens);
    let covers = covering_suffix_lengths(&canonical);
    let prefix = format!("{bucket}/");
    let bytes = prefix.as_bytes();
    let length = bytes.len();
    let mut current = vec![false; length + 1];
    current[0] = true;
    let mut next = vec![false; length + 1];
    for (index, token) in canonical.iter().enumerate() {
        if !current.iter().any(|&reachable| reachable) {
            return false;
        }
        if let Some(required) = covers[index]
            && current
                .iter()
                .enumerate()
                .any(|(position, &reachable)| reachable && length - position + 1 >= required)
        {
            return true;
        }
        let mut ignored_partial = false;
        advance_prefix_positions(*token, &current, bytes, &mut next, &mut ignored_partial);
        std::mem::swap(&mut current, &mut next);
    }
    false
}

fn advance_object_states(states: u8, token: ProbeToken<'_>) -> u8 {
    const BUCKET_EMPTY: u8 = 1 << 0;
    const BUCKET_READY: u8 = 1 << 1;
    const KEY_EMPTY: u8 = 1 << 2;
    const KEY_READY: u8 = 1 << 3;
    let mut next = 0u8;
    match token {
        ProbeToken::Literal(byte) => {
            if states & BUCKET_EMPTY != 0 && byte != b'/' {
                next |= BUCKET_READY;
            }
            if states & BUCKET_READY != 0 {
                next |= if byte == b'/' { KEY_EMPTY } else { BUCKET_READY };
            }
            if states & (KEY_EMPTY | KEY_READY) != 0 {
                next |= KEY_READY;
            }
        }
        ProbeToken::Any => {
            if states & BUCKET_EMPTY != 0 {
                next |= BUCKET_READY;
            }
            if states & BUCKET_READY != 0 {
                next |= BUCKET_READY | KEY_EMPTY;
            }
            if states & (KEY_EMPTY | KEY_READY) != 0 {
                next |= KEY_READY;
            }
        }
        ProbeToken::Star => {
            if states & BUCKET_EMPTY != 0 {
                next |= BUCKET_EMPTY | BUCKET_READY | KEY_EMPTY | KEY_READY;
            }
            if states & BUCKET_READY != 0 {
                next |= BUCKET_READY | KEY_EMPTY | KEY_READY;
            }
            if states & KEY_EMPTY != 0 {
                next |= KEY_EMPTY | KEY_READY;
            }
            if states & KEY_READY != 0 {
                next |= KEY_READY;
            }
        }
        ProbeToken::Values(values) => {
            for value in values {
                let bytes = value.as_bytes();
                if bytes.is_empty() {
                    next |= states;
                    continue;
                }
                let first = bytes[0];
                let slash = bytes.iter().position(|&byte| byte == b'/');
                let bucket_ready = if let Some(slash) = slash {
                    if slash + 1 == bytes.len() { KEY_EMPTY } else { KEY_READY }
                } else {
                    BUCKET_READY
                };
                if states & BUCKET_EMPTY != 0 && first != b'/' {
                    next |= bucket_ready;
                }
                if states & BUCKET_READY != 0 {
                    next |= bucket_ready;
                }
                if states & (KEY_EMPTY | KEY_READY) != 0 {
                    next |= KEY_READY;
                }
            }
        }
    }
    next
}

fn tokens_overlap_any_bucket_objects(tokens: &[ResourceToken]) -> bool {
    let mut states = 1u8;
    for token in canonical_probe_tokens(tokens) {
        states = advance_object_states(states, token);
        if states == 0 {
            return false;
        }
    }
    states & (1 << 3) != 0
}

fn pattern_matches_every_nonempty_string(tokens: &[ProbeToken<'_>]) -> bool {
    let Some((any_count, has_star)) = simple_pattern_counts(tokens) else {
        return false;
    };
    has_star && any_count <= 1
}

fn prefix_tokens_cover_objects(tokens: &[ProbeToken<'_>], required: usize) -> bool {
    if tokens.iter().any(|token| matches!(token, ProbeToken::Values(_))) {
        return false;
    }
    let mut slash_index = None;
    for (index, token) in tokens.iter().enumerate() {
        if let ProbeToken::Literal(byte) = token {
            if *byte != b'/' || slash_index.is_some() {
                return false;
            }
            slash_index = Some(index);
        }
    }
    let Some(slash_index) = slash_index else {
        let any_count = tokens.iter().filter(|token| matches!(token, ProbeToken::Any)).count();
        return any_count + required <= 3;
    };
    let before = &tokens[..slash_index];
    let after = &tokens[slash_index + 1..];
    if !pattern_matches_every_nonempty_string(before) {
        return false;
    }
    let any_count = after.iter().filter(|token| matches!(token, ProbeToken::Any)).count();
    any_count + required <= 1
}

fn tokens_cover_any_bucket_objects(tokens: &[ResourceToken]) -> bool {
    let canonical = canonical_probe_tokens(tokens);
    if let Some((any_count, has_star)) = simple_pattern_counts(&canonical) {
        return has_star && any_count <= 3;
    }
    let covers = covering_suffix_lengths(&canonical);
    let Some((first_cover, required)) = covers
        .iter()
        .enumerate()
        .find_map(|(index, required)| required.map(|required| (index, required)))
    else {
        return false;
    };
    prefix_tokens_cover_objects(&canonical[..first_cover], required)
}

fn advance_bucket_states(states: u8, token: ProbeToken<'_>) -> u8 {
    const EMPTY: u8 = 1 << 0;
    const READY: u8 = 1 << 1;
    let mut next = 0u8;
    match token {
        ProbeToken::Literal(byte) => {
            if byte != b'/' && states != 0 {
                next |= READY;
            }
        }
        ProbeToken::Any => {
            if states != 0 {
                next |= READY;
            }
        }
        ProbeToken::Star => {
            if states & EMPTY != 0 {
                next |= EMPTY | READY;
            }
            if states & READY != 0 {
                next |= READY;
            }
        }
        ProbeToken::Values(values) => {
            for value in values {
                let bytes = value.as_bytes();
                if bytes.is_empty() {
                    next |= states;
                } else if !bytes.contains(&b'/') && states != 0 {
                    next |= READY;
                }
            }
        }
    }
    next
}

fn tokens_match_some_bucket(tokens: &[ResourceToken]) -> bool {
    let mut states = 1u8;
    for token in canonical_probe_tokens(tokens) {
        states = advance_bucket_states(states, token);
        if states == 0 {
            return false;
        }
    }
    states & (1 << 1) != 0
}

fn tokens_cover_all_buckets(tokens: &[ResourceToken]) -> bool {
    let canonical = canonical_probe_tokens(tokens);
    let Some((any_count, has_star)) = simple_pattern_counts(&canonical) else {
        return false;
    };
    has_star && any_count <= 1
}

async fn resolved_tokens(
    pattern: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
) -> Option<Vec<ResourceToken>> {
    resolve_resource_tokens(pattern, conditions, resolver, 0).await
}

fn object_policy_covers(
    resource: &Resource,
    tokens: Option<&Vec<ResourceToken>>,
    bucket: &str,
    unresolved_matches: bool,
) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(_) => match tokens {
            Some(tokens) => tokens_cover_bucket_objects(tokens, bucket),
            None => unresolved_matches,
        },
        Resource::Kms(pattern) => pattern == "*",
        Resource::S3Vectors(_) | Resource::S3Express(_) => false,
    }
}

fn object_policy_overlaps(
    resource: &Resource,
    tokens: Option<&Vec<ResourceToken>>,
    bucket: &str,
    unresolved_matches: bool,
) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(_) => match tokens {
            Some(tokens) => tokens_overlap_bucket_objects(tokens, bucket),
            None => unresolved_matches,
        },
        Resource::Kms(pattern) => pattern == "*",
        Resource::S3Vectors(_) | Resource::S3Express(_) => false,
    }
}

async fn unknown_bucket_resource_matches(
    resource: &Resource,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
    covers: bool,
    unresolved_matches: bool,
) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(pattern) => match resolved_tokens(pattern, conditions, resolver).await {
            Some(tokens) if covers => tokens_cover_all_buckets(&tokens),
            Some(tokens) => tokens_match_some_bucket(&tokens),
            None => pattern.contains("${") && unresolved_matches,
        },
        Resource::Kms(_) | Resource::S3Vectors(_) | Resource::S3Express(_) => false,
    }
}

async fn s3_resource_covers_target(
    resource: &Resource,
    target: ProbeTarget,
    bucket: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
    unresolved_matches: bool,
) -> bool {
    match target {
        ProbeTarget::Object => {
            let tokens = match resource {
                Resource::S3(pattern) => resolved_tokens(pattern, conditions, resolver).await,
                _ => None,
            };
            object_policy_covers(resource, tokens.as_ref(), bucket, unresolved_matches)
        }
        ProbeTarget::Bucket => {
            if bucket.is_empty() {
                return unknown_bucket_resource_matches(resource, conditions, resolver, true, unresolved_matches).await;
            }
            let resource_string = format!("{bucket}/");
            resource
                .is_match_with_unresolved(&resource_string, conditions, resolver, unresolved_matches)
                .await
        }
        ProbeTarget::Legacy => false,
    }
}

async fn s3_resource_matches_some_target(
    resource: &Resource,
    target: ProbeTarget,
    bucket: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
) -> bool {
    match target {
        ProbeTarget::Object => {
            let tokens = match resource {
                Resource::S3(pattern) => resolved_tokens(pattern, conditions, resolver).await,
                _ => None,
            };
            object_policy_overlaps(resource, tokens.as_ref(), bucket, false)
        }
        ProbeTarget::Bucket => {
            if bucket.is_empty() {
                return unknown_bucket_resource_matches(resource, conditions, resolver, false, false).await;
            }
            let resource_string = format!("{bucket}/");
            resource
                .is_match_with_unresolved(&resource_string, conditions, resolver, false)
                .await
        }
        ProbeTarget::Legacy => false,
    }
}

async fn s3_not_resource_overlaps_target(
    resource: &Resource,
    target: ProbeTarget,
    bucket: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
) -> bool {
    match target {
        ProbeTarget::Object => {
            let tokens = match resource {
                Resource::S3(pattern) => resolved_tokens(pattern, conditions, resolver).await,
                _ => None,
            };
            object_policy_overlaps(resource, tokens.as_ref(), bucket, false)
        }
        ProbeTarget::Bucket => {
            if bucket.is_empty() {
                return unknown_bucket_resource_matches(resource, conditions, resolver, false, false).await;
            }
            let resource_string = format!("{bucket}/");
            resource
                .is_match_with_unresolved(&resource_string, conditions, resolver, false)
                .await
        }
        ProbeTarget::Legacy => false,
    }
}

async fn s3_not_resource_covers_target(
    resource: &Resource,
    target: ProbeTarget,
    bucket: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
) -> bool {
    match target {
        ProbeTarget::Object => {
            let tokens = match resource {
                Resource::S3(pattern) => resolved_tokens(pattern, conditions, resolver).await,
                _ => None,
            };
            object_policy_covers(resource, tokens.as_ref(), bucket, true)
        }
        ProbeTarget::Bucket => {
            if bucket.is_empty() {
                return unknown_bucket_resource_matches(resource, conditions, resolver, true, true).await;
            }
            let resource_string = format!("{bucket}/");
            resource
                .is_match_with_unresolved(&resource_string, conditions, resolver, true)
                .await
        }
        ProbeTarget::Legacy => false,
    }
}

async fn s3_possible_resources(
    resources: &ResourceSet,
    not_resources: &ResourceSet,
    target: ProbeTarget,
    bucket: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
) -> bool {
    let resource_possible = if resources.is_empty() {
        true
    } else {
        let mut possible = false;
        for resource in resources.iter() {
            if s3_resource_matches_some_target(resource, target, bucket, conditions, resolver).await {
                possible = true;
                break;
            }
        }
        possible
    };
    if !resource_possible {
        return false;
    }
    for resource in not_resources.iter() {
        if s3_not_resource_covers_target(resource, target, bucket, conditions, resolver).await {
            return false;
        }
    }
    true
}

async fn s3_deny_covers_target(
    resources: &ResourceSet,
    not_resources: &ResourceSet,
    target: ProbeTarget,
    bucket: &str,
    conditions: &HashMap<String, Vec<String>>,
    resolver: Option<&dyn PolicyVariableResolver>,
) -> bool {
    let resource_covers = if resources.is_empty() {
        true
    } else {
        let mut covers = false;
        for resource in resources.iter() {
            if s3_resource_covers_target(resource, target, bucket, conditions, resolver, true).await {
                covers = true;
                break;
            }
        }
        covers
    };
    if !resource_covers {
        return false;
    }
    for resource in not_resources.iter() {
        if s3_not_resource_overlaps_target(resource, target, bucket, conditions, resolver).await {
            return false;
        }
    }
    true
}

fn bucket_statement_is_evaluated(statement: &BPStatement) -> bool {
    if !statement.actions.is_empty() && statement.actions.iter().all(|action| matches!(action, Action::KmsAction(_))) {
        return false;
    }
    !(matches!(statement.effect, Effect::Allow)
        && statement
            .resources
            .iter()
            .chain(statement.not_resources.iter())
            .any(|resource| resource.is_kms()))
}

/// A deny whose known conditions and resources cover the whole bucket blocks discoverability.
pub async fn bucket_policy_blocks_action_potential(policy: &BucketPolicy, args: &BucketPolicyArgs<'_>) -> bool {
    let target = probe_target(&args.action);
    for statement in &policy.statements {
        if !matches!(statement.effect, Effect::Deny)
            || !bucket_statement_is_evaluated(statement)
            || !statement.principal.is_match(args.account)
            || !statement.actions.statement_covers(&statement.not_actions, &args.action, true)
            || !conditions_known_for_probe(&statement.conditions, args.conditions)
        {
            continue;
        }
        let covers = if target == ProbeTarget::Legacy {
            deny_covers_bucket(&statement.resources, &statement.not_resources, args.bucket)
        } else {
            s3_deny_covers_target(&statement.resources, &statement.not_resources, target, args.bucket, args.conditions, None)
                .await
        };
        if covers && statement.conditions.evaluate_for_effect(args.conditions, None, true).await {
            return true;
        }
    }
    false
}

/// Identity-policy counterpart of [`bucket_policy_blocks_action_potential`].
pub async fn policy_blocks_action_potential(policy: &Policy, args: &Args<'_>) -> bool {
    let resolver = variable_resolver_for_policy_args(args);
    let target = probe_target(&args.action);
    for statement in &policy.statements {
        if !matches!(statement.effect, Effect::Deny)
            || !statement.actions.statement_covers(&statement.not_actions, &args.action, true)
            || !conditions_known_for_probe(&statement.conditions, args.conditions)
        {
            continue;
        }
        let covers = if target == ProbeTarget::Legacy {
            deny_covers_bucket(&statement.resources, &statement.not_resources, args.bucket)
        } else {
            s3_deny_covers_target(
                &statement.resources,
                &statement.not_resources,
                target,
                args.bucket,
                args.conditions,
                Some(&resolver),
            )
            .await
        };
        if covers
            && statement
                .conditions
                .evaluate_for_effect(args.conditions, Some(&resolver), true)
                .await
        {
            return true;
        }
    }
    false
}

async fn policy_action_potential_legacy(policy: &Policy, args: &Args<'_>, resolver: &VariableResolver) -> bool {
    let mut potential = false;
    for statement in &policy.statements {
        let deny = matches!(statement.effect, Effect::Deny);
        if !statement.actions.statement_covers(&statement.not_actions, &args.action, deny)
            || !possible_resources(&statement.resources, &statement.not_resources, args.bucket)
        {
            continue;
        }
        let known = conditions_known_for_probe(&statement.conditions, args.conditions);
        if known
            && !statement
                .conditions
                .evaluate_for_effect(args.conditions, Some(resolver), deny)
                .await
        {
            continue;
        }
        if deny {
            if known && deny_covers_bucket(&statement.resources, &statement.not_resources, args.bucket) {
                return false;
            }
        } else {
            potential = true;
        }
    }
    potential
}

/// Conservatively reports whether this action might be available somewhere in the known bucket.
/// Disjoint object grants, partial denies and unknown request conditions remain possible; callers
/// must authorize the exact target before executing any operation.
pub async fn policy_action_potential(policy: &Policy, args: &Args<'_>) -> bool {
    if !s3vectors_request_is_valid(&args.action, args.bucket, args.object, args.conditions) {
        return false;
    }
    let resolver = variable_resolver_for_policy_args(args);
    let target = probe_target(&args.action);
    if target == ProbeTarget::Legacy {
        return policy_action_potential_legacy(policy, args, &resolver).await;
    }
    let mut potential = false;
    for statement in &policy.statements {
        let deny = matches!(statement.effect, Effect::Deny);
        if !statement.actions.statement_covers(&statement.not_actions, &args.action, deny) {
            continue;
        }
        let known = conditions_known_for_probe(&statement.conditions, args.conditions);
        if deny {
            if !known
                || !statement
                    .conditions
                    .evaluate_for_effect(args.conditions, Some(&resolver), deny)
                    .await
            {
                continue;
            }
            if s3_deny_covers_target(
                &statement.resources,
                &statement.not_resources,
                target,
                args.bucket,
                args.conditions,
                Some(&resolver),
            )
            .await
            {
                return false;
            }
        } else {
            if !s3_possible_resources(
                &statement.resources,
                &statement.not_resources,
                target,
                args.bucket,
                args.conditions,
                Some(&resolver),
            )
            .await
            {
                continue;
            }
            if known
                && !statement
                    .conditions
                    .evaluate_for_effect(args.conditions, Some(&resolver), deny)
                    .await
            {
                continue;
            }
            potential = true;
        }
    }
    potential
}

async fn bucket_policy_action_potential_legacy(policy: &BucketPolicy, args: &BucketPolicyArgs<'_>) -> bool {
    let mut potential = false;
    for statement in &policy.statements {
        if !bucket_statement_is_evaluated(statement) {
            continue;
        }
        let deny = matches!(statement.effect, Effect::Deny);
        if !statement.principal.is_match(args.account)
            || !statement.actions.statement_covers(&statement.not_actions, &args.action, deny)
            || !possible_resources(&statement.resources, &statement.not_resources, args.bucket)
        {
            continue;
        }
        let known = conditions_known_for_probe(&statement.conditions, args.conditions);
        if known && !statement.conditions.evaluate_for_effect(args.conditions, None, deny).await {
            continue;
        }
        if deny {
            if known && deny_covers_bucket(&statement.resources, &statement.not_resources, args.bucket) {
                return false;
            }
        } else {
            potential = true;
        }
    }
    potential
}

/// Entry-point hint for a bucket policy, including its Principal and known identity conditions.
pub async fn bucket_policy_action_potential(policy: &BucketPolicy, args: &BucketPolicyArgs<'_>) -> bool {
    if !s3vectors_request_is_valid(&args.action, args.bucket, args.object, args.conditions) {
        return false;
    }
    let target = probe_target(&args.action);
    if target == ProbeTarget::Legacy {
        return bucket_policy_action_potential_legacy(policy, args).await;
    }
    let mut potential = false;
    for statement in &policy.statements {
        if !bucket_statement_is_evaluated(statement) || !statement.principal.is_match(args.account) {
            continue;
        }
        let deny = matches!(statement.effect, Effect::Deny);
        if !statement.actions.statement_covers(&statement.not_actions, &args.action, deny) {
            continue;
        }
        let known = conditions_known_for_probe(&statement.conditions, args.conditions);
        if deny {
            if !known || !statement.conditions.evaluate_for_effect(args.conditions, None, deny).await {
                continue;
            }
            if s3_deny_covers_target(&statement.resources, &statement.not_resources, target, args.bucket, args.conditions, None)
                .await
            {
                return false;
            }
        } else {
            if !s3_possible_resources(&statement.resources, &statement.not_resources, target, args.bucket, args.conditions, None)
                .await
            {
                continue;
            }
            if known && !statement.conditions.evaluate_for_effect(args.conditions, None, deny).await {
                continue;
            }
            potential = true;
        }
    }
    potential
}

#[cfg(test)]
mod tests {
    use super::super::action::{Action, S3Action};
    use super::*;
    use std::collections::HashMap;

    fn decode<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Result<T, serde_json::Error> {
        serde_json::from_str(&value.to_string())
    }

    fn args<'a>(conditions: &'a HashMap<String, Vec<String>>, claims: &'a HashMap<String, serde_json::Value>) -> Args<'a> {
        Args {
            account: "alice",
            groups: &None,
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "alice-data",
            object: "",
            conditions,
            is_owner: false,
            claims,
            deny_only: false,
        }
    }

    #[tokio::test]
    async fn action_potential_distinguishes_readonly_and_scoped_write_without_a_fake_object() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = args(&conditions, &claims);
        for (action, expected) in [("s3:GetObject", false), ("s3:PutObject", true)] {
            let policy: Policy = decode(serde_json::json!({"Version":"2012-10-17", "Statement":[{
                "Effect":"Allow", "Action":action, "Resource":"arn:aws:s3:::alice-data/private/*"
            }]}))
            .expect("probe policy parses");
            assert_eq!(policy_action_potential(&policy, &args).await, expected);
        }
    }

    #[tokio::test]
    async fn policy_blocks_action_potential_detects_bucket_wide_object_deny() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = args(&conditions, &claims);
        let deny_bucket: Policy = decode(serde_json::json!({"Version":"2012-10-17", "Statement":[{
            "Effect":"Deny", "Action":"s3:PutObject", "Resource":"arn:aws:s3:::alice-data/*"
        }]}))
        .expect("deny bucket policy parses");
        assert!(policy_blocks_action_potential(&deny_bucket, &args).await);

        let deny_prefix: Policy = decode(serde_json::json!({"Version":"2012-10-17", "Statement":[{
            "Effect":"Deny", "Action":"s3:PutObject", "Resource":"arn:aws:s3:::alice-data/private/*"
        }]}))
        .expect("deny prefix policy parses");
        assert!(!policy_blocks_action_potential(&deny_prefix, &args).await);

        let allow_bucket: Policy = decode(serde_json::json!({"Version":"2012-10-17", "Statement":[{
            "Effect":"Allow", "Action":"s3:PutObject", "Resource":"arn:aws:s3:::alice-data/*"
        }]}))
        .expect("allow bucket policy parses");
        assert!(!policy_blocks_action_potential(&allow_bucket, &args).await);
    }

    #[tokio::test]
    async fn potential_denies_ignore_object_sentinels_and_match_bucket_wildcards() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = args(&conditions, &claims);
        for (document, identity_expected, bucket_expected) in [
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/logs/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","NotResource":"arn:aws:s3:::alice-data/logs/*"}
                ]}),
                true,
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/logs/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data"}
                ]}),
                true,
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data*"}
                ]}),
                false,
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","NotResource":"arn:aws:s3:::alice-data"}
                ]}),
                false,
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/logs/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/**"}
                ]}),
                false,
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","NotResource":"arn:aws:s3:::alice-*"}
                ]}),
                false,
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","NotResource":"arn:aws:s3:::alice-data/**"}
                ]}),
                false,
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/logs/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*",
                     "Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}
                ]}),
                true,
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::${aws:username}/*"}
                ]}),
                true,
                false,
            ),
        ] {
            let policy: Policy = decode(document.clone()).expect("identity probe policy parses");
            assert_eq!(
                !policy_blocks_action_potential(&policy, &args).await && policy_action_potential(&policy, &args).await,
                identity_expected,
                "identity policy {document}"
            );
            let bucket_policy: BucketPolicy = decode(serde_json::json!({
                "Version":"2012-10-17",
                "Statement": document["Statement"].as_array().expect("statement array").iter().map(|statement| {
                    let mut statement = statement.clone();
                    statement["Principal"] = serde_json::json!({"AWS":"alice"});
                    statement
                }).collect::<Vec<_>>()
            }))
            .expect("bucket probe policy parses");
            let bucket_args = BucketPolicyArgs {
                account: "alice",
                groups: &None,
                action: super::super::action::Action::S3Action(S3Action::PutObjectAction),
                bucket: "alice-data",
                object: "",
                conditions: &conditions,
                is_owner: false,
            };
            assert_eq!(
                !bucket_policy_blocks_action_potential(&bucket_policy, &bucket_args).await
                    && bucket_policy_action_potential(&bucket_policy, &bucket_args).await,
                bucket_expected,
                "bucket policy {document}"
            );
        }
    }

    #[tokio::test]
    async fn bucket_potential_evaluates_verified_identity_conditions() {
        let policy: BucketPolicy = decode(serde_json::json!({"Version":"2012-10-17", "Statement":[{
            "Effect":"Allow", "Principal":"*", "Action":"s3:PutObject", "Resource":"arn:aws:s3:::alice-data/*",
            "Condition":{"StringEquals":{"jwt:preferred_username":"alice"}}
        }]}))
        .expect("bucket probe policy parses");
        for (username, expected) in [("alice", true), ("bob", false)] {
            let conditions = HashMap::from([("preferred_username".into(), vec![username.into()])]);
            let args = BucketPolicyArgs {
                account: "alice",
                groups: &None,
                action: super::super::action::Action::S3Action(S3Action::PutObjectAction),
                bucket: "alice-data",
                object: "",
                conditions: &conditions,
                is_owner: false,
            };
            assert_eq!(bucket_policy_action_potential(&policy, &args).await, expected);
        }
    }

    #[tokio::test]
    async fn exact_probe_marks_request_header_conditions_unknown() {
        let policy: Policy = decode(serde_json::json!({"Version":"2012-10-17", "Statement":[{
            "Effect":"Allow", "Action":"s3:PutObject", "Resource":"arn:aws:s3:::alice-data/*",
            "Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}
        }]}))
        .expect("conditional probe policy parses");
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let mut args = args(&conditions, &claims);
        args.object = "object";
        assert!(policy_has_unknown_probe_conditions(&policy, &args).await);
    }

    #[tokio::test]
    async fn permission_probe_signature_age_is_unknown_even_for_null_conditions() {
        let policy: Policy = decode(serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*",
            "Condition":{"Null":{"s3:signatureAge":"true"}}
        }]}))
        .expect("signature-age IAM policy");
        let bucket_policy: BucketPolicy = decode(serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*",
            "Condition":{"Null":{"s3:signatureAge":"true"}}
        }]}))
        .expect("signature-age bucket policy");
        let claims = HashMap::new();
        for conditions in [
            HashMap::new(),
            HashMap::from([("signatureAge".to_owned(), vec!["0".to_owned()])]),
        ] {
            let args = Args {
                object: "object",
                ..args(&conditions, &claims)
            };
            assert_eq!(policy_probe_decision(&policy, &args).await, None);
            assert_eq!(
                bucket_policy_probe_decision(
                    &bucket_policy,
                    &BucketPolicyArgs {
                        account: "alice",
                        groups: &None,
                        action: args.action,
                        bucket: "alice-data",
                        object: "object",
                        conditions: &conditions,
                        is_owner: false,
                    }
                )
                .await,
                None
            );
        }
    }

    #[tokio::test]
    async fn irrelevant_unknown_allows_do_not_override_known_decisions() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let mut args = args(&conditions, &claims);
        args.object = "object";
        for (effect, expected) in [("Allow", Some(true)), ("Deny", None)] {
            let policy: Policy = decode(serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                {"Effect":effect,"Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*",
                 "Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}
            ]}))
            .expect("mixed known and unknown policy");
            assert_eq!(policy_probe_decision(&policy, &args).await, expected);
        }
        let deny: Policy = decode(serde_json::json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
            {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*",
             "Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}
        ]}))
        .expect("known denial policy");
        assert_eq!(policy_probe_decision(&deny, &args).await, Some(false));
    }

    #[tokio::test]
    async fn bucket_deny_only_queries_ignore_unknown_allow_statements() {
        let policy: BucketPolicy = decode(serde_json::json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*",
             "Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}
        ]}))
        .expect("unknown bucket grant");
        let conditions = HashMap::new();
        let args = BucketPolicyArgs {
            account: "alice",
            groups: &None,
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "alice-data",
            object: "object",
            conditions: &conditions,
            is_owner: true,
        };
        assert_eq!(bucket_policy_probe_decision(&policy, &args).await, Some(true));
        assert_eq!(
            bucket_policy_probe_decision(&policy, &BucketPolicyArgs { is_owner: false, ..args }).await,
            None
        );
    }
    fn bucket_policy_for(document: &serde_json::Value, principal: &str) -> BucketPolicy {
        decode(serde_json::json!({
            "Version": "2012-10-17",
            "Statement": document["Statement"].as_array().expect("statement array").iter().map(|statement| {
                let mut statement = statement.clone();
                statement["Principal"] = serde_json::json!({"AWS": principal});
                statement
            }).collect::<Vec<_>>()
        }))
        .expect("bucket probe policy parses")
    }

    async fn assert_probe_expectations(
        document: serde_json::Value,
        action: &str,
        bucket: &str,
        identity_expected: bool,
        bucket_expected: bool,
    ) {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let mut identity_args = args(&conditions, &claims);
        identity_args.action = Action::try_from(action).expect("probe action parses");
        identity_args.bucket = bucket;
        let policy: Policy = decode(document.clone()).expect("identity probe policy parses");
        assert_eq!(
            !policy_blocks_action_potential(&policy, &identity_args).await
                && policy_action_potential(&policy, &identity_args).await,
            identity_expected,
            "identity policy {document} for {action} in {bucket}"
        );

        let bucket_policy = bucket_policy_for(&document, "alice");
        let bucket_args = BucketPolicyArgs {
            account: "alice",
            groups: &None,
            action: identity_args.action,
            bucket,
            object: "",
            conditions: &conditions,
            is_owner: false,
        };
        assert_eq!(
            !bucket_policy_blocks_action_potential(&bucket_policy, &bucket_args).await
                && bucket_policy_action_potential(&bucket_policy, &bucket_args).await,
            bucket_expected,
            "bucket policy {document} for {action} in {bucket}"
        );
    }

    async fn assert_probe_both(document: serde_json::Value, action: &str, bucket: &str, expected: bool) {
        assert_probe_expectations(document, action, bucket, expected, expected).await;
    }

    #[tokio::test]
    async fn s3_probe_resolves_variables_and_distinguishes_object_and_bucket_targets() {
        assert_probe_expectations(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::other/${aws:username}/*"}
            ]}),
            "s3:PutObject",
            "alice-data",
            true,
            false,
        )
        .await;
        assert_probe_expectations(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","NotResource":"arn:aws:s3:::${aws:username}/*"}
            ]}),
            "s3:PutObject",
            "alice-data",
            true,
            false,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","NotResource":"arn:aws:s3:::${aws:username}/*"}
            ]}),
            "s3:PutObject",
            "alice",
            false,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data"}
            ]}),
            "s3:PutObject",
            "alice-data",
            false,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data"}
            ]}),
            "s3:PutObject",
            "alice-data",
            true,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::prod/*"},
                {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::prod?"}
            ]}),
            "s3:PutObject",
            "prod",
            true,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::prod/*"},
                {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::prod*"}
            ]}),
            "s3:PutObject",
            "prod",
            false,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                {"Effect":"Deny","Action":"s3:PutObject","NotResource":"arn:aws:s3:::*.txt"}
            ]}),
            "s3:PutObject",
            "alice-data",
            true,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::alice-data"}
            ]}),
            "s3:ListBucket",
            "alice-data",
            true,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Deny","Action":"s3:ListBucket","Resource":"arn:aws:s3:::alice-data"}
            ]}),
            "s3:ListBucket",
            "alice-data",
            false,
        )
        .await;
    }

    #[tokio::test]
    async fn legacy_probe_restores_not_resource_and_variable_deny_semantics() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        for action in ["admin:ListUsers", "kms:Decrypt", "s3vectors:GetVectors"] {
            let mut args = args(&conditions, &claims);
            args.action = Action::try_from(action).expect("legacy probe action parses");
            for (bucket, effect, resource, not_resource, expected_blocks) in [
                ("alice-data", "Deny", "*", Some("arn:aws:kms:::key/abc"), false),
                ("alice-data", "Deny", "*", Some("arn:aws:s3vectors:us-east-1::bucket/foo"), false),
                ("alice-data", "Deny", "*", Some("arn:aws:s3:::alice-data"), false),
                ("", "Deny", "*", Some("arn:aws:s3:::alice-data/*"), false),
                ("alice-data", "Deny", "arn:aws:s3:::${aws:username}/*", None, false),
                ("alice-data", "Deny", "arn:aws:s3:::alice-data/*", None, true),
            ] {
                args.bucket = bucket;
                let mut statement = serde_json::json!({
                    "Effect": effect,
                    "Action": action,
                    "Resource": resource
                });
                if let Some(not_resource) = not_resource {
                    statement["NotResource"] = serde_json::json!(not_resource);
                }
                let policy: Policy = decode(serde_json::json!({
                    "Version":"2012-10-17",
                    "Statement":[statement]
                }))
                .expect("legacy probe policy parses");
                assert_eq!(
                    policy_blocks_action_potential(&policy, &args).await,
                    expected_blocks,
                    "legacy action {action} bucket {bucket:?} resource {resource} not_resource {not_resource:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn probe_cover_handles_prefix_with_bounded_wildcards() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let mut args = args(&conditions, &claims);
        args.bucket = "bucket";
        for (resource, expected) in [
            ("arn:aws:s3:::bucket*??", true),
            ("arn:aws:s3:::b*??", true),
            ("arn:aws:s3:::buck*???", true),
            ("arn:aws:s3:::bucket*???", false),
            ("arn:aws:s3:::bucket/*??", false),
        ] {
            let policy: Policy = decode(serde_json::json!({
                "Version":"2012-10-17",
                "Statement":[{"Effect":"Deny","Action":"s3:PutObject","Resource":resource}]
            }))
            .expect("bounded wildcard probe policy parses");
            assert_eq!(
                policy_blocks_action_potential(&policy, &args).await,
                expected,
                "bucket-wide deny coverage for {resource}"
            );
        }
        args.bucket = "";
        for resource in ["arn:aws:s3:::bucket*??", "arn:aws:s3:::b*??"] {
            let policy: Policy = decode(serde_json::json!({
                "Version":"2012-10-17",
                "Statement":[{"Effect":"Deny","Action":"s3:PutObject","Resource":resource}]
            }))
            .expect("bucketless wildcard probe policy parses");
            assert!(
                !policy_blocks_action_potential(&policy, &args).await,
                "scoped deny {resource} must not cover all unknown buckets"
            );
        }
    }

    #[tokio::test]
    async fn bucket_policy_potential_ignores_allow_statements_with_kms_resources() {
        let bucket_policy: BucketPolicy = decode(serde_json::json!({
            "Version":"2012-10-17",
            "Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:PutObject",
                "NotResource":"arn:aws:kms:::key/abc"}]
        }))
        .expect("legacy KMS bucket policy parses");
        let conditions = HashMap::new();
        let args = BucketPolicyArgs {
            account: "alice",
            groups: &None,
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "alice-data",
            object: "",
            conditions: &conditions,
            is_owner: false,
        };
        assert!(
            !bucket_policy_action_potential(&bucket_policy, &args).await,
            "Allow with a KMS resource must not grant S3 potential"
        );
        for (field, expected) in [("Resource", true), ("NotResource", false)] {
            let deny: BucketPolicy = decode(serde_json::json!({
                "Version":"2012-10-17",
                "Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:PutObject",(field):"arn:aws:kms:::*"}]
            }))
            .expect("legacy KMS wildcard policy parses");
            assert_eq!(bucket_policy_blocks_action_potential(&deny, &args).await, expected, "{field}");
        }
    }

    #[tokio::test]
    async fn bucket_policy_probe_resolves_variables_from_conditions_only() {
        for (resource, condition_entries, bucket, expected) in [
            ("arn:aws:s3:::${aws:username}/*", vec![("username", vec!["other"])], "alice", false),
            ("arn:aws:s3:::${aws:username}/*", vec![("username", vec!["alice"])], "alice", true),
            (
                "arn:aws:s3:::${aws:principaltype}/*",
                vec![("principaltype", vec!["AssumedRole"])],
                "AssumedRole",
                true,
            ),
            (
                "arn:aws:s3:::${aws:SecureTransport}/*",
                vec![("SecureTransport", vec!["true"])],
                "true",
                true,
            ),
            ("arn:aws:s3:::${aws:AccountId}/*", Vec::new(), "alice", false),
        ] {
            let conditions: HashMap<String, Vec<String>> = condition_entries
                .into_iter()
                .map(|(key, values)| (key.to_string(), values.into_iter().map(str::to_string).collect()))
                .collect();
            let args = BucketPolicyArgs {
                account: "alice",
                groups: &None,
                action: Action::S3Action(S3Action::PutObjectAction),
                bucket,
                object: "",
                conditions: &conditions,
                is_owner: false,
            };
            let policy: BucketPolicy = decode(serde_json::json!({
                "Version":"2012-10-17",
                "Statement":[{
                    "Effect":"Allow", "Principal":{"AWS":"alice"},
                    "Action":"s3:PutObject", "Resource":resource
                }]
            }))
            .expect("bucket probe policy parses");
            assert_eq!(
                bucket_policy_action_potential(&policy, &args).await,
                expected,
                "bucket policy {resource} with conditions {conditions:?} in bucket {bucket}"
            );
        }
    }

    #[tokio::test]
    async fn bucketless_object_probe_handles_blanket_and_scoped_resources() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let mut args = args(&conditions, &claims);
        args.bucket = "";
        for (document, expected) in [
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/logs/*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"*"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::*"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::*/*"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::*/?*"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::*/??*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::*/private/*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::*???"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::*????"}
                ]}),
                true,
            ),
        ] {
            let policy: Policy = decode(document.clone()).expect("bucketless probe policy parses");
            assert_eq!(
                !policy_blocks_action_potential(&policy, &args).await && policy_action_potential(&policy, &args).await,
                expected,
                "bucketless identity policy {document}"
            );
        }
    }

    #[tokio::test]
    async fn bucket_target_probe_handles_unknown_bucket_names() {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let mut args = args(&conditions, &claims);
        args.action = Action::S3Action(S3Action::CreateBucketAction);
        args.bucket = "";
        for (document, expected) in [
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::team-*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::bucket"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::bucket/*"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:CreateBucket","Resource":"*"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::team-*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::??*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::bucket/*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:CreateBucket","Resource":"*"},
                    {"Effect":"Deny","Action":"s3:CreateBucket","Resource":"arn:aws:s3:::*?"}
                ]}),
                false,
            ),
        ] {
            let policy: Policy = decode(document.clone()).expect("bucket target probe policy parses");
            assert_eq!(
                !policy_blocks_action_potential(&policy, &args).await && policy_action_potential(&policy, &args).await,
                expected,
                "bucket target identity policy {document}"
            );
        }
    }

    #[test]
    fn probe_token_matching_avoids_byte_graphs_and_counts_bounded_wildcards() {
        let tokens = vec![
            ResourceToken::Values(vec!["bucket/".to_string(), "other/".to_string()]),
            ResourceToken::Star,
            ResourceToken::Star,
            ResourceToken::Star,
        ];
        assert!(tokens_overlap_bucket_objects(&tokens, "bucket"));
        assert!(tokens_cover_bucket_objects(&tokens, "bucket"));
        assert!(!tokens_cover_bucket_objects(&tokens, "third"));
        assert!(tokens_overlap_any_bucket_objects(&tokens));
        assert!(!tokens_cover_any_bucket_objects(&tokens));

        let bucket_only = vec![ResourceToken::Values(vec!["bucket".to_string()])];
        assert!(!tokens_overlap_bucket_objects(&bucket_only, "bucket"));
        assert!(!tokens_overlap_any_bucket_objects(&bucket_only));

        let value_with_key = vec![ResourceToken::Values(vec!["bucket/key".to_string()])];
        assert!(tokens_overlap_bucket_objects(&value_with_key, "bucket"));
        assert!(tokens_overlap_any_bucket_objects(&value_with_key));

        let constrained_bucket = vec![ResourceToken::Values(vec!["team-".to_string()]), ResourceToken::Star];
        assert!(tokens_match_some_bucket(&constrained_bucket));
        assert!(!tokens_cover_all_buckets(&constrained_bucket));

        let three_wildcards = vec![
            ResourceToken::Star,
            ResourceToken::Any,
            ResourceToken::Any,
            ResourceToken::Any,
        ];
        assert!(tokens_cover_any_bucket_objects(&three_wildcards));
        assert!(tokens_cover_bucket_objects(&three_wildcards, "a"));
        let four_wildcards = vec![
            ResourceToken::Star,
            ResourceToken::Any,
            ResourceToken::Any,
            ResourceToken::Any,
            ResourceToken::Any,
        ];
        assert!(!tokens_cover_any_bucket_objects(&four_wildcards));
        assert!(tokens_cover_bucket_objects(&four_wildcards, "bucket"));
    }

    #[tokio::test]
    async fn express_arns_do_not_cover_or_overlap_ordinary_s3_probes() {
        let resource = Resource::S3Express("arn:aws:s3express:us-east-1:123456789012:bucket/*".to_owned());
        let empty = HashMap::new();
        for unresolved in [false, true] {
            assert!(!object_policy_covers(&resource, None, "bucket", unresolved));
            assert!(!object_policy_overlaps(&resource, None, "bucket", unresolved));
            for covers in [false, true] {
                assert!(!unknown_bucket_resource_matches(&resource, &empty, None, covers, unresolved).await);
            }
        }
    }
}
