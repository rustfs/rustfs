// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Read-only permission-query facts. Potential is an entry-point hint, never authorization.

use super::action::{Action, S3Action};
use super::function::is_server_derived_condition_key;
use super::resource::{Resource, ResourceToken, resolve_resource_tokens};
use super::statement::{BPStatement, s3vectors_request_is_valid, variable_resolver_for_policy_args};
use super::utils::wildcard;
use super::variables::{PolicyVariableResolver, VariableContext, VariableResolver};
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
                .evaluate_with_resolver(args.conditions, Some(&resolver))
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
            if !statement.conditions.evaluate(args.conditions).await {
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
    }
}

fn object_pattern_covers_all_objects(pattern: &str) -> bool {
    !pattern.is_empty() && pattern.bytes().all(|byte| byte == b'*')
}

fn resource_covers_bucket(resource: &Resource, bucket: &str) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(pattern) => {
            if pattern.contains("${") {
                // A variable resource may resolve to the whole bucket.
                return true;
            }
            if pattern == "*" {
                return true;
            }
            if let Some((bucket_pattern, object_pattern)) = pattern.split_once('/') {
                return object_pattern_covers_all_objects(object_pattern)
                    && !bucket.is_empty()
                    && wildcard::is_match(bucket_pattern, bucket);
            }
            // A bucket-pattern wildcard such as `bucket*` also matches every
            // object ARN in that bucket.
            !bucket.is_empty() && wildcard::is_match(pattern, format!("{bucket}/"))
        }
        _ => false,
    }
}

fn resource_overlaps_bucket_objects(resource: &Resource, bucket: &str) -> bool {
    match resource {
        Resource::All => true,
        Resource::S3(pattern) => {
            if pattern.contains("${") || pattern == "*" {
                return true;
            }
            if let Some((bucket_pattern, object_pattern)) = pattern.split_once('/') {
                return !object_pattern.is_empty() && !bucket.is_empty() && wildcard::is_match(bucket_pattern, bucket);
            }
            !bucket.is_empty()
                && (wildcard::is_match(pattern, format!("{bucket}/")) || wildcard::is_match(pattern, format!("{bucket}/probe")))
        }
        Resource::Kms(_) | Resource::S3Vectors(_) => false,
    }
}

fn deny_covers_bucket(resources: &ResourceSet, not_resources: &ResourceSet, bucket: &str) -> bool {
    (resources.is_empty() || resources.iter().any(|resource| resource_covers_bucket(resource, bucket)))
        && !not_resources
            .iter()
            .any(|resource| resource_overlaps_bucket_objects(resource, bucket))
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

fn bucket_variable_resolver(args: &BucketPolicyArgs<'_>) -> VariableResolver {
    let mut context = VariableContext::new();
    context.conditions = args.conditions.clone();
    context.account_id = Some(args.account.to_string());
    context.username = Some(
        args.conditions
            .get("username")
            .and_then(|values| values.first())
            .cloned()
            .unwrap_or_else(|| args.account.to_string()),
    );
    VariableResolver::new(context)
}

#[derive(Default)]
struct ProbeNfaNode {
    epsilon: Vec<usize>,
    literal: Vec<(u8, usize)>,
    any: Vec<usize>,
    wildcard: Vec<usize>,
    boundary: Option<usize>,
}

struct ProbeNfa {
    nodes: Vec<ProbeNfaNode>,
    accept: usize,
}

impl ProbeNfa {
    fn compile(tokens: &[ResourceToken]) -> Self {
        let mut nodes = vec![ProbeNfaNode {
            boundary: Some(0),
            ..Default::default()
        }];
        let mut current = 0;
        for (index, token) in tokens.iter().enumerate() {
            match token {
                ResourceToken::Literal(byte) => {
                    let next = nodes.len();
                    nodes.push(ProbeNfaNode {
                        boundary: Some(index + 1),
                        ..Default::default()
                    });
                    nodes[current].literal.push((*byte, next));
                    current = next;
                }
                ResourceToken::Any => {
                    let next = nodes.len();
                    nodes.push(ProbeNfaNode {
                        boundary: Some(index + 1),
                        ..Default::default()
                    });
                    nodes[current].any.push(next);
                    current = next;
                }
                ResourceToken::Star => {
                    let next = nodes.len();
                    nodes.push(ProbeNfaNode {
                        boundary: Some(index + 1),
                        ..Default::default()
                    });
                    nodes[current].epsilon.push(next);
                    nodes[current].wildcard.push(current);
                    current = next;
                }
                ResourceToken::Values(values) => {
                    let end = nodes.len();
                    nodes.push(ProbeNfaNode {
                        boundary: Some(index + 1),
                        ..Default::default()
                    });
                    for value in values {
                        let mut cursor = current;
                        for &byte in value.as_bytes() {
                            let next = nodes.len();
                            nodes.push(ProbeNfaNode::default());
                            nodes[cursor].literal.push((byte, next));
                            cursor = next;
                        }
                        nodes[cursor].epsilon.push(end);
                    }
                    current = end;
                }
            }
        }
        Self { nodes, accept: current }
    }

    fn closure(&self, mut states: Vec<bool>) -> Vec<bool> {
        let mut stack: Vec<usize> = (0..states.len()).filter(|&index| states[index]).collect();
        while let Some(index) = stack.pop() {
            for &next in &self.nodes[index].epsilon {
                if !states[next] {
                    states[next] = true;
                    stack.push(next);
                }
            }
        }
        states
    }

    fn start_states(&self) -> Vec<bool> {
        let mut states = vec![false; self.nodes.len()];
        states[0] = true;
        self.closure(states)
    }

    fn step(&self, states: &[bool], byte: u8) -> Vec<bool> {
        let mut next = vec![false; self.nodes.len()];
        for (index, &active) in states.iter().enumerate() {
            if !active {
                continue;
            }
            let node = &self.nodes[index];
            for &(literal, target) in &node.literal {
                if literal == byte {
                    next[target] = true;
                }
            }
            for &target in &node.any {
                next[target] = true;
            }
            for &target in &node.wildcard {
                next[target] = true;
            }
        }
        self.closure(next)
    }

    fn consume_prefix(&self, bytes: &[u8]) -> Vec<bool> {
        let mut states = self.start_states();
        for &byte in bytes {
            states = self.step(&states, byte);
            if !states.iter().any(|&active| active) {
                break;
            }
        }
        states
    }

    fn move_any(&self, states: &[bool]) -> Vec<bool> {
        let mut next = vec![false; self.nodes.len()];
        for (index, &active) in states.iter().enumerate() {
            if !active {
                continue;
            }
            let node = &self.nodes[index];
            for &(_, target) in &node.literal {
                next[target] = true;
            }
            for &target in &node.any {
                next[target] = true;
            }
            for &target in &node.wildcard {
                next[target] = true;
            }
        }
        self.closure(next)
    }

    fn visit(&self, start: usize, visited: &mut [bool], stack: &mut Vec<usize>) {
        let mut pending = vec![start];
        while let Some(index) = pending.pop() {
            if visited[index] {
                continue;
            }
            visited[index] = true;
            stack.push(index);
            pending.extend_from_slice(&self.nodes[index].epsilon);
        }
    }

    fn overlaps_objects(&self, tokens: &[ResourceToken], bucket: &str) -> bool {
        if bucket.is_empty() {
            return false;
        }
        let prefix = format!("{bucket}/");
        let states = self.consume_prefix(prefix.as_bytes());
        if !states.iter().any(|&active| active) {
            return false;
        }
        let next = self.move_any(&states);
        if !next.iter().any(|&active| active) {
            return false;
        }
        let mut visited = vec![false; self.nodes.len()];
        let mut stack = Vec::new();
        for (index, &active) in next.iter().enumerate() {
            if active {
                self.visit(index, &mut visited, &mut stack);
            }
        }
        while let Some(index) = stack.pop() {
            if index == self.accept {
                return true;
            }
            let node = &self.nodes[index];
            for &(_, target) in &node.literal {
                self.visit(target, &mut visited, &mut stack);
            }
            for &target in &node.any {
                self.visit(target, &mut visited, &mut stack);
            }
            for &target in &node.wildcard {
                self.visit(target, &mut visited, &mut stack);
            }
        }
        let _ = tokens;
        false
    }

    fn covers_all_objects(&self, tokens: &[ResourceToken], bucket: &str) -> bool {
        if bucket.is_empty() {
            return false;
        }
        let prefix = format!("{bucket}/");
        let states = self.consume_prefix(prefix.as_bytes());
        for (index, &active) in states.iter().enumerate() {
            if !active {
                continue;
            }
            let Some(boundary) = self.nodes[index].boundary else {
                continue;
            };
            if tokens_allows_all_nonempty(&tokens[boundary..]) {
                return true;
            }
        }
        false
    }
}

fn tokens_allows_all_nonempty(tokens: &[ResourceToken]) -> bool {
    let mut has_star = false;
    let mut any_count = 0usize;
    for token in tokens {
        match token {
            ResourceToken::Star => has_star = true,
            ResourceToken::Any => any_count += 1,
            ResourceToken::Literal(_) | ResourceToken::Values(_) => return false,
        }
    }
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
            Some(tokens) => ProbeNfa::compile(tokens).covers_all_objects(tokens, bucket),
            None => unresolved_matches,
        },
        Resource::Kms(_) | Resource::S3Vectors(_) => false,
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
            Some(tokens) => ProbeNfa::compile(tokens).overlaps_objects(tokens, bucket),
            None => unresolved_matches,
        },
        Resource::Kms(_) | Resource::S3Vectors(_) => false,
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
            let resource_string = format!("{bucket}/");
            if let Resource::S3(pattern) = resource
                && pattern.contains("${")
                && resolved_tokens(pattern, conditions, resolver).await.is_none()
            {
                return unresolved_matches;
            }
            resource.is_match_with_resolver(&resource_string, conditions, resolver).await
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
            let resource_string = format!("{bucket}/");
            if let Resource::S3(pattern) = resource
                && pattern.contains("${")
                && resolved_tokens(pattern, conditions, resolver).await.is_none()
            {
                return false;
            }
            resource.is_match_with_resolver(&resource_string, conditions, resolver).await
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
            let resource_string = format!("{bucket}/");
            if let Resource::S3(pattern) = resource
                && pattern.contains("${")
                && resolved_tokens(pattern, conditions, resolver).await.is_none()
            {
                return false;
            }
            resource.is_match_with_resolver(&resource_string, conditions, resolver).await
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
            let resource_string = format!("{bucket}/");
            if let Resource::S3(pattern) = resource
                && pattern.contains("${")
                && resolved_tokens(pattern, conditions, resolver).await.is_none()
            {
                return true;
            }
            resource.is_match_with_resolver(&resource_string, conditions, resolver).await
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
    let resolver = bucket_variable_resolver(args);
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
        if covers && statement.conditions.evaluate(args.conditions).await {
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
                .evaluate_with_resolver(args.conditions, Some(&resolver))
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
                .evaluate_with_resolver(args.conditions, Some(resolver))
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
                    .evaluate_with_resolver(args.conditions, Some(&resolver))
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
                    .evaluate_with_resolver(args.conditions, Some(&resolver))
                    .await
            {
                continue;
            }
            potential = true;
        }
    }
    potential
}

async fn bucket_policy_action_potential_legacy(
    policy: &BucketPolicy,
    args: &BucketPolicyArgs<'_>,
    resolver: &VariableResolver,
) -> bool {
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
        if known && !statement.conditions.evaluate(args.conditions).await {
            continue;
        }
        let _ = resolver;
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
    let resolver = bucket_variable_resolver(args);
    if target == ProbeTarget::Legacy {
        return bucket_policy_action_potential_legacy(policy, args, &resolver).await;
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
            if !known || !statement.conditions.evaluate(args.conditions).await {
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
            if known && !statement.conditions.evaluate(args.conditions).await {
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
        for (document, expected) in [
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/logs/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","NotResource":"arn:aws:s3:::alice-data/logs/*"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/logs/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data"}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data*"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","NotResource":"arn:aws:s3:::alice-data"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/logs/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/**"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","NotResource":"arn:aws:s3:::alice-*"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","NotResource":"arn:aws:s3:::alice-data/**"}
                ]}),
                false,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/logs/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*",
                     "Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}
                ]}),
                true,
            ),
            (
                serde_json::json!({"Version":"2012-10-17","Statement":[
                    {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                    {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::${aws:username}/*"}
                ]}),
                true,
            ),
        ] {
            let policy: Policy = decode(document.clone()).expect("identity probe policy parses");
            assert_eq!(
                !policy_blocks_action_potential(&policy, &args).await && policy_action_potential(&policy, &args).await,
                expected,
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
                expected,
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

    async fn assert_probe_both(document: serde_json::Value, action: &str, bucket: &str, expected: bool) {
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let mut identity_args = args(&conditions, &claims);
        identity_args.action = Action::try_from(action).expect("probe action parses");
        identity_args.bucket = bucket;
        let policy: Policy = decode(document.clone()).expect("identity probe policy parses");
        assert_eq!(
            !policy_blocks_action_potential(&policy, &identity_args).await
                && policy_action_potential(&policy, &identity_args).await,
            expected,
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
            expected,
            "bucket policy {document} for {action} in {bucket}"
        );
    }

    #[tokio::test]
    async fn s3_probe_resolves_variables_and_distinguishes_object_and_bucket_targets() {
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::alice-data/*"},
                {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::other/${aws:username}/*"}
            ]}),
            "s3:PutObject",
            "alice-data",
            true,
        )
        .await;
        assert_probe_both(
            serde_json::json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","NotResource":"arn:aws:s3:::${aws:username}/*"}
            ]}),
            "s3:PutObject",
            "alice-data",
            true,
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
    }
}
