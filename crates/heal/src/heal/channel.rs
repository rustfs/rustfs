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

use crate::heal::{
    manager::{HealManager, HealTaskReport},
    progress::HealProgress,
    task::{HealOptions, HealPriority, HealRequest, HealTaskStatus, HealType},
    utils,
};
use crate::{Error, Result};
use rustfs_heal_contracts::heal_channel::{
    BestEffortHealCommand, BestEffortHealReceiver, HealAdmissionReceipt, HealAdmissionResult, HealChannelCommand,
    HealChannelPriority, HealChannelReceiver, HealChannelRequest, HealChannelResponse, HealOpts, HealReceiptCommand,
    HealReceiptReceiver, HealRequestSource, HealScanMode, publish_heal_response,
};
use rustfs_madmin::heal_commands::HealResultItem;
use serde::Serialize;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

const LOG_COMPONENT_HEAL: &str = "heal";
const LOG_SUBSYSTEM_CHANNEL: &str = "channel";
const EVENT_HEAL_CHANNEL_STATE: &str = "heal_channel_state";
const EVENT_HEAL_CHANNEL_REQUEST: &str = "heal_channel_request";
const EVENT_HEAL_CHANNEL_RESPONSE: &str = "heal_channel_response";
const MAX_HEAL_STATUS_PAYLOAD_SIZE: usize = 8 * 1024 * 1024;

/// Legacy path-scoped lookup could not match a token while this path has an owner.
pub const INVALID_HEAL_CLIENT_TOKEN: &str = "invalid heal client token";

fn admission_response(request_id: String, admission: HealAdmissionResult) -> HealChannelResponse {
    let (success, error) = match admission {
        HealAdmissionResult::Accepted | HealAdmissionResult::Merged => (true, None),
        HealAdmissionResult::Full => (false, Some("Heal request queue is full".to_string())),
        HealAdmissionResult::Dropped(reason) => (false, Some(format!("Heal request dropped: {}", reason.as_str()))),
    };

    HealChannelResponse {
        request_id,
        success,
        data: Some(format!("admission={},reason={}", admission.result_label(), admission.reason_label()).into_bytes()),
        error,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StartMode {
    Legacy,
    Canonical,
    Exclusive,
}

/// Heal channel processor
pub struct HealChannelProcessor {
    /// Heal manager
    heal_manager: Arc<HealManager>,
    /// Response sender
    response_sender: mpsc::UnboundedSender<HealChannelResponse>,
    /// Response receiver
    response_receiver: mpsc::UnboundedReceiver<HealChannelResponse>,
    #[cfg(test)]
    command_pause: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}

#[derive(Serialize)]
struct HealTaskStatusPayload<'a> {
    summary: &'a str,
    // The legacy summary uses "stopped" for cancellation, timeout and failure.
    // Preserve the typed decision across the coordinator hop, never its error text.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    cancelled: bool,
    items: &'a [HealResultItem],
    /// Index into this exact report and the typed count for its single dry-run traversal.
    #[serde(skip_serializing_if = "Option::is_none")]
    delete_recovery_dry_run: Option<(usize, usize)>,
    truncated: bool,
    /// Cursor for incremental consumption (HS-06): sequence of the next item
    /// to be produced. Absent on responses without sequencing (0).
    #[serde(skip_serializing_if = "u64_is_zero")]
    next_seq: u64,
    /// Oldest sequence still retained; with `truncated`, tells a lagging
    /// client where to restart its cursor.
    #[serde(skip_serializing_if = "u64_is_zero")]
    min_seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    progress: Option<&'a HealProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome: Option<&'a super::outcome::HealTaskOutcome>,
    #[serde(rename = "outcomeStatus", skip_serializing_if = "Option::is_none")]
    outcome_status: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    settings: Option<&'a HealOpts>,
}

fn u64_is_zero(value: &u64) -> bool {
    *value == 0
}

fn dry_run_discovery(items: &[HealResultItem]) -> Option<(usize, usize)> {
    let mut counts = items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| Some((index, item.delete_recovery?.dry_run_discovered?)));
    let only = counts.next()?;
    counts.next().is_none().then_some(only)
}

fn encode_heal_task_status_payload(
    summary: &str,
    mut items: Vec<HealResultItem>,
    context: &HealStatusResponseContext<'_>,
) -> Result<(Vec<u8>, bool)> {
    let mut truncated = context.truncated;
    loop {
        let data = serde_json::to_vec(&HealTaskStatusPayload {
            summary,
            cancelled: context.cancelled,
            items: &items,
            delete_recovery_dry_run: if !truncated && context.settings.is_some_and(|s| s.dry_run && s.recursive) {
                dry_run_discovery(&items)
            } else {
                None
            },
            truncated,
            next_seq: context.sequence.0,
            min_seq: context.sequence.1,
            progress: context.progress,
            outcome: context.outcome,
            outcome_status: (context.outcome.is_none() && matches!(summary, "finished" | "stopped")).then_some("unavailable"),
            settings: context.settings,
        })
        .map_err(|e| Error::Serialization(format!("failed to serialize heal task status: {e}")))?;
        if data.len() <= MAX_HEAL_STATUS_PAYLOAD_SIZE {
            return Ok((data, truncated));
        }
        if items.is_empty() {
            return Err(Error::Serialization("heal task status metadata exceeds size limit".to_string()));
        }
        truncated = true;
        items.truncate(items.len() / 2);
    }
}

#[derive(Default)]
struct HealStatusResponseContext<'a> {
    cancelled: bool,
    progress: Option<&'a HealProgress>,
    detail: Option<String>,
    truncated: bool,
    sequence: (u64, u64),
    outcome: Option<&'a super::outcome::HealTaskOutcome>,
    settings: Option<&'a HealOpts>,
}

fn encode_heal_status_response(
    summary: &str,
    items: Vec<HealResultItem>,
    mut context: HealStatusResponseContext<'_>,
) -> Result<(Vec<u8>, Option<String>)> {
    let detail = context.detail.take();
    let (summary, detail) = match context.outcome {
        Some(outcome) => outcome.legacy_status(summary, detail),
        None => (summary, detail),
    };
    let (data, truncated) = encode_heal_task_status_payload(summary, items, &context)?;
    Ok((data, super::outcome::heal_status_detail(detail, truncated)))
}

impl HealChannelProcessor {
    /// Create new HealChannelProcessor
    pub fn new(heal_manager: Arc<HealManager>) -> Self {
        let (response_tx, response_rx) = mpsc::unbounded_channel();
        Self {
            heal_manager,
            response_sender: response_tx,
            response_receiver: response_rx,
            #[cfg(test)]
            command_pause: None,
        }
    }

    /// Execute a start directly against the manager without entering the
    /// process-global unbounded command queue.
    pub async fn execute_start_request(&self, request: HealChannelRequest) -> Result<HealAdmissionReceipt> {
        self.execute_start_with_admission(request, false).await
    }

    pub async fn execute_start_with_admission(
        &self,
        request: HealChannelRequest,
        require_new: bool,
    ) -> Result<HealAdmissionReceipt> {
        let mode = if require_new {
            StartMode::Exclusive
        } else {
            StartMode::Canonical
        };
        let (response_tx, response_rx) = oneshot::channel();
        self.process_start_request(request, mode, response_tx).await?;
        response_rx
            .await
            .map_err(|err| Error::other(format!("heal receipt channel closed: {err}")))?
            .map_err(Error::other)
    }

    /// Execute a token query directly against the manager.
    pub async fn execute_query_request(&self, heal_path: String, client_token: String) -> Result<HealChannelResponse> {
        self.execute_query_request_since(heal_path, client_token, None).await
    }

    /// Incremental variant of [`Self::execute_query_request`] (HS-06).
    pub async fn execute_query_request_since(
        &self,
        heal_path: String,
        client_token: String,
        since_seq: Option<u64>,
    ) -> Result<HealChannelResponse> {
        let (response_tx, response_rx) = oneshot::channel();
        self.process_query_request(heal_path, client_token, since_seq, response_tx)
            .await?;
        response_rx
            .await
            .map_err(|err| Error::other(format!("heal query channel closed: {err}")))?
            .map_err(Error::other)
    }

    /// Query a local automatic task; other tokens require coordinator routing.
    pub async fn execute_local_automatic_query(
        &self,
        heal_path: &str,
        client_token: &str,
        since_seq: Option<u64>,
    ) -> Result<Option<HealChannelResponse>> {
        self.heal_manager
            .get_local_automatic_task_report(heal_path, client_token, since_seq)
            .await?
            .map(|report| Self::query_report_response(client_token.to_owned(), Ok(report)))
            .transpose()
    }

    /// Observe the exact node-local automatic object task without routing or mutation.
    pub async fn execute_local_automatic_object_query(
        &self,
        bucket: &str,
        object: &str,
        client_token: &str,
    ) -> Result<Option<HealChannelResponse>> {
        self.heal_manager
            .local_automatic_object_report(client_token, bucket, object)
            .await?
            .map(|report| Self::query_report_response(client_token.to_owned(), Ok(report)))
            .transpose()
    }

    /// Execute cancellation directly against the manager.
    pub async fn execute_cancel_request(&self, heal_path: String, client_token: String) -> Result<HealChannelResponse> {
        let (response_tx, response_rx) = oneshot::channel();
        self.process_cancel_request(heal_path, client_token, response_tx).await?;
        response_rx
            .await
            .map_err(|err| Error::other(format!("heal cancel channel closed: {err}")))?
            .map_err(Error::other)
    }

    /// Start processing legacy heal channel requests.
    pub async fn start(&mut self, receiver: HealChannelReceiver) -> Result<()> {
        let (receipt_sender, receipt_receiver) = mpsc::unbounded_channel();
        drop(receipt_sender);
        self.start_with_receipts(receiver, receipt_receiver).await
    }

    /// Start processing legacy and canonical-receipt heal channel requests.
    pub async fn start_with_receipts(
        &mut self,
        receiver: HealChannelReceiver,
        receipt_receiver: HealReceiptReceiver,
    ) -> Result<()> {
        self.start_with_shutdown(receiver, receipt_receiver, None, CancellationToken::new())
            .await
    }

    pub(crate) async fn start_with_shutdown(
        &mut self,
        mut receiver: HealChannelReceiver,
        mut receipt_receiver: HealReceiptReceiver,
        mut best_effort_receiver: Option<BestEffortHealReceiver>,
        stop: CancellationToken,
    ) -> Result<()> {
        info!(
            target: "rustfs::heal::channel",
            event = EVENT_HEAL_CHANNEL_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_CHANNEL,
            state = "started",
            "Heal channel started"
        );

        let mut receipt_channel_open = true;
        loop {
            if stop.is_cancelled() {
                receiver.close();
                receipt_receiver.close();
                drop(best_effort_receiver.take());
                while let Some(command) = receiver.recv().await {
                    Self::reject_stopped_command(command);
                }
                while let Some(HealReceiptCommand { response_tx, .. }) = receipt_receiver.recv().await {
                    let _ = response_tx.send(Err(Error::other("Heal channel is stopping").to_string()));
                }
                self.response_receiver.close();
                while self.response_receiver.try_recv().is_ok() {}
                break;
            }
            tokio::select! {
                _ = stop.cancelled() => {}
                command = receiver.recv() => {
                    match command {
                        Some(command) => {
                            if stop.is_cancelled() {
                                Self::reject_stopped_command(command);
                                continue;
                            }
                            #[cfg(test)]
                            self.pause_selected_command().await;
                            if let Err(e) = self.process_command(command).await {
                                error!(
                                    target: "rustfs::heal::channel",
                                    event = EVENT_HEAL_CHANNEL_REQUEST,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_CHANNEL,
                                    state = "process_failed",
                                    error = %e,
                                    "Heal channel processing failed"
                                );
                            }
                        }
                        None => {
                            debug!(
                                target: "rustfs::heal::channel",
                                event = EVENT_HEAL_CHANNEL_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_CHANNEL,
                                state = "receiver_closed",
                                "Heal channel receiver closed"
                            );
                            break;
                        }
                    }
                }
                command = receipt_receiver.recv(), if receipt_channel_open => {
                    let Some(HealReceiptCommand { request, response_tx }) = command else {
                        receipt_channel_open = false;
                        continue;
                    };
                    if stop.is_cancelled() {
                        let _ = response_tx.send(Err(Error::other("Heal channel is stopping").to_string()));
                        continue;
                    }
                    #[cfg(test)]
                    self.pause_selected_command().await;
                    if let Err(e) = self.process_start_request(request, StartMode::Canonical, response_tx).await {
                        error!(
                            target: "rustfs::heal::channel",
                            event = EVENT_HEAL_CHANNEL_REQUEST,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_CHANNEL,
                            state = "receipt_process_failed",
                            error = %e,
                            "Heal receipt request processing failed"
                        );
                    }
                }
                command = async {
                    match best_effort_receiver.as_mut() {
                        Some(receiver) => receiver.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match command {
                        Some(command) if !stop.is_cancelled() => self.process_best_effort(command).await,
                        Some(_) => {}
                        None => best_effort_receiver = None,
                    }
                }
                response = self.response_receiver.recv() => {
                    if let Some(response) = response {
                        // Handle response if needed
                        debug!(
                            target: "rustfs::heal::channel",
                            event = EVENT_HEAL_CHANNEL_RESPONSE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_CHANNEL,
                            request_id = %response.request_id,
                            success = response.success,
                            state = "received_local",
                            "Heal response observed"
                        );
                    }
                }
            }
        }

        info!(
            target: "rustfs::heal::channel",
            event = EVENT_HEAL_CHANNEL_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_CHANNEL,
            state = "stopped",
            "Heal channel stopped"
        );
        Ok(())
    }

    fn reject_stopped_command(command: HealChannelCommand) {
        let error = Error::other("Heal channel is stopping").to_string();
        match command {
            HealChannelCommand::Start { response_tx, .. } => {
                let _ = response_tx.send(Err(error));
            }
            HealChannelCommand::Query { response_tx, .. } | HealChannelCommand::Cancel { response_tx, .. } => {
                let _ = response_tx.send(Err(error));
            }
        }
    }

    #[cfg(test)]
    async fn pause_selected_command(&mut self) {
        if let Some((started, release)) = self.command_pause.take() {
            let _ = started.send(());
            let _ = release.await;
        }
    }

    /// Process heal command
    async fn process_command(&self, command: HealChannelCommand) -> Result<()> {
        match command {
            HealChannelCommand::Start { request, response_tx } => self.process_legacy_start_request(request, response_tx).await,
            HealChannelCommand::Query {
                heal_path,
                client_token,
                since_seq,
                response_tx,
            } => {
                self.process_query_request(heal_path, client_token, since_seq, response_tx)
                    .await
            }
            HealChannelCommand::Cancel {
                heal_path,
                client_token,
                response_tx,
            } => self.process_cancel_request(heal_path, client_token, response_tx).await,
        }
    }

    async fn process_best_effort(&self, BestEffortHealCommand { request, response_tx }: BestEffortHealCommand) {
        let admission = match self.convert_to_heal_request(request) {
            Ok(request) => self.heal_manager.submit_heal_request_with_receipt(request).await,
            Err(error) => Err(error),
        };
        if let Some(response_tx) = response_tx {
            let _ = response_tx.send(admission.map(|receipt| receipt.result).map_err(std::io::Error::other));
        }
    }

    async fn process_legacy_start_request(
        &self,
        request: HealChannelRequest,
        response_tx: oneshot::Sender<std::result::Result<HealAdmissionResult, String>>,
    ) -> Result<()> {
        let (receipt_tx, receipt_rx) = oneshot::channel();
        self.process_start_request(request, StartMode::Legacy, receipt_tx).await?;
        let result = receipt_rx
            .await
            .map_err(|err| Error::other(format!("heal receipt channel closed: {err}")))?
            .map(|receipt| receipt.result);
        let _ = response_tx.send(result);
        Ok(())
    }

    /// Process start request
    async fn process_start_request(
        &self,
        mut request: HealChannelRequest,
        mode: StartMode,
        response_tx: oneshot::Sender<std::result::Result<HealAdmissionReceipt, String>>,
    ) -> Result<()> {
        if request.id.is_empty() {
            request.id = uuid::Uuid::new_v4().to_string();
        }
        debug!(
            target: "rustfs::heal::channel",
            event = EVENT_HEAL_CHANNEL_REQUEST,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_CHANNEL,
            request_id = %request.id,
            bucket = %request.bucket,
            object_prefix = %request.object_prefix.as_deref().unwrap_or(""),
            state = "start_received",
            "Heal start received"
        );

        // Convert channel request to heal request
        let heal_request = match self.convert_to_heal_request(request.clone()) {
            Ok(heal_request) => heal_request,
            Err(err) => {
                let error_text = err.to_string();
                let _ = response_tx.send(Err(error_text.clone()));
                self.publish_response(HealChannelResponse {
                    request_id: request.id,
                    success: false,
                    data: None,
                    error: Some(error_text),
                });
                return Ok(());
            }
        };

        // Submit to heal manager
        match self
            .heal_manager
            .submit_heal_request_with_receipt_and_alias(heal_request, mode == StartMode::Legacy, mode == StartMode::Exclusive)
            .await
        {
            Ok(receipt) => {
                let admission = receipt.result;
                debug!(
                    target: "rustfs::heal::channel",
                    event = EVENT_HEAL_CHANNEL_REQUEST,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_CHANNEL,
                    request_id = %request.id,
                    admission = admission.result_label(),
                    state = "admission_decided",
                    "Heal admission decided"
                );

                let response_id = if mode != StartMode::Legacy {
                    receipt.task_id.clone()
                } else {
                    request.id.clone()
                };
                self.publish_response(admission_response(response_id, receipt.result));
                let _ = response_tx.send(Ok(receipt));
            }
            Err(e) => {
                let error_text = e.to_string();
                error!(
                    target: "rustfs::heal::channel",
                    event = EVENT_HEAL_CHANNEL_REQUEST,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_CHANNEL,
                    request_id = %request.id,
                    state = "submit_failed",
                    error = %error_text,
                    "Heal start submission failed"
                );
                let _ = response_tx.send(Err(error_text.clone()));

                // Send error response
                let response = HealChannelResponse {
                    request_id: request.id,
                    success: false,
                    data: None,
                    error: Some(error_text),
                };

                self.publish_response(response);
            }
        }

        Ok(())
    }

    /// Process query request
    async fn process_query_request(
        &self,
        heal_path: String,
        client_token: String,
        since_seq: Option<u64>,
        response_tx: oneshot::Sender<std::result::Result<HealChannelResponse, String>>,
    ) -> Result<()> {
        debug!(
            target: "rustfs::heal::channel",
            event = EVENT_HEAL_CHANNEL_REQUEST,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_CHANNEL,
            request_id = %client_token,
            heal_path = %heal_path,
            state = "query_received",
            "Heal query received"
        );

        let report = if heal_path.trim_matches('/').is_empty() {
            self.heal_manager.get_task_report_since(&client_token, since_seq).await
        } else {
            self.heal_manager
                .get_task_report_for_path_since(&heal_path, &client_token, since_seq)
                .await
        };

        let response = Self::query_report_response(client_token, report)?;
        let _ = response_tx.send(Ok(response.clone()));
        self.publish_response(response);
        Ok(())
    }

    fn query_report_response(client_token: String, report: Result<HealTaskReport>) -> Result<HealChannelResponse> {
        let cancelled = report
            .as_ref()
            .is_ok_and(|report| matches!(report.status, HealTaskStatus::Cancelled));
        let outcome = report.as_ref().ok().and_then(|report| report.outcome.clone());
        let settings = report
            .as_ref()
            .ok()
            .and_then(|report| report.options.as_ref().map(heal_options_to_wire));
        let (summary, detail, items, truncated, progress, next_seq, min_seq) = match report {
            Ok(HealTaskReport {
                status: HealTaskStatus::Pending | HealTaskStatus::Running,
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
                ..
            }) => (
                "running".to_string(),
                None,
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
            ),
            Ok(HealTaskReport {
                status: HealTaskStatus::Retrying { error, retry_attempt },
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
                ..
            }) => (
                "running".to_string(),
                Some(format!("heal task retrying after recoverable failure, attempt {retry_attempt}: {error}")),
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
            ),
            Ok(HealTaskReport {
                status: HealTaskStatus::Completed,
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
                ..
            }) => (
                "finished".to_string(),
                None,
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
            ),
            Ok(HealTaskReport {
                status: HealTaskStatus::Cancelled,
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
                ..
            }) => (
                "stopped".to_string(),
                Some("heal task cancelled".to_string()),
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
            ),
            Ok(HealTaskReport {
                status: HealTaskStatus::Timeout,
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
                ..
            }) => (
                "stopped".to_string(),
                Some("heal task timed out".to_string()),
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
            ),
            Ok(HealTaskReport {
                status: HealTaskStatus::Failed { error },
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
                ..
            }) => (
                "stopped".to_string(),
                Some(error),
                result_items,
                result_items_truncated,
                progress,
                next_seq,
                min_seq,
            ),
            Err(crate::Error::TaskNotFound { .. }) => (
                "notFound".to_string(),
                Some("heal task not found or expired".to_string()),
                Vec::new(),
                false,
                None,
                0,
                0,
            ),
            Err(crate::Error::InvalidClientToken) => {
                return Ok(HealChannelResponse {
                    request_id: client_token,
                    success: false,
                    data: None,
                    error: Some(INVALID_HEAL_CLIENT_TOKEN.to_string()),
                });
            }
            Err(err) => {
                let error_text = err.to_string();
                return Ok(HealChannelResponse {
                    request_id: client_token,
                    success: false,
                    data: None,
                    error: Some(error_text),
                });
            }
        };

        let (data, detail) = encode_heal_status_response(
            &summary,
            items,
            HealStatusResponseContext {
                cancelled,
                progress: progress.as_ref(),
                detail,
                truncated,
                sequence: (next_seq, min_seq),
                outcome: outcome.as_deref(),
                settings: settings.as_ref(),
            },
        )?;

        Ok(HealChannelResponse {
            request_id: client_token,
            success: true,
            data: Some(data),
            error: detail,
        })
    }

    /// Process cancel request
    async fn process_cancel_request(
        &self,
        heal_path: String,
        client_token: String,
        response_tx: oneshot::Sender<std::result::Result<HealChannelResponse, String>>,
    ) -> Result<()> {
        debug!(
            target: "rustfs::heal::channel",
            event = EVENT_HEAL_CHANNEL_REQUEST,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_CHANNEL,
            request_id = %client_token,
            heal_path = %heal_path,
            state = "cancel_received",
            "Heal cancel received"
        );

        let request_id = if client_token.is_empty() {
            heal_path.clone()
        } else {
            client_token.clone()
        };

        let cancel_result = if client_token.is_empty() {
            self.heal_manager.cancel_tasks_for_path(&heal_path).await.map(|_| ())
        } else {
            self.heal_manager.cancel_task(&client_token).await
        };

        let response = match cancel_result {
            Ok(()) => HealChannelResponse {
                request_id,
                success: true,
                data: Some("stopped".as_bytes().to_vec()),
                error: None,
            },
            Err(Error::TaskNotFound { .. }) if client_token.is_empty() => HealChannelResponse {
                request_id,
                success: true,
                data: Some("stopped".as_bytes().to_vec()),
                error: None,
            },
            Err(err) => HealChannelResponse {
                request_id,
                success: false,
                data: None,
                error: Some(err.to_string()),
            },
        };

        let _ = response_tx.send(Ok(response.clone()));
        self.publish_response(response);

        Ok(())
    }

    /// Convert channel request to heal request
    fn convert_to_heal_request(&self, request: HealChannelRequest) -> Result<HealRequest> {
        let recursive = request.recursive.unwrap_or(false);
        let mut inferred_set_scope = None;
        let heal_type = if let Some(disk_id) = &request.disk {
            let set_disk_id = utils::normalize_set_disk_id(disk_id).ok_or_else(|| Error::InvalidHealType {
                heal_type: format!("erasure-set({disk_id})"),
            })?;
            inferred_set_scope = utils::parse_set_disk_id(&set_disk_id).ok();
            HealType::ErasureSet {
                buckets: vec![],
                set_disk_id,
            }
        } else if request.bucket.is_empty() {
            HealType::Cluster
        } else if let Some(prefix) = request.object_prefix.filter(|prefix| !prefix.is_empty()) {
            if recursive {
                HealType::Prefix {
                    bucket: request.bucket,
                    prefix,
                }
            } else {
                HealType::Object {
                    bucket: request.bucket,
                    object: prefix,
                    version_id: request.object_version_id,
                }
            }
        } else {
            HealType::Bucket { bucket: request.bucket }
        };

        let priority = match request.priority {
            HealChannelPriority::Low => HealPriority::Low,
            HealChannelPriority::Normal => HealPriority::Normal,
            HealChannelPriority::High => HealPriority::High,
            HealChannelPriority::Critical => HealPriority::Urgent,
        };

        // `recreate_missing` only reaches storage as the bucket-volume
        // recreation flag. Whether a missing object is absent is decided by the
        // locked storage read, never by this per-source default (backlog#2900).
        let recreate_missing = request.recreate_missing.unwrap_or(match request.source {
            HealRequestSource::Scanner => false,
            HealRequestSource::Admin
            | HealRequestSource::AutoHeal
            | HealRequestSource::Internal
            | HealRequestSource::ReadRepair
            | HealRequestSource::Mrf => true,
        });

        // `no_lock` is an internal coordination hint. An admin request can
        // carry the legacy field over the wire, but cannot use it as ambient
        // authority to bypass storage namespace locking.
        let no_lock = request.no_lock.unwrap_or(false) && request.source != HealRequestSource::Admin;

        // Build HealOptions with all available fields
        let options = HealOptions {
            scan_mode: request.scan_mode.unwrap_or(HealScanMode::Normal),
            remove_corrupted: request.remove_corrupted.unwrap_or(false),
            recreate_missing,
            update_parity: request.update_parity.unwrap_or(true),
            recursive,
            dry_run: request.dry_run.unwrap_or(false),
            no_lock,
            timeout: request.timeout_seconds.map(std::time::Duration::from_secs),
            pool_index: request.pool_index.or_else(|| inferred_set_scope.map(|(pool, _)| pool)),
            set_index: request.set_index.or_else(|| inferred_set_scope.map(|(_, set)| set)),
        };

        let mut heal_request = HealRequest::with_id(request.id, heal_type, options, priority);
        heal_request.source = request.source;
        if request.source == HealRequestSource::Mrf {
            heal_request.expected_mrf_bucket_incarnation_id = request.expected_bucket_incarnation_id;
        }
        heal_request.heal_endpoints = request.heal_endpoints;
        // force_start controls admission/queue semantics only. Do not reinterpret it as
        // destructive heal options: admin clients commonly pass forceStart=true together
        // with remove=false, and turning that into remove_corrupted=true can delete the
        // remaining healthy bucket volumes before object shards are rebuilt.
        heal_request.force_start = request.force_start;
        Ok(heal_request)
    }

    fn publish_response(&self, response: HealChannelResponse) {
        // Try to send to local channel first, but don't block broadcast on failure
        if let Err(e) = self.response_sender.send(response.clone()) {
            error!(
                target: "rustfs::heal::channel",
                event = EVENT_HEAL_CHANNEL_RESPONSE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_CHANNEL,
                request_id = %response.request_id,
                state = "enqueue_local_failed",
                error = %e,
                "Heal response local enqueue failed"
            );
        }
        // Always attempt to broadcast, even if local send failed
        // Use the original response for broadcast; local send uses a clone
        if let Err(e) = publish_heal_response(response) {
            error!(
                target: "rustfs::heal::channel",
                event = EVENT_HEAL_CHANNEL_RESPONSE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_CHANNEL,
                state = "broadcast_failed",
                error = %e,
                "Heal response broadcast failed"
            );
        }
    }

    /// Get response sender for external use
    pub fn get_response_sender(&self) -> mpsc::UnboundedSender<HealChannelResponse> {
        self.response_sender.clone()
    }
}

fn heal_options_to_wire(options: &HealOptions) -> HealOpts {
    HealOpts {
        recursive: options.recursive,
        dry_run: options.dry_run,
        remove: options.remove_corrupted,
        recreate: options.recreate_missing,
        scan_mode: options.scan_mode,
        update_parity: options.update_parity,
        no_lock: options.no_lock,
        read_repair: false,
        pool: options.pool_index,
        set: options.set_index,
    }
}

#[cfg(test)]
mod tests {
    use super::super::DiskStore;
    use super::*;
    use crate::heal::manager::HealConfig;
    use crate::heal::storage::{HealObjectInfo, HealStorageAPI};
    use rustfs_heal_contracts::heal_channel::{
        HealAdmissionDropReason, HealAdmissionResult, HealChannelPriority, HealChannelRequest, HealRequestSource, HealScanMode,
    };
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn dry_run_discovery_preserves_the_legacy_item_and_omits_ambiguous_counts() {
        let item = HealResultItem {
            delete_recovery: Some(rustfs_madmin::heal_commands::DeleteRecoveryStatus {
                dry_run_discovered: Some(2),
                ..Default::default()
            }),
            ..Default::default()
        };
        let settings = HealOpts {
            dry_run: true,
            recursive: true,
            ..Default::default()
        };
        let encode = |items, truncated| {
            let context = HealStatusResponseContext {
                settings: Some(&settings),
                truncated,
                ..Default::default()
            };
            let (bytes, _) = encode_heal_task_status_payload("finished", items, &context).expect("report");
            serde_json::from_slice::<serde_json::Value>(&bytes).expect("channel JSON")
        };
        let report = encode(vec![HealResultItem::default(), item.clone()], false);
        assert_eq!(report["delete_recovery_dry_run"], serde_json::json!([1, 2]));
        assert_eq!(
            report["items"][1]["deleteRecovery"],
            serde_json::json!({"pending":0,"blocked":0,"failed":0})
        );
        assert!(encode(vec![item.clone()], true).get("delete_recovery_dry_run").is_none());
        assert!(
            encode(vec![item.clone(), item], false)
                .get("delete_recovery_dry_run")
                .is_none()
        );
    }

    // Mock storage for testing
    struct MockStorage;
    #[async_trait::async_trait]
    impl HealStorageAPI for MockStorage {
        async fn get_object_meta(&self, _bucket: &str, _object: &str) -> crate::Result<Option<HealObjectInfo>> {
            Ok(None)
        }
        async fn ec_decode_rebuild(&self, _bucket: &str, _object: &str) -> crate::Result<Vec<u8>> {
            Ok(vec![])
        }
        async fn get_bucket_info(&self, _bucket: &str) -> crate::Result<Option<crate::heal::storage_api::status::BucketInfo>> {
            Ok(None)
        }
        async fn list_buckets_for_admin_heal(
            &self,
            _selector: Option<crate::heal::storage_api::storage::DiskSetSelector>,
        ) -> crate::Result<Vec<crate::heal::storage_api::status::BucketInfo>> {
            self.list_buckets().await
        }

        async fn list_buckets(&self) -> crate::Result<Vec<crate::heal::storage_api::status::BucketInfo>> {
            Ok(vec![])
        }
        async fn object_exists(&self, _bucket: &str, _object: &str) -> crate::Result<bool> {
            Ok(false)
        }
        async fn heal_object(
            &self,
            _bucket: &str,
            _object: &str,
            _version_id: Option<&str>,
            _opts: &rustfs_heal_contracts::heal_channel::HealOpts,
        ) -> crate::Result<(rustfs_madmin::heal_commands::HealResultItem, Option<crate::Error>)> {
            Ok((rustfs_madmin::heal_commands::HealResultItem::default(), None))
        }
        async fn heal_bucket(
            &self,
            _bucket: &str,
            _opts: &rustfs_heal_contracts::heal_channel::HealOpts,
        ) -> crate::Result<rustfs_madmin::heal_commands::HealResultItem> {
            Ok(rustfs_madmin::heal_commands::HealResultItem::default())
        }
        async fn heal_format(
            &self,
            _dry_run: bool,
        ) -> crate::Result<(rustfs_madmin::heal_commands::HealResultItem, Option<crate::Error>)> {
            Ok((rustfs_madmin::heal_commands::HealResultItem::default(), None))
        }
        async fn list_objects_for_heal_page(
            &self,
            _bucket: &str,
            _prefix: &str,
            _continuation_token: Option<&str>,
            _include_lifecycle_object_info: bool,
        ) -> crate::Result<(Vec<crate::heal::storage::HealListItem>, Option<String>, bool)> {
            Ok((vec![], None, false))
        }
        async fn get_disk_for_resume(&self, _set_disk_id: &str) -> crate::Result<DiskStore> {
            Err(crate::Error::other("Not implemented in mock"))
        }
    }

    fn create_test_heal_manager() -> Arc<HealManager> {
        let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
        Arc::new(HealManager::new_without_root_recovery_for_test(storage, None))
    }

    #[test]
    fn test_heal_channel_processor_new() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let sender = processor.get_response_sender();
        sender
            .send(HealChannelResponse {
                request_id: "request-id".to_string(),
                success: true,
                data: None,
                error: None,
            })
            .expect("a freshly constructed processor must accept responses on its channel");
    }

    #[test]
    fn terminal_without_outcome_is_explicitly_unavailable() {
        for summary in ["finished", "stopped", "running"] {
            let (bytes, _) = encode_heal_status_response(summary, Vec::new(), HealStatusResponseContext::default())
                .expect("status without canonical outcome");
            let payload: serde_json::Value = serde_json::from_slice(&bytes).expect("status JSON");
            assert!(payload.get("outcome").is_none(), "missing counters cannot become zero counters");
            if summary == "running" {
                assert!(payload.get("outcomeStatus").is_none());
            } else {
                assert_eq!(payload["outcomeStatus"], "unavailable");
            }
        }
        let mut outcome = super::super::outcome::HealTaskOutcome::default();
        outcome.finish(None);
        let (bytes, _) = encode_heal_status_response(
            "finished",
            Vec::new(),
            HealStatusResponseContext {
                outcome: Some(&outcome),
                ..Default::default()
            },
        )
        .expect("known terminal outcome");
        let payload: serde_json::Value = serde_json::from_slice(&bytes).expect("known status JSON");
        assert!(payload.get("outcomeStatus").is_none());
        assert_eq!(payload["outcome"]["execution"]["state"], "completed");
    }

    #[test]
    fn coordinator_distinguishes_cancellation_from_a_failure_with_the_same_message() {
        for (status, cancelled) in [
            (HealTaskStatus::Cancelled, true),
            (HealTaskStatus::Timeout, false),
            (
                HealTaskStatus::Failed {
                    error: "heal task cancelled".into(),
                },
                false,
            ),
        ] {
            let report = HealTaskReport {
                status,
                options: None,
                outcome: None,
                result_items: Vec::new(),
                result_items_truncated: false,
                progress: None,
                next_seq: 0,
                min_seq: 0,
            };
            let response = HealChannelProcessor::query_report_response("task".into(), Ok(report)).expect("encode typed status");
            let payload: serde_json::Value = serde_json::from_slice(&response.data.expect("task payload")).expect("status JSON");
            assert_eq!(payload["summary"], "stopped");
            assert_eq!(payload.get("cancelled").is_some(), cancelled);
        }
    }

    #[test]
    fn oversized_status_items_are_truncated_before_transport() {
        let items = vec![HealResultItem {
            detail: "x".repeat(MAX_HEAL_STATUS_PAYLOAD_SIZE + 1),
            ..Default::default()
        }];

        let (data, detail) = encode_heal_status_response("running", items, HealStatusResponseContext::default()).unwrap();

        assert!(data.len() <= MAX_HEAL_STATUS_PAYLOAD_SIZE);
        let payload: serde_json::Value = serde_json::from_slice(&data).unwrap();
        assert_eq!(payload["truncated"], true);
        assert!(payload["items"].as_array().unwrap().is_empty());
        assert_eq!(detail.as_deref(), Some("heal result items were truncated"));
    }

    #[test]
    fn outcome_v3_fixture_matches_canonical_owner_and_preserves_legacy_terminals() {
        use crate::heal::outcome::*;
        let cases: serde_json::Value = serde_json::from_str(include_str!("../../../madmin/tests/fixtures/heal-outcome-v3.json"))
            .expect("shared client fixtures");
        for case in cases.as_array().expect("fixture cases") {
            if case.get("remoteResponse").is_some() {
                continue;
            }
            let mut outcome = HealTaskOutcome::default();
            let name = case["name"].as_str().expect("case name");
            if matches!(name, "unknown" | "completed_with_errors") {
                let disposition = if name == "unknown" {
                    HealObjectDisposition::Unknown
                } else {
                    outcome.attempt_failed();
                    HealObjectDisposition::Failed(HealFailureClass::RetryExhausted)
                };
                outcome.record(HealObjectOutcome {
                    deep_check_observed: false,
                    quorum_selected_data_dir: None,
                    identity: HealObjectIdentity {
                        kind: HealObjectKind::Object,
                        bucket: "bucket".into(),
                        object: "object".into(),
                        version_id: None,
                        bucket_incarnation_id: None,
                        pool_index: None,
                        set_index: None,
                    },
                    disposition,
                    detail: None,
                });
            }
            let abort = match name {
                "cancelled" => Some(HealAbortReason::Cancelled),
                "deadline" => Some(HealAbortReason::Deadline),
                "untraversable" => Some(HealAbortReason::Untraversable),
                _ => None,
            };
            outcome.finish(abort);
            let expected = &case["response"];
            let initial_detail = abort.map(|reason| {
                match reason {
                    HealAbortReason::Cancelled => "heal task cancelled",
                    HealAbortReason::Deadline => "heal task timed out",
                    HealAbortReason::Untraversable => "heal listing is untraversable",
                }
                .to_string()
            });
            let (bytes, detail) = encode_heal_status_response(
                if abort.is_some() { "stopped" } else { "finished" },
                Vec::new(),
                HealStatusResponseContext {
                    detail: initial_detail,
                    truncated: true,
                    sequence: (9, 4),
                    outcome: Some(&outcome),
                    ..Default::default()
                },
            )
            .expect("canonical owner encoding");
            let decoded: serde_json::Value = serde_json::from_slice(&bytes).expect("wire payload");
            assert_eq!(decoded["summary"], expected["summary"], "{name}");
            assert_eq!(detail.unwrap_or_default(), expected["detail"].as_str().expect("detail"), "{name}");
            assert_eq!(decoded["outcome"], expected["outcome"], "{name}");
            assert_eq!((decoded["next_seq"].as_u64(), decoded["min_seq"].as_u64()), (Some(9), Some(4)));
            assert!(decoded["outcome"].get("retainedObjectBytes").is_none());
            assert!(decoded["outcome"].get("untraversable").is_none());
        }
    }

    #[test]
    fn outcome_v3_abort_cannot_be_hidden_by_a_finished_status() {
        use crate::heal::outcome::{HealAbortReason, HealTaskOutcome};
        for reason in [
            HealAbortReason::Cancelled,
            HealAbortReason::Deadline,
            HealAbortReason::Untraversable,
        ] {
            let mut outcome = HealTaskOutcome::default();
            outcome.finish(Some(reason));
            let (data, detail) = encode_heal_status_response(
                "finished",
                Vec::new(),
                HealStatusResponseContext {
                    outcome: Some(&outcome),
                    ..Default::default()
                },
            )
            .expect("canonical abort adapter");
            let json: serde_json::Value = serde_json::from_slice(&data).expect("public state");
            assert_eq!(json["summary"], "stopped");
            assert_eq!(json["outcome"]["execution"]["state"], "aborted");
            assert!(detail.is_some());
        }
    }

    #[test]
    fn outcome_v3_payload_bound_keeps_cumulative_outcome_and_cursors() {
        use crate::heal::outcome::*;
        let mut outcome = HealTaskOutcome::default();
        outcome.start();
        for index in 0..256 {
            outcome.record(HealObjectOutcome {
                deep_check_observed: false,
                quorum_selected_data_dir: None,
                identity: HealObjectIdentity {
                    kind: HealObjectKind::Object,
                    bucket: "bucket".into(),
                    object: format!("object-{index}"),
                    version_id: None,
                    bucket_incarnation_id: None,
                    pool_index: None,
                    set_index: None,
                },
                disposition: HealObjectDisposition::Unknown,
                detail: Some("\"".repeat(1024)),
            });
        }
        let retained = outcome.objects.len();
        let items = vec![
            HealResultItem::default(),
            HealResultItem {
                detail: "x".repeat(MAX_HEAL_STATUS_PAYLOAD_SIZE + 1),
                ..Default::default()
            },
        ];
        let (bytes, detail) = encode_heal_status_response(
            "running",
            items,
            HealStatusResponseContext {
                sequence: (9, 4),
                outcome: Some(&outcome),
                ..Default::default()
            },
        )
        .expect("bounded status with cumulative outcome");
        assert!(bytes.len() <= MAX_HEAL_STATUS_PAYLOAD_SIZE);
        let wire: serde_json::Value = serde_json::from_slice(&bytes).expect("bounded payload");
        assert_eq!(wire["items"].as_array().expect("items").len(), 1);
        assert_eq!(wire["truncated"], true);
        assert_eq!((wire["next_seq"].as_u64(), wire["min_seq"].as_u64()), (Some(9), Some(4)));
        assert_eq!(wire["outcome"]["counters"]["processed"], 256);
        assert_eq!(wire["outcome"]["counters"]["healed"], 0);
        assert_eq!(wire["outcome"]["objects"].as_array().expect("outcome window").len(), retained);
        assert!(retained < 256 && outcome.objects_truncated);
        assert_eq!(detail.as_deref(), Some("heal result items were truncated"));
    }

    #[test]
    fn admission_response_preserves_all_admission_outcomes() {
        let cases = [
            (HealAdmissionResult::Accepted, true, None, "admission=accepted,reason=none"),
            (HealAdmissionResult::Merged, true, None, "admission=merged,reason=none"),
            (
                HealAdmissionResult::Full,
                false,
                Some("Heal request queue is full"),
                "admission=full,reason=none",
            ),
            (
                HealAdmissionResult::Dropped(HealAdmissionDropReason::PolicyDropped),
                false,
                Some("Heal request dropped: policy_dropped"),
                "admission=dropped,reason=policy_dropped",
            ),
        ];

        for (admission, success, error, data) in cases {
            let response = admission_response("request-id".to_string(), admission);

            assert_eq!(response.request_id, "request-id");
            assert_eq!(response.success, success);
            assert_eq!(response.error.as_deref(), error);
            assert_eq!(response.data.as_deref(), Some(data.as_bytes()));
        }
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_bucket() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: None,
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: None,
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::Normal,
            scan_mode: None,
            remove_corrupted: None,
            recreate_missing: None,
            update_parity: None,
            recursive: None,
            dry_run: None,
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: false,
            source: HealRequestSource::Internal,
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();
        assert_eq!(heal_request.id, "test-id");
        assert!(matches!(heal_request.heal_type, HealType::Bucket { .. }));
        assert_eq!(heal_request.priority, HealPriority::Normal);
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_cluster() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: String::new(),
            object_prefix: None,
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: None,
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::High,
            scan_mode: Some(HealScanMode::Normal),
            remove_corrupted: Some(false),
            recreate_missing: Some(true),
            update_parity: Some(true),
            recursive: Some(true),
            dry_run: Some(false),
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: false,
            source: HealRequestSource::Admin,
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();

        assert!(matches!(heal_request.heal_type, HealType::Cluster));
        assert!(heal_request.options.recursive);
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_object() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: Some("test-object".to_string()),
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: None,
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::High,
            scan_mode: Some(HealScanMode::Deep),
            remove_corrupted: Some(true),
            recreate_missing: Some(true),
            update_parity: Some(true),
            recursive: Some(false),
            dry_run: Some(false),
            no_lock: Some(true),
            timeout_seconds: Some(300),
            pool_index: Some(0),
            set_index: Some(1),
            force_start: false,
            source: HealRequestSource::Scanner,
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();
        assert!(matches!(heal_request.heal_type, HealType::Object { .. }));
        assert_eq!(heal_request.priority, HealPriority::High);
        assert_eq!(heal_request.source, HealRequestSource::Scanner);
        assert_eq!(heal_request.options.scan_mode, HealScanMode::Deep);
        assert!(heal_request.options.remove_corrupted);
        assert!(heal_request.options.recreate_missing);
        assert!(heal_request.options.no_lock);
    }

    #[tokio::test]
    async fn test_convert_mrf_fallback_preserves_source_bucket_incarnation() {
        let incarnation = uuid::Uuid::new_v4();
        let processor = HealChannelProcessor::new(create_test_heal_manager());
        let request = HealChannelRequest {
            id: "mrf-fallback".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: Some("test-object".to_string()),
            expected_bucket_incarnation_id: Some(incarnation),
            source: HealRequestSource::Mrf,
            ..Default::default()
        };

        let heal_request = processor
            .convert_to_heal_request(request)
            .expect("MRF fallback request converts");

        assert_eq!(heal_request.source, HealRequestSource::Mrf);
        assert_eq!(heal_request.expected_mrf_bucket_incarnation_id, Some(incarnation));
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_admin_cannot_bypass_object_lock() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);
        let channel_request = HealChannelRequest {
            id: "admin-no-lock".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: Some("test-object".to_string()),
            no_lock: Some(true),
            source: HealRequestSource::Admin,
            ..Default::default()
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();
        assert!(!heal_request.options.no_lock, "admin nolock must not become storage lock authority");
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_scanner_defaults_recreate_missing_false() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: Some("test-object".to_string()),
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: None,
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::Low,
            scan_mode: None,
            remove_corrupted: None,
            recreate_missing: None,
            update_parity: None,
            recursive: Some(false),
            dry_run: None,
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: false,
            source: HealRequestSource::Scanner,
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();

        assert!(!heal_request.options.recreate_missing);
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_non_scanner_defaults_recreate_missing_true() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        for source in [
            HealRequestSource::Admin,
            HealRequestSource::AutoHeal,
            HealRequestSource::Internal,
            HealRequestSource::ReadRepair,
        ] {
            let channel_request = HealChannelRequest {
                id: format!("test-id-{source:?}"),
                bucket: "test-bucket".to_string(),
                object_prefix: Some("test-object".to_string()),
                object_version_id: None,
                expected_bucket_incarnation_id: None,
                disk: None,
                heal_endpoints: Vec::new(),
                priority: HealChannelPriority::Normal,
                scan_mode: None,
                remove_corrupted: None,
                recreate_missing: None,
                update_parity: None,
                recursive: Some(false),
                dry_run: None,
                no_lock: None,
                timeout_seconds: None,
                pool_index: None,
                set_index: None,
                force_start: false,
                source,
            };

            let heal_request = processor.convert_to_heal_request(channel_request).unwrap();

            assert!(heal_request.options.recreate_missing);
        }
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_keeps_explicit_recreate_missing() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        for (source, recreate_missing) in [
            (HealRequestSource::Scanner, true),
            (HealRequestSource::Admin, false),
            (HealRequestSource::AutoHeal, false),
            (HealRequestSource::Internal, false),
            (HealRequestSource::ReadRepair, false),
        ] {
            let channel_request = HealChannelRequest {
                id: format!("test-id-{source:?}-{recreate_missing}"),
                bucket: "test-bucket".to_string(),
                object_prefix: Some("test-object".to_string()),
                object_version_id: None,
                expected_bucket_incarnation_id: None,
                disk: None,
                heal_endpoints: Vec::new(),
                priority: HealChannelPriority::Normal,
                scan_mode: None,
                remove_corrupted: None,
                recreate_missing: Some(recreate_missing),
                update_parity: None,
                recursive: Some(false),
                dry_run: None,
                no_lock: None,
                timeout_seconds: None,
                pool_index: None,
                set_index: None,
                force_start: false,
                source,
            };

            let heal_request = processor.convert_to_heal_request(channel_request).unwrap();

            assert_eq!(heal_request.options.recreate_missing, recreate_missing);
        }
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_prefix_when_recursive() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: Some("logs/".to_string()),
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: None,
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::High,
            scan_mode: Some(HealScanMode::Normal),
            remove_corrupted: Some(false),
            recreate_missing: Some(true),
            update_parity: Some(true),
            recursive: Some(true),
            dry_run: Some(false),
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: false,
            source: HealRequestSource::Admin,
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();

        assert!(matches!(
            heal_request.heal_type,
            HealType::Prefix { ref bucket, ref prefix } if bucket == "test-bucket" && prefix == "logs/"
        ));
        assert!(heal_request.options.recursive);
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_erasure_set() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: None,
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: Some("pool_0_set_1".to_string()),
            heal_endpoints: vec!["http://node0:9000/drive1".to_string()],
            priority: HealChannelPriority::Critical,
            pool_index: Some(0),
            set_index: Some(1),
            scan_mode: None,
            remove_corrupted: None,
            recreate_missing: None,
            update_parity: None,
            recursive: None,
            dry_run: None,
            no_lock: None,
            timeout_seconds: None,
            force_start: false,
            source: HealRequestSource::AutoHeal,
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();
        assert!(matches!(heal_request.heal_type, HealType::ErasureSet { .. }));
        assert_eq!(heal_request.priority, HealPriority::Urgent);
        assert_eq!(heal_request.heal_endpoints, ["http://node0:9000/drive1"]);
        assert_eq!(heal_request.options.pool_index, Some(0));
        assert_eq!(heal_request.options.set_index, Some(1));
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_invalid_disk_id() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: None,
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: Some("invalid-disk-id".to_string()),
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::Normal,
            scan_mode: None,
            remove_corrupted: None,
            recreate_missing: None,
            update_parity: None,
            recursive: None,
            dry_run: None,
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: false,
            source: HealRequestSource::Internal,
        };

        let result = processor.convert_to_heal_request(channel_request);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_priority_mapping() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let priorities = vec![
            (HealChannelPriority::Low, HealPriority::Low),
            (HealChannelPriority::Normal, HealPriority::Normal),
            (HealChannelPriority::High, HealPriority::High),
            (HealChannelPriority::Critical, HealPriority::Urgent),
        ];

        for (channel_priority, expected_heal_priority) in priorities {
            let channel_request = HealChannelRequest {
                id: "test-id".to_string(),
                bucket: "test-bucket".to_string(),
                object_prefix: None,
                object_version_id: None,
                expected_bucket_incarnation_id: None,
                disk: None,
                heal_endpoints: Vec::new(),
                priority: channel_priority,
                scan_mode: None,
                remove_corrupted: None,
                recreate_missing: None,
                update_parity: None,
                recursive: None,
                dry_run: None,
                no_lock: None,
                timeout_seconds: None,
                pool_index: None,
                set_index: None,
                force_start: false,
                source: HealRequestSource::Internal,
            };

            let heal_request = processor.convert_to_heal_request(channel_request).unwrap();
            assert_eq!(heal_request.priority, expected_heal_priority);
        }
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_force_start() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: None,
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: None,
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::Normal,
            scan_mode: None,
            remove_corrupted: Some(false),
            recreate_missing: Some(false),
            update_parity: Some(false),
            recursive: None,
            dry_run: None,
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: true, // Admission force only; must not override explicit heal options.
            source: HealRequestSource::Internal,
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();
        assert!(heal_request.force_start);
        assert!(!heal_request.options.remove_corrupted);
        assert!(!heal_request.options.recreate_missing);
        assert!(!heal_request.options.update_parity);
    }

    #[tokio::test]
    async fn test_convert_to_heal_request_empty_object_prefix() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let channel_request = HealChannelRequest {
            id: "test-id".to_string(),
            bucket: "test-bucket".to_string(),
            object_prefix: Some("".to_string()), // Empty prefix should be treated as bucket heal
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: None,
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::Normal,
            scan_mode: None,
            remove_corrupted: None,
            recreate_missing: None,
            update_parity: None,
            recursive: None,
            dry_run: None,
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: false,
            source: HealRequestSource::Internal,
        };

        let heal_request = processor.convert_to_heal_request(channel_request).unwrap();
        assert!(matches!(heal_request.heal_type, HealType::Bucket { .. }));
    }

    #[tokio::test]
    async fn test_process_start_request_returns_admission_result() {
        let storage: Arc<dyn HealStorageAPI> = Arc::new(MockStorage);
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(
            storage,
            Some(HealConfig {
                queue_size: 1,
                ..HealConfig::default()
            }),
        ));
        let processor = HealChannelProcessor::new(manager);

        let request = HealChannelRequest {
            id: "admission-id".to_string(),
            bucket: "bucket".to_string(),
            object_prefix: Some("object".to_string()),
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: None,
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::Low,
            scan_mode: Some(HealScanMode::Normal),
            remove_corrupted: None,
            recreate_missing: None,
            update_parity: None,
            recursive: None,
            dry_run: None,
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: false,
            source: HealRequestSource::Internal,
        };

        let (tx, rx) = oneshot::channel();
        processor
            .process_start_request(request.clone(), StartMode::Canonical, tx)
            .await
            .expect("first admission should succeed");
        let first = rx
            .await
            .expect("oneshot should resolve")
            .expect("admission should be returned");
        assert_eq!(first.result, HealAdmissionResult::Accepted);
        assert_eq!(first.task_id, "admission-id");

        let mut duplicate = request;
        duplicate.id = "duplicate-id".to_string();
        let (tx, rx) = oneshot::channel();
        processor
            .process_start_request(duplicate, StartMode::Canonical, tx)
            .await
            .expect("duplicate admission should succeed");
        let merged = rx
            .await
            .expect("oneshot should resolve")
            .expect("admission should be returned");
        assert_eq!(merged.result, HealAdmissionResult::Merged);
        assert_eq!(merged.task_id, "admission-id");
    }

    #[tokio::test]
    async fn test_legacy_start_preserves_duplicate_alias_and_submitted_response_id() {
        let manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(manager.clone());
        let request = HealChannelRequest {
            id: "legacy-original-id".to_string(),
            bucket: "bucket".to_string(),
            object_prefix: Some("object".to_string()),
            priority: HealChannelPriority::Low,
            source: HealRequestSource::Admin,
            ..Default::default()
        };
        let mut responses = rustfs_heal_contracts::heal_channel::subscribe_heal_responses();

        let (tx, rx) = oneshot::channel();
        processor
            .process_command(HealChannelCommand::Start {
                request: request.clone(),
                response_tx: tx,
            })
            .await
            .expect("legacy start should be processed");
        assert_eq!(
            rx.await
                .expect("legacy response should arrive")
                .expect("legacy start should succeed"),
            HealAdmissionResult::Accepted
        );

        let mut duplicate = request;
        duplicate.id = "legacy-duplicate-id".to_string();
        let (tx, rx) = oneshot::channel();
        processor
            .process_command(HealChannelCommand::Start {
                request: duplicate,
                response_tx: tx,
            })
            .await
            .expect("legacy duplicate should be processed");
        assert_eq!(
            rx.await
                .expect("legacy duplicate response should arrive")
                .expect("legacy duplicate should succeed"),
            HealAdmissionResult::Merged
        );

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let response = responses.recv().await.expect("legacy broadcast should stay open");
                if response.request_id == "legacy-duplicate-id" {
                    break;
                }
            }
        })
        .await
        .expect("legacy broadcast must retain the submitted request id");
        assert_eq!(
            manager
                .get_task_status_for_path("bucket/object", "legacy-duplicate-id")
                .await
                .expect("legacy alias should resolve"),
            HealTaskStatus::Pending
        );
        manager
            .cancel_task("legacy-duplicate-id")
            .await
            .expect("legacy alias should cancel the canonical task");
    }

    #[tokio::test]
    async fn test_public_legacy_start_processes_commands_with_receipt_channel_closed() {
        let manager = create_test_heal_manager();
        let mut processor = HealChannelProcessor::new(manager);
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let processor_task = tokio::spawn(async move { processor.start(command_rx).await });
        let (response_tx, response_rx) = oneshot::channel();
        command_tx
            .send(HealChannelCommand::Start {
                request: HealChannelRequest {
                    id: "legacy-start-loop-id".to_string(),
                    bucket: "bucket".to_string(),
                    object_prefix: Some("object".to_string()),
                    source: HealRequestSource::Admin,
                    ..Default::default()
                },
                response_tx,
            })
            .expect("legacy command should send");

        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), response_rx)
                .await
                .expect("legacy processor should not starve")
                .expect("legacy response should arrive")
                .expect("legacy start should succeed"),
            HealAdmissionResult::Accepted
        );
        drop(command_tx);
        tokio::time::timeout(Duration::from_secs(1), processor_task)
            .await
            .expect("legacy processor should stop when command channel closes")
            .expect("legacy processor task should join")
            .expect("legacy processor should stop cleanly");
    }

    #[tokio::test]
    async fn test_receipt_channel_returns_canonical_id_end_to_end() {
        let manager = create_test_heal_manager();
        let mut processor = HealChannelProcessor::new(manager);
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let (receipt_tx, receipt_rx) = mpsc::unbounded_channel();
        let processor_task = tokio::spawn(async move { processor.start_with_receipts(command_rx, receipt_rx).await });
        let request = HealChannelRequest {
            id: "receipt-original-id".to_string(),
            bucket: "bucket".to_string(),
            object_prefix: Some("object".to_string()),
            source: HealRequestSource::Admin,
            ..Default::default()
        };

        let (response_tx, response_rx) = oneshot::channel();
        receipt_tx
            .send(HealReceiptCommand {
                request: request.clone(),
                response_tx,
            })
            .expect("receipt command should send");
        let accepted = tokio::time::timeout(Duration::from_secs(1), response_rx)
            .await
            .expect("receipt processor should not starve")
            .expect("receipt response should arrive")
            .expect("receipt start should succeed");
        assert_eq!(accepted.result, HealAdmissionResult::Accepted);
        assert_eq!(accepted.task_id, "receipt-original-id");

        let mut duplicate = request;
        duplicate.id = "receipt-duplicate-id".to_string();
        let (response_tx, response_rx) = oneshot::channel();
        receipt_tx
            .send(HealReceiptCommand {
                request: duplicate,
                response_tx,
            })
            .expect("duplicate receipt command should send");
        let merged = tokio::time::timeout(Duration::from_secs(1), response_rx)
            .await
            .expect("duplicate receipt should not starve")
            .expect("duplicate receipt response should arrive")
            .expect("duplicate receipt should succeed");
        assert_eq!(merged.result, HealAdmissionResult::Merged);
        assert_eq!(merged.task_id, "receipt-original-id");

        drop(receipt_tx);
        drop(command_tx);
        tokio::time::timeout(Duration::from_secs(1), processor_task)
            .await
            .expect("receipt processor should stop when channels close")
            .expect("receipt processor task should join")
            .expect("receipt processor should stop cleanly");
    }

    #[tokio::test]
    async fn heal_empty_request_ids_keep_scanner_objects_independent() {
        let manager = create_test_heal_manager();
        let mut processor = HealChannelProcessor::new(manager.clone());
        let request = HealChannelRequest {
            bucket: "scanner-bucket".to_string(),
            object_prefix: Some("first".to_string()),
            source: HealRequestSource::Scanner,
            priority: HealChannelPriority::Normal,
            ..Default::default()
        };
        let mut other = request.clone();
        other.object_prefix = Some("second".to_string());
        let (first, second) =
            tokio::join!(processor.execute_start_request(request.clone()), processor.execute_start_request(other),);
        let first = first.expect("first scanner object should be admitted");
        let second = second.expect("second scanner object should be admitted");
        assert_eq!(first.result, HealAdmissionResult::Accepted);
        assert_eq!(second.result, HealAdmissionResult::Accepted);
        assert!(!first.task_id.is_empty());
        assert!(!second.task_id.is_empty());
        assert_ne!(first.task_id, second.task_id);
        let mut published_ids = std::collections::HashSet::new();
        for _ in 0..2 {
            let response = processor
                .response_receiver
                .try_recv()
                .expect("admission should publish its response");
            assert!(response.success);
            published_ids.insert(response.request_id);
        }
        assert_eq!(
            published_ids,
            std::collections::HashSet::from([first.task_id.clone(), second.task_id.clone()])
        );

        let merged = processor
            .execute_start_request(request.clone())
            .await
            .expect("a repeated object should retain its canonical owner");
        assert_eq!(merged.result, HealAdmissionResult::Merged);
        assert_eq!(merged.task_id, first.task_id);
        let mut conflict = request;
        conflict.id = first.task_id.clone();
        conflict.object_prefix = Some("conflicting-object".to_string());
        let conflict = processor
            .execute_start_request(conflict)
            .await
            .expect("conflicting ID should get a receipt");
        assert_eq!(conflict.result, HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning));
        assert_eq!(conflict.task_id, first.task_id);
        for id in [&first.task_id, &second.task_id] {
            let status = processor
                .execute_query_request(String::new(), id.clone())
                .await
                .expect("generated token should be queryable");
            assert!(status.success);
            assert_eq!(status.request_id, *id);
        }
        let cancelled = processor
            .execute_cancel_request(String::new(), first.task_id.clone())
            .await
            .expect("generated token should cancel its own request");
        assert!(cancelled.success);
        assert!(matches!(manager.get_task_status(&first.task_id).await, Err(Error::TaskNotFound { .. })));
        assert_eq!(
            manager
                .get_task_status(&second.task_id)
                .await
                .expect("other object must retain its queued owner"),
            HealTaskStatus::Pending
        );
    }

    #[tokio::test]
    async fn heal_empty_request_ids_legacy_response_matches_admitted_task() {
        let manager = create_test_heal_manager();
        let mut processor = HealChannelProcessor::new(manager.clone());
        let (tx, rx) = oneshot::channel();
        processor
            .process_command(HealChannelCommand::Start {
                request: HealChannelRequest {
                    bucket: "bucket".to_string(),
                    object_prefix: Some("object".to_string()),
                    source: HealRequestSource::Scanner,
                    ..Default::default()
                },
                response_tx: tx,
            })
            .await
            .expect("legacy start should be processed");
        assert_eq!(
            rx.await.expect("start response should arrive").expect("start should succeed"),
            HealAdmissionResult::Accepted
        );
        let response = processor
            .response_receiver
            .try_recv()
            .expect("legacy response should be published");
        assert!(response.success);
        assert!(!response.request_id.is_empty());
        assert_eq!(
            manager
                .get_task_status_for_path("bucket/object", &response.request_id)
                .await
                .expect("published ID must resolve to the admitted object"),
            HealTaskStatus::Pending
        );
    }

    #[tokio::test]
    async fn heal_empty_request_ids_are_normalized_at_manager_admission() {
        let manager = create_test_heal_manager();
        let mut first = HealRequest::object("bucket".to_string(), "first".to_string(), None);
        first.id.clear();
        let mut second = HealRequest::object("bucket".to_string(), "second".to_string(), None);
        second.id.clear();
        let (first, second) = tokio::join!(
            manager.submit_heal_request_with_receipt(first),
            manager.submit_heal_request_with_receipt(second),
        );
        let first = first.expect("first direct request should be admitted");
        let second = second.expect("second direct request should be admitted");
        assert_eq!(first.result, HealAdmissionResult::Accepted);
        assert_eq!(second.result, HealAdmissionResult::Accepted);
        assert!(!first.task_id.is_empty());
        assert!(!second.task_id.is_empty());
        assert_ne!(first.task_id, second.task_id);
        for id in [&first.task_id, &second.task_id] {
            assert_eq!(
                manager
                    .get_task_status(id)
                    .await
                    .expect("canonical owner should be queryable"),
                HealTaskStatus::Pending
            );
        }
    }

    #[tokio::test]
    async fn direct_control_execution_preserves_target_dedup_and_token_ownership() {
        let manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(manager);
        let original_id = uuid::Uuid::new_v4().to_string();
        let request = HealChannelRequest {
            id: original_id.clone(),
            bucket: "bucket-a".to_string(),
            object_prefix: Some("object".to_string()),
            priority: HealChannelPriority::High,
            source: HealRequestSource::Admin,
            ..Default::default()
        };

        let accepted = processor
            .execute_start_request(request.clone())
            .await
            .expect("first direct start should be admitted");
        assert_eq!(accepted.result, HealAdmissionResult::Accepted);
        assert_eq!(accepted.task_id, original_id);

        let mut duplicate = request;
        duplicate.id = uuid::Uuid::new_v4().to_string();
        let merged = processor
            .execute_start_request(duplicate)
            .await
            .expect("duplicate direct start should merge");
        assert_eq!(merged.result, HealAdmissionResult::Merged);
        assert_eq!(merged.task_id, accepted.task_id);

        let other = processor
            .execute_start_request(HealChannelRequest {
                id: uuid::Uuid::new_v4().to_string(),
                bucket: "bucket-b".to_string(),
                object_prefix: Some("object".to_string()),
                priority: HealChannelPriority::High,
                source: HealRequestSource::Admin,
                ..Default::default()
            })
            .await
            .expect("different target should be admitted independently");
        assert_eq!(other.result, HealAdmissionResult::Accepted);
        assert_ne!(other.task_id, accepted.task_id);

        let status = processor
            .execute_query_request(String::new(), accepted.task_id.clone())
            .await
            .expect("canonical token should be queryable");
        assert!(status.success);
        let cancelled = processor
            .execute_cancel_request(String::new(), accepted.task_id.clone())
            .await
            .expect("canonical token should be cancellable");
        assert!(cancelled.success);
        let stopped = processor
            .execute_query_request(String::new(), accepted.task_id)
            .await
            .expect("cancelled task status should remain queryable");
        assert!(stopped.success);
        assert_eq!(stopped.error.as_deref(), Some("heal task not found or expired"));
        let status: serde_json::Value = serde_json::from_slice(stopped.data.as_deref().unwrap()).unwrap();
        assert_eq!(status["summary"], "notFound");
    }

    #[tokio::test]
    async fn test_process_start_request_returns_error_on_invalid_request() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);

        let request = HealChannelRequest {
            id: "invalid-id".to_string(),
            bucket: "bucket".to_string(),
            object_prefix: None,
            object_version_id: None,
            expected_bucket_incarnation_id: None,
            disk: Some("invalid".to_string()),
            heal_endpoints: Vec::new(),
            priority: HealChannelPriority::Normal,
            scan_mode: None,
            remove_corrupted: None,
            recreate_missing: None,
            update_parity: None,
            recursive: None,
            dry_run: None,
            no_lock: None,
            timeout_seconds: None,
            pool_index: None,
            set_index: None,
            force_start: false,
            source: HealRequestSource::Internal,
        };

        let (tx, rx) = oneshot::channel();
        processor
            .process_start_request(request, StartMode::Canonical, tx)
            .await
            .expect("processor should surface invalid request through response channel");
        assert!(rx.await.expect("oneshot should resolve").is_err());
    }

    #[tokio::test]
    async fn test_process_query_request_reports_not_found_when_task_is_unknown() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);
        let (tx, rx) = oneshot::channel();

        processor
            .process_query_request("bucket".to_string(), "completed-token".to_string(), None, tx)
            .await
            .expect("query should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("query response should be returned");
        assert!(response.success);
        assert_eq!(response.request_id, "completed-token");
        assert_eq!(response.error.as_deref(), Some("heal task not found or expired"));
        let payload: serde_json::Value =
            serde_json::from_slice(response.data.as_deref().expect("status payload should be present"))
                .expect("status payload should be json");
        assert_eq!(payload["summary"], "notFound");
        assert_eq!(payload["items"].as_array().expect("items should be an array").len(), 0);
    }

    #[tokio::test]
    async fn test_process_query_request_reports_displaced_terminal_detail() {
        let heal_manager = Arc::new(HealManager::new_without_root_recovery_for_test(
            Arc::new(MockStorage),
            Some(HealConfig {
                queue_size: 1,
                ..HealConfig::default()
            }),
        ));
        let mut displaced = HealRequest::new(
            HealType::Bucket {
                bucket: "displaced-channel".to_string(),
            },
            HealOptions::default(),
            HealPriority::Low,
        );
        displaced.id = "displaced-channel-task".to_string();
        let displaced_id = displaced.id.clone();
        heal_manager
            .submit_heal_request(displaced)
            .await
            .expect("initial channel task should queue");
        heal_manager
            .submit_heal_request(HealRequest::new(
                HealType::Bucket {
                    bucket: "successor-channel".to_string(),
                },
                HealOptions::default(),
                HealPriority::High,
            ))
            .await
            .expect("successor channel task should displace the initial task");

        let processor = HealChannelProcessor::new(heal_manager);
        let (tx, rx) = oneshot::channel();
        processor
            .process_query_request("displaced-channel".to_string(), displaced_id, None, tx)
            .await
            .expect("displaced query should process");
        let response = rx
            .await
            .expect("query response should be returned")
            .expect("displaced query should remain successful");
        let payload: serde_json::Value = serde_json::from_slice(response.data.as_deref().expect("status payload should exist"))
            .expect("status payload should be json");
        assert_eq!(payload["summary"], "stopped");
        assert!(
            response
                .error
                .as_deref()
                .is_some_and(|detail| detail.contains("reason=displaced"))
        );
    }

    #[tokio::test]
    async fn test_process_query_request_reports_running_for_queued_task() {
        let heal_manager = create_test_heal_manager();
        let request = HealRequest::new(
            HealType::Bucket {
                bucket: "bucket".to_string(),
            },
            HealOptions {
                scan_mode: HealScanMode::Deep,
                remove_corrupted: true,
                recreate_missing: false,
                update_parity: false,
                recursive: true,
                dry_run: true,
                pool_index: Some(1),
                set_index: Some(2),
                ..Default::default()
            },
            HealPriority::High,
        );
        let task_id = request.id.clone();
        assert_eq!(
            heal_manager
                .submit_heal_request(request)
                .await
                .expect("request should be accepted"),
            HealAdmissionResult::Accepted
        );

        let processor = HealChannelProcessor::new(heal_manager);
        let (tx, rx) = oneshot::channel();

        processor
            .process_query_request("bucket".to_string(), task_id.clone(), None, tx)
            .await
            .expect("query should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("query response should be returned");
        assert!(response.success);
        assert_eq!(response.request_id, task_id);
        let payload: serde_json::Value =
            serde_json::from_slice(response.data.as_deref().expect("status payload should be present"))
                .expect("status payload should be json");
        assert_eq!(payload["summary"], "running");
        assert_eq!(payload["items"].as_array().expect("items should be an array").len(), 0);
        assert_eq!(payload["settings"]["scanMode"], 2);
        assert_eq!(payload["settings"]["dryRun"], true);
        assert_eq!(payload["settings"]["remove"], true);
        assert_eq!(payload["settings"]["recreate"], false);
        assert_eq!(payload["settings"]["updateParity"], false);
        assert_eq!(payload["settings"]["recursive"], true);
        assert_eq!(payload["settings"]["pool"], 1);
        assert_eq!(payload["settings"]["set"], 2);
    }

    #[tokio::test]
    async fn test_process_query_request_rejects_wrong_token_for_active_path() {
        let heal_manager = create_test_heal_manager();
        let request = HealRequest::bucket("bucket".to_string());
        assert_eq!(
            heal_manager
                .submit_heal_request(request)
                .await
                .expect("request should be accepted"),
            HealAdmissionResult::Accepted
        );

        let processor = HealChannelProcessor::new(heal_manager);
        let (tx, rx) = oneshot::channel();

        processor
            .process_query_request("bucket".to_string(), "wrong-token".to_string(), None, tx)
            .await
            .expect("query should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("query response should be returned");
        assert!(!response.success);
        assert_eq!(response.request_id, "wrong-token");
        assert_eq!(response.error.as_deref(), Some("invalid heal client token"));
    }

    #[tokio::test]
    async fn test_process_query_request_empty_path_ignores_unrelated_tasks() {
        let heal_manager = create_test_heal_manager();
        heal_manager
            .submit_heal_request(HealRequest::bucket("bucket".to_string()))
            .await
            .expect("request should be accepted");

        let processor = HealChannelProcessor::new(heal_manager);
        let (tx, rx) = oneshot::channel();

        processor
            .process_query_request(String::new(), "wrong-token".to_string(), None, tx)
            .await
            .expect("query should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("query response should be returned");
        assert!(response.success);
        let payload: serde_json::Value =
            serde_json::from_slice(response.data.as_deref().expect("status payload should be present"))
                .expect("status payload should be json");
        assert_eq!(payload["summary"], "notFound");
        assert_eq!(payload["items"].as_array().expect("items should be an array").len(), 0);
    }

    #[tokio::test]
    async fn test_process_query_request_empty_path_uses_client_token_directly() {
        let heal_manager = create_test_heal_manager();
        let request = HealRequest::new(
            HealType::ErasureSet {
                buckets: vec![],
                set_disk_id: "pool_0_set_1".to_string(),
            },
            HealOptions::default(),
            HealPriority::High,
        );
        let task_id = request.id.clone();
        heal_manager
            .submit_heal_request(request)
            .await
            .expect("request should be accepted");

        let processor = HealChannelProcessor::new(heal_manager);
        let (tx, rx) = oneshot::channel();

        processor
            .process_query_request(String::new(), task_id.clone(), None, tx)
            .await
            .expect("query should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("query response should be returned");
        assert!(response.success);
        assert_eq!(response.request_id, task_id);
        assert!(response.error.is_none());
        let payload: serde_json::Value =
            serde_json::from_slice(response.data.as_deref().expect("status payload should be present"))
                .expect("status payload should be json");
        assert_eq!(payload["summary"], "running");
        assert_eq!(payload["items"].as_array().expect("items should be an array").len(), 0);
    }

    #[tokio::test]
    async fn test_process_cancel_request_cancels_queued_task_by_token() {
        let heal_manager = create_test_heal_manager();
        let request = HealRequest::bucket("bucket".to_string());
        let task_id = request.id.clone();
        heal_manager
            .submit_heal_request(request)
            .await
            .expect("request should be accepted");

        let processor = HealChannelProcessor::new(heal_manager.clone());
        let (tx, rx) = oneshot::channel();

        processor
            .process_cancel_request("bucket".to_string(), task_id.clone(), tx)
            .await
            .expect("cancel should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("cancel response should be returned");
        assert!(response.success);
        assert_eq!(response.request_id, task_id);
        assert_eq!(response.data.as_deref(), Some("stopped".as_bytes()));
        assert!(matches!(
            heal_manager.get_task_status(&response.request_id).await,
            Err(crate::Error::TaskNotFound { .. })
        ));
    }

    #[tokio::test]
    async fn test_process_cancel_request_cancels_queued_task_by_path() {
        let heal_manager = create_test_heal_manager();
        let request = HealRequest::bucket("bucket".to_string());
        let task_id = request.id.clone();
        heal_manager
            .submit_heal_request(request)
            .await
            .expect("request should be accepted");

        let processor = HealChannelProcessor::new(heal_manager.clone());
        let (tx, rx) = oneshot::channel();

        processor
            .process_cancel_request("bucket".to_string(), String::new(), tx)
            .await
            .expect("cancel should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("cancel response should be returned");
        assert!(response.success);
        assert_eq!(response.request_id, "bucket");
        assert_eq!(response.data.as_deref(), Some("stopped".as_bytes()));
        assert!(matches!(
            heal_manager.get_task_status(&task_id).await,
            Err(crate::Error::TaskNotFound { .. })
        ));
    }

    #[tokio::test]
    async fn test_process_cancel_request_cancels_cluster_task_for_legacy_root_path() {
        let heal_manager = create_test_heal_manager();
        let cluster_request = HealRequest::new(HealType::Cluster, HealOptions::default(), HealPriority::High);
        let cluster_task_id = cluster_request.id.clone();
        let bucket_request = HealRequest::bucket("bucket".to_string());
        let bucket_task_id = bucket_request.id.clone();
        heal_manager
            .submit_heal_request(cluster_request)
            .await
            .expect("cluster request should be accepted");
        heal_manager
            .submit_heal_request(bucket_request)
            .await
            .expect("bucket request should be accepted");

        let processor = HealChannelProcessor::new(heal_manager.clone());
        let (tx, rx) = oneshot::channel();

        processor
            .process_cancel_request(".".to_string(), String::new(), tx)
            .await
            .expect("cancel should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("cancel response should be returned");
        assert!(response.success);
        assert_eq!(response.request_id, ".");
        assert_eq!(response.data.as_deref(), Some("stopped".as_bytes()));
        assert!(response.error.is_none());
        assert!(matches!(
            heal_manager.get_task_status(&cluster_task_id).await,
            Err(crate::Error::TaskNotFound { .. })
        ));
        assert_eq!(
            heal_manager
                .get_task_status(&bucket_task_id)
                .await
                .expect("bucket request should not match the root path"),
            HealTaskStatus::Pending
        );
    }

    #[tokio::test]
    async fn test_process_cancel_request_treats_unknown_path_as_stopped() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);
        let (tx, rx) = oneshot::channel();

        processor
            .process_cancel_request("missing".to_string(), String::new(), tx)
            .await
            .expect("cancel should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("cancel response should be returned");
        assert!(response.success);
        assert_eq!(response.request_id, "missing");
        assert_eq!(response.data.as_deref(), Some("stopped".as_bytes()));
        assert!(response.error.is_none());
    }

    #[tokio::test]
    async fn test_process_cancel_request_reports_unknown_task() {
        let heal_manager = create_test_heal_manager();
        let processor = HealChannelProcessor::new(heal_manager);
        let (tx, rx) = oneshot::channel();

        processor
            .process_cancel_request("missing".to_string(), "missing-token".to_string(), tx)
            .await
            .expect("cancel should process");

        let response = rx
            .await
            .expect("oneshot should resolve")
            .expect("cancel response should be returned");
        assert!(!response.success);
        assert_eq!(response.request_id, "missing-token");
        assert!(response.error.unwrap_or_default().contains("Heal task not found"));
    }
    #[tokio::test]
    async fn best_effort_processor_admits_cleanup_and_replies_to_fallback() {
        let manager = create_test_heal_manager();
        let mut processor = HealChannelProcessor::new(manager);
        let (_legacy_tx, legacy_rx) = mpsc::unbounded_channel();
        let (_canonical_tx, canonical_rx) = mpsc::unbounded_channel();
        let (background_tx, background_rx) = mpsc::channel(2);
        let stop = CancellationToken::new();
        let worker_stop = stop.clone();
        let worker = tokio::spawn(async move {
            processor
                .start_with_shutdown(legacy_rx, canonical_rx, Some(background_rx), worker_stop)
                .await
        });
        let request = HealChannelRequest {
            id: "cleanup-admission".to_owned(),
            bucket: "bucket".to_owned(),
            object_prefix: Some("object".to_owned()),
            source: HealRequestSource::Internal,
            ..Default::default()
        };
        background_tx
            .try_send(BestEffortHealCommand {
                request: request.clone(),
                response_tx: None,
            })
            .expect("enqueue cleanup");
        let (response_tx, response_rx) = oneshot::channel();
        background_tx
            .try_send(BestEffortHealCommand {
                request: HealChannelRequest {
                    id: "fallback-admission".to_owned(),
                    ..request
                },
                response_tx: Some(response_tx),
            })
            .expect("enqueue fallback");
        let admission = tokio::time::timeout(Duration::from_secs(2), response_rx)
            .await
            .expect("processor responds")
            .expect("admission receipt remains open")
            .expect("manager accepts work");
        assert_eq!(admission, HealAdmissionResult::Merged, "cleanup reached the manager before the duplicate");
        stop.cancel();
        worker.await.expect("processor task exits").expect("processor shuts down");
    }

    async fn stop_after_selected_start(canonical: bool) {
        let manager = create_test_heal_manager();
        let mut processor = HealChannelProcessor::new(manager.clone());
        let (selected_tx, selected_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        processor.command_pause = Some((selected_tx, release_rx));
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let (receipt_tx, receipt_rx) = mpsc::unbounded_channel();
        let stop = CancellationToken::new();
        let worker_stop = stop.clone();
        let worker = tokio::spawn(async move { processor.start_with_shutdown(command_rx, receipt_rx, None, worker_stop).await });
        let request = HealChannelRequest {
            id: "active-shutdown-command".to_string(),
            bucket: "bucket".to_string(),
            object_prefix: Some("active".to_string()),
            source: HealRequestSource::Admin,
            ..Default::default()
        };
        let mut legacy_response = None;
        let mut canonical_response = None;
        if canonical {
            let (response_tx, response_rx) = oneshot::channel();
            receipt_tx.send(HealReceiptCommand { request, response_tx }).unwrap();
            canonical_response = Some(response_rx);
        } else {
            let (response_tx, response_rx) = oneshot::channel();
            command_tx.send(HealChannelCommand::Start { request, response_tx }).unwrap();
            legacy_response = Some(response_rx);
        }
        tokio::time::timeout(Duration::from_secs(1), selected_rx)
            .await
            .unwrap()
            .unwrap();
        let pending = HealChannelRequest {
            id: "queued-shutdown-command".to_string(),
            bucket: "bucket".to_string(),
            object_prefix: Some("pending".to_string()),
            source: HealRequestSource::Admin,
            ..Default::default()
        };
        let (start_tx, start_rx) = oneshot::channel();
        command_tx
            .send(HealChannelCommand::Start {
                request: pending.clone(),
                response_tx: start_tx,
            })
            .unwrap();
        let (query_tx, query_rx) = oneshot::channel();
        command_tx
            .send(HealChannelCommand::Query {
                heal_path: "bucket/active".to_string(),
                client_token: "active-shutdown-command".to_string(),
                since_seq: None,
                response_tx: query_tx,
            })
            .unwrap();
        let (cancel_tx, cancel_rx) = oneshot::channel();
        command_tx
            .send(HealChannelCommand::Cancel {
                heal_path: "bucket/active".to_string(),
                client_token: "active-shutdown-command".to_string(),
                response_tx: cancel_tx,
            })
            .unwrap();
        let (receipt_response_tx, receipt_response_rx) = oneshot::channel();
        receipt_tx
            .send(HealReceiptCommand {
                request: pending,
                response_tx: receipt_response_tx,
            })
            .unwrap();
        stop.cancel();
        tokio::task::yield_now().await;
        assert!(!worker.is_finished(), "stop cannot cancel the selected command");
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Some(response) = legacy_response {
            assert_eq!(response.await.unwrap().unwrap(), HealAdmissionResult::Accepted);
        }
        if let Some(response) = canonical_response {
            let receipt = response.await.unwrap().unwrap();
            assert_eq!(receipt.result, HealAdmissionResult::Accepted);
            assert_eq!(receipt.task_id, "active-shutdown-command");
        }
        let expected = Error::other("Heal channel is stopping").to_string();
        assert_eq!(start_rx.await.unwrap().unwrap_err(), expected);
        assert_eq!(query_rx.await.unwrap().unwrap_err(), expected);
        assert_eq!(cancel_rx.await.unwrap().unwrap_err(), expected);
        assert_eq!(receipt_response_rx.await.unwrap().unwrap_err(), expected);
        assert!(command_tx.is_closed());
        assert!(receipt_tx.is_closed());
        assert_eq!(
            manager
                .get_task_status_for_path("bucket/active", "active-shutdown-command")
                .await
                .unwrap(),
            HealTaskStatus::Pending,
            "queued Cancel must not execute"
        );
        assert!(
            manager
                .get_task_status_for_path("bucket/pending", "queued-shutdown-command")
                .await
                .is_err(),
            "queued starts must not be admitted"
        );
        manager.stop().await.unwrap();
    }

    #[tokio::test]
    async fn owned_channel_stop_finishes_legacy_command_and_rejects_all_queued_variants() {
        stop_after_selected_start(false).await;
    }

    #[tokio::test]
    async fn owned_channel_stop_finishes_receipt_command_and_rejects_all_queued_variants() {
        stop_after_selected_start(true).await;
    }
}
