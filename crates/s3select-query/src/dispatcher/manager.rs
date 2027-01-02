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

use std::{
    future::Future,
    ops::Deref,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        datatypes::{Schema, SchemaRef},
        record_batch::RecordBatch,
    },
    datasource::{
        file_format::{DEFAULT_SCHEMA_INFER_MAX_RECORD, csv::CsvFormat},
        listing::ListingTableUrl,
    },
    error::{DataFusionError, Result as DFResult},
    execution::{RecordBatchStream, SendableRecordBatchStream},
    object_store::ObjectStoreExt as _,
    sql::sqlparser::parser::ParserError,
};
use futures::Stream;
use parking_lot::Mutex;
use rustfs_s3select_api::request::{FileHeaderInfo, JsonType, SelectObjectContentInput};
use rustfs_s3select_api::{
    QueryError, QueryResult, SelectError,
    query::{
        Query,
        ast::{ExtStatement, JsonPathSegment, JsonSource},
        dispatcher::{DispatchedQuery, QueryDispatcher},
        execution::{Output, QueryStateMachine},
        function::FuncMetaManagerRef,
        logical_planner::Plan,
        parser::Parser,
        session::{
            DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES, QueryAdmission, QueryExecutionOwner, QueryExecutionStatus,
            QueryExecutionTracker, SessionCtx, SessionCtxFactory,
        },
    },
};
use std::sync::LazyLock;
use tokio::{
    sync::Semaphore,
    time::{Instant, Sleep, sleep_until, timeout_at},
};

use crate::{
    dispatcher::{
        delimited_table::{DelimitedFormat, DelimitedSelectTable},
        json_document_table::JsonDocumentTable,
        json_lines_schema,
    },
    execution::factory::QueryExecutionFactoryRef,
    instance::{DEFAULT_MAX_CONCURRENT_QUERIES, DEFAULT_QUERY_TIMEOUT_SECS},
    metadata::{MetadataProvider, TableHandleProviderRef, base_table::BaseTableProvider},
    sql::logical::planner::DefaultLogicalPlanner,
    sql::planner::{prepare_s3_select_statement, validate_expanded_projection_width},
};

use super::schema_inference::{PrefixBoundary, infer_csv_schema, read_schema_prefix};

static IGNORE: LazyLock<FileHeaderInfo> = LazyLock::new(|| FileHeaderInfo::IGNORE);
static NONE: LazyLock<FileHeaderInfo> = LazyLock::new(|| FileHeaderInfo::NONE);
static USE: LazyLock<FileHeaderInfo> = LazyLock::new(|| FileHeaderInfo::USE);

#[derive(Clone)]
pub struct SimpleQueryDispatcher {
    input: Arc<SelectObjectContentInput>,
    // client for default tenant
    _default_table_provider: TableHandleProviderRef,
    session_factory: Arc<SessionCtxFactory>,
    // parser
    parser: Arc<dyn Parser + Send + Sync>,
    // get query execution factory
    query_execution_factory: QueryExecutionFactoryRef,
    func_manager: FuncMetaManagerRef,
    memory_limit_bytes: usize,
    query_admission: Arc<Semaphore>,
    query_timeout: Duration,
    query_execution_owner: QueryExecutionOwner,
}

struct QueryPhaseGuard<'a> {
    query_tracker: &'a QueryExecutionTracker,
    query_execution_owner: &'a QueryExecutionOwner,
    armed: bool,
}

impl<'a> QueryPhaseGuard<'a> {
    fn new(query_tracker: &'a QueryExecutionTracker, query_execution_owner: &'a QueryExecutionOwner) -> Self {
        Self {
            query_tracker,
            query_execution_owner,
            armed: true,
        }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for QueryPhaseGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.query_tracker.finish(self.query_execution_owner);
        }
    }
}

#[async_trait]
impl QueryDispatcher for SimpleQueryDispatcher {
    async fn execute_query(&self, query: &Query) -> QueryResult<Output> {
        self.execute_query_inner(query, None).await.map(|(_, output)| output)
    }

    fn try_reserve_query(&self) -> QueryResult<QueryAdmission> {
        let permit = self
            .query_admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| QueryError::from(SelectError::QueryConcurrencyLimit))?;
        Ok(QueryAdmission::new(Arc::new(permit)))
    }

    async fn execute_query_admitted(&self, query: &Query, admission: QueryAdmission) -> QueryResult<Output> {
        self.execute_query_inner(query, Some(admission))
            .await
            .map(|(_, output)| output)
    }

    async fn dispatch_query(&self, query: &Query) -> QueryResult<DispatchedQuery> {
        self.execute_query_inner(query, None).await
    }

    async fn dispatch_query_admitted(&self, query: &Query, admission: QueryAdmission) -> QueryResult<DispatchedQuery> {
        self.execute_query_inner(query, Some(admission)).await
    }

    async fn build_logical_plan(&self, query_state_machine: Arc<QueryStateMachine>) -> QueryResult<Option<Plan>> {
        if !query_state_machine.tracker_matches_session() {
            return Err(QueryError::Cancel);
        }
        let query_tracker = query_state_machine.query_tracker().cloned().ok_or(QueryError::Cancel)?;
        if !query_tracker.claim_planning(&self.query_execution_owner) {
            return Err(self.query_tracker_error(&query_tracker));
        }
        let phase_guard = QueryPhaseGuard::new(&query_tracker, &self.query_execution_owner);
        let logical_plan = self
            .run_with_query_deadline(&query_tracker, async {
                let session = &query_state_machine.session;
                let query = &query_state_machine.query;

                let stmt = match query_state_machine.prepared_statement() {
                    Some(statement) => statement.clone(),
                    None => {
                        let (statement, source) = self
                            .prepare_query_statement_in_worker(query.content(), &query_tracker)
                            .await?;
                        if source_path_requires_expansion(source.path()) {
                            return Err(SelectError::DataSourcePathUnsupported.into());
                        }
                        statement
                    }
                };
                let scheme_provider = self.build_scheme_provider(session, &query_tracker).await?;
                let machine = Arc::clone(&query_state_machine);
                let runtime = tokio::runtime::Handle::current();
                run_planning_worker(&query_tracker, "SQL plan", move || {
                    validate_expanded_projection_width(&stmt, scheme_provider.source_column_count())?;
                    let planner = DefaultLogicalPlanner::new(&scheme_provider);
                    machine.begin_analyze();
                    let plan = runtime.block_on(planner.prepared_statement_to_plan(stmt, &machine.session))?;
                    machine.end_analyze();
                    Ok(plan)
                })
                .await
            })
            .await?;
        if !is_json_document_input(&self.input) {
            query_state_machine.query.input_metrics().reset();
        }
        if !query_tracker.mark_planned(&self.query_execution_owner) {
            drop(logical_plan);
            return Err(self.query_tracker_error(&query_tracker));
        }
        phase_guard.disarm();
        Ok(Some(logical_plan))
    }

    async fn execute_logical_plan(&self, logical_plan: Plan, query_state_machine: Arc<QueryStateMachine>) -> QueryResult<Output> {
        if !query_state_machine.tracker_matches_session() {
            return Err(QueryError::Cancel);
        }
        let query_tracker = query_state_machine.query_tracker().cloned().ok_or(QueryError::Cancel)?;
        if !query_tracker.claim_execution(&self.query_execution_owner) {
            return Err(self.query_tracker_error(&query_tracker));
        }
        let phase_guard = QueryPhaseGuard::new(&query_tracker, &self.query_execution_owner);
        let output = self
            .run_with_query_deadline(&query_tracker, self.start_logical_plan(logical_plan, query_state_machine))
            .await?;

        match output {
            Output::StreamData(stream) => {
                if !query_tracker.mark_running(&self.query_execution_owner) {
                    drop(stream);
                    return Err(self.query_tracker_error(&query_tracker));
                }
                let stream = TrackedRecordBatchStream::new(stream, query_tracker.clone(), self.query_execution_owner.clone());
                phase_guard.disarm();
                Ok(Output::StreamData(Box::pin(stream)))
            }
            Output::Nil(()) => Ok(Output::Nil(())),
        }
    }

    async fn build_query_state_machine(&self, query: Query) -> QueryResult<Arc<QueryStateMachine>> {
        self.build_query_state_machine_inner(query.for_execution(), None).await
    }
}

impl SimpleQueryDispatcher {
    async fn execute_query_inner(&self, query: &Query, admission: Option<QueryAdmission>) -> QueryResult<DispatchedQuery> {
        let query_state_machine = self.build_query_state_machine_inner(query.for_execution(), admission).await?;
        let execution_query = query_state_machine.query.clone();
        let logical_plan = self.build_logical_plan(Arc::clone(&query_state_machine)).await?;
        let Some(logical_plan) = logical_plan else {
            return Ok((execution_query, Output::Nil(())));
        };

        let output = self.execute_logical_plan(logical_plan, query_state_machine).await?;
        Ok((execution_query, output))
    }

    async fn build_query_state_machine_inner(
        &self,
        query: Query,
        admission: Option<QueryAdmission>,
    ) -> QueryResult<Arc<QueryStateMachine>> {
        let query_guard = match admission {
            Some(admission) => {
                let query_guard = admission.into_query_guard().ok_or(QueryError::Cancel)?;
                if !Arc::ptr_eq(query_guard.semaphore(), &self.query_admission) {
                    return Err(QueryError::Cancel);
                }
                query_guard
            }
            None => {
                let permit = self
                    .query_admission
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| QueryError::from(SelectError::QueryConcurrencyLimit))?;
                Arc::new(permit)
            }
        };
        let query_tracker = QueryExecutionTracker::new(
            &self.query_execution_owner,
            query_guard,
            Instant::now() + self.query_timeout,
            self.query_timeout.as_secs(),
        );
        let phase_guard = QueryPhaseGuard::new(&query_tracker, &self.query_execution_owner);
        // Keep parser and analyzer errors in the planning phase. Successful
        // preparation is cached here because the source path configures the
        // object store before schema inference starts.
        let (prepared_statement, source) = match self
            .run_with_query_deadline(&query_tracker, self.prepare_query_statement_in_worker(query.content(), &query_tracker))
            .await
        {
            Ok((statement, source)) => (Some(statement), source),
            Err(_) => (None, JsonSource::default()),
        };
        let session = self
            .run_with_query_deadline(
                &query_tracker,
                self.session_factory
                    .create_session_ctx_for_query_with_source_and_tracker_and_memory_limit(
                        &query,
                        source,
                        query_tracker.clone(),
                        self.memory_limit_bytes,
                    ),
            )
            .await?;
        if !query_tracker.mark_admitted(&self.query_execution_owner) {
            drop(session);
            return Err(self.query_tracker_error(&query_tracker));
        }
        phase_guard.disarm();
        let state_machine = match prepared_statement {
            Some(statement) => QueryStateMachine::begin_tracked_prepared(query, session, query_tracker, statement)?,
            None => QueryStateMachine::begin_tracked(query, session, query_tracker)?,
        };
        Ok(Arc::new(state_machine))
    }

    async fn prepare_query_statement_in_worker(
        &self,
        sql: &str,
        tracker: &QueryExecutionTracker,
    ) -> QueryResult<(ExtStatement, JsonSource)> {
        // Reject before cloning the request into an owned blocking job.
        if sql.len() > crate::sql::parser::MAX_SQL_EXPRESSION_BYTES {
            return Err(ParserError::ParserError("S3 Select expression exceeds 256 KiB".to_owned()).into());
        }
        let dispatcher = self.clone();
        let sql = sql.to_owned();
        run_planning_worker(tracker, "SQL parse", move || dispatcher.prepare_query_statement(&sql)).await
    }

    fn prepare_query_statement(&self, sql: &str) -> QueryResult<(ExtStatement, JsonSource)> {
        let mut statements = self.parser.parse(sql)?;
        if statements.len() > 1 {
            return Err(QueryError::MultiStatement {
                num: statements.len(),
                sql: sql.to_string(),
            });
        }
        let mut statement = statements.pop_front().ok_or_else(|| QueryError::Parser {
            source: ParserError::ParserError("empty SQL expression".to_string()),
        })?;
        let ExtStatement::SqlStatement(sql_statement) = &mut statement;
        let source = prepare_s3_select_statement(sql_statement)?;
        validate_json_source_path_input(&self.input, source.path())?;
        Ok((statement, source))
    }
    async fn run_with_query_deadline<T>(
        &self,
        query_tracker: &QueryExecutionTracker,
        future: impl Future<Output = QueryResult<T>>,
    ) -> QueryResult<T> {
        let deadline = query_tracker.deadline();
        let timeout_error = || {
            SelectError::QueryTimeout {
                seconds: query_tracker.timeout_seconds(),
            }
            .into()
        };
        match query_tracker.status() {
            QueryExecutionStatus::TimedOut => {
                drop(future);
                query_tracker.expire(&self.query_execution_owner);
                return Err(timeout_error());
            }
            QueryExecutionStatus::Finished => return Err(QueryError::Cancel),
            QueryExecutionStatus::Active if Instant::now() >= deadline => {
                drop(future);
                query_tracker.expire(&self.query_execution_owner);
                return Err(timeout_error());
            }
            QueryExecutionStatus::Active => {}
        }

        match timeout_at(deadline, future).await {
            Ok(result) => match query_tracker.status() {
                QueryExecutionStatus::TimedOut => {
                    drop(result);
                    query_tracker.expire(&self.query_execution_owner);
                    Err(timeout_error())
                }
                QueryExecutionStatus::Finished => {
                    drop(result);
                    Err(QueryError::Cancel)
                }
                QueryExecutionStatus::Active if Instant::now() >= deadline => {
                    drop(result);
                    query_tracker.expire(&self.query_execution_owner);
                    Err(timeout_error())
                }
                QueryExecutionStatus::Active => result,
            },
            Err(_) => {
                query_tracker.expire(&self.query_execution_owner);
                Err(timeout_error())
            }
        }
    }

    fn query_tracker_error(&self, query_tracker: &QueryExecutionTracker) -> QueryError {
        if !query_tracker.is_owned_by(&self.query_execution_owner) {
            return QueryError::Cancel;
        }
        match query_tracker.status() {
            QueryExecutionStatus::TimedOut => SelectError::QueryTimeout {
                seconds: query_tracker.timeout_seconds(),
            }
            .into(),
            QueryExecutionStatus::Active if Instant::now() >= query_tracker.deadline() => SelectError::QueryTimeout {
                seconds: query_tracker.timeout_seconds(),
            }
            .into(),
            QueryExecutionStatus::Active | QueryExecutionStatus::Finished => QueryError::Cancel,
        }
    }

    async fn start_logical_plan(&self, logical_plan: Plan, query_state_machine: Arc<QueryStateMachine>) -> QueryResult<Output> {
        let execution = self
            .query_execution_factory
            .create_query_execution(logical_plan, query_state_machine.clone())
            .await?;

        execution.start().await
    }

    async fn build_scheme_provider(
        &self,
        session: &SessionCtx,
        tracker: &QueryExecutionTracker,
    ) -> QueryResult<MetadataProvider> {
        if self.input.request.input_serialization.parquet.is_some() {
            #[cfg(feature = "parquet")]
            {
                let query_guard = tracker.query_guard().ok_or(QueryError::Cancel)?;
                let provider = crate::dispatcher::parquet_table::ParquetSelectTable::try_new(
                    session.inner(),
                    self.input.as_ref(),
                    Some(query_guard),
                )
                .await?;
                let current_session_table_provider = self.build_table_handle_provider()?;
                let metadata_provider =
                    MetadataProvider::new(provider, current_session_table_provider, self.func_manager.clone(), session.clone());

                return Ok(metadata_provider);
            }
            #[cfg(not(feature = "parquet"))]
            {
                let _ = tracker;
                return Err(rustfs_s3select_api::SelectError::InvalidDataSource.into());
            }
        }

        if is_json_document_input(&self.input) {
            let provider = JsonDocumentTable::try_new(session.inner(), &self.input.bucket, &self.input.key).await?;
            let current_session_table_provider = self.build_table_handle_provider()?;
            return Ok(MetadataProvider::new(
                provider,
                current_session_table_provider,
                self.func_manager.clone(),
                session.clone(),
            ));
        }

        let path = format!("s3://{}/{}", self.input.bucket, self.input.key);
        let table_path = ListingTableUrl::parse(path)?;
        let mut csv_format = None;
        let (format, need_rename_volume_name, need_ignore_volume_name) =
            if let Some(csv) = self.input.request.input_serialization.csv.as_ref() {
                let mut need_rename_volume_name = false;
                let mut need_ignore_volume_name = false;
                let mut file_format = CsvFormat::default()
                    .with_schema_infer_max_rec(0)
                    .with_comment(
                        csv.comments
                            .clone()
                            .map(|c| c.as_bytes().first().copied().unwrap_or_default()),
                    )
                    .with_escape(
                        csv.quote_escape_character
                            .clone()
                            .map(|e| e.as_bytes().first().copied().unwrap_or_default()),
                    );
                if let Some(delimiter) = csv.field_delimiter.as_ref()
                    && delimiter.len() == 1
                {
                    file_format = file_format.with_delimiter(delimiter.as_bytes()[0]);
                }
                if let Some(delimiter) = csv.record_delimiter.as_ref()
                    && delimiter.len() == 1
                {
                    file_format = file_format.with_terminator(Some(delimiter.as_bytes()[0]));
                }
                match csv.file_header_info.as_ref() {
                    Some(info) => {
                        if *info == *NONE {
                            file_format = file_format.with_has_header(false);
                            need_rename_volume_name = true;
                        } else if *info == *IGNORE {
                            file_format = file_format.with_has_header(true);
                            need_rename_volume_name = true;
                            need_ignore_volume_name = true;
                        } else if *info == *USE {
                            file_format = file_format.with_has_header(true);
                        } else {
                            return Err(SelectError::InvalidDataSource.into());
                        }
                    }
                    _ => {
                        return Err(SelectError::InvalidDataSource.into());
                    }
                }
                if let Some(quote) = csv.quote_character.as_ref() {
                    file_format = file_format.with_quote(quote.as_bytes().first().copied().unwrap_or_default());
                }
                if csv.allow_quoted_record_delimiter.unwrap_or(false)
                    || rustfs_s3select_api::csv_input_requires_normalization(
                        csv.quote_character.as_deref(),
                        csv.quote_escape_character.as_deref(),
                    )
                {
                    file_format = file_format
                        .with_quote(b'"')
                        .with_escape(csv.allow_quoted_record_delimiter.unwrap_or(false).then_some(b'\\'))
                        .with_delimiter(b',')
                        .with_terminator(Some(b'\n'))
                        .with_comment(None)
                        .with_newlines_in_values(true);
                }
                let options = file_format.options().clone();
                let mut inference_options = options.clone();
                if need_ignore_volume_name {
                    // Infer positional names before ignored header names can be merged.
                    inference_options.has_header = Some(false);
                }
                csv_format = Some(CsvFormat::default().with_options(inference_options));
                (DelimitedFormat::Csv(Box::new(options)), need_rename_volume_name, need_ignore_volume_name)
            } else if self.input.request.input_serialization.json.is_some() {
                (DelimitedFormat::JsonLines, false, false)
            } else {
                return Err(SelectError::InvalidDataSource.into());
            };

        let store = session.inner().runtime_env().object_store(table_path.object_store())?;
        let boundary = csv_format
            .as_ref()
            .map(PrefixBoundary::csv)
            .unwrap_or_else(PrefixBoundary::json_lines);
        let prefix = read_schema_prefix(
            store
                .get(table_path.prefix())
                .await
                .map_err(DataFusionError::from)?
                .into_stream(),
            &session.inner().runtime_env().memory_pool,
            boundary,
        )
        .await?;
        // Account for decoded values, temporary field maps and Arrow schema
        // construction as well as the retained byte prefix.
        prefix
            .reservation
            .try_resize(prefix.bytes.capacity() + prefix.bytes.len().saturating_mul(16))?;
        let resolve_schema = run_planning_worker(tracker, "schema inference", move || {
            let schema = if let Some(format) = csv_format {
                infer_csv_schema(&prefix.bytes, &format)?
            } else {
                Arc::new(
                    json_lines_schema::infer_schema(&prefix.bytes, DEFAULT_SCHEMA_INFER_MAX_RECORD)
                        .map_err(DataFusionError::from)?,
                )
            };
            drop(prefix);
            Ok(schema)
        })
        .await?;
        let schema = if need_rename_volume_name {
            let mut new_fields = Vec::new();
            for (i, field) in resolve_schema.fields().iter().enumerate() {
                let f_name = field.name();
                let mut_field = field.deref().clone();
                if need_ignore_volume_name {
                    let re_name = format!("_{}", i + 1);
                    new_fields.push(mut_field.with_name(re_name));
                } else if f_name.starts_with("column_") {
                    let re_name = f_name.replace("column_", "_");
                    new_fields.push(mut_field.with_name(re_name));
                } else {
                    new_fields.push(mut_field);
                }
            }
            Arc::new(Schema::new(new_fields).with_metadata(resolve_schema.metadata().clone()))
        } else {
            resolve_schema
        };
        let provider =
            DelimitedSelectTable::try_new(session.inner(), table_path.object_store(), &self.input.key, schema, format).await?;
        let current_session_table_provider = self.build_table_handle_provider()?;
        let metadata_provider =
            MetadataProvider::new(provider, current_session_table_provider, self.func_manager.clone(), session.clone());

        Ok(metadata_provider)
    }

    fn build_table_handle_provider(&self) -> QueryResult<TableHandleProviderRef> {
        let current_session_table_provider: Arc<BaseTableProvider> = Arc::new(BaseTableProvider::default());

        Ok(current_session_table_provider)
    }
}

#[cfg(test)]
#[derive(Clone)]
struct PlanningWorkerProbe {
    phase: &'static str,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<Mutex<std::sync::mpsc::Receiver<()>>>,
}

#[cfg(test)]
tokio::task_local! {
    static PLANNING_WORKER_PROBE: PlanningWorkerProbe;
}

/// Admission is acquired before queueing and is owned by the worker, not its
/// JoinHandle. Request cancellation cannot admit replacement CPU work while a
/// detached parser, schema inference or planner is still queued/running.
async fn run_planning_worker<T: Send + 'static>(
    tracker: &QueryExecutionTracker,
    phase: &'static str,
    work: impl FnOnce() -> QueryResult<T> + Send + 'static,
) -> QueryResult<T> {
    let guard = tracker.query_guard().ok_or(QueryError::Cancel)?;
    #[cfg(test)]
    let probe = PLANNING_WORKER_PROBE
        .try_with(|probe| probe.clone())
        .ok()
        .filter(|probe| probe.phase == phase);
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        #[cfg(test)]
        if let Some(probe) = probe {
            probe.entered.notify_one();
            probe
                .release
                .lock()
                .recv_timeout(Duration::from_secs(10))
                .expect("release planning worker");
        }
        work()
    })
    .await
    .map_err(|error| DataFusionError::Execution(format!("S3 Select {phase} worker failed: {error}")))?
}

fn is_json_document_input(input: &SelectObjectContentInput) -> bool {
    input
        .request
        .input_serialization
        .json
        .as_ref()
        .and_then(|json| json.r#type.as_ref())
        .is_some_and(|json_type| *json_type == JsonType::DOCUMENT)
}

fn validate_json_source_path_input(input: &SelectObjectContentInput, source_path: &[JsonPathSegment]) -> QueryResult<()> {
    if source_path.is_empty() {
        return Ok(());
    }
    if input.request.input_serialization.json.is_none() {
        return Err(SelectError::DataSourcePathUnsupported.into());
    }
    if !source_path_requires_expansion(source_path) || is_json_document_input(input) {
        return Ok(());
    }
    Err(SelectError::DataSourcePathUnsupported.into())
}

fn source_path_requires_expansion(source_path: &[JsonPathSegment]) -> bool {
    !source_path
        .strip_prefix(&[JsonPathSegment::ArrayWildcard])
        .unwrap_or(source_path)
        .is_empty()
}

pub struct TrackedRecordBatchStream {
    state: Arc<TrackedRecordBatchState>,
    schema: SchemaRef,
    deadline: Pin<Box<Sleep>>,
    deadline_task: tokio::task::JoinHandle<()>,
    done: bool,
}

struct TrackedRecordBatchState {
    inner: Mutex<Option<SendableRecordBatchStream>>,
    query_tracker: QueryExecutionTracker,
    query_execution_owner: QueryExecutionOwner,
}

impl TrackedRecordBatchState {
    fn finish(&self) {
        self.inner.lock().take();
        self.query_tracker.finish(&self.query_execution_owner);
    }

    fn expire(&self) {
        self.inner.lock().take();
        self.query_tracker.expire(&self.query_execution_owner);
    }
}

impl TrackedRecordBatchStream {
    fn new(
        inner: SendableRecordBatchStream,
        query_tracker: QueryExecutionTracker,
        query_execution_owner: QueryExecutionOwner,
    ) -> Self {
        let schema = inner.schema();
        let deadline = query_tracker.deadline();
        let state = Arc::new(TrackedRecordBatchState {
            inner: Mutex::new(Some(inner)),
            query_tracker,
            query_execution_owner,
        });
        let deadline_state = Arc::clone(&state);
        let deadline_task = tokio::spawn(async move {
            sleep_until(deadline).await;
            deadline_state.expire();
        });
        state.query_tracker.handoff_deadline(&state.query_execution_owner);
        Self {
            state,
            schema,
            deadline: Box::pin(sleep_until(deadline)),
            deadline_task,
            done: false,
        }
    }
}

impl Drop for TrackedRecordBatchStream {
    fn drop(&mut self) {
        self.state.finish();
        self.deadline_task.abort();
    }
}

impl RecordBatchStream for TrackedRecordBatchStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl Stream for TrackedRecordBatchStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.done {
            return Poll::Ready(None);
        }
        let deadline_at = self.state.query_tracker.deadline();
        let timeout_seconds = self.state.query_tracker.timeout_seconds();
        match self.state.query_tracker.status() {
            QueryExecutionStatus::TimedOut => {
                self.done = true;
                self.state.expire();
                self.deadline_task.abort();
                return Poll::Ready(Some(Err(query_timeout_error(timeout_seconds))));
            }
            QueryExecutionStatus::Finished => {
                self.done = true;
                self.state.finish();
                self.deadline_task.abort();
                return Poll::Ready(Some(Err(query_cancelled_error())));
            }
            QueryExecutionStatus::Active => {}
        }
        if self.deadline.as_mut().poll(cx).is_ready() {
            self.done = true;
            self.state.expire();
            self.deadline_task.abort();
            return Poll::Ready(Some(Err(query_timeout_error(timeout_seconds))));
        }
        let mut inner = self.state.inner.lock();
        let poll = match inner.as_mut() {
            Some(inner) => inner.as_mut().poll_next(cx),
            None => Poll::Ready(None),
        };
        let status = self.state.query_tracker.status();
        if status != QueryExecutionStatus::Active || Instant::now() >= deadline_at {
            drop(poll);
            inner.take();
            drop(inner);
            self.done = true;
            match status {
                QueryExecutionStatus::TimedOut | QueryExecutionStatus::Active => {
                    self.state.query_tracker.expire(&self.state.query_execution_owner);
                }
                QueryExecutionStatus::Finished => {
                    self.state.query_tracker.finish(&self.state.query_execution_owner);
                }
            }
            self.deadline_task.abort();
            return Poll::Ready(Some(Err(match status {
                QueryExecutionStatus::TimedOut | QueryExecutionStatus::Active => query_timeout_error(timeout_seconds),
                QueryExecutionStatus::Finished => query_cancelled_error(),
            })));
        }
        drop(inner);
        if matches!(poll, Poll::Ready(None)) {
            self.done = true;
            self.state.finish();
            self.deadline_task.abort();
        }
        poll
    }
}

fn query_timeout_error(timeout_seconds: u64) -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::External(Box::new(SelectError::QueryTimeout {
        seconds: timeout_seconds,
    }))
}

fn query_cancelled_error() -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::External(Box::new(QueryError::Cancel))
}

#[derive(Default, Clone)]
pub struct SimpleQueryDispatcherBuilder {
    input: Option<Arc<SelectObjectContentInput>>,
    default_table_provider: Option<TableHandleProviderRef>,
    session_factory: Option<Arc<SessionCtxFactory>>,
    parser: Option<Arc<dyn Parser + Send + Sync>>,

    query_execution_factory: Option<QueryExecutionFactoryRef>,

    func_manager: Option<FuncMetaManagerRef>,
    memory_limit_bytes: Option<usize>,
    query_admission: Option<Arc<Semaphore>>,
    query_timeout: Option<Duration>,
}

impl SimpleQueryDispatcherBuilder {
    pub fn with_input(mut self, input: Arc<SelectObjectContentInput>) -> Self {
        self.input = Some(input);
        self
    }
    pub fn with_default_table_provider(mut self, default_table_provider: TableHandleProviderRef) -> Self {
        self.default_table_provider = Some(default_table_provider);
        self
    }

    pub fn with_session_factory(mut self, session_factory: Arc<SessionCtxFactory>) -> Self {
        self.session_factory = Some(session_factory);
        self
    }

    pub fn with_parser(mut self, parser: Arc<dyn Parser + Send + Sync>) -> Self {
        self.parser = Some(parser);
        self
    }

    pub fn with_query_execution_factory(mut self, query_execution_factory: QueryExecutionFactoryRef) -> Self {
        self.query_execution_factory = Some(query_execution_factory);
        self
    }

    pub fn with_func_manager(mut self, func_manager: FuncMetaManagerRef) -> Self {
        self.func_manager = Some(func_manager);
        self
    }

    pub fn with_memory_limit_bytes(mut self, memory_limit_bytes: usize) -> Self {
        if memory_limit_bytes > 0 {
            self.memory_limit_bytes = Some(memory_limit_bytes);
        }
        self
    }

    pub fn with_query_admission(mut self, query_admission: Arc<Semaphore>) -> Self {
        self.query_admission = Some(query_admission);
        self
    }

    pub fn with_query_timeout(mut self, query_timeout: Duration) -> Self {
        self.query_timeout = Some(query_timeout);
        self
    }

    pub fn build(self) -> QueryResult<Arc<SimpleQueryDispatcher>> {
        let input = self.input.ok_or_else(|| QueryError::BuildQueryDispatcher {
            err: "lost of input".to_string(),
        })?;

        let session_factory = self.session_factory.ok_or_else(|| QueryError::BuildQueryDispatcher {
            err: "lost of session_factory".to_string(),
        })?;

        let parser = self.parser.ok_or_else(|| QueryError::BuildQueryDispatcher {
            err: "lost of parser".to_string(),
        })?;

        let query_execution_factory = self.query_execution_factory.ok_or_else(|| QueryError::BuildQueryDispatcher {
            err: "lost of query_execution_factory".to_string(),
        })?;

        let func_manager = self.func_manager.ok_or_else(|| QueryError::BuildQueryDispatcher {
            err: "lost of func_manager".to_string(),
        })?;

        let default_table_provider = self.default_table_provider.ok_or_else(|| QueryError::BuildQueryDispatcher {
            err: "lost of default_table_provider".to_string(),
        })?;

        let memory_limit_bytes = self.memory_limit_bytes.unwrap_or(DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES);
        let query_admission = self
            .query_admission
            .unwrap_or_else(|| Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_QUERIES)));
        let query_timeout = self
            .query_timeout
            .unwrap_or_else(|| Duration::from_secs(DEFAULT_QUERY_TIMEOUT_SECS));

        let dispatcher = Arc::new(SimpleQueryDispatcher {
            input,
            _default_table_provider: default_table_provider,
            session_factory,
            parser,
            query_execution_factory,
            func_manager,
            memory_limit_bytes,
            query_admission,
            query_timeout,
            query_execution_owner: QueryExecutionOwner::new(),
        });

        Ok(dispatcher)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        QueryPhaseGuard, SimpleQueryDispatcher, SimpleQueryDispatcherBuilder, TrackedRecordBatchStream,
        validate_json_source_path_input,
    };
    use crate::{
        execution::{
            factory::{QueryExecutionFactoryRef, SqlQueryExecutionFactory},
            scheduler::local::LocalScheduler,
        },
        function::simple_func_manager::SimpleFunctionMetadataManager,
        instance::{DEFAULT_MAX_CONCURRENT_QUERIES, DEFAULT_QUERY_TIMEOUT_SECS},
        metadata::base_table::BaseTableProvider,
        sql::{optimizer::CascadeOptimizerBuilder, parser::DefaultParser},
    };
    use async_trait::async_trait;
    use datafusion::{
        arrow::{
            array::{Int32Array, StringArray},
            datatypes::{DataType, Field, Schema, SchemaRef},
            record_batch::RecordBatch,
            util::display::array_value_to_string,
        },
        common::DataFusionError,
        execution::object_store::ObjectStoreUrl,
        object_store::{ObjectStoreExt, path::Path},
        parquet::arrow::ArrowWriter,
        physical_plan::{RecordBatchStream, stream::RecordBatchStreamAdapter},
    };
    use futures::{StreamExt, TryStreamExt, stream};
    use rustfs_s3select_api::request::{
        CsvInput, CsvOutput, ExpressionType, FileHeaderInfo, InputSerialization, JsonInput, JsonOutput, JsonType,
        OutputSerialization, ParquetInput, SelectObjectContentInput, SelectObjectContentRequest,
    };
    use rustfs_s3select_api::{
        QueryError, QueryResult, SelectError,
        query::{
            Context as QueryContext, Query,
            ast::JsonPathSegment,
            dispatcher::QueryDispatcher,
            execution::{
                Output, QueryExecution, QueryExecutionFactory, QueryExecutionRef, QueryStateMachine, QueryStateMachineRef,
            },
            logical_planner::Plan,
            session::{
                DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES, QueryAdmission, QueryExecutionOwner, QueryExecutionStatus,
                QueryExecutionTracker, SessionCtxFactory,
            },
        },
    };
    use rustfs_test_utils::TestECStoreEnv;
    use std::{
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        task::Poll,
        time::Duration,
    };
    use tokio::{
        sync::{Barrier, Semaphore},
        time::Instant,
    };

    async fn wait_for_query_timeout(query_tracker: &QueryExecutionTracker) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while query_tracker.status() != QueryExecutionStatus::TimedOut {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("query deadline should expire");
    }

    struct DropSignal(Arc<AtomicBool>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    struct PanickingSchemaStream {
        dropped: Arc<AtomicBool>,
        _drop_guard: BlockingDrop,
    }

    impl futures::Stream for PanickingSchemaStream {
        type Item = Result<RecordBatch, DataFusionError>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut std::task::Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl RecordBatchStream for PanickingSchemaStream {
        fn schema(&self) -> SchemaRef {
            panic!("test stream schema panic");
        }
    }

    struct PanickingSchemaQueryExecutionFactory {
        dropped: Arc<AtomicBool>,
        drop_guard: std::sync::Mutex<Option<BlockingDrop>>,
    }

    #[async_trait]
    impl QueryExecutionFactory for PanickingSchemaQueryExecutionFactory {
        async fn create_query_execution(
            &self,
            _plan: Plan,
            _query_state_machine: QueryStateMachineRef,
        ) -> QueryResult<QueryExecutionRef> {
            let drop_guard = self
                .drop_guard
                .lock()
                .expect("panic factory mutex should not be poisoned")
                .take()
                .expect("panic factory should be called once");
            Ok(Arc::new(PanickingSchemaQueryExecution {
                dropped: Arc::clone(&self.dropped),
                drop_guard: std::sync::Mutex::new(Some(drop_guard)),
            }))
        }
    }

    struct PanickingSchemaQueryExecution {
        dropped: Arc<AtomicBool>,
        drop_guard: std::sync::Mutex<Option<BlockingDrop>>,
    }

    #[async_trait]
    impl QueryExecution for PanickingSchemaQueryExecution {
        async fn start(&self) -> QueryResult<Output> {
            let drop_guard = self
                .drop_guard
                .lock()
                .expect("panic execution mutex should not be poisoned")
                .take()
                .expect("panic execution should start once");
            Ok(Output::StreamData(Box::pin(PanickingSchemaStream {
                dropped: Arc::clone(&self.dropped),
                _drop_guard: drop_guard,
            })))
        }

        fn cancel(&self) -> QueryResult<()> {
            Ok(())
        }
    }

    impl Drop for PanickingSchemaStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    struct BlockingDrop {
        started: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    }

    impl Drop for BlockingDrop {
        fn drop(&mut self) {
            let _ = self.started.send(());
            self.release.recv().expect("release blocking drop");
        }
    }

    struct BlockingError {
        started: std::sync::mpsc::Sender<()>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl Drop for BlockingError {
        fn drop(&mut self) {
            let _ = self.started.send(());
            self.release
                .lock()
                .expect("blocking error mutex should not be poisoned")
                .recv()
                .expect("release blocking error");
        }
    }

    impl std::fmt::Debug for BlockingError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("BlockingError").finish_non_exhaustive()
        }
    }

    impl std::fmt::Display for BlockingError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("blocking drop test error")
        }
    }

    impl std::error::Error for BlockingError {}

    struct PendingQueryExecutionFactory;

    #[async_trait]
    impl QueryExecutionFactory for PendingQueryExecutionFactory {
        async fn create_query_execution(
            &self,
            _plan: Plan,
            _query_state_machine: QueryStateMachineRef,
        ) -> QueryResult<QueryExecutionRef> {
            std::future::pending().await
        }
    }

    struct DropBlockingPendingQueryExecutionFactory {
        drop_guard: std::sync::Mutex<Option<BlockingDrop>>,
    }

    #[async_trait]
    impl QueryExecutionFactory for DropBlockingPendingQueryExecutionFactory {
        async fn create_query_execution(
            &self,
            _plan: Plan,
            _query_state_machine: QueryStateMachineRef,
        ) -> QueryResult<QueryExecutionRef> {
            let _drop_guard = self
                .drop_guard
                .lock()
                .expect("pending factory mutex should not be poisoned")
                .take()
                .expect("pending factory should be called once");
            std::future::pending().await
        }
    }

    fn test_input() -> SelectObjectContentInput {
        SelectObjectContentInput {
            bucket: "test-bucket".to_string(),
            expected_bucket_owner: None,
            key: "test.csv".to_string(),
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            request: SelectObjectContentRequest {
                expression: "SELECT * FROM S3Object".to_string(),
                expression_type: ExpressionType::SQL,
                input_serialization: InputSerialization {
                    csv: Some(CsvInput {
                        file_header_info: Some(FileHeaderInfo::USE),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                output_serialization: OutputSerialization {
                    csv: Some(CsvOutput::default()),
                    ..Default::default()
                },
                request_progress: None,
                scan_range: None,
            },
        }
    }

    fn test_dispatcher(
        admission: Arc<Semaphore>,
        query_timeout: Duration,
    ) -> (Arc<SimpleQueryDispatcher>, Arc<SelectObjectContentInput>) {
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let scheduler = Arc::new(LocalScheduler {});
        test_dispatcher_with_factory(admission, query_timeout, Arc::new(SqlQueryExecutionFactory::new(optimizer, scheduler)))
    }

    fn test_dispatcher_with_factory(
        admission: Arc<Semaphore>,
        query_timeout: Duration,
        query_execution_factory: QueryExecutionFactoryRef,
    ) -> (Arc<SimpleQueryDispatcher>, Arc<SelectObjectContentInput>) {
        let input = Arc::new(test_input());
        let dispatcher = test_dispatcher_for_input(Arc::clone(&input), admission, query_timeout, query_execution_factory);
        (dispatcher, input)
    }

    fn test_dispatcher_for_input(
        input: Arc<SelectObjectContentInput>,
        admission: Arc<Semaphore>,
        query_timeout: Duration,
        query_execution_factory: QueryExecutionFactoryRef,
    ) -> Arc<SimpleQueryDispatcher> {
        SimpleQueryDispatcherBuilder::default()
            .with_input(Arc::clone(&input))
            .with_default_table_provider(Arc::new(BaseTableProvider::default()))
            .with_session_factory(Arc::new(SessionCtxFactory::new(true)))
            .with_parser(Arc::new(DefaultParser::default()))
            .with_query_execution_factory(query_execution_factory)
            .with_func_manager(Arc::new(SimpleFunctionMetadataManager::default()))
            .with_query_admission(admission)
            .with_query_timeout(query_timeout)
            .build()
            .expect("query dispatcher should build")
    }

    async fn snapshot_test_env() -> &'static TestECStoreEnv {
        static ENV: tokio::sync::OnceCell<TestECStoreEnv> = tokio::sync::OnceCell::const_new();
        ENV.get_or_init(|| async { TestECStoreEnv::builder().prefix("s3select_query_snapshot").build().await })
            .await
    }

    fn production_dispatcher(input: Arc<SelectObjectContentInput>) -> Arc<SimpleQueryDispatcher> {
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let scheduler = Arc::new(LocalScheduler {});
        SimpleQueryDispatcherBuilder::default()
            .with_input(input)
            .with_default_table_provider(Arc::new(BaseTableProvider::default()))
            .with_session_factory(Arc::new(SessionCtxFactory::new(false)))
            .with_parser(Arc::new(DefaultParser::default()))
            .with_query_execution_factory(Arc::new(SqlQueryExecutionFactory::new(optimizer, scheduler)))
            .with_func_manager(Arc::new(SimpleFunctionMetadataManager::default()))
            .build()
            .expect("production query dispatcher should build")
    }

    fn snapshot_marker_values(batch: &datafusion::arrow::record_batch::RecordBatch) -> Vec<String> {
        use datafusion::arrow::array::cast::AsArray;
        let column = batch.column(0);
        match column.data_type() {
            DataType::Utf8 => column
                .as_string::<i32>()
                .iter()
                .map(|value| value.expect("marker").to_owned())
                .collect(),
            DataType::Utf8View => column
                .as_string_view()
                .iter()
                .map(|value| value.expect("marker").to_owned())
                .collect(),
            other => panic!("unexpected marker type {other}"),
        }
    }

    async fn collect_utf8_output(output: Output) -> Vec<String> {
        let Output::StreamData(stream) = output else {
            panic!("snapshot query should return rows");
        };
        stream
            .try_collect::<Vec<_>>()
            .await
            .expect("collect snapshot query output")
            .iter()
            .flat_map(snapshot_marker_values)
            .collect()
    }

    async fn run_snapshot_generation_race(
        input: Arc<SelectObjectContentInput>,
        old_generation: Vec<u8>,
        new_generation: Vec<u8>,
        expected_old_markers: &[&str],
    ) {
        let env = snapshot_test_env().await;
        env.make_bucket(&input.bucket, false).await;
        env.put_object_bytes(&input.bucket, &input.key, old_generation).await;

        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );
        let query_state_machine = dispatcher
            .build_query_state_machine(query.clone())
            .await
            .expect("build production snapshot session");
        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&query_state_machine))
            .await
            .expect("infer old-generation schema")
            .expect("SELECT should produce a logical plan");

        tokio::time::timeout(Duration::from_secs(5), env.put_object_bytes(&input.bucket, &input.key, new_generation))
            .await
            .expect("overwrite must finish while the planned Query still owns its snapshot");

        // A reader already pinned during planning may finish with old bytes.
        // Any subsequent range must reject the replacement generation.
        match dispatcher.execute_logical_plan(logical_plan, query_state_machine).await {
            Ok(Output::StreamData(stream)) => match stream.try_collect::<Vec<_>>().await {
                Ok(batches) => {
                    let values: Vec<String> = batches.iter().flat_map(snapshot_marker_values).collect();
                    assert_eq!(values, expected_old_markers);
                }
                Err(error) => assert!(error.to_string().contains("object read semantics changed"), "{error}"),
            },
            Err(error) => assert!(error.to_string().contains("object read semantics changed"), "{error}"),
            Ok(_) => panic!("snapshot query must return rows or a consistency error"),
        }
        drop(query);
    }

    fn json_snapshot_input() -> Arc<SelectObjectContentInput> {
        Arc::new(SelectObjectContentInput {
            bucket: "s3select-json-snapshot-race".to_string(),
            expected_bucket_owner: None,
            key: "input.jsonl".to_string(),
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            request: SelectObjectContentRequest {
                expression: "SELECT old_marker FROM S3Object".to_string(),
                expression_type: ExpressionType::SQL,
                input_serialization: InputSerialization {
                    json: Some(JsonInput {
                        r#type: Some(JsonType::LINES),
                    }),
                    ..Default::default()
                },
                output_serialization: OutputSerialization {
                    json: Some(JsonOutput::default()),
                    ..Default::default()
                },
                request_progress: None,
                scan_range: None,
            },
        })
    }

    #[test]
    fn nested_source_paths_require_json_document_input() {
        let lines_input = json_snapshot_input();
        let nested_path = [JsonPathSegment::Key {
            name: "employees".to_string(),
            quoted: false,
        }];

        assert!(matches!(
            validate_json_source_path_input(&lines_input, &nested_path),
            Err(ref error) if matches!(error.s3_select_policy_error(), Some(SelectError::DataSourcePathUnsupported))
        ));
        assert!(validate_json_source_path_input(&lines_input, &[JsonPathSegment::ArrayWildcard]).is_ok());

        let csv_input = test_input();
        let parquet_input = parquet_snapshot_input();
        for input in [&csv_input, parquet_input.as_ref()] {
            assert!(matches!(
                validate_json_source_path_input(input, &nested_path),
                Err(ref error) if matches!(error.s3_select_policy_error(), Some(SelectError::DataSourcePathUnsupported))
            ));
        }

        let mut document_input = (*lines_input).clone();
        document_input.request.input_serialization.json.as_mut().unwrap().r#type = Some(JsonType::DOCUMENT);
        assert!(validate_json_source_path_input(&document_input, &nested_path).is_ok());
    }

    #[tokio::test]
    async fn normal_planning_pipeline_rejects_json_lines_source_expansion() {
        let mut input = (*json_snapshot_input()).clone();
        input.request.expression = "SELECT * FROM S3Object.employees".to_string();
        let input = Arc::new(input);
        let admission = Arc::new(Semaphore::new(1));
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let scheduler = Arc::new(LocalScheduler {});
        let dispatcher = test_dispatcher_for_input(
            Arc::clone(&input),
            Arc::clone(&admission),
            Duration::from_secs(300),
            Arc::new(SqlQueryExecutionFactory::new(optimizer, scheduler)),
        );
        let query = Query::new(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
        );
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("validation errors should remain in the planning phase");

        let result = dispatcher.build_logical_plan(query_state_machine).await;

        assert!(matches!(
            result,
            Err(ref error) if matches!(error.s3_select_policy_error(), Some(SelectError::DataSourcePathUnsupported))
        ));
        assert_eq!(admission.available_permits(), 1);
    }

    fn parquet_snapshot_input() -> Arc<SelectObjectContentInput> {
        Arc::new(SelectObjectContentInput {
            bucket: "s3select-parquet-snapshot-race".to_string(),
            expected_bucket_owner: None,
            key: "input.parquet".to_string(),
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            request: SelectObjectContentRequest {
                expression: "SELECT old_marker FROM S3Object".to_string(),
                expression_type: ExpressionType::SQL,
                input_serialization: InputSerialization {
                    parquet: Some(ParquetInput {}),
                    ..Default::default()
                },
                output_serialization: OutputSerialization {
                    json: Some(JsonOutput::default()),
                    ..Default::default()
                },
                request_progress: None,
                scan_range: None,
            },
        })
    }

    fn old_parquet_generation() -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![Field::new("old_marker", DataType::Utf8, false)]));
        let first = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(StringArray::from(vec!["parquet-old-footer"]))])
            .expect("build first old-generation parquet row group");
        let second = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(StringArray::from(vec!["parquet-old-row-group"]))])
            .expect("build second old-generation parquet row group");
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).expect("create old-generation parquet writer");
        writer.write(&first).expect("write first old-generation parquet row group");
        writer.flush().expect("flush first old-generation parquet row group");
        writer.write(&second).expect("write second old-generation parquet row group");
        writer.close().expect("close old-generation parquet writer");
        bytes
    }

    fn new_parquet_generation() -> Vec<u8> {
        let schema = Arc::new(Schema::new(vec![Field::new("new_schema_poison", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1629]))])
            .expect("build new-generation parquet poison row group");
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).expect("create new-generation parquet writer");
        writer.write(&batch).expect("write new-generation parquet poison row group");
        writer.close().expect("close new-generation parquet writer");
        bytes
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn production_parquet_dictionary_select_keeps_views_and_single_row_filter_casts() {
        use datafusion::arrow::array::cast::AsArray;
        let mut input = parquet_snapshot_input();
        let request = Arc::make_mut(&mut input);
        request.bucket = "select-dictionary-budget".to_owned();
        request.request.expression = "SELECT CAST(v AS VARCHAR) FROM S3Object WHERE length(v) > 0 LIMIT 2".to_owned();
        let env = snapshot_test_env().await;
        env.make_bucket(&input.bucket, false).await;
        let bytes = crate::dispatcher::parquet_table::large_dictionary_parquet_for_test();
        assert!(bytes.len() < 2 * 1024 * 1024);
        env.put_object_bytes(&input.bucket, &input.key, bytes).await;
        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );
        let dispatcher = production_dispatcher(input);
        let output = dispatcher.execute_query(&query).await.expect("production dictionary SELECT");
        let mut stream = output.into_record_batch_stream().expect("record stream");
        for _ in 0..2 {
            let batch = stream.try_next().await.expect("budgeted decode").expect("row");
            assert_eq!(batch.num_rows(), 1);
            assert_eq!(batch.column(0).data_type(), &DataType::Utf8View);
            assert_eq!(batch.column(0).as_string_view().value(0).len(), 1024 * 1024);
            assert!(
                batch.get_array_memory_size() < 2 * 1024 * 1024,
                "dictionary references must not materialize 8 GiB"
            );
        }
        assert!(stream.try_next().await.expect("EOF").is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn json_schema_inference_and_scan_use_one_snapshot_generation() {
        run_snapshot_generation_race(
            json_snapshot_input(),
            b"{\"old_marker\":\"json-old-schema\"}\n{\"old_marker\":\"json-old-scan\"}\n".to_vec(),
            b"{\"new_schema_poison\":1629}\n".to_vec(),
            &["json-old-schema", "json-old-scan"],
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn parquet_footer_and_row_group_reads_use_one_snapshot_generation() {
        run_snapshot_generation_race(
            parquet_snapshot_input(),
            old_parquet_generation(),
            new_parquet_generation(),
            &["parquet-old-footer", "parquet-old-row-group"],
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn planner_failure_does_not_block_overwrite_while_query_is_alive() {
        let mut input = json_snapshot_input();
        let input_mut = Arc::make_mut(&mut input);
        input_mut.bucket = "s3select-planner-failure-snapshot".to_string();
        input_mut.request.expression = "SELECT missing_binding FROM S3Object".to_string();

        let env = snapshot_test_env().await;
        env.make_bucket(&input.bucket, false).await;
        env.put_object_bytes(&input.bucket, &input.key, b"{\"old_marker\":\"old\"}\n".to_vec())
            .await;
        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );
        let query_state_machine = dispatcher
            .build_query_state_machine(query.clone())
            .await
            .expect("build production snapshot session");

        let Err(error) = dispatcher.build_logical_plan(Arc::clone(&query_state_machine)).await else {
            panic!("missing schema binding must fail planning");
        };
        assert!(error.to_string().contains("missing_binding"));

        tokio::time::timeout(
            Duration::from_secs(5),
            env.put_object_bytes(&input.bucket, &input.key, b"{\"new_schema_poison\":1629}\n".to_vec()),
        )
        .await
        .expect("overwrite must finish even while failed planner and Query retain their snapshots");
        drop(query_state_machine);
        drop(query);
    }

    fn test_query_tracker(
        permit: tokio::sync::OwnedSemaphorePermit,
        deadline: Instant,
        timeout_seconds: u64,
    ) -> (QueryExecutionOwner, QueryExecutionTracker) {
        let owner = QueryExecutionOwner::new();
        let query_tracker = QueryExecutionTracker::new(&owner, Arc::new(permit), deadline, timeout_seconds);
        assert!(query_tracker.mark_admitted(&owner));
        assert!(query_tracker.claim_planning(&owner));
        assert!(query_tracker.mark_planned(&owner));
        assert!(query_tracker.claim_execution(&owner));
        assert!(query_tracker.mark_running(&owner));
        (owner, query_tracker)
    }

    #[test]
    fn builder_uses_query_limit_defaults_when_omitted() {
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let scheduler = Arc::new(LocalScheduler {});
        let dispatcher = SimpleQueryDispatcherBuilder::default()
            .with_input(Arc::new(test_input()))
            .with_default_table_provider(Arc::new(BaseTableProvider::default()))
            .with_session_factory(Arc::new(SessionCtxFactory::new(true)))
            .with_parser(Arc::new(DefaultParser::default()))
            .with_query_execution_factory(Arc::new(SqlQueryExecutionFactory::new(optimizer, scheduler)))
            .with_func_manager(Arc::new(SimpleFunctionMetadataManager::default()))
            .build()
            .expect("legacy builder chain should use default query limits");

        assert_eq!(dispatcher.query_admission.available_permits(), DEFAULT_MAX_CONCURRENT_QUERIES);
        assert_eq!(dispatcher.query_timeout, Duration::from_secs(DEFAULT_QUERY_TIMEOUT_SECS));
        assert_eq!(dispatcher.memory_limit_bytes, DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES);
    }

    #[tokio::test]
    async fn invalid_csv_header_info_is_typed_invalid_data_source() {
        let mut input = test_input();
        input
            .request
            .input_serialization
            .csv
            .as_mut()
            .expect("test input should use CSV")
            .file_header_info = Some(FileHeaderInfo::from("INVALID"));
        let input = Arc::new(input);
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let scheduler = Arc::new(LocalScheduler {});
        let dispatcher = SimpleQueryDispatcherBuilder::default()
            .with_input(Arc::clone(&input))
            .with_default_table_provider(Arc::new(BaseTableProvider::default()))
            .with_session_factory(Arc::new(SessionCtxFactory::new(true)))
            .with_parser(Arc::new(DefaultParser::default()))
            .with_query_execution_factory(Arc::new(SqlQueryExecutionFactory::new(optimizer, scheduler)))
            .with_func_manager(Arc::new(SimpleFunctionMetadataManager::default()))
            .build()
            .expect("query dispatcher should build");
        let query = Query::new(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
        );
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("query should acquire admission");

        let error = match dispatcher.build_logical_plan(query_state_machine).await {
            Err(error) => error,
            Ok(_) => panic!("invalid FileHeaderInfo must fail while building the provider"),
        };

        assert_eq!(error.select_error(), SelectError::InvalidDataSource);
    }

    #[tokio::test]
    async fn unicode_csv_quotes_reach_arrow_without_changing_field_values() {
        let cases = [
            ("ع", "\"", ",", "\n", "عcol1ع,عcol2ع,عcol3ع\n", vec![vec!["col1", "col2", "col3"]]),
            (
                "ع",
                "\\",
                ",",
                "\n",
                "\"literal\",عA\\\"Bع,عAععBع\n",
                vec![vec!["\"literal\"", "A\"B", "AعB"]],
            ),
            ("\"", "界", ",", "\n", "\"A界\"B\",🦀\n", vec![vec!["A\"B", "🦀"]]),
            ("ع", "\\", "界", "^Y", "عa界bع界عline\nbreakع^Y", vec![vec!["a界b", "line\nbreak"]]),
        ];
        let env = snapshot_test_env().await;
        for (index, (quote, escape, field, record, data, expected)) in cases.into_iter().enumerate() {
            let mut input = test_input();
            input.bucket = format!("select-unicode-quotes-{index}");
            input.key = "records".to_owned();
            let csv = input.request.input_serialization.csv.as_mut().expect("CSV input");
            csv.file_header_info = Some(FileHeaderInfo::NONE);
            csv.quote_character = Some(quote.to_owned());
            csv.quote_escape_character = Some(escape.to_owned());
            csv.field_delimiter = Some(field.to_owned());
            csv.record_delimiter = Some(record.to_owned());
            env.make_bucket(&input.bucket, false).await;
            env.put_object_bytes(&input.bucket, &input.key, data.as_bytes().to_vec())
                .await;
            let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
            let input = Arc::new(input);
            let dispatcher = production_dispatcher(Arc::clone(&input));
            let query = Query::new_with_snapshot(QueryContext { input }, "SELECT * FROM S3Object".to_owned(), snapshot);
            let output = dispatcher.execute_query(&query).await.expect("execute Unicode CSV query");
            let mut stream = output.into_record_batch_stream().expect("record stream");
            let mut rows = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch.expect("Arrow must receive valid UTF-8 fields");
                for row in 0..batch.num_rows() {
                    rows.push(
                        batch
                            .columns()
                            .iter()
                            .map(|column| {
                                column
                                    .as_any()
                                    .downcast_ref::<StringArray>()
                                    .expect("CSV string column")
                                    .value(row)
                                    .to_owned()
                            })
                            .collect::<Vec<_>>(),
                    );
                }
            }
            assert_eq!(rows, expected, "fixture={index}");
        }
    }

    #[tokio::test]
    async fn quoted_record_delimiters_reach_arrow_without_changing_field_values() {
        let cases = [
            (
                "\"",
                "\"",
                ",",
                "\n",
                "\"a\nb\",tail\nnext,row\n",
                vec![vec!["a\nb", "tail"], vec!["next", "row"]],
            ),
            ("\"", "\"", ",", "\r\n", "\"a\r\nb\",tail\r\n", vec![vec!["a\r\nb", "tail"]]),
            ("\"", "\"", ",", "|", "\"a|b\",tail|", vec![vec!["a|b", "tail"]]),
            ("\"", "\"", ",", "^Y", "\"a^Yb\",tail^Y", vec![vec!["a^Yb", "tail"]]),
            ("ع", "\\", "界", "^Y", "عa^Ybع界عline\nbreakع^Y", vec![vec!["a^Yb", "line\nbreak"]]),
            ("'", "\\", ";", "\n", "'a\\'\nb';tail\n", vec![vec!["a'\nb", "tail"]]),
            ("\"", "\"", ",", "\n", "\"a\"\"\nb\",tail", vec![vec!["a\"\nb", "tail"]]),
            ("\"", "\"", ",", "\n", "path\\,\"line\nbreak\"\n", vec![vec!["path\\", "line\nbreak"]]),
            ("\"", "\"", "\r", "\n", "a\rb\n", vec![vec!["a", "b"]]),
            ("\"", "\"", "\r\n", "\n", "a\r\nb\n", vec![vec!["a", "b"]]),
        ];
        let env = snapshot_test_env().await;
        for (index, (quote, escape, field, record, data, expected)) in cases.into_iter().enumerate() {
            for header in [FileHeaderInfo::NONE, FileHeaderInfo::USE, FileHeaderInfo::IGNORE] {
                let mut input = test_input();
                input.bucket = format!("select-quoted-records-{index}-{}", header.as_str().to_ascii_lowercase());
                input.key = "records".to_owned();
                let csv = input.request.input_serialization.csv.as_mut().expect("CSV input");
                csv.allow_quoted_record_delimiter = Some(true);
                csv.file_header_info = Some(header.clone());
                if index != 0 {
                    csv.quote_character = Some(quote.to_owned());
                    csv.quote_escape_character = Some(escape.to_owned());
                    csv.field_delimiter = Some(field.to_owned());
                    csv.record_delimiter = (!matches!(field, "\r" | "\r\n")).then(|| record.to_owned());
                }
                let data = if header == FileHeaderInfo::NONE {
                    data.to_owned()
                } else {
                    format!("{quote}first{record}name{quote}{field}second{record}{data}")
                };
                env.make_bucket(&input.bucket, false).await;
                env.put_object_bytes(&input.bucket, &input.key, data.as_bytes().to_vec())
                    .await;
                let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
                let input = Arc::new(input);
                let dispatcher = production_dispatcher(Arc::clone(&input));
                let query = Query::new_with_snapshot(QueryContext { input }, "SELECT * FROM S3Object".to_owned(), snapshot);
                let output = dispatcher.execute_query(&query).await.expect("execute multiline CSV query");
                let mut stream = output.into_record_batch_stream().expect("record stream");
                let mut rows = Vec::new();
                while let Some(batch) = stream.next().await {
                    let batch = batch.expect("Arrow must receive valid UTF-8 fields");
                    if header == FileHeaderInfo::USE {
                        assert_eq!(batch.schema().field(0).name(), &format!("first{record}name"));
                    }
                    for row in 0..batch.num_rows() {
                        rows.push(
                            batch
                                .columns()
                                .iter()
                                .map(|column| {
                                    column
                                        .as_any()
                                        .downcast_ref::<StringArray>()
                                        .expect("CSV string column")
                                        .value(row)
                                        .to_owned()
                                })
                                .collect::<Vec<_>>(),
                        );
                    }
                }
                assert_eq!(rows, expected, "fixture={index}, header={header}");
            }
        }
    }

    #[tokio::test]
    async fn select_uses_input_serialization_independently_of_object_extension() {
        for (key, json) in [
            ("records", false),
            ("records.bin", false),
            ("records", true),
            ("records.csv", true),
        ] {
            let mut input = test_input();
            input.key = key.to_owned();
            let data = if json {
                input.request.input_serialization.csv = None;
                input.request.input_serialization.json = Some(rustfs_s3select_api::request::JsonInput {
                    r#type: Some(JsonType::LINES),
                });
                b"{\"value\":\"selected\"}\n".as_slice()
            } else {
                b"value\nselected\n".as_slice()
            };
            let input = Arc::new(input);
            let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
            let dispatcher = test_dispatcher_for_input(
                Arc::clone(&input),
                Arc::new(Semaphore::new(1)),
                Duration::from_secs(30),
                Arc::new(SqlQueryExecutionFactory::new(optimizer, Arc::new(LocalScheduler {}))),
            );
            let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_owned());
            let machine = dispatcher.build_query_state_machine(query).await.expect("build query state");
            let store_url = ObjectStoreUrl::parse("s3://test-bucket").expect("test store URL");
            let store = machine
                .session
                .inner()
                .runtime_env()
                .object_store(&store_url)
                .expect("test store");
            store.put(&Path::from(key), data.into()).await.expect("write selected object");
            store
                .put(&Path::from(format!("{key}.other")), b"unrelated\nwrong\n".as_slice().into())
                .await
                .expect("write neighboring object");
            let plan = dispatcher
                .build_logical_plan(Arc::clone(&machine))
                .await
                .expect("infer schema without an extension filter")
                .expect("select plan");
            let output = dispatcher
                .execute_logical_plan(plan, machine)
                .await
                .expect("execute selected object");
            let mut stream = output.into_record_batch_stream().expect("record stream");
            let mut values = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch.expect("selected batch");
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::StringArray>()
                    .expect("string column");
                values.extend(column.iter().map(|value| value.expect("selected value").to_owned()));
            }
            assert_eq!(values, ["selected"], "key={key}, json={json}");
        }
    }

    async fn bounded_inference_machine(
        input: SelectObjectContentInput,
        data: Vec<u8>,
    ) -> (Arc<SimpleQueryDispatcher>, Arc<QueryStateMachine>) {
        let input = Arc::new(input);
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let dispatcher = test_dispatcher_for_input(
            Arc::clone(&input),
            Arc::new(Semaphore::new(1)),
            Duration::from_secs(30),
            Arc::new(SqlQueryExecutionFactory::new(optimizer, Arc::new(LocalScheduler {}))),
        );
        let query = Query::new(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
        );
        let machine = dispatcher.build_query_state_machine(query).await.expect("build query");
        let url = ObjectStoreUrl::parse(format!("s3://{}", input.bucket)).expect("store URL");
        let store = machine.session.inner().runtime_env().object_store(&url).expect("store");
        store
            .put(&Path::from(input.key.as_str()), data.into())
            .await
            .expect("put object");
        (dispatcher, machine)
    }

    async fn assert_csv_header_query(
        header: FileHeaderInfo,
        comments: Option<&str>,
        data: &str,
        sql: &str,
        expected_fields: [&str; 2],
        expected_rows: &[(&str, &str)],
    ) {
        let mut input = test_input();
        input.request.expression = sql.to_owned();
        let csv = input.request.input_serialization.csv.as_mut().expect("CSV input");
        csv.file_header_info = Some(header.clone());
        csv.comments = comments.map(str::to_owned);
        let (dispatcher, machine) = bounded_inference_machine(input, data.as_bytes().to_vec()).await;
        let plan = dispatcher
            .build_logical_plan(Arc::clone(&machine))
            .await
            .unwrap_or_else(|error| panic!("plan CSV query for FileHeaderInfo={header}, data={data:?}, sql={sql}: {error}"))
            .expect("SELECT plan");
        let output = dispatcher
            .execute_logical_plan(plan, machine)
            .await
            .expect("execute CSV header query");
        assert_eq!(
            field_names(output.schema().fields()),
            expected_fields,
            "FileHeaderInfo={header}, data={data:?}, sql={sql}"
        );
        let batches = output.chunk_result().await.expect("collect CSV header query results");
        let mut rows = Vec::new();
        for batch in &batches {
            assert_eq!(batch.num_columns(), 2);
            let first = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("first CSV string column");
            let second = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("second CSV string column");
            rows.extend(
                first
                    .iter()
                    .zip(second.iter())
                    .map(|(first, second)| (first.expect("first CSV value"), second.expect("second CSV value"))),
            );
        }
        assert_eq!(rows, expected_rows, "FileHeaderInfo={header}, data={data:?}, sql={sql}");
    }

    #[tokio::test]
    async fn csv_ignore_header_preserves_positional_columns() {
        let cases = [
            ("column_2,column_1\nalpha,beta\n", None, vec![("alpha", "beta")]),
            ("column_name,age\nalice,30\n", None, vec![("alice", "30")]),
            ("dup,dup\nalpha,beta\n", None, vec![("alpha", "beta")]),
            (",\nalpha,beta\n", None, vec![("alpha", "beta")]),
            ("# comment\ndup,dup\nalpha,beta\n", Some("#"), vec![("alpha", "beta")]),
            ("dup,dup\n", None, vec![]),
        ];
        for (data, comments, expected_rows) in cases {
            for sql in ["SELECT _1, _2 FROM S3Object", "SELECT * FROM S3Object"] {
                assert_csv_header_query(FileHeaderInfo::IGNORE, comments, data, sql, ["_1", "_2"], &expected_rows).await;
            }
        }
    }

    #[tokio::test]
    async fn csv_none_and_use_header_modes_preserve_columns() {
        assert_csv_header_query(
            FileHeaderInfo::NONE,
            None,
            "column_2,column_1\nalpha,beta\n",
            "SELECT _1, _2 FROM S3Object",
            ["_1", "_2"],
            &[("column_2", "column_1"), ("alpha", "beta")],
        )
        .await;
        assert_csv_header_query(
            FileHeaderInfo::USE,
            None,
            "name,age\nalice,30\n",
            "SELECT name, age FROM S3Object",
            ["name", "age"],
            &[("alice", "30")],
        )
        .await;
    }

    #[tokio::test]
    async fn bounded_schema_inference_rejects_wide_csv_and_json_before_planning() {
        for json in [false, true] {
            let mut input = test_input();
            input.request.expression = "SELECT * FROM S3Object".to_owned();
            let data = if json {
                input.request.input_serialization.csv = None;
                input.request.input_serialization.json = Some(JsonInput {
                    r#type: Some(JsonType::LINES),
                });
                format!("{{{}}}\n", (0..1025).map(|index| format!("\"c{index}\":1")).collect::<Vec<_>>().join(","))
            } else {
                input.request.input_serialization.csv.as_mut().expect("CSV").file_header_info = Some(FileHeaderInfo::USE);
                format!("{}\n", (0..1025).map(|index| format!("c{index}")).collect::<Vec<_>>().join(","))
            };
            let (dispatcher, machine) = bounded_inference_machine(input, data.into_bytes()).await;
            let error = dispatcher
                .build_logical_plan(machine)
                .await
                .err()
                .expect("wide schema rejected");
            assert!(error.to_string().contains("1024"), "{error}");
            assert_eq!(dispatcher.query_admission.available_permits(), 1);
        }
    }

    #[tokio::test]
    async fn bounded_json_lines_prefix_accepts_complete_sample_before_byte_limit() {
        for rows in [1, 1000, 600] {
            let mut input = test_input();
            input.request.expression = "SELECT * FROM S3Object LIMIT 1".to_owned();
            input.request.input_serialization.csv = None;
            input.request.input_serialization.json = Some(JsonInput {
                r#type: Some(JsonType::LINES),
            });
            let input = Arc::new(input);
            let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
            let dispatcher = SimpleQueryDispatcherBuilder::default()
                .with_input(Arc::clone(&input))
                .with_default_table_provider(Arc::new(BaseTableProvider::default()))
                .with_session_factory(Arc::new(SessionCtxFactory::new(true)))
                .with_parser(Arc::new(DefaultParser::default()))
                .with_query_execution_factory(Arc::new(SqlQueryExecutionFactory::new(optimizer, Arc::new(LocalScheduler {}))))
                .with_func_manager(Arc::new(SimpleFunctionMetadataManager::default()))
                .with_memory_limit_bytes(128 * 1024 * 1024)
                .with_query_admission(Arc::new(Semaphore::new(1)))
                .with_query_timeout(Duration::from_secs(30))
                .build()
                .expect("supported 128 MiB query budget");
            let query = Query::new(
                QueryContext {
                    input: Arc::clone(&input),
                },
                input.request.expression.clone(),
            );
            let machine = dispatcher.build_query_state_machine(query).await.expect("query machine");
            let url = ObjectStoreUrl::parse(format!("s3://{}", input.bucket)).expect("store URL");
            let store = machine.session.inner().runtime_env().object_store(&url).expect("store");
            let payload = "x".repeat(if rows == 1000 { 32 } else { 8192 });
            let data = format!("{{\"payload\":\"{payload}\"}}\n").repeat(rows);
            store
                .put(&Path::from(input.key.as_str()), data.into_bytes().into())
                .await
                .expect("write valid JSON Lines object");
            let plan = dispatcher
                .build_logical_plan(Arc::clone(&machine))
                .await
                .unwrap_or_else(|error| panic!("{rows} valid records must plan from a complete bounded sample: {error}"))
                .expect("SELECT plan");
            let output = dispatcher.execute_logical_plan(plan, machine).await.expect("execute query");
            let mut stream = output.into_record_batch_stream().expect("record batches");
            let mut returned = 0;
            while let Some(batch) = stream.next().await {
                let batch = batch.expect("decode supported records");
                returned += batch.num_rows();
            }
            assert_eq!(returned, 1, "LIMIT 1 yields one supported row for {rows} input records");
        }
    }

    #[tokio::test]
    async fn bounded_json_lines_prefix_rejects_overflow_without_truncating_records() {
        let mut input = test_input();
        input.request.expression = "SELECT * FROM S3Object".to_owned();
        input.request.input_serialization.csv = None;
        input.request.input_serialization.json = Some(JsonInput {
            r#type: Some(JsonType::LINES),
        });
        // No complete record fits the inference prefix. Do not manufacture a
        // partial record for the JSON parser at the byte limit.
        let data = format!("{{\"payload\":\"{}\"}}\n", "x".repeat(4 * 1024 * 1024));
        let (dispatcher, machine) = bounded_inference_machine(input, data.into_bytes()).await;
        let error = dispatcher.build_logical_plan(machine).await.err().expect("prefix limit");
        assert!(error.to_string().contains("4 MiB prefix"), "{error}");
        assert_eq!(dispatcher.query_admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn bounded_csv_decoder_executes_maximum_width_in_small_batches() {
        let mut input = test_input();
        input.request.expression = "SELECT * FROM S3Object".to_owned();
        input.request.input_serialization.csv.as_mut().expect("CSV").file_header_info = Some(FileHeaderInfo::USE);
        let header = (0..1024).map(|index| format!("c{index}")).collect::<Vec<_>>().join(",");
        let row = format!("{}\n", vec!["value"; 1024].join(","));
        let data = format!("{header}\n{}", row.repeat(600));
        let (dispatcher, machine) = bounded_inference_machine(input, data.into_bytes()).await;
        assert_eq!(machine.session.inner().config().batch_size(), 256);
        let plan = dispatcher
            .build_logical_plan(Arc::clone(&machine))
            .await
            .expect("plan")
            .expect("SELECT plan");
        let output = dispatcher.execute_logical_plan(plan, machine).await.expect("execute");
        let mut stream = output.into_record_batch_stream().expect("batches");
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch.expect("decode bounded CSV");
            assert_eq!(batch.num_columns(), 1024);
            assert!(batch.num_rows() <= 256);
            assert_eq!(array_value_to_string(batch.column(1023), 0).expect("value"), "value");
            rows += batch.num_rows();
        }
        assert_eq!(rows, 600);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bounded_json_lines_gzip_inference_does_not_read_the_object_tail() {
        use std::io::{Read, Write};
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        for _ in 0..500_000 {
            encoder.write_all(b"{\"z\":1,\"a\":\"value\"}\n").expect("gzip input");
        }
        let mut compressed = encoder.finish().expect("gzip");
        // The original whole-object .bytes() path must encounter this invalid
        // trailer; prefix inference and LIMIT 1 must not reach it.
        let trailer = compressed.len() - 8;
        compressed[trailer] ^= 1;
        assert!(
            flate2::read::GzDecoder::new(compressed.as_slice())
                .read_to_end(&mut Vec::new())
                .is_err()
        );
        let env = snapshot_test_env().await;
        let mut input = (*json_snapshot_input()).clone();
        input.bucket = "bounded-lines-gzip".to_owned();
        input.key = "records.gz".to_owned();
        input.request.expression = "SELECT * FROM S3Object LIMIT 1".to_owned();
        input.request.input_serialization.compression_type = Some(rustfs_s3select_api::request::CompressionType::GZIP);
        env.make_bucket(&input.bucket, false).await;
        env.put_object_bytes(&input.bucket, &input.key, compressed).await;
        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let input = Arc::new(input);
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );
        let machine = dispatcher.build_query_state_machine(query).await.expect("machine");
        let plan = dispatcher
            .build_logical_plan(Arc::clone(&machine))
            .await
            .expect("bounded inference succeeds")
            .expect("plan");
        let output = dispatcher.execute_logical_plan(plan, machine).await.expect("execute");
        let batches: Vec<_> = output
            .into_record_batch_stream()
            .expect("stream")
            .try_collect()
            .await
            .expect("one row");
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(field_names(batches[0].schema().fields()), ["z", "a"]);
    }

    #[tokio::test]
    async fn delimited_input_stays_within_tight_memory_budget_and_enforces_record_limit() {
        const TIGHT_MEMORY_LIMIT_BYTES: usize = 8 * 1024 * 1024;
        const RECORDS: usize = 64;
        let line = "x".repeat(256 * 1024);
        // 64 rows * 128 KiB = 8 MiB CSV payload processed with a WHERE filter under an 8 MiB pool.
        let csv_records = format!("id,name\n{}", format!("1,{}\n", &line[..line.len() / 2]).repeat(RECORDS));
        // 64 rows * 128 KiB = 8 MiB JSON Lines payload processed with a WHERE filter under an 8 MiB pool.
        let json_records = format!("{{\"id\":\"1\",\"name\":\"{}\"}}\n", &line[..line.len() / 2]).repeat(RECORDS);
        // Oversized single uncompressed records (> 1 MiB) must fail with OverMaxRecordSize.
        let oversized_csv = format!("id,name\n1,{}\n", "x".repeat(1024 * 1024 + 1));
        let oversized_json = format!("{{\"id\":\"1\",\"name\":\"{}\"}}\n", "x".repeat(1024 * 1024));
        // Logical quoted CSV record spanning 64 * 256 KiB = 16 MiB must fail under the 8 MiB pool.
        let oversized_quoted_csv = format!("id,name\n1,\"{}\"\n", [line.as_str(); RECORDS].join("\n"));

        let cases = [
            (csv_records, false, TIGHT_MEMORY_LIMIT_BYTES, Ok(RECORDS)),
            (json_records, true, TIGHT_MEMORY_LIMIT_BYTES, Ok(RECORDS)),
            (
                oversized_csv,
                false,
                DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES,
                Err(SelectError::OverMaxRecordSize),
            ),
            (
                oversized_json,
                true,
                DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES,
                Err(SelectError::OverMaxRecordSize),
            ),
            (oversized_quoted_csv, false, TIGHT_MEMORY_LIMIT_BYTES, Err(SelectError::ResourceExhausted)),
            // Valid large JSON Lines object (120 * 70 KiB = ~8.4 MiB) must succeed under the default 64 MiB limit.
            (
                format!("{{\"id\":\"1\",\"name\":\"{}\"}}\n", "x".repeat(70_000)).repeat(120),
                true,
                DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES,
                Ok(120),
            ),
        ];

        let env = snapshot_test_env().await;
        for (index, (data, json, memory_limit, expected)) in cases.into_iter().enumerate() {
            let mut input = test_input();
            input.bucket = format!("select-delimited-budget-{index}");
            input.key = "records".to_owned();
            if json {
                input.request.input_serialization.csv = None;
                input.request.input_serialization.json = Some(JsonInput {
                    r#type: Some(JsonType::LINES),
                });
            }
            env.make_bucket(&input.bucket, false).await;
            env.put_object_bytes(&input.bucket, &input.key, data.into_bytes()).await;
            let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
            let input = Arc::new(input);
            let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
            let dispatcher = SimpleQueryDispatcherBuilder::default()
                .with_input(Arc::clone(&input))
                .with_default_table_provider(Arc::new(BaseTableProvider::default()))
                .with_session_factory(Arc::new(SessionCtxFactory::new(false)))
                .with_parser(Arc::new(DefaultParser::default()))
                .with_query_execution_factory(Arc::new(SqlQueryExecutionFactory::new(optimizer, Arc::new(LocalScheduler {}))))
                .with_func_manager(Arc::new(SimpleFunctionMetadataManager::default()))
                .with_memory_limit_bytes(memory_limit)
                .build()
                .expect("query dispatcher should build");
            // Keep every row through a FilterExec to confirm filtered batches stream without coalescing.
            let sql = "SELECT s.id FROM S3Object s WHERE s.name <> ''".to_owned();
            let query = Query::new_with_snapshot(QueryContext { input }, sql, snapshot);
            let rows = match dispatcher.execute_query(&query).await {
                Ok(output) => output
                    .into_record_batch_stream()
                    .expect("record stream")
                    .try_collect::<Vec<_>>()
                    .await
                    .map(|batches| batches.iter().map(RecordBatch::num_rows).sum::<usize>())
                    .map_err(|error| QueryError::from(error).select_error()),
                Err(error) => Err(error.select_error()),
            };
            assert_eq!(rows, expected, "fixture={index}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn blocking_select_planning_keeps_runtime_responsive_and_admission_after_cancel() {
        for phase in ["SQL parse", "schema inference", "SQL plan"] {
            let (release, receiver) = std::sync::mpsc::channel();
            let probe = super::PlanningWorkerProbe {
                phase,
                entered: Arc::new(tokio::sync::Notify::new()),
                release: Arc::new(parking_lot::Mutex::new(receiver)),
            };
            let entered = Arc::clone(&probe.entered);
            let mut input = test_input();
            input.request.expression = "SELECT * FROM S3Object".to_owned();
            let (dispatcher, machine) = bounded_inference_machine(input, b"name\nvalue\n".to_vec()).await;
            let admission = Arc::clone(&dispatcher.query_admission);
            let task = if phase == "SQL parse" {
                let query = machine.query.clone();
                machine
                    .query_tracker()
                    .expect("tracker")
                    .finish(&dispatcher.query_execution_owner);
                tokio::spawn(super::PLANNING_WORKER_PROBE.scope(probe, async move {
                    dispatcher.build_query_state_machine(query).await?;
                    Ok::<_, QueryError>(())
                }))
            } else {
                tokio::spawn(super::PLANNING_WORKER_PROBE.scope(probe, async move {
                    dispatcher.build_logical_plan(machine).await?;
                    Ok::<_, QueryError>(())
                }))
            };
            tokio::time::timeout(Duration::from_secs(2), entered.notified())
                .await
                .expect("worker entered without blocking Tokio");
            // The single-thread executor stays responsive while the worker is held.
            tokio::time::timeout(Duration::from_secs(1), tokio::task::yield_now())
                .await
                .expect("runtime heartbeat");
            assert_eq!(admission.available_permits(), 0, "{phase}");
            task.abort();
            assert!(task.await.expect_err("canceled request").is_cancelled());
            assert_eq!(
                admission.available_permits(),
                0,
                "cancellation must retain the {phase} worker's admission"
            );
            release.send(()).expect("release worker");
            tokio::time::timeout(Duration::from_secs(2), async {
                while admission.available_permits() != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("worker completion releases admission");
        }
    }

    #[test]
    fn blocking_select_parser_retains_admission_while_queued_after_cancel() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let (release, receiver) = std::sync::mpsc::channel();
            let entered = Arc::new(tokio::sync::Notify::new());
            let signal = Arc::clone(&entered);
            let blocker = tokio::task::spawn_blocking(move || {
                signal.notify_one();
                receiver
                    .recv_timeout(Duration::from_secs(10))
                    .expect("release occupied worker");
            });
            entered.notified().await;
            let admission = Arc::new(Semaphore::new(1));
            let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(30));
            let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_owned());
            let request = tokio::spawn(async move { dispatcher.build_query_state_machine(query).await.map(|_| ()) });
            tokio::time::timeout(Duration::from_secs(2), async {
                while admission.available_permits() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("admission before worker queue");
            request.abort();
            assert!(request.await.expect_err("canceled request").is_cancelled());
            assert_eq!(admission.available_permits(), 0, "queued worker must retain admission");
            release.send(()).expect("unblock worker pool");
            blocker.await.expect("blocking slot released");
            tokio::time::timeout(Duration::from_secs(2), async {
                while admission.available_permits() != 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("queued parser finished");
        });
    }

    #[tokio::test]
    async fn bounded_select_projection_checks_wildcard_expansion_before_planner() {
        let mut input = test_input();
        input.request.expression = "SELECT *, * FROM S3Object".to_owned();
        input.request.input_serialization.csv.as_mut().expect("CSV").file_header_info = Some(FileHeaderInfo::USE);
        let data = format!("{}\n", (0..600).map(|index| format!("c{index}")).collect::<Vec<_>>().join(","));
        let (dispatcher, machine) = bounded_inference_machine(input, data.into_bytes()).await;
        let error = dispatcher
            .build_logical_plan(machine)
            .await
            .err()
            .expect("expanded projection rejected");
        assert!(error.to_string().contains("expanded projection exceeds 1024"), "{error}");
    }

    #[tokio::test]
    async fn bounded_select_projection_is_rejected_before_object_schema_access() {
        let (dispatcher, input) = test_dispatcher(Arc::new(Semaphore::new(1)), Duration::from_secs(30));
        let sql = format!(
            "SELECT {} FROM S3Object",
            (0..30_000).map(|index| format!("{index}")).collect::<Vec<_>>().join(",")
        );
        let machine = dispatcher
            .build_query_state_machine(Query::new(QueryContext { input }, sql))
            .await
            .expect("deferred parser error");
        // No object is present: a storage lookup would produce the wrong error.
        let error = dispatcher
            .build_logical_plan(machine)
            .await
            .err()
            .expect("wide projection rejected");
        assert!(error.to_string().contains("1024 columns"), "{error}");
    }

    async fn json_lines_plan_schema(data: &'static [u8], sql: &str) -> SchemaRef {
        let mut input = test_input();
        input.key = "records.json".to_owned();
        input.request.input_serialization.csv = None;
        input.request.input_serialization.json = Some(JsonInput {
            r#type: Some(JsonType::LINES),
        });
        let input = Arc::new(input);
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let dispatcher = test_dispatcher_for_input(
            Arc::clone(&input),
            Arc::new(Semaphore::new(1)),
            Duration::from_secs(30),
            Arc::new(SqlQueryExecutionFactory::new(optimizer, Arc::new(LocalScheduler {}))),
        );
        let query = Query::new(QueryContext { input }, sql.to_owned());
        let machine = dispatcher.build_query_state_machine(query).await.expect("build query state");
        let store_url = ObjectStoreUrl::parse("s3://test-bucket").expect("test store URL");
        let store = machine
            .session
            .inner()
            .runtime_env()
            .object_store(&store_url)
            .expect("test store");
        store
            .put(&Path::from("records.json"), data.into())
            .await
            .expect("write JSON LINES object");
        let Plan::Query(plan) = dispatcher
            .build_logical_plan(machine)
            .await
            .expect("plan JSON LINES query")
            .expect("select plan");
        Arc::new(plan.df_plan.schema().as_arrow().clone())
    }

    fn field_names(fields: &datafusion::arrow::datatypes::Fields) -> Vec<&str> {
        fields.iter().map(|field| field.name().as_str()).collect()
    }

    fn struct_fields(data_type: &DataType) -> &datafusion::arrow::datatypes::Fields {
        match data_type {
            DataType::Struct(fields) => fields,
            DataType::List(item) => struct_fields(item.data_type()),
            other => panic!("expected a struct or list of structs, got {other}"),
        }
    }

    #[tokio::test]
    async fn json_lines_select_star_keeps_source_field_order() {
        let schema = json_lines_plan_schema(
            b"{\"z\":1,\"a b\":{\"y\":true,\"B\":[{\"k2\":1,\"k1\":2}]},\"A\":\"x\"}\n\n  \r\n{\"A\":\"y\",\"$c\":2,\"a b\":{\"x\":1}}\r\n",
            "SELECT * FROM S3Object",
        )
        .await;

        assert_eq!(field_names(schema.fields()), ["z", "a b", "A", "$c"]);
        let nested = struct_fields(schema.field_with_name("a b").expect("nested field").data_type());
        assert_eq!(field_names(nested), ["y", "B", "x"]);
        let listed = struct_fields(nested.find("B").expect("list field").1.data_type());
        assert_eq!(field_names(listed), ["k2", "k1"]);
    }

    #[tokio::test]
    async fn path_projections_are_named_after_their_last_key() {
        const DATA: &[u8] = b"{\"obj0\":{\"id\":\"id0\",\"inner\":{\"Key\":1}}}\n";
        for (sql, expected) in [
            ("SELECT s.obj0.id, s.obj0.inner.\"Key\" FROM S3Object s", ["id", "Key"].as_slice()),
            ("SELECT obj0.id FROM S3Object", &["id"]),
            ("SELECT s.obj0.id FROM S3Object s ORDER BY s.obj0.id", &["id"]),
            ("SELECT s.obj0.id, COUNT(*) FROM S3Object s GROUP BY s.obj0.id", &["id", "count(*)"]),
        ] {
            let schema = json_lines_plan_schema(DATA, sql).await;
            assert_eq!(field_names(schema.fields()), expected, "{sql}");
        }
    }

    #[tokio::test]
    async fn path_projection_names_do_not_clash_with_other_columns() {
        const DATA: &[u8] = b"{\"id\":\"top\",\"obj0\":{\"id\":\"id0\"}}\n";
        for sql in ["SELECT *, s.obj0.id FROM S3Object s", "SELECT s.*, s.obj0.id FROM S3Object s"] {
            let schema = json_lines_plan_schema(DATA, sql).await;
            assert_eq!(field_names(schema.fields()), ["id", "obj0", "s.obj0[id]"], "{sql}");
        }
        for sql in [
            "SELECT s.obj0.id FROM S3Object s ORDER BY s.id",
            "SELECT s.obj0.id FROM S3Object s ORDER BY id",
            "SELECT s.obj0.id FROM S3Object s ORDER BY upper(s.id)",
        ] {
            let schema = json_lines_plan_schema(DATA, sql).await;
            assert_eq!(field_names(schema.fields()), ["s.obj0[id]"], "{sql}");
        }
        let schema = json_lines_plan_schema(DATA, "SELECT s.obj0.id, (s.id) FROM S3Object s").await;
        assert_eq!(field_names(schema.fields()), ["s.obj0[id]", "id"]);
    }

    #[tokio::test]
    async fn path_aliases_do_not_collide_with_retained_path_names() {
        const DATA: &[u8] = br#"{"id":"top","obj0":{"id":"a"},"obj1":{"id":"b"},"obj2":{"s.obj0[id]":"c","obj0":"d"}}"#;
        for (sql, expected) in [
            (
                "SELECT s.obj0.id, s.obj1.id, s.obj2.\"s.obj0[id]\" FROM S3Object s",
                vec!["s.obj0[id]", "s.obj1[id]", "s.obj2[s.obj0[id]]"],
            ),
            (
                "SELECT s.obj2.\"s.obj0[id]\", s.obj1.id, s.obj0.id FROM S3Object s",
                vec!["s.obj2[s.obj0[id]]", "s.obj1[id]", "s.obj0[id]"],
            ),
            ("SELECT (s.obj0.id), s.obj2.\"s.obj0[id]\" FROM S3Object s", vec!["id", "s.obj0[id]"]),
            (
                "SELECT s.obj0.id, s.obj2.\"s.obj0[id]\" FROM S3Object s ORDER BY s.id",
                vec!["s.obj0[id]", "s.obj2[s.obj0[id]]"],
            ),
            ("SELECT s.obj2.obj0 FROM S3Object s ORDER BY s.obj0.id", vec!["s.obj2[obj0]"]),
            ("SELECT s.obj2.obj0 FROM S3Object s ORDER BY (s.obj0.id)", vec!["s.obj2[obj0]"]),
        ] {
            let schema = json_lines_plan_schema(DATA, sql).await;
            assert_eq!(field_names(schema.fields()), expected, "{sql}");
        }
    }

    const PATH_NAMES_DATA: &[u8] = br#"{"id":"A","x":"B","n":1,"obj":{"lower(s.id)":7,"count(*)":3,"id":"x","ID":"X","s.n":2,"s.n + Int64(1)":3},"obj0":{"id":"a"},"obj1":{"id":"b"},"obj2":{"s.obj0[id]":"c","obj0":"d"},"a":{"id":1},"b":{"id":2}}
"#;

    /// Plans and runs `sql` over a stored JSON LINES object through the
    /// production dispatcher. Returns the planned output names and the rows.
    async fn production_json_lines_query(bucket: &str, key: &str, sql: &str) -> QueryResult<(Vec<String>, Vec<Vec<String>>)> {
        let mut input = (*json_snapshot_input()).clone();
        input.bucket = bucket.to_owned();
        input.key = key.to_owned();
        input.request.expression = sql.to_owned();
        let input = Arc::new(input);
        let snapshot = snapshot_test_env().await.prepare_select_object_snapshot(bucket, key).await;
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(QueryContext { input }, sql.to_owned(), snapshot);
        let machine = dispatcher.build_query_state_machine(query).await?;
        let plan = dispatcher
            .build_logical_plan(Arc::clone(&machine))
            .await?
            .expect("SELECT should produce a logical plan");
        let Plan::Query(query_plan) = &plan;
        let names = query_plan
            .df_plan
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        let Output::StreamData(stream) = dispatcher.execute_logical_plan(plan, machine).await? else {
            panic!("SELECT should return rows");
        };
        let batches: Vec<_> = stream.try_collect().await?;
        let rows = batches
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(|row| {
                    batch
                        .columns()
                        .iter()
                        .map(|column| array_value_to_string(column, row).expect("display a result value"))
                        .collect()
                })
            })
            .collect();
        Ok((names, rows))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn production_path_alias_does_not_duplicate_a_retained_path_name() {
        const BUCKET: &str = "s3select-retained-path-name";
        const KEY: &str = "retained.jsonl";
        let env = snapshot_test_env().await;
        env.make_bucket(BUCKET, false).await;
        env.put_object_bytes(
            BUCKET,
            KEY,
            br#"{"obj0":{"id":"a"},"obj1":{"id":"b"},"obj2":{"s.obj0[id]":"c"}}
"#
            .to_vec(),
        )
        .await;
        let (names, rows) =
            production_json_lines_query(BUCKET, KEY, "SELECT s.obj0.id, s.obj1.id, s.obj2.\"s.obj0[id]\" FROM S3Object s")
                .await
                .expect("the query plans and runs");
        assert_eq!(names, ["s.obj0[id]", "s.obj1[id]", "s.obj2[s.obj0[id]]"]);
        assert_eq!(rows, [["a", "b", "c"]]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn production_path_projections_take_their_key_only_when_it_is_a_unique_output_name() {
        const BUCKET: &str = "s3select-path-projection-names";
        const KEY: &str = "names.jsonl";
        let env = snapshot_test_env().await;
        env.make_bucket(BUCKET, false).await;
        env.put_object_bytes(BUCKET, KEY, PATH_NAMES_DATA.to_vec()).await;
        let cases: &[(&str, &[&str])] = &[
            (
                "SELECT s.obj.\"lower(s.id)\", LOWER(s.id) FROM S3Object s",
                &["s.obj[lower(s.id)]", "lower(s.id)"],
            ),
            (
                "SELECT LOWER(s.id), s.obj.\"lower(s.id)\" FROM S3Object s",
                &["lower(s.id)", "s.obj[lower(s.id)]"],
            ),
            (
                "SELECT s.obj.\"count(*)\", COUNT(*) FROM S3Object s GROUP BY s.obj.\"count(*)\"",
                &["s.obj[count(*)]", "count(*)"],
            ),
            ("SELECT s.obj0.id, COUNT(*) FROM S3Object s GROUP BY s.obj0.id", &["id", "count(*)"]),
            ("SELECT s.obj0.id, LOWER(s.id) FROM S3Object s", &["id", "lower(s.id)"]),
            ("SELECT s.obj0.id, s.x AS id FROM S3Object s", &["s.obj0[id]", "id"]),
            ("SELECT s.x AS id, s.obj0.id FROM S3Object s", &["id", "s.obj0[id]"]),
            (
                "SELECT *, s.obj0.id FROM S3Object s",
                &["id", "x", "n", "obj", "obj0", "obj1", "obj2", "a", "b", "s.obj0[id]"],
            ),
            ("SELECT s.obj.ID, s.id FROM S3Object s", &["s.obj[id]", "id"]),
            ("SELECT s.obj.\"ID\", s.id FROM S3Object s", &["ID", "id"]),
            ("SELECT s.obj.\"s.n\", CAST(s.n AS INT) FROM S3Object s", &["s.obj[s.n]", "s.n"]),
            (
                "SELECT s.n + 1, s.obj.\"s.n + Int64(1)\" FROM S3Object s",
                &["s.n + Int64(1)", "s.obj[s.n + Int64(1)]"],
            ),
            ("SELECT s.obj0.id FROM S3Object s ORDER BY s.id", &["s.obj0[id]"]),
            ("SELECT s.obj0.id FROM S3Object s ORDER BY s.obj0.id", &["id"]),
            ("SELECT (s.obj0.id) FROM S3Object s", &["id"]),
            ("SELECT s.obj0.id, (s.id) FROM S3Object s", &["s.obj0[id]", "id"]),
            ("SELECT s.a.id, s.b.id FROM S3Object s", &["s.a[id]", "s.b[id]"]),
            ("SELECT s.a.id, s.b.id, s.obj2.obj0 FROM S3Object s", &["s.a[id]", "s.b[id]", "obj0"]),
            ("SELECT s.obj2.\"s.obj0[id]\", s.obj0.id FROM S3Object s", &["s.obj0[id]", "id"]),
            (
                "SELECT s.obj2.\"s.obj0[id]\", s.obj1.id, s.obj0.id FROM S3Object s",
                &["s.obj2[s.obj0[id]]", "s.obj1[id]", "s.obj0[id]"],
            ),
            (
                "SELECT s.obj2.\"s.obj0[id]\", s.obj0.id, LOWER(s.id) FROM S3Object s",
                &["s.obj0[id]", "id", "lower(s.id)"],
            ),
        ];
        for (sql, expected) in cases {
            let (names, _) = production_json_lines_query(BUCKET, KEY, sql)
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(names, *expected, "{sql}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn production_path_projection_naming_keeps_queries_planning() {
        const BUCKET: &str = "s3select-path-projection-planning";
        const KEY: &str = "planning.jsonl";
        let env = snapshot_test_env().await;
        env.make_bucket(BUCKET, false).await;
        env.put_object_bytes(BUCKET, KEY, PATH_NAMES_DATA.to_vec()).await;
        env.put_object_bytes(BUCKET, "no-top-level-id.jsonl", br#"{"obj0":{"id":"a"},"obj1":{"id":"b"}}"#.to_vec())
            .await;
        let mut failures = Vec::new();
        // GROUP BY resolves a SELECT alias when no input column has its name.
        for sql in [
            "SELECT s.obj0.id FROM S3Object s GROUP BY id",
            "SELECT s.obj0.id, s.obj1.id AS k FROM S3Object s GROUP BY id, k",
        ] {
            if let Err(error) = production_json_lines_query(BUCKET, "no-top-level-id.jsonl", sql).await {
                failures.push(format!("{sql}: {error}"));
            }
        }
        // Each query also plans when every path projection keeps DataFusion's name.
        for sql in [
            "SELECT s.obj0.id FROM S3Object s",
            "SELECT obj0.id FROM S3Object",
            "SELECT s.obj0.id FROM S3Object s WHERE s.obj0.id = 'a'",
            "SELECT s.obj0.id FROM S3Object s WHERE s.obj0.id IN ('a', 'b') LIMIT 1",
            "SELECT s.obj0.id FROM S3Object s LIMIT 0",
            "SELECT s.obj0.id FROM S3Object s ORDER BY s.obj0.id DESC LIMIT 1",
            "SELECT s.obj0.id FROM S3Object s ORDER BY id",
            "SELECT s.obj0.id FROM S3Object s ORDER BY s.id",
            "SELECT s.obj0.id FROM S3Object s ORDER BY upper(s.id)",
            "SELECT s.obj0.id AS k FROM S3Object s ORDER BY k",
            "SELECT s.obj0.id, s.obj2.obj0 FROM S3Object s ORDER BY s.obj0.id",
            "SELECT s.obj2.obj0 FROM S3Object s ORDER BY (s.obj0.id)",
            "SELECT s.obj0.id, s.id FROM S3Object s ORDER BY 2",
            "SELECT s.obj0.id FROM S3Object s GROUP BY s.obj0.id",
            "SELECT s.obj0.id, COUNT(*) FROM S3Object s GROUP BY s.obj0.id",
            "SELECT s.obj0.id, COUNT(*) AS id FROM S3Object s GROUP BY s.obj0.id",
            "SELECT COUNT(*), s.obj0.id FROM S3Object s GROUP BY s.obj0.id ORDER BY COUNT(*)",
            "SELECT COUNT(s.obj0.id) FROM S3Object s",
            "SELECT MAX(s.obj0.id) FROM S3Object s",
            "SELECT UPPER(s.obj0.id), s.obj0.id FROM S3Object s",
            "SELECT s.obj0.id, s.obj0.id = 'a' FROM S3Object s",
            "SELECT s.obj0.id, s.obj0.id AS x FROM S3Object s",
            "SELECT s.obj0.id, s.id FROM S3Object s",
            "SELECT s.obj0.id, (s.id) FROM S3Object s",
            "SELECT (s.obj0.id), s.obj2.\"s.obj0[id]\" FROM S3Object s",
            "SELECT s.obj0.id AS id, s.a.id FROM S3Object s",
            "SELECT s.obj0.id, s.x AS id FROM S3Object s",
            "SELECT s.obj0.id AS \"s.a[id]\", s.b.id FROM S3Object s",
            "SELECT s.obj.ID, s.id FROM S3Object s",
            "SELECT s.obj.\"ID\", LOWER(s.id) FROM S3Object s",
            "SELECT s.obj.id, s.obj0.id FROM S3Object s",
            "SELECT s.a.id, s.b.id FROM S3Object s",
            "SELECT s.a.id, s.b.id, s.obj2.obj0 FROM S3Object s",
            "SELECT *, s.obj0.id FROM S3Object s",
            "SELECT s.*, s.obj0.id FROM S3Object s",
            "SELECT s.obj.\"lower(s.id)\", LOWER(s.id) FROM S3Object s",
            "SELECT LOWER(s.id), s.obj.\"lower(s.id)\" FROM S3Object s",
            "SELECT s.obj.\"count(*)\", COUNT(*) FROM S3Object s GROUP BY s.obj.\"count(*)\"",
            "SELECT s.obj.\"s.n\", CAST(s.n AS INT) FROM S3Object s",
            "SELECT s.obj.\"s.n + Int64(1)\", s.n + 1 FROM S3Object s",
            "SELECT s.obj0.id, CAST(s.n AS INT) FROM S3Object s",
            "SELECT s.obj0.id, s.obj1.id, s.obj2.\"s.obj0[id]\" FROM S3Object s",
            "SELECT s.obj2.\"s.obj0[id]\", s.obj1.id, s.obj0.id FROM S3Object s",
            "SELECT s.obj2.\"s.obj0[id]\", s.obj0.id FROM S3Object s",
            "SELECT s.obj2.\"s.obj0[id]\", s.obj0.id, LOWER(s.id) FROM S3Object s",
            "SELECT (s.obj0.id), (s.obj1.id) FROM S3Object s",
            "SELECT s.obj.\"ID\", s.obj0.id FROM S3Object s",
        ] {
            match production_json_lines_query(BUCKET, KEY, sql).await {
                Ok((names, _)) if names.iter().collect::<std::collections::HashSet<_>>().len() != names.len() => {
                    failures.push(format!("{sql}: duplicate names {names:?}"));
                }
                Ok(_) => {}
                Err(error) => failures.push(format!("{sql}: {error}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[tokio::test]
    async fn csv_query_uses_custom_record_delimiter_across_file_partitions() {
        const ROW_COUNT: usize = 200_000;

        let mut input = test_input();
        let csv = input
            .request
            .input_serialization
            .csv
            .as_mut()
            .expect("test input should use CSV serialization");
        csv.file_header_info = Some(FileHeaderInfo::NONE);
        csv.record_delimiter = Some("^".to_string());
        let input = Arc::new(input);
        let admission = Arc::new(Semaphore::new(1));
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let scheduler = Arc::new(LocalScheduler {});
        let dispatcher = SimpleQueryDispatcherBuilder::default()
            .with_input(Arc::clone(&input))
            .with_default_table_provider(Arc::new(BaseTableProvider::default()))
            .with_session_factory(Arc::new(SessionCtxFactory::new(true).with_target_partitions(2)))
            .with_parser(Arc::new(DefaultParser::default()))
            .with_query_execution_factory(Arc::new(SqlQueryExecutionFactory::new(optimizer, scheduler)))
            .with_func_manager(Arc::new(SimpleFunctionMetadataManager::default()))
            .with_query_admission(Arc::clone(&admission))
            .with_query_timeout(Duration::from_secs(300))
            .build()
            .expect("query dispatcher should build");
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("query should acquire admission");
        let data = b"value^".repeat(ROW_COUNT);
        assert!(data.len() > 1024 * 1024);
        let store_url = ObjectStoreUrl::parse("s3://test-bucket").expect("test object store URL should be valid");
        let store = query_state_machine
            .session
            .inner()
            .runtime_env()
            .object_store(&store_url)
            .expect("test object store should be registered");
        store
            .put(&Path::from("test.csv"), data.into())
            .await
            .expect("large CSV fixture should be stored");

        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&query_state_machine))
            .await
            .expect("query should build a logical plan")
            .expect("select query should produce a logical plan");
        let output = dispatcher
            .execute_logical_plan(logical_plan, query_state_machine)
            .await
            .expect("query should execute");
        let mut stream = output
            .into_record_batch_stream()
            .expect("select query should return a record batch stream");
        let mut row_count = 0;
        while let Some(batch) = stream.next().await {
            row_count += batch.expect("query batch should be valid").num_rows();
        }

        assert_eq!(row_count, ROW_COUNT);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn rejects_query_when_admission_is_saturated() {
        let admission = Arc::new(Semaphore::new(1));
        let _held_permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let (dispatcher, input) = test_dispatcher(admission, Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());

        let result = dispatcher.execute_query(&query).await;

        assert!(matches!(
            result,
            Err(ref err) if matches!(err.s3_select_policy_error(), Some(SelectError::QueryConcurrencyLimit))
        ));
    }

    #[tokio::test]
    async fn reserved_admission_is_handed_to_tracker_without_reacquiring() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let reservation = dispatcher.try_reserve_query().expect("query reservation should succeed");
        assert_eq!(admission.available_permits(), 0);

        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let query_state_machine = dispatcher
            .build_query_state_machine_inner(query, Some(reservation))
            .await
            .expect("reserved query should not acquire a second permit");

        assert_eq!(admission.available_permits(), 0);
        drop(query_state_machine);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn reserved_admission_rejects_a_foreign_semaphore() {
        let admission = Arc::new(Semaphore::new(1));
        let foreign_admission = Arc::new(Semaphore::new(1));
        let foreign_permit = Arc::clone(&foreign_admission)
            .try_acquire_owned()
            .expect("foreign permit should be available");
        let reservation = QueryAdmission::new(Arc::new(foreign_permit));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());

        let result = dispatcher.build_query_state_machine_inner(query, Some(reservation)).await;

        assert!(matches!(result, Err(QueryError::Cancel)));
        assert_eq!(admission.available_permits(), 1);
        assert_eq!(foreign_admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn staged_query_rejects_when_admission_is_saturated() {
        let admission = Arc::new(Semaphore::new(1));
        let _held_permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let (dispatcher, input) = test_dispatcher(admission, Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());

        let result = dispatcher.build_query_state_machine(query).await;

        assert!(matches!(
            result,
            Err(ref err) if matches!(err.s3_select_policy_error(), Some(SelectError::QueryConcurrencyLimit))
        ));
    }

    #[tokio::test]
    async fn untracked_query_state_machine_cannot_bypass_limits() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(admission, Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let session = SessionCtxFactory::new(true)
            .create_session_ctx(query.context())
            .await
            .expect("untracked session should be available for compatibility");
        let query_state_machine = Arc::new(QueryStateMachine::begin(query, session));

        let result = dispatcher.build_logical_plan(query_state_machine).await;

        assert!(matches!(result, Err(QueryError::Cancel)));
    }

    #[tokio::test]
    async fn unprepared_tracked_session_rejects_source_path_expansion() {
        let mut input = test_input();
        input.key = "test.json".to_string();
        input.request.expression = "SELECT * FROM S3Object.employees".to_string();
        input.request.input_serialization = InputSerialization {
            json: Some(JsonInput {
                r#type: Some(JsonType::DOCUMENT),
            }),
            ..Default::default()
        };
        input.request.output_serialization = OutputSerialization {
            json: Some(JsonOutput::default()),
            ..Default::default()
        };
        let input = Arc::new(input);
        let admission = Arc::new(Semaphore::new(1));
        let optimizer = Arc::new(CascadeOptimizerBuilder::default().build());
        let scheduler = Arc::new(LocalScheduler {});
        let dispatcher = test_dispatcher_for_input(
            Arc::clone(&input),
            Arc::clone(&admission),
            Duration::from_secs(300),
            Arc::new(SqlQueryExecutionFactory::new(optimizer, scheduler)),
        );
        let query = Query::new(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
        );
        let permit = Arc::clone(&admission).acquire_owned().await.expect("admission permit");
        let tracker = QueryExecutionTracker::new(
            &dispatcher.query_execution_owner,
            Arc::new(permit),
            Instant::now() + Duration::from_secs(300),
            300,
        );
        let session = SessionCtxFactory::new(true)
            .create_session_ctx_with_tracker_and_memory_limit(
                query.context(),
                tracker.clone(),
                DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES,
            )
            .await
            .expect("test session");
        assert!(tracker.mark_admitted(&dispatcher.query_execution_owner));
        let state_machine =
            Arc::new(QueryStateMachine::begin_tracked(query, session, tracker).expect("tracked state machine should be valid"));

        let result = dispatcher.build_logical_plan(state_machine).await;

        assert!(matches!(
            result,
            Err(ref error) if matches!(error.s3_select_policy_error(), Some(SelectError::DataSourcePathUnsupported))
        ));
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unprepared_tracked_session_preserves_root_scalar_bindings() {
        for (bucket, expression) in [
            ("s3select-unprepared-root-scalar-alias", "SELECT V FROM S3Object AS V"),
            ("s3select-unprepared-root-wildcard", "SELECT _1 FROM S3Object[*]"),
        ] {
            let mut input = test_input();
            input.bucket = bucket.to_string();
            input.key = "input.json".to_string();
            input.request.expression = expression.to_string();
            input.request.input_serialization = InputSerialization {
                json: Some(JsonInput {
                    r#type: Some(JsonType::DOCUMENT),
                }),
                ..Default::default()
            };
            input.request.output_serialization = OutputSerialization {
                json: Some(JsonOutput::default()),
                ..Default::default()
            };
            let input = Arc::new(input);
            let env = snapshot_test_env().await;
            env.make_bucket(&input.bucket, false).await;
            env.put_object_bytes(&input.bucket, &input.key, br#"["one","two"]"#.to_vec())
                .await;
            let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
            let dispatcher = production_dispatcher(Arc::clone(&input));
            let query = Query::new_with_snapshot(
                QueryContext {
                    input: Arc::clone(&input),
                },
                input.request.expression.clone(),
                Arc::clone(&snapshot),
            );
            let permit = Arc::clone(&dispatcher.query_admission)
                .acquire_owned()
                .await
                .expect("query permit should be available");
            let tracker = QueryExecutionTracker::new(
                &dispatcher.query_execution_owner,
                Arc::new(permit),
                Instant::now() + Duration::from_secs(300),
                300,
            );
            let session = SessionCtxFactory::new(false)
                .create_session_ctx_with_snapshot_and_tracker_and_memory_limit(
                    query.context(),
                    snapshot,
                    tracker.clone(),
                    DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES,
                )
                .await
                .expect("legacy session should preserve the root scalar binding");
            assert!(tracker.mark_admitted(&dispatcher.query_execution_owner));
            let state_machine = Arc::new(
                QueryStateMachine::begin_tracked(query, session, tracker).expect("tracked state machine should be valid"),
            );

            let logical_plan = dispatcher
                .build_logical_plan(Arc::clone(&state_machine))
                .await
                .expect("unprepared query should plan")
                .expect("SELECT should produce a logical plan");
            let values = collect_utf8_output(
                dispatcher
                    .execute_logical_plan(logical_plan, state_machine)
                    .await
                    .expect("unprepared query should execute"),
            )
            .await;

            assert_eq!(values, ["one", "two"]);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn json_document_schema_prefix_is_counted_once() {
        const DOCUMENT: &[u8] = br#"["one","two"]"#;
        let mut input = test_input();
        input.bucket = "s3select-json-document-metrics".to_string();
        input.key = "input.json".to_string();
        input.request.expression = "SELECT _1 FROM S3Object[*]".to_string();
        input.request.input_serialization = InputSerialization {
            json: Some(JsonInput {
                r#type: Some(JsonType::DOCUMENT),
            }),
            ..Default::default()
        };
        input.request.output_serialization = OutputSerialization {
            json: Some(JsonOutput::default()),
            ..Default::default()
        };
        let input = Arc::new(input);
        let env = snapshot_test_env().await;
        env.make_bucket(&input.bucket, false).await;
        env.put_object_bytes(&input.bucket, &input.key, DOCUMENT.to_vec()).await;
        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );
        let state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("build tracked JSON DOCUMENT query");
        let input_metrics = Arc::clone(state_machine.query.input_metrics());

        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&state_machine))
            .await
            .expect("JSON DOCUMENT query should plan")
            .expect("SELECT should produce a logical plan");
        let expected_bytes = u64::try_from(DOCUMENT.len()).expect("fixture size should fit in u64");
        assert_eq!(input_metrics.snapshot().bytes_scanned, expected_bytes);
        assert_eq!(input_metrics.snapshot().bytes_processed, expected_bytes);

        let values = collect_utf8_output(
            dispatcher
                .execute_logical_plan(logical_plan, state_machine)
                .await
                .expect("JSON DOCUMENT query should execute"),
        )
        .await;
        assert_eq!(values, ["one", "two"]);
        assert_eq!(input_metrics.snapshot().bytes_scanned, expected_bytes);
        assert_eq!(input_metrics.snapshot().bytes_processed, expected_bytes);
    }

    #[tokio::test]
    async fn staged_query_rejects_unbound_session() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let untracked_session = SessionCtxFactory::new(true)
            .create_session_ctx(query.context())
            .await
            .expect("untracked session should be available");
        let mut query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("staged query should acquire admission");
        let query_tracker = query_state_machine
            .query_tracker()
            .cloned()
            .expect("staged query should retain its tracker");
        assert!(matches!(
            QueryStateMachine::begin_tracked(query_state_machine.query.clone(), untracked_session.clone(), query_tracker),
            Err(QueryError::Cancel)
        ));
        Arc::get_mut(&mut query_state_machine)
            .expect("test should hold the only state machine reference")
            .session = untracked_session;

        assert!(matches!(
            dispatcher.build_logical_plan(query_state_machine).await,
            Err(QueryError::Cancel)
        ));
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn staged_execution_rejects_session_replaced_after_planning() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let untracked_session = SessionCtxFactory::new(true)
            .create_session_ctx(query.context())
            .await
            .expect("untracked session should be available");
        let mut query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("staged query should acquire admission");
        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&query_state_machine))
            .await
            .expect("staged query should build a logical plan")
            .expect("select query should produce a logical plan");
        Arc::get_mut(&mut query_state_machine)
            .expect("test should hold the only state machine reference")
            .session = untracked_session;

        assert!(matches!(
            dispatcher.execute_logical_plan(logical_plan, query_state_machine).await,
            Err(QueryError::Cancel)
        ));
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn times_out_during_query_setup() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher_with_factory(
            Arc::clone(&admission),
            Duration::from_millis(1),
            Arc::new(PendingQueryExecutionFactory),
        );
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());

        let result = tokio::time::timeout(Duration::from_secs(1), dispatcher.execute_query(&query))
            .await
            .expect("dispatcher should enforce its query setup timeout");

        assert!(matches!(
            result,
            Err(ref err) if matches!(err.s3_select_policy_error(), Some(SelectError::QueryTimeout { seconds: 0 }))
        ));
        // A timed-out request can leave a blocking parser holding admission.
        let permit = tokio::time::timeout(Duration::from_secs(2), admission.acquire())
            .await
            .expect("setup worker should release admission")
            .expect("query admission should remain open");
        drop(permit);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn staged_query_execution_rejects_expired_tracker() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher_with_factory(
            Arc::clone(&admission),
            Duration::from_secs(300),
            Arc::new(PendingQueryExecutionFactory),
        );
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("staged query should acquire admission");
        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&query_state_machine))
            .await
            .expect("staged query should build a logical plan")
            .expect("select query should produce a logical plan");
        query_state_machine
            .query_tracker()
            .expect("staged query should retain its tracker")
            .expire(&dispatcher.query_execution_owner);

        assert!(matches!(
            dispatcher.execute_logical_plan(logical_plan, query_state_machine).await,
            Err(ref err) if matches!(err.s3_select_policy_error(), Some(SelectError::QueryTimeout { seconds: 300 }))
        ));
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn staged_query_stream_owns_shared_admission_tracker() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("staged query should acquire admission");
        let retained_state_machine = Arc::clone(&query_state_machine);
        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&query_state_machine))
            .await
            .expect("staged query should build a logical plan")
            .expect("select query should produce a logical plan");
        let output = dispatcher
            .execute_logical_plan(logical_plan, query_state_machine)
            .await
            .expect("staged query should start execution");

        assert!(Arc::clone(&admission).try_acquire_owned().is_err());
        drop(output);
        assert_eq!(admission.available_permits(), 1);
        assert!(matches!(
            dispatcher.build_logical_plan(retained_state_machine).await,
            Err(QueryError::Cancel)
        ));
    }

    #[tokio::test]
    async fn staged_query_rejects_duplicate_phase_calls() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("staged query should acquire admission");
        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&query_state_machine))
            .await
            .expect("staged query should build a logical plan")
            .expect("select query should produce a logical plan");

        assert!(matches!(
            dispatcher.build_logical_plan(Arc::clone(&query_state_machine)).await,
            Err(QueryError::Cancel)
        ));

        let duplicate_plan = logical_plan.clone();
        let output = dispatcher
            .execute_logical_plan(logical_plan, Arc::clone(&query_state_machine))
            .await
            .expect("first staged execution should start");
        assert!(matches!(
            dispatcher.execute_logical_plan(duplicate_plan, query_state_machine).await,
            Err(QueryError::Cancel)
        ));
        assert_eq!(admission.available_permits(), 0);

        drop(output);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn reused_query_gets_execution_local_input_metrics() {
        let admission = Arc::new(Semaphore::new(2));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());

        let first = dispatcher
            .build_query_state_machine(query.clone())
            .await
            .expect("first execution state");
        let second = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("second execution state");

        assert!(!Arc::ptr_eq(first.query.input_metrics(), second.query.input_metrics()));
        drop((first, second));
        assert_eq!(admission.available_permits(), 2);
    }

    #[tokio::test]
    async fn dispatching_a_reused_query_returns_execution_local_input_metrics() {
        let env = snapshot_test_env().await;
        let mut input = test_input();
        input.bucket = "s3select-reused-query-metrics".to_string();
        input.key = "input.csv".to_string();
        let input = Arc::new(input);
        env.make_bucket(&input.bucket, false).await;
        env.put_object_bytes(&input.bucket, &input.key, b"name\nAlice\n".to_vec())
            .await;
        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );

        let (first_query, first_output) = dispatcher.dispatch_query(&query).await.expect("first dispatch should start");
        let (second_query, second_output) = dispatcher.dispatch_query(&query).await.expect("second dispatch should start");

        assert!(!Arc::ptr_eq(first_query.input_metrics(), second_query.input_metrics()));
        assert!(!Arc::ptr_eq(query.input_metrics(), first_query.input_metrics()));
        assert!(!Arc::ptr_eq(query.input_metrics(), second_query.input_metrics()));
        drop((first_output, second_output));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_planning_claim_has_single_winner() {
        let admission = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let owner = QueryExecutionOwner::new();
        let query_tracker = QueryExecutionTracker::new(&owner, Arc::new(permit), Instant::now() + Duration::from_secs(300), 300);
        assert!(query_tracker.mark_admitted(&owner));
        const CONTENDERS: usize = 16;
        let barrier = Arc::new(Barrier::new(CONTENDERS + 1));
        let mut claims = Vec::with_capacity(CONTENDERS);
        for _ in 0..CONTENDERS {
            let task_barrier = Arc::clone(&barrier);
            let task_tracker = query_tracker.clone();
            let task_owner = owner.clone();
            claims.push(tokio::spawn(async move {
                task_barrier.wait().await;
                task_tracker.claim_planning(&task_owner)
            }));
        }
        barrier.wait().await;

        let mut successful_claims = 0;
        for claim in claims {
            successful_claims += usize::from(claim.await.expect("planning claim task should finish"));
        }
        assert_eq!(successful_claims, 1);
        query_tracker.finish(&owner);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn staged_query_deadline_releases_retained_admission() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission semaphore should remain open");
        let query_tracker = QueryExecutionTracker::new(
            &dispatcher.query_execution_owner,
            Arc::new(permit),
            Instant::now() + Duration::from_millis(100),
            1,
        );
        let session = SessionCtxFactory::new(true)
            .create_session_ctx_with_tracker_and_memory_limit(
                query.context(),
                query_tracker.clone(),
                DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES,
            )
            .await
            .expect("tracked test session should be available");
        assert!(query_tracker.mark_admitted(&dispatcher.query_execution_owner));
        let query_state_machine = Arc::new(
            QueryStateMachine::begin_tracked(query, session, query_tracker)
                .expect("tracked state machine should accept its bound session"),
        );

        wait_for_query_timeout(
            query_state_machine
                .query_tracker()
                .expect("tracked query should retain its tracker"),
        )
        .await;

        assert_eq!(admission.available_permits(), 1);
        assert!(matches!(
            dispatcher.build_logical_plan(query_state_machine).await,
            Err(ref err) if matches!(err.s3_select_policy_error(), Some(SelectError::QueryTimeout { seconds: 1 }))
        ));
    }

    #[tokio::test]
    async fn planned_query_deadline_releases_retained_admission() {
        let admission = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let owner = QueryExecutionOwner::new();
        let query_tracker = QueryExecutionTracker::new(&owner, Arc::new(permit), Instant::now() + Duration::from_millis(10), 1);
        assert!(query_tracker.mark_admitted(&owner));
        assert!(query_tracker.claim_planning(&owner));
        assert!(query_tracker.mark_planned(&owner));

        wait_for_query_timeout(&query_tracker).await;

        assert_eq!(query_tracker.status(), QueryExecutionStatus::TimedOut);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn active_phase_deadline_waits_for_phase_drop() {
        let setup_admission = Arc::new(Semaphore::new(1));
        let setup_permit = Arc::clone(&setup_admission)
            .acquire_owned()
            .await
            .expect("setup permit should be available");
        let setup_owner = QueryExecutionOwner::new();
        let setup_tracker =
            QueryExecutionTracker::new(&setup_owner, Arc::new(setup_permit), Instant::now() + Duration::from_millis(10), 1);
        let setup_guard = QueryPhaseGuard::new(&setup_tracker, &setup_owner);

        wait_for_query_timeout(&setup_tracker).await;

        assert_eq!(setup_tracker.status(), QueryExecutionStatus::TimedOut);
        assert_eq!(setup_admission.available_permits(), 0);
        drop(setup_guard);
        assert_eq!(setup_admission.available_permits(), 1);

        let planning_admission = Arc::new(Semaphore::new(1));
        let planning_permit = Arc::clone(&planning_admission)
            .acquire_owned()
            .await
            .expect("planning permit should be available");
        let planning_owner = QueryExecutionOwner::new();
        let planning_tracker =
            QueryExecutionTracker::new(&planning_owner, Arc::new(planning_permit), Instant::now() + Duration::from_millis(10), 1);
        assert!(planning_tracker.mark_admitted(&planning_owner));
        assert!(planning_tracker.claim_planning(&planning_owner));
        let planning_guard = QueryPhaseGuard::new(&planning_tracker, &planning_owner);

        wait_for_query_timeout(&planning_tracker).await;

        assert_eq!(planning_tracker.status(), QueryExecutionStatus::TimedOut);
        assert_eq!(planning_admission.available_permits(), 0);
        drop(planning_guard);
        assert_eq!(planning_admission.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn post_deadline_result_drops_before_admission_release() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, _) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let query_tracker = QueryExecutionTracker::new(
            &dispatcher.query_execution_owner,
            Arc::new(permit),
            Instant::now() + Duration::from_millis(10),
            1,
        );
        let (drop_started_tx, drop_started_rx) = std::sync::mpsc::channel();
        let (release_drop_tx, release_drop_rx) = std::sync::mpsc::channel();
        let _phase_guard = QueryPhaseGuard::new(&query_tracker, &dispatcher.query_execution_owner);
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        let mut result = std::pin::pin!(dispatcher.run_with_query_deadline(&query_tracker, async move {
            finish_rx.await.expect("the test should complete the query");
            Ok(BlockingDrop {
                started: drop_started_tx,
                release: release_drop_rx,
            })
        }));

        // Enter the phase before its deadline, then make the result ready for
        // the first poll after it. A late first poll would skip the query.
        assert!(futures::poll!(result.as_mut()).is_pending());
        tokio::time::advance(Duration::from_millis(20)).await;
        finish_tx.send(()).expect("the query should still be pending");

        let observed = Arc::clone(&admission);
        let observer = tokio::task::spawn_blocking(move || {
            drop_started_rx.recv().expect("post-deadline result should be dropped");
            let permits = observed.available_permits();
            release_drop_tx.send(()).expect("release result drop");
            permits
        });
        assert!(matches!(
            result.await,
            Err(ref err) if matches!(err.s3_select_policy_error(), Some(SelectError::QueryTimeout { seconds: 1 }))
        ));
        assert_eq!(observer.await.expect("drop observer task should finish"), 0);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn staged_query_planning_error_releases_admission() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM".to_string());
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("staged query should acquire admission");
        let retained_state_machine = Arc::clone(&query_state_machine);

        assert!(matches!(
            dispatcher.build_logical_plan(query_state_machine).await,
            Err(QueryError::Parser { .. })
        ));
        assert_eq!(admission.available_permits(), 1);
        assert!(matches!(
            dispatcher.build_logical_plan(retained_state_machine).await,
            Err(QueryError::Cancel)
        ));
    }

    #[tokio::test]
    async fn invalid_sql_precedes_malformed_json_snapshot_read() {
        let mut input = json_snapshot_input();
        let input_mut = Arc::make_mut(&mut input);
        input_mut.bucket = "s3select-invalid-sql-precedence".to_string();
        input_mut.key = "malformed.json".to_string();
        input_mut.request.expression = "SELECT * FROM".to_string();
        input_mut.request.input_serialization.json.as_mut().unwrap().r#type = Some(JsonType::DOCUMENT);

        let env = snapshot_test_env().await;
        env.make_bucket(&input.bucket, false).await;
        env.put_object_bytes(&input.bucket, &input.key, b"{bad".to_vec()).await;
        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("invalid SQL should remain a planning-phase error");

        assert!(matches!(
            dispatcher.build_logical_plan(query_state_machine).await,
            Err(QueryError::Parser { .. })
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_execution_start_drops_future_before_releasing_admission() {
        let admission = Arc::new(Semaphore::new(1));
        let (drop_started_tx, drop_started_rx) = std::sync::mpsc::channel();
        let (release_drop_tx, release_drop_rx) = std::sync::mpsc::channel();
        let (dispatcher, input) = test_dispatcher_with_factory(
            Arc::clone(&admission),
            Duration::from_secs(300),
            Arc::new(DropBlockingPendingQueryExecutionFactory {
                drop_guard: std::sync::Mutex::new(Some(BlockingDrop {
                    started: drop_started_tx,
                    release: release_drop_rx,
                })),
            }),
        );
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("staged query should acquire admission");
        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&query_state_machine))
            .await
            .expect("staged query should build a logical plan")
            .expect("select query should produce a logical plan");
        let retained_state_machine = Arc::clone(&query_state_machine);
        let task_dispatcher = Arc::clone(&dispatcher);
        let mut execution =
            Box::pin(async move { task_dispatcher.execute_logical_plan(logical_plan, query_state_machine).await });

        assert!(futures::poll!(execution.as_mut()).is_pending());
        let drop_task = tokio::task::spawn_blocking(move || drop(execution));
        tokio::task::spawn_blocking(move || drop_started_rx.recv())
            .await
            .expect("drop observer task should finish")
            .expect("cancelled execution future should be dropped");

        assert_eq!(admission.available_permits(), 0);
        release_drop_tx.send(()).expect("release execution future drop");
        drop_task.await.expect("execution drop task should finish");
        assert_eq!(admission.available_permits(), 1);
        assert!(matches!(
            dispatcher.build_logical_plan(retained_state_machine).await,
            Err(QueryError::Cancel)
        ));
    }

    #[tokio::test]
    async fn forged_query_tracker_cannot_bypass_dispatcher_admission() {
        let admission = Arc::new(Semaphore::new(1));
        let (dispatcher, input) = test_dispatcher(Arc::clone(&admission), Duration::from_secs(300));
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let forged_permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("forged permit should be available");
        let forged_owner = QueryExecutionOwner::new();
        let forged_tracker =
            QueryExecutionTracker::new(&forged_owner, Arc::new(forged_permit), Instant::now() + Duration::from_secs(300), 300);
        assert!(forged_tracker.mark_admitted(&forged_owner));
        forged_tracker.finish(&dispatcher.query_execution_owner);
        forged_tracker.expire(&dispatcher.query_execution_owner);
        assert_eq!(forged_tracker.status(), QueryExecutionStatus::Active);
        assert_eq!(admission.available_permits(), 0);
        let session = SessionCtxFactory::new(true)
            .create_session_ctx_with_tracker_and_memory_limit(
                query.context(),
                forged_tracker.clone(),
                DEFAULT_S3SELECT_MEMORY_LIMIT_BYTES,
            )
            .await
            .expect("tracked test session should be available");
        let query_state_machine = Arc::new(
            QueryStateMachine::begin_tracked(query, session, forged_tracker)
                .expect("forged state machine should accept its own bound session"),
        );
        let retained_state_machine = Arc::clone(&query_state_machine);

        assert!(matches!(
            dispatcher.build_logical_plan(query_state_machine).await,
            Err(QueryError::Cancel)
        ));
        assert_eq!(admission.available_permits(), 0);
        drop(retained_state_machine);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn query_stream_releases_permit_after_timeout() {
        let admission = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let inner_dropped = Arc::new(AtomicBool::new(false));
        let drop_signal = DropSignal(Arc::clone(&inner_dropped));
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream::poll_fn(move |_| {
                let _drop_signal = &drop_signal;
                Poll::Pending::<Option<Result<RecordBatch, DataFusionError>>>
            }),
        ));
        let (owner, query_tracker) = test_query_tracker(permit, Instant::now() + Duration::from_millis(10), 300);
        let mut output = Box::pin(TrackedRecordBatchStream::new(inner, query_tracker, owner));

        let err = output
            .next()
            .await
            .expect("timeout error")
            .expect_err("expired query must fail");
        let DataFusionError::External(source) = err else {
            panic!("expected external query error");
        };
        assert!(matches!(
            source.downcast_ref::<SelectError>(),
            Some(SelectError::QueryTimeout { seconds: 300 })
        ));
        assert!(inner_dropped.load(Ordering::SeqCst));
        assert_eq!(admission.available_permits(), 1);
        assert!(output.next().await.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stream_handoff_panic_releases_admission_after_inner_drop() {
        let admission = Arc::new(Semaphore::new(1));
        let inner_dropped = Arc::new(AtomicBool::new(false));
        let (drop_started_tx, drop_started_rx) = std::sync::mpsc::channel();
        let (release_drop_tx, release_drop_rx) = std::sync::mpsc::channel();
        let (dispatcher, input) = test_dispatcher_with_factory(
            Arc::clone(&admission),
            Duration::from_secs(300),
            Arc::new(PanickingSchemaQueryExecutionFactory {
                dropped: Arc::clone(&inner_dropped),
                drop_guard: std::sync::Mutex::new(Some(BlockingDrop {
                    started: drop_started_tx,
                    release: release_drop_rx,
                })),
            }),
        );
        let query = Query::new(QueryContext { input }, "SELECT * FROM S3Object".to_string());
        let query_state_machine = dispatcher
            .build_query_state_machine(query)
            .await
            .expect("staged query should acquire admission");
        let logical_plan = dispatcher
            .build_logical_plan(Arc::clone(&query_state_machine))
            .await
            .expect("staged query should build a logical plan")
            .expect("select query should produce a logical plan");
        let retained_state_machine = Arc::clone(&query_state_machine);
        let task_dispatcher = Arc::clone(&dispatcher);
        let task = tokio::spawn(async move { task_dispatcher.execute_logical_plan(logical_plan, query_state_machine).await });
        tokio::task::spawn_blocking(move || drop_started_rx.recv())
            .await
            .expect("drop observer task should finish")
            .expect("panicking stream should start dropping");

        assert!(inner_dropped.load(Ordering::SeqCst));
        assert_eq!(admission.available_permits(), 0);
        release_drop_tx.send(()).expect("release stream drop");
        let Err(join_error) = task.await else {
            panic!("stream schema should panic");
        };
        assert!(join_error.is_panic());
        assert_eq!(admission.available_permits(), 1);
        assert_eq!(
            retained_state_machine
                .query_tracker()
                .expect("staged query should retain its tracker")
                .status(),
            QueryExecutionStatus::Finished
        );
    }

    #[tokio::test]
    async fn query_deadline_releases_resources_without_polling_stream() {
        let admission = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let inner_dropped = Arc::new(AtomicBool::new(false));
        let drop_signal = DropSignal(Arc::clone(&inner_dropped));
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream::poll_fn(move |_| {
                let _drop_signal = &drop_signal;
                Poll::Pending::<Option<Result<RecordBatch, DataFusionError>>>
            }),
        ));
        let (owner, query_tracker) = test_query_tracker(permit, Instant::now() + Duration::from_millis(10), 300);
        let _output = TrackedRecordBatchStream::new(inner, query_tracker, owner);

        let recovered_permit = tokio::time::timeout(Duration::from_secs(5), Arc::clone(&admission).acquire_owned())
            .await
            .expect("deadline should release the admission permit")
            .expect("admission semaphore should remain open");

        assert!(inner_dropped.load(Ordering::SeqCst));
        drop(recovered_permit);
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn query_stream_releases_permit_after_completion() {
        let admission = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream::empty::<Result<RecordBatch, DataFusionError>>(),
        ));
        let (owner, query_tracker) = test_query_tracker(permit, Instant::now() + Duration::from_secs(300), 300);
        let mut output = Box::pin(TrackedRecordBatchStream::new(inner, query_tracker, owner));

        assert!(output.next().await.is_none());
        assert_eq!(admission.available_permits(), 1);
    }

    #[tokio::test]
    async fn query_timeout_during_inner_poll_returns_error() {
        let admission = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream::pending::<Result<RecordBatch, DataFusionError>>(),
        ));
        let (owner, query_tracker) = test_query_tracker(permit, Instant::now() + Duration::from_secs(300), 300);
        let mut output = Box::pin(TrackedRecordBatchStream::new(inner, query_tracker, owner));
        let deadline_state = Arc::clone(&output.state);
        let poll_state = Arc::clone(&deadline_state);
        *deadline_state.inner.lock() = Some(Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream::poll_fn(move |_| {
                poll_state.query_tracker.expire(&poll_state.query_execution_owner);
                Poll::Ready(None::<Result<RecordBatch, DataFusionError>>)
            }),
        )));

        let err = output
            .next()
            .await
            .expect("timeout error")
            .expect_err("timeout racing with inner poll must fail");
        let DataFusionError::External(source) = err else {
            panic!("expected external query error");
        };
        assert!(matches!(
            source.downcast_ref::<SelectError>(),
            Some(SelectError::QueryTimeout { seconds: 300 })
        ));
        assert_eq!(admission.available_permits(), 1);
        assert!(output.next().await.is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn timeout_drops_late_stream_item_before_releasing_admission() {
        let admission = Arc::new(Semaphore::new(1));
        let permit = Arc::clone(&admission)
            .acquire_owned()
            .await
            .expect("admission permit should be available");
        let (drop_started_tx, drop_started_rx) = std::sync::mpsc::channel();
        let (release_drop_tx, release_drop_rx) = std::sync::mpsc::channel();
        let mut drop_guard = Some(BlockingError {
            started: drop_started_tx,
            release: std::sync::Mutex::new(release_drop_rx),
        });
        let inner = Box::pin(RecordBatchStreamAdapter::new(
            Arc::new(Schema::empty()),
            stream::poll_fn(move |_| {
                std::thread::sleep(Duration::from_millis(20));
                Poll::Ready(Some(Err(DataFusionError::External(Box::new(
                    drop_guard.take().expect("late item should be returned once"),
                )))))
            }),
        ));
        let (owner, query_tracker) = test_query_tracker(permit, Instant::now() + Duration::from_millis(10), 1);
        let mut output = Box::pin(TrackedRecordBatchStream::new(inner, query_tracker, owner));
        let task = tokio::spawn(async move {
            let result = output.next().await;
            (result, output)
        });
        tokio::task::spawn_blocking(move || drop_started_rx.recv())
            .await
            .expect("drop observer task should finish")
            .expect("late stream item should start dropping");

        assert_eq!(admission.available_permits(), 0);
        release_drop_tx.send(()).expect("release late item drop");
        let (result, mut output) = task.await.expect("stream poll task should finish");
        let error = result
            .expect("timeout error should be returned")
            .expect_err("late item must be replaced by a timeout");
        let DataFusionError::External(source) = error else {
            panic!("expected external query error");
        };
        assert!(matches!(
            source.downcast_ref::<SelectError>(),
            Some(SelectError::QueryTimeout { seconds: 1 })
        ));
        assert_eq!(admission.available_permits(), 1);
        assert!(output.next().await.is_none());
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn path_alias_does_not_collide_with_computed_output_name() {
        let mut input = (*json_snapshot_input()).clone();
        input.bucket = "s3select-review-name-collision".to_string();
        input.key = "collision.jsonl".to_string();
        input.request.expression = "SELECT s.obj.\"lower(s.id)\", LOWER(s.id) FROM S3Object s".to_string();
        let input = Arc::new(input);
        let env = snapshot_test_env().await;
        env.make_bucket(&input.bucket, false).await;
        env.put_object_bytes(&input.bucket, &input.key, b"{\"id\":\"A\",\"obj\":{\"lower(s.id)\":7}}\n".to_vec())
            .await;
        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );
        let machine = dispatcher.build_query_state_machine(query).await.expect("production session");
        let result = dispatcher.build_logical_plan(Arc::clone(&machine)).await;
        if let Err(error) = &result {
            panic!(
                "real production planner rejected a previously valid query: {error}; S3 classification={:?}",
                error.s3_select_policy_error()
            );
        }
        let plan = result.expect("valid production query").expect("query plan");
        let Plan::Query(query_plan) = &plan;
        let schema = query_plan.df_plan.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_ne!(schema.field(0).name(), schema.field(1).name());
        let output = dispatcher
            .execute_logical_plan(plan, machine)
            .await
            .expect("execute production query");
        let Output::StreamData(stream) = output else {
            panic!("query must return rows");
        };
        let batches: Vec<_> = stream.try_collect().await.expect("read production result");
        assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
        let batch = batches.iter().find(|batch| batch.num_rows() == 1).expect("one result row");
        let key = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("integer key");
        let lower = batch
            .column(1)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("lowercase string");
        assert_eq!(key.value(0), 7);
        assert_eq!(lower.value(0), "a");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn path_alias_does_not_collide_with_computed_sort_name() {
        let mut input = (*json_snapshot_input()).clone();
        input.bucket = "s3select-sort-name-collision".to_string();
        input.key = "collision.jsonl".to_string();
        input.request.expression = "SELECT s.obj.\"lower(s.id)\" FROM S3Object s ORDER BY LOWER(s.id)".to_string();
        let input = Arc::new(input);
        let env = snapshot_test_env().await;
        env.make_bucket(&input.bucket, false).await;
        env.put_object_bytes(&input.bucket, &input.key, b"{\"id\":\"A\",\"obj\":{\"lower(s.id)\":7}}\n".to_vec())
            .await;
        let snapshot = env.prepare_select_object_snapshot(&input.bucket, &input.key).await;
        let dispatcher = production_dispatcher(Arc::clone(&input));
        let query = Query::new_with_snapshot(
            QueryContext {
                input: Arc::clone(&input),
            },
            input.request.expression.clone(),
            snapshot,
        );
        let machine = dispatcher.build_query_state_machine(query).await.expect("production session");
        let result = dispatcher.build_logical_plan(Arc::clone(&machine)).await;
        if let Err(error) = &result {
            panic!(
                "real production planner rejected a previously valid query: {error}; S3 classification={:?}",
                error.s3_select_policy_error()
            );
        }
        let plan = result.expect("valid production query").expect("query plan");
        let Plan::Query(query_plan) = &plan;
        let schema = query_plan.df_plan.schema();
        assert_eq!(schema.fields().len(), 1);
        let output = dispatcher
            .execute_logical_plan(plan, machine)
            .await
            .expect("execute production query");
        let Output::StreamData(stream) = output else {
            panic!("query must return rows");
        };
        let batches: Vec<_> = stream.try_collect().await.expect("read production result");
        assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
        let batch = batches.iter().find(|batch| batch.num_rows() == 1).expect("one result row");
        let key = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("integer key");
        assert_eq!(key.value(0), 7);
    }
}
