//! MCP tasks (`io.modelcontextprotocol/tasks`) for slow tool calls.
//!
//! A task-eligible call answers inline when it finishes within [`TASK_AFTER`], or when the
//! client did not declare the tasks extension. Otherwise the call is handed to a shared
//! [`TaskManager`] and the client polls `tasks/get` for the result. Every task records the
//! credential that started it, and only that credential can read, update or cancel it.

use std::{
    collections::HashMap,
    future::Future,
    pin::pin,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use rmcp::{
    ErrorData as McpError,
    model::{CallToolResult, CreateTaskResult, DetailedTask, InputResponses},
    service::{RequestContext, RoleServer},
    task_manager::{TaskExit, TaskManager, TaskOptions},
};
use tokio::task::{JoinError, JoinHandle};

/// Calls that finish within this window answer inline, so quick searches stay synchronous.
/// It stays well under clients' per-request response timer (60 seconds in Claude Code over
/// HTTP), because the task answer has to start before that timer runs out.
pub(super) const TASK_AFTER: Duration = Duration::from_secs(20);
/// The task TTL. rmcp fails a task still running this long after creation, and keeps a
/// finished task readable for this long after it ends. Claude Code asks servers to keep a
/// finished result for at least an hour, so a person can exit and resume the session that
/// started it. The advertised `ttlMs` is therefore a lower bound on how long a task lasts.
const TASK_TTL: Duration = Duration::from_secs(60 * 60);
const POLL_INTERVAL_MS: u64 = 2_000;
/// Running tasks per credential. Past this, calls answer inline instead of starting a task.
const MAX_RUNNING_PER_OWNER: usize = 32;
/// Running and finished tasks kept per credential, which bounds the results held in memory.
const MAX_KEPT_PER_OWNER: usize = 128;

/// The credential a task belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TaskOwner(String);

impl TaskOwner {
    /// The local bearer token from the web-auth token file.
    pub(super) fn bearer() -> Self {
        Self("bearer".to_owned())
    }

    /// An OAuth grant. Grants survive token refresh, so a client keeps its tasks across
    /// refreshes, and a revoked grant cannot authorize at all.
    pub(super) fn oauth_grant(grant_id: &str) -> Self {
        Self(format!("oauth:{grant_id}"))
    }

    fn stdio() -> Self {
        Self("stdio".to_owned())
    }
}

/// Who may own a task started by this request. HTTP requests carry the owner that the
/// authorization middleware recorded; a request without one never gets a task. Requests
/// without HTTP parts come over stdio, where the process serves a single client.
pub(super) fn owner(context: &RequestContext<RoleServer>) -> Option<TaskOwner> {
    match context.extensions.get::<axum::http::request::Parts>() {
        Some(parts) => parts.extensions.get::<TaskOwner>().cloned(),
        None => Some(TaskOwner::stdio()),
    }
}

pub(super) fn client_supports_tasks(context: &RequestContext<RoleServer>) -> bool {
    context
        .client_capabilities()
        .is_some_and(|capabilities| capabilities.supports_tasks())
}

/// Aborts the wrapped work when dropped, unless it already finished.
pub(super) struct AbortOnDrop(pub(super) JoinHandle<CallToolResult>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How a task-eligible call ends.
pub(super) enum Outcome {
    /// The work finished while the request waited.
    Done(Result<CallToolResult, JoinError>),
    /// The request was cancelled while it waited.
    Cancelled,
    /// The work continues as a task.
    Task(CreateTaskResult),
}

/// What this module knows about a task, so cleanup never reads the manager's results.
struct Entry {
    owner: TaskOwner,
    created: Instant,
    /// Set when the task's operation ends, however it ends.
    ended: Arc<OnceLock<Instant>>,
}

impl Entry {
    fn running(&self) -> bool {
        self.ended.get().is_none()
    }

    /// Whether rmcp has, or may have, evicted the task by now.
    fn expired(&self, now: Instant) -> bool {
        // A finished task stays for one TTL after it ends. A running one fails at its TTL
        // and then stays for one more.
        let gone_at = match self.ended.get() {
            Some(ended) => *ended + TASK_TTL,
            None => self.created + 2 * TASK_TTL,
        };
        now >= gone_at
    }
}

/// Marks the task's end when its operation finishes, is cancelled or is aborted by rmcp.
struct MarkEnded(Arc<OnceLock<Instant>>);

impl Drop for MarkEnded {
    fn drop(&mut self) {
        let _ = self.0.set(Instant::now());
    }
}

/// Task state shared by every clone of the server, so a task started by one stateless HTTP
/// request can be read by a later one.
#[derive(Clone, Default)]
pub(super) struct Tasks {
    manager: TaskManager,
    entries: Arc<Mutex<HashMap<String, Entry>>>,
}

impl Tasks {
    /// Wait up to `after` for the work, then hand it to a task owned by `owner`. Without an
    /// owner, or when the owner is at its task limits, keep waiting inline.
    pub(super) async fn run(
        &self,
        owner: Option<TaskOwner>,
        after: Duration,
        cancelled: impl Future<Output = ()>,
        mut work: AbortOnDrop,
    ) -> Outcome {
        let mut cancelled = pin!(cancelled);
        if let Some(owner) = owner {
            if !after.is_zero() {
                tokio::select! {
                    biased;
                    _ = &mut cancelled => return Outcome::Cancelled,
                    result = &mut work.0 => return Outcome::Done(result),
                    _ = tokio::time::sleep(after) => {}
                }
            }
            match self.spawn(owner, work) {
                Ok(task) => return Outcome::Task(task),
                Err(returned) => work = returned,
            }
        }
        tokio::select! {
            biased;
            _ = &mut cancelled => Outcome::Cancelled,
            result = &mut work.0 => Outcome::Done(result),
        }
    }

    /// Turn running work into a task owned by `owner`. Gives the work back when the owner
    /// is at [`MAX_RUNNING_PER_OWNER`] or [`MAX_KEPT_PER_OWNER`].
    fn spawn(&self, owner: TaskOwner, work: AbortOnDrop) -> Result<CreateTaskResult, AbortOnDrop> {
        let now = Instant::now();
        let mut entries = self.lock();
        // Only timestamps are compared here: the manager's results are never read or copied.
        entries.retain(|_, entry| !entry.expired(now));
        let (mut running, mut kept) = (0, 0);
        for entry in entries.values().filter(|entry| entry.owner == owner) {
            kept += 1;
            running += usize::from(entry.running());
        }
        if running >= MAX_RUNNING_PER_OWNER || kept >= MAX_KEPT_PER_OWNER {
            return Err(work);
        }
        let ended = Arc::new(OnceLock::new());
        let mark = MarkEnded(ended.clone());
        let options = TaskOptions::new()
            .with_ttl_ms(TASK_TTL.as_millis() as u64)
            .with_poll_interval_ms(POLL_INTERVAL_MS);
        let task = self.manager.spawn(options, move |context| {
            Box::pin(async move {
                let _mark = mark;
                let mut work = work;
                tokio::select! {
                    // Dropping the work aborts what has not started. Retrieval already
                    // running on a blocking thread finishes and keeps its worker permit
                    // until then, as a cancelled synchronous call does.
                    _ = context.cancelled() => Err(TaskExit::Cancelled),
                    result = &mut work.0 => result.map_err(|error| {
                        TaskExit::Error(McpError::internal_error(error.to_string(), None))
                    }),
                }
            })
        });
        entries.insert(
            task.task_id.clone(),
            Entry {
                owner,
                created: now,
                ended,
            },
        );
        Ok(CreateTaskResult::new(task))
    }

    pub(super) fn get(
        &self,
        owner: Option<TaskOwner>,
        task_id: &str,
    ) -> Result<DetailedTask, McpError> {
        self.check_owner(owner, task_id)?;
        self.manager.get_task(task_id)
    }

    pub(super) fn cancel(&self, owner: Option<TaskOwner>, task_id: &str) -> Result<(), McpError> {
        self.check_owner(owner, task_id)?;
        self.manager.cancel_task(task_id)
    }

    pub(super) fn update(
        &self,
        owner: Option<TaskOwner>,
        task_id: &str,
        responses: InputResponses,
    ) -> Result<(), McpError> {
        self.check_owner(owner, task_id)?;
        self.manager.update_task(task_id, responses)
    }

    /// Another credential's task answers exactly like one that does not exist, so task IDs
    /// reveal nothing across clients.
    fn check_owner(&self, owner: Option<TaskOwner>, task_id: &str) -> Result<(), McpError> {
        let owned = owner.is_some_and(|owner| {
            self.lock()
                .get(task_id)
                .is_some_and(|entry| entry.owner == owner)
        });
        if owned {
            Ok(())
        } else {
            Err(McpError::invalid_params(
                format!("unknown task: {task_id}"),
                None,
            ))
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Entry>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use rmcp::model::{TaskPayload, TaskStatus};
    use serde_json::json;

    use super::*;

    fn work(value: serde_json::Value) -> AbortOnDrop {
        AbortOnDrop(tokio::spawn(
            async move { CallToolResult::structured(value) },
        ))
    }

    fn slow(delay: Duration, value: serde_json::Value) -> AbortOnDrop {
        AbortOnDrop(tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            CallToolResult::structured(value)
        }))
    }

    fn pending() -> AbortOnDrop {
        AbortOnDrop(tokio::spawn(async {
            std::future::pending::<()>().await;
            unreachable!()
        }))
    }

    fn spawned(tasks: &Tasks, owner: &TaskOwner, work: AbortOnDrop) -> String {
        tasks
            .spawn(owner.clone(), work)
            .unwrap_or_else(|_| panic!("spawn task"))
            .task
            .task_id
    }

    async fn settled(tasks: &Tasks, owner: &TaskOwner, id: &str) -> DetailedTask {
        for _ in 0..200 {
            let task = tasks
                .get(Some(owner.clone()), id)
                .expect("owner reads task");
            if task.status().is_terminal() {
                return task;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("task {id} did not settle");
    }

    #[tokio::test]
    async fn work_within_the_threshold_answers_inline() {
        let tasks = Tasks::default();
        let outcome = tasks
            .run(
                Some(TaskOwner::bearer()),
                Duration::from_secs(5),
                std::future::pending(),
                slow(Duration::from_millis(20), json!({"inline": true})),
            )
            .await;
        match outcome {
            Outcome::Done(Ok(result)) => {
                assert_eq!(result.structured_content, Some(json!({"inline": true})));
            }
            _ => panic!("expected an inline result"),
        }
        assert!(tasks.lock().is_empty());
    }

    #[tokio::test]
    async fn work_past_the_threshold_becomes_a_task() {
        let tasks = Tasks::default();
        let owner = TaskOwner::bearer();
        let outcome = tasks
            .run(
                Some(owner.clone()),
                Duration::from_millis(20),
                std::future::pending(),
                slow(Duration::from_millis(200), json!({"slow": true})),
            )
            .await;
        let Outcome::Task(created) = outcome else {
            panic!("expected a task");
        };
        assert_eq!(created.task.ttl_ms, Some(60 * 60 * 1000));
        let task = settled(&tasks, &owner, &created.task.task_id).await;
        let TaskPayload::Completed { result } = task.payload else {
            panic!("expected a completed task");
        };
        assert_eq!(result["structuredContent"], json!({"slow": true}));
    }

    #[tokio::test]
    async fn requests_without_an_owner_never_become_tasks() {
        let tasks = Tasks::default();
        let outcome = tasks
            .run(
                None,
                Duration::ZERO,
                std::future::pending(),
                slow(Duration::from_millis(50), json!({})),
            )
            .await;
        assert!(matches!(outcome, Outcome::Done(Ok(_))));
        assert!(tasks.lock().is_empty());
    }

    #[tokio::test]
    async fn only_the_owner_can_read_or_cancel_a_task() {
        let tasks = Tasks::default();
        let alice = TaskOwner::oauth_grant("alice");
        let bob = TaskOwner::oauth_grant("bob");
        let id = spawned(&tasks, &alice, work(json!({"records": []})));

        let task = settled(&tasks, &alice, &id).await;
        match task.payload {
            TaskPayload::Completed { result } => {
                assert_eq!(result["structuredContent"], json!({"records": []}));
            }
            other => panic!("expected a completed task, got {other:?}"),
        }

        let unknown = tasks.manager.get_task("missing").expect_err("missing task");
        for error in [
            tasks.get(Some(bob.clone()), &id).unwrap_err(),
            tasks.get(Some(TaskOwner::bearer()), &id).unwrap_err(),
            tasks.get(None, &id).unwrap_err(),
            tasks.cancel(Some(bob.clone()), &id).unwrap_err(),
            tasks
                .update(Some(bob.clone()), &id, InputResponses::default())
                .unwrap_err(),
        ] {
            assert_eq!(error.code, unknown.code);
            assert_eq!(error.message, format!("unknown task: {id}"));
        }
        assert!(tasks.get(Some(alice), &id).is_ok());
    }

    #[tokio::test]
    async fn cancelling_a_task_stops_its_work_and_frees_its_slot() {
        let tasks = Tasks::default();
        let owner = TaskOwner::stdio();
        let id = spawned(&tasks, &owner, pending());
        assert!(tasks.lock()[&id].running());
        tasks
            .cancel(Some(owner.clone()), &id)
            .expect("owner cancels");
        let task = settled(&tasks, &owner, &id).await;
        assert_eq!(task.status(), TaskStatus::Cancelled);
        assert!(!tasks.lock()[&id].running());
    }

    #[tokio::test]
    async fn finished_tasks_do_not_count_against_the_running_limit() {
        let tasks = Tasks::default();
        let busy = TaskOwner::oauth_grant("busy");
        let mut ids = Vec::new();
        for _ in 0..MAX_RUNNING_PER_OWNER {
            ids.push(spawned(&tasks, &busy, pending()));
        }
        assert!(tasks.spawn(busy.clone(), pending()).is_err());
        // The limits are per credential.
        assert!(tasks.spawn(TaskOwner::bearer(), pending()).is_ok());

        tasks.cancel(Some(busy.clone()), &ids[0]).expect("cancel");
        settled(&tasks, &busy, &ids[0]).await;
        assert!(tasks.spawn(busy, pending()).is_ok());
    }

    #[tokio::test]
    async fn kept_tasks_are_bounded_per_credential() {
        let tasks = Tasks::default();
        let owner = TaskOwner::oauth_grant("many");
        for _ in 0..MAX_KEPT_PER_OWNER {
            // Let each finish, so only the kept limit applies.
            let id = spawned(&tasks, &owner, work(json!({})));
            settled(&tasks, &owner, &id).await;
        }
        assert!(tasks.spawn(owner, work(json!({}))).is_err());
    }

    #[test]
    fn entries_expire_one_ttl_after_they_end() {
        let now = Instant::now();
        let ended = Arc::new(OnceLock::new());
        let entry = Entry {
            owner: TaskOwner::bearer(),
            created: now,
            ended: ended.clone(),
        };
        assert!(!entry.expired(now + TASK_TTL));
        assert!(entry.expired(now + 2 * TASK_TTL));
        let _ = ended.set(now + Duration::from_secs(60));
        assert!(!entry.expired(now + TASK_TTL));
        assert!(entry.expired(now + TASK_TTL + Duration::from_secs(60)));
    }
}
