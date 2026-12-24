//! MCP tasks (`io.modelcontextprotocol/tasks`) for slow tool calls.
//!
//! A task-eligible call answers inline when it finishes within [`TASK_AFTER`], or when the
//! client did not declare the tasks extension. Otherwise the call is handed to a shared
//! [`TaskManager`] and the client polls `tasks/get` for the result. Every task records the
//! credential that started it, and only that credential can read, update or cancel it.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use rmcp::{
    ErrorData as McpError,
    model::{CallToolResult, CreateTaskResult, DetailedTask, InputResponses},
    service::{RequestContext, RoleServer},
    task_manager::{TaskExit, TaskManager, TaskOptions},
};
use tokio::task::JoinHandle;

/// Calls that finish within this window answer inline, so quick searches stay synchronous.
/// It stays well under clients' per-request response timer (60 seconds in Claude Code over
/// HTTP), because the task answer has to start before that timer runs out.
pub(super) const TASK_AFTER: Duration = Duration::from_secs(20);
/// How long a task stays readable, counted from its creation: its run time plus a kept result.
/// Claude Code asks servers to keep a finished result for at least an hour, so a person can
/// exit and resume the session that started it.
const TASK_TTL_MS: u64 = 2 * 60 * 60 * 1000;
const POLL_INTERVAL_MS: u64 = 2_000;
/// Tasks kept per credential. Past this, calls answer inline instead of starting a task.
const MAX_TASKS_PER_OWNER: usize = 32;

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

/// Task state shared by every clone of the server, so a task started by one stateless HTTP
/// request can be read by a later one.
#[derive(Clone, Default)]
pub(super) struct Tasks {
    manager: TaskManager,
    owners: Arc<Mutex<HashMap<String, TaskOwner>>>,
}

impl Tasks {
    /// Turn running work into a task owned by `owner`. Gives the work back when the owner
    /// already holds [`MAX_TASKS_PER_OWNER`] tasks.
    pub(super) fn spawn(
        &self,
        owner: TaskOwner,
        work: AbortOnDrop,
    ) -> Result<CreateTaskResult, AbortOnDrop> {
        // Lock order is always owners, then the manager's own lock.
        let mut owners = self.lock();
        // Forget tasks the manager has evicted after their TTL.
        owners.retain(|id, _| self.manager.get_task(id).is_ok());
        if owners.values().filter(|held| **held == owner).count() >= MAX_TASKS_PER_OWNER {
            return Err(work);
        }
        let options = TaskOptions::new()
            .with_ttl_ms(TASK_TTL_MS)
            .with_poll_interval_ms(POLL_INTERVAL_MS);
        let task = self.manager.spawn(options, move |context| {
            Box::pin(async move {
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
        owners.insert(task.task_id.clone(), owner);
        Ok(CreateTaskResult::new(task))
    }

    pub(super) fn get(
        &self,
        owner: Option<TaskOwner>,
        task_id: &str,
    ) -> Result<DetailedTask, McpError> {
        self.check_owner(owner, task_id)?;
        let result = self.manager.get_task(task_id);
        if result.is_err() {
            self.lock().remove(task_id);
        }
        result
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
        match owner {
            Some(owner) if self.lock().get(task_id) == Some(&owner) => Ok(()),
            _ => Err(McpError::invalid_params(
                format!("unknown task: {task_id}"),
                None,
            )),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, TaskOwner>> {
        self.owners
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

    fn pending() -> AbortOnDrop {
        AbortOnDrop(tokio::spawn(async {
            std::future::pending::<()>().await;
            unreachable!()
        }))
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
    async fn only_the_owner_can_read_or_cancel_a_task() {
        let tasks = Tasks::default();
        let alice = TaskOwner::oauth_grant("alice");
        let bob = TaskOwner::oauth_grant("bob");
        let created = tasks
            .spawn(alice.clone(), work(json!({"records": []})))
            .unwrap_or_else(|_| panic!("spawn task"));
        let id = created.task.task_id.clone();

        let task = settled(&tasks, &alice, &id).await;
        match task.payload {
            TaskPayload::Completed { result } => {
                assert_eq!(result["structuredContent"], json!({"records": []}));
            }
            other => panic!("expected a completed task, got {other:?}"),
        }

        let unknown = tasks.get(Some(TaskOwner::oauth_grant("nobody")), "missing");
        for error in [
            tasks.get(Some(bob.clone()), &id).unwrap_err(),
            tasks.get(Some(TaskOwner::bearer()), &id).unwrap_err(),
            tasks.get(None, &id).unwrap_err(),
            tasks.cancel(Some(bob.clone()), &id).unwrap_err(),
            tasks
                .update(Some(bob.clone()), &id, InputResponses::default())
                .unwrap_err(),
        ] {
            assert_eq!(error.code, unknown.as_ref().unwrap_err().code);
            assert_eq!(error.message, format!("unknown task: {id}"));
        }
        assert!(tasks.get(Some(alice), &id).is_ok());
    }

    #[tokio::test]
    async fn cancelling_a_task_stops_its_work() {
        let tasks = Tasks::default();
        let owner = TaskOwner::stdio();
        let id = tasks
            .spawn(owner.clone(), pending())
            .unwrap_or_else(|_| panic!("spawn task"))
            .task
            .task_id;
        tasks
            .cancel(Some(owner.clone()), &id)
            .expect("owner cancels");
        let task = settled(&tasks, &owner, &id).await;
        assert_eq!(task.status(), TaskStatus::Cancelled);
    }

    #[tokio::test]
    async fn owners_past_the_cap_answer_inline() {
        let tasks = Tasks::default();
        let busy = TaskOwner::oauth_grant("busy");
        for _ in 0..MAX_TASKS_PER_OWNER {
            assert!(tasks.spawn(busy.clone(), pending()).is_ok());
        }
        assert!(tasks.spawn(busy, pending()).is_err());
        // The cap is per credential.
        assert!(tasks.spawn(TaskOwner::bearer(), pending()).is_ok());
    }
}
