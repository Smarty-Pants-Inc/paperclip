//! Private Pi output custody. The replay cache and the ordinary harness backup
//! are not the archive. No local acknowledgement authorizes a prune.
use super::{provider_event_id, ProviderEventIdentity};
use crate::durable::{
    create_private_temporary_file, open_private_regular_file, verify_private_directory,
    DurableRunnerError,
};
use crate::provider_bridge::{semantic_value_digest, PendingToolCall, ToolResult};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

#[cfg(test)]
mod cold_replay;

pub(super) const FAILURE: &str = "tool_output_custody_write_failed";
pub(super) fn enabled(provider: &str) -> bool {
    provider == "pi_rpc" && std::env::var("PAPERCLIP_TOOL_OUTPUT_CUSTODY").as_deref() == Ok("1")
}
fn failure() -> DurableRunnerError {
    DurableRunnerError::invalid(FAILURE).with_classification(FAILURE)
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn private_child(parent: &Path, name: &str) -> io::Result<PathBuf> {
    let path = parent.join(name);
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    match builder.create(&path) {
        Ok(()) => sync_dir(parent)?,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error),
    }
    verify_private_directory(&path).map_err(|_| io::ErrorKind::PermissionDenied)?;
    Ok(path)
}

pub(super) fn validate_root(
    state: &Path,
    cwd: &str,
    session_id: &str,
) -> Result<(), DurableRunnerError> {
    if state.ancestors().nth(3)
        != Some(
            Path::new(cwd)
                .join(".paperclip-runtime/paperclip-runner")
                .as_path(),
        )
    {
        return Err(failure());
    }
    root(state, session_id).map(|_| ())
}

/// Only the remote layout qualifies. Never derive a destination from tool text,
/// HOME, the current working directory of a shell, or a supplied spill path.
pub(super) fn root(state: &Path, session_id: &str) -> Result<PathBuf, DurableRunnerError> {
    let hash = format!("{:x}", Sha256::digest(session_id));
    let runtime = state.ancestors().nth(3).ok_or_else(failure)?;
    if !state.is_absolute()
        || !runtime.ends_with(".paperclip-runtime/paperclip-runner")
        || state != runtime.join("sessions").join(&hash).join("runner")
        || fs::canonicalize(runtime).map_err(|_| failure())? != runtime
        || fs::canonicalize(state).map_err(|_| failure())? != state
    {
        return Err(failure());
    }
    let base = private_child(runtime, "tool-outputs-v1").map_err(|_| failure())?;
    private_child(&base, &hash).map_err(|_| failure())
}

/// Saved with the input before it can leave the outbox. Reattachment can
/// change the active identity before a call expires.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Admission {
    identity: ProviderEventIdentity,
    source_event_id: String,
    input_digest: String,
    // Public API log redaction retains the digest of the entire emitted
    // semantic object, not the input alone. It is not an admission-key field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    input_event_sha256: Option<String>,
    operation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) failed_command: Option<String>,
}

impl Admission {
    pub(super) fn new(
        identity: &ProviderEventIdentity,
        sequence: u64,
        call: &PendingToolCall,
        semantic: &Value,
    ) -> Self {
        Self {
            identity: identity.clone(),
            source_event_id: identity.source_event_id(&provider_event_id(sequence)),
            input_digest: semantic_value_digest(&call.input)["sha256:".len()..].to_owned(),
            input_event_sha256: Some(semantic_value_digest(semantic)["sha256:".len()..].to_owned()),
            operation_id: call.operation_id.clone(),
            failed_command: None,
        }
    }

    pub(super) fn held_expiry(&self, call_id: &str) -> Option<Value> {
        let command_id = self.failed_command.as_deref()?;
        Some(
            json!({"disposition":"expired_after_hold","runId":self.identity.run_id,
            "commandId":command_id,"sourceEventId":self.source_event_id,"callId":call_id,"operationId":self.operation_id}),
        )
    }

    pub(super) fn check(&self, payload: &Value) -> Result<(), DurableRunnerError> {
        if payload["sourceEventId"] != self.source_event_id
            || payload["sourceEventType"] != "semantic_tool.input"
            || payload["inputDigest"] != self.input_digest
            || payload["operationId"] != self.operation_id
            || payload["correlation"] != super::semantic_correlation(&self.identity)
        {
            return Err(DurableRunnerError::invalid(
                "tool_output_custody_admission_mismatch",
            ));
        }
        Ok(())
    }

    fn record(&self, result: &ToolResult, kind: &str) -> Value {
        json!({
            "schema":"trace.tool-output.v1", "runId":self.identity.run_id,
            "normalizedSessionId":self.identity.normalized_session_id,
            "runnerInstanceId":self.identity.runner_instance_id,
            "turnId":self.identity.turn_id, "itemId":self.identity.item_id,
            "sourceEventId":self.source_event_id, "sourceEventType":"semantic_tool.input",
            "callId":result.call_id, "operationId":self.operation_id,
            "inputDigest":self.input_digest, "callEpoch":self.source_event_id,
            "inputEventSha256":self.input_event_sha256,
            "kind":kind, "disposition":"unresolved", "isError":result.is_error,
            "recordedAt":crate::provider_rate_limits::now_iso(),
        })
    }

    pub(super) fn stage(
        &self,
        state: &Path,
        result: &ToolResult,
        kind: &str,
    ) -> Result<Staged, DurableRunnerError> {
        let bytes = serde_json::to_vec(&result.result).map_err(|_| failure())?;
        let mut record = self.record(result, kind);
        record["representation"] = json!("serde_json_result_v1");
        record["bytes"] = json!(bytes.len());
        record["sha256"] = json!(format!("{:x}", Sha256::digest(&bytes)));
        record["body"] = json!(STANDARD.encode(bytes));
        self.write(state, kind, record)
    }

    pub(super) fn marker(
        &self,
        state: &Path,
        result: &ToolResult,
        payload: &Value,
    ) -> Result<(), DurableRunnerError> {
        let Some(original) = payload.get("originalNotReturned") else {
            return Ok(());
        };
        if !result.is_error
            || result.result.pointer("/error/code")
                != Some(&json!("semantic_tool_result_too_large"))
            || original["bytes"].as_u64().is_none()
            || !original["sha256"].as_str().is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            })
        {
            return Err(DurableRunnerError::invalid(
                "tool_output_custody_marker_invalid",
            ));
        }
        let mut record = self.record(result, "original_not_returned");
        record["representation"] = json!("js_json_stringify_v1");
        record["bytes"] = original["bytes"].clone();
        record["sha256"] = original["sha256"].clone();
        self.write(state, "original_not_returned", record)?
            .publish("replaced")
    }

    fn write(&self, state: &Path, kind: &str, record: Value) -> Result<Staged, DurableRunnerError> {
        let run = &self.identity.run_id;
        if !crate::stable_identity::is_stable_id(
            run,
            crate::stable_identity::DURABLE_STABLE_ID_CHARS,
        ) || run.contains(':')
        {
            return Err(failure());
        }
        let base = root(state, &self.identity.normalized_session_id)?;
        let run_dir = private_child(&base, run).map_err(|_| failure())?;
        let pending = private_child(&run_dir, "pending");
        let identity: std::collections::BTreeMap<_, _> = [
            "runId",
            "normalizedSessionId",
            "runnerInstanceId",
            "turnId",
            "itemId",
            "sourceEventId",
            "sourceEventType",
            "callId",
            "operationId",
            "inputDigest",
            "callEpoch",
            "kind",
        ]
        .into_iter()
        .map(|key| (key, &record[key]))
        .collect();
        let canonical = serde_json::to_vec(&identity).map_err(|_| failure())?;
        let stem = format!("{:x}.{kind}", Sha256::digest(canonical));
        // Pick the immutable name before writing the intent. Another delivery
        // of the same call never replaces a different body or consumes its key.
        let mut name = format!("{stem}.json");
        if let Ok(dir) = &pending {
            if dir.join(&name).try_exists().map_err(|_| failure())? {
                if same_record(&dir.join(&name), &record)? {
                    return Ok(Staged::Existing);
                }
                let digest = record["sha256"].as_str().ok_or_else(failure)?;
                name = format!("{stem}.json.conflict-{digest}.json");
                if dir.join(&name).try_exists().map_err(|_| failure())? {
                    return if same_record(&dir.join(&name), &record)? {
                        Ok(Staged::Existing)
                    } else {
                        Err(failure())
                    };
                }
            }
        }
        let seq = uuid::Uuid::new_v4().to_string();
        manifest(
            &run_dir,
            json!({"intentId":seq,"state":"staging","fileName":name,"identity":identity,
            "inputEventSha256":self.input_event_sha256,
            "bodyBytes":record["bytes"],"bodySha256":record["sha256"]}),
        )?;
        let dir = pending.map_err(|_| failure())?;
        let destination = dir.join(name);
        // More calls can expire together than the state writer's temporary
        // name budget. Use a unique name for each unresolved admission.
        let unresolved = dir.join(format!(".{}.unresolved", uuid::Uuid::new_v4()));
        let mut create = fs::OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            create.mode(0o600);
        }
        let mut file = create
            .write(true)
            .create_new(true)
            .open(&unresolved)
            .map_err(|_| failure())?;
        let bytes = serde_json::to_vec(&record).map_err(|_| failure())?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .and_then(|_| sync_dir(&dir))
            .map_err(|_| failure())?;
        Ok(Staged::New {
            seq,
            unresolved,
            destination,
            record,
        })
    }
}

// Runner and Pi append to this journal independently. One append syscall per
// line, no shared read/modify/write counter, and no body in the journal.
fn manifest(dir: &Path, line: Value) -> Result<(), DurableRunnerError> {
    let mut bytes = serde_json::to_vec(&line).map_err(|_| failure())?;
    bytes.push(b'\n');
    let mut options = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
    }
    let mut file = options
        .create(true)
        .append(true)
        .open(dir.join("manifest-runner.jsonl"))
        .map_err(|_| failure())?;
    let meta = file.metadata().map_err(|_| failure())?;
    if !meta.is_file() {
        return Err(failure());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.mode() & 0o7777 != 0o600 || meta.nlink() != 1 {
            return Err(failure());
        }
    }
    if file.write(&bytes).map_err(|_| failure())? != bytes.len() {
        return Err(failure());
    }
    file.sync_all()
        .and_then(|_| sync_dir(dir))
        .map_err(|_| failure())
}

pub(super) enum Staged {
    Existing,
    New {
        seq: String,
        unresolved: PathBuf,
        destination: PathBuf,
        record: Value,
    },
}

fn same_record(path: &Path, record: &Value) -> Result<bool, DurableRunnerError> {
    let meta = fs::symlink_metadata(path).map_err(|_| failure())?;
    if !meta.is_file() || meta.len() > 8 * 1024 * 1024 {
        return Err(failure());
    }
    let mut bytes = Vec::new();
    open_private_regular_file(path)
        .and_then(|f| f.take(8 * 1024 * 1024).read_to_end(&mut bytes))
        .map_err(|_| failure())?;
    let mut existing: Value = serde_json::from_slice(&bytes).map_err(|_| failure())?;
    let fields = existing.as_object_mut().ok_or_else(failure)?;
    // A replay has the same original bytes even if this process saw the
    // terminal on a different side of the transport write.
    for key in ["recordedAt", "disposition"] {
        fields.insert(key.to_owned(), record[key].clone());
    }
    Ok(existing == *record)
}

impl Staged {
    pub(super) fn publish(self, disposition: &str) -> Result<(), DurableRunnerError> {
        let Self::New {
            seq,
            unresolved,
            destination,
            mut record,
        } = self
        else {
            return Ok(());
        };
        let parent = destination.parent().unwrap();
        record["disposition"] = json!(disposition);
        let (temporary, mut file) =
            create_private_temporary_file(&destination).map_err(|_| failure())?;
        let bytes = serde_json::to_vec(&record).map_err(|_| failure())?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .map_err(|_| failure())?;
        drop(file);
        fs::hard_link(&temporary, &destination)
            .and_then(|_| sync_dir(parent))
            .map_err(|_| failure())?;
        // The receiver requires one link. Retire the redundant temporary
        // name before announcing the immutable file to concurrent readers.
        fs::remove_file(temporary)
            .and_then(|_| sync_dir(parent))
            .map_err(|_| failure())?;
        manifest(
            parent.parent().unwrap(),
            json!({"intentId":seq,"state":"staged",
            "archivedJsonBytes":bytes.len(),"archivedJsonSha256":format!("{:x}",Sha256::digest(&bytes))}),
        )?;
        // Retire only redundant staging names after the immutable publication
        // is durable. No pending .json record is removed, even on replay.
        fs::remove_file(unresolved).map_err(|_| failure())?;
        Ok(())
    }
}
