//! Controller-selected task environment; mirrors configured-environment.ts.
use crate::local_runner::LocalRunnerError;
use std::process::Command;

const MARKER: &str = "PAPERCLIP_CONFIGURED_ENV_KEYS";
/// Names (never values) of configured entries resolved from secrets.
const SECRET_MARKER: &str = "PAPERCLIP_SECRET_ENV_KEYS";
const RESERVED: &[&str] = &[
    "PAPERCLIP_OBSERVABILITY_CODEX_CONFIG",
    "PAPERCLIP_OBSERVABILITY_OPENCODE",
    "CLAUDE_CODE_ENABLE_TELEMETRY",
    "CLAUDE_CODE_ENHANCED_TELEMETRY_BETA",
    "ENABLE_ENHANCED_TELEMETRY_BETA",
    "OTEL_LOGS_EXPORTER",
    "OTEL_TRACES_EXPORTER",
    "OTEL_METRICS_EXPORTER",
    "OTEL_RESOURCE_ATTRIBUTES",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_PROTOCOL",
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TIMEOUT",
    "OTEL_EXPORTER_OTLP_LOGS_PROTOCOL",
    "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
    "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_LOGS_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "OTEL_EXPORTER_OTLP_LOGS_TIMEOUT",
    "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
    "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
    "OTEL_LOG_USER_PROMPTS",
    "OTEL_LOG_ASSISTANT_RESPONSES",
    "OTEL_LOG_TOOL_DETAILS",
    "OTEL_LOG_TOOL_CONTENT",
    "OTEL_LOG_RAW_API_BODIES",
    "AGENT_HOME",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "AWS_BEARER_TOKEN_BEDROCK",
    "BASH_ENV",
    "ZDOTDIR",
    "GH_CONFIG_DIR",
    "CLAUDE_CODE_OAUTH_TOKEN",
    "CODEX_API_KEY",
    "CODEX_HOME",
    "COPILOT_GITHUB_TOKEN",
    "CURSOR_API_KEY",
    "CURSOR_AUTH_TOKEN",
    "ENV",
    "GEMINI_API_KEY",
    "GH_ENTERPRISE_TOKEN",
    "GH_TOKEN",
    "GITHUB_ENTERPRISE_TOKEN",
    "GITHUB_TOKEN",
    "GOOGLE_API_KEY",
    "GOOGLE_GENERATIVE_AI_API_KEY",
    "GROK_API_KEY",
    "GROQ_API_KEY",
    "HOME",
    "KIMI_API_KEY",
    "NODE_OPTIONS",
    "NODE_PATH",
    "OPENAI_API_KEY",
    "OPENCODE_API_KEY",
    "OPENROUTER_API_KEY",
    "PAPERCLIP_ACPX_CREDENTIAL_BINDING",
    "PAPERCLIP_AGENT_ID",
    "PAPERCLIP_AGENT_KEY_ID",
    "PAPERCLIP_AGENT_MESSAGE_KEY",
    "PAPERCLIP_AGENT_PRIVATE_KEY",
    "PAPERCLIP_AGENT_PUBLIC_KEY",
    "PAPERCLIP_AI_PROVIDER_KEY",
    "PAPERCLIP_API_BRIDGE_MODE",
    "PAPERCLIP_API_KEY",
    "PAPERCLIP_API_URL",
    "PAPERCLIP_APPROVAL_ID",
    "PAPERCLIP_APPROVAL_STATUS",
    "PAPERCLIP_COMPANY_ID",
    "PAPERCLIP_CONFIGURED_ENV_KEYS",
    "PAPERCLIP_SECRET_ENV_KEYS",
    "PAPERCLIP_EXECUTION_MODE",
    "PAPERCLIP_EXTERNAL_CHAT_EXECUTION_BOUND_KEY",
    "PAPERCLIP_GITHUB_AUTH_MODE",
    "PAPERCLIP_GITHUB_BRIDGE_TOKEN",
    "PAPERCLIP_GITHUB_BROKER_TOKEN",
    "PAPERCLIP_GITHUB_BROKER_URL",
    "PAPERCLIP_GITHUB_HOST_HOME",
    "PAPERCLIP_GITHUB_LAUNCHER_DIR",
    "PAPERCLIP_GIT_METADATA_ROOTS",
    "PAPERCLIP_GIT_TOKEN",
    "PAPERCLIP_HARNESS_CHECKOUT_KEY",
    "PAPERCLIP_INSTANCE_ID",
    "PAPERCLIP_LINKED_ISSUE_IDS",
    "PAPERCLIP_NATIVE_MCP_NAME",
    "PAPERCLIP_NATIVE_MCP_TOKEN",
    "PAPERCLIP_NATIVE_MCP_URL",
    "PAPERCLIP_NATIVE_MCP_STDIO",
    "PAPERCLIP_NATIVE_MCP_PROXY",
    "PAPERCLIP_NORMALIZED_SESSION_ID",
    "PAPERCLIP_PROVIDER_TRACE_MAX_BYTES",
    "PAPERCLIP_PROVIDER_TRACE_PATH",
    "PAPERCLIP_RUNNER_BOOTSTRAP_TICKET",
    "PAPERCLIP_RUNNER_EXTERNAL_SANDBOX",
    "PAPERCLIP_RUNNER_INSTANCE_ID",
    "PAPERCLIP_RUNNER_NETWORK_ACCESS",
    "PAPERCLIP_RUNNER_NETWORK_ROOTS",
    "PAPERCLIP_RUNTIME_PRIMARY_URL",
    "PAPERCLIP_RUNTIME_SERVICES_JSON",
    "PAPERCLIP_RUNTIME_SERVICE_INTENTS_JSON",
    "PAPERCLIP_RUN_ID",
    "PAPERCLIP_RUNTIME_NOTIFICATION_CONTEXT",
    "PAPERCLIP_RUNTIME_NOTIFICATION_HELPER",
    "PAPERCLIP_TASK_ID",
    "PAPERCLIP_WAKE_COMMENT_ID",
    "PAPERCLIP_WAKE_PAYLOAD_JSON",
    "PAPERCLIP_WAKE_REASON",
    "PAPERCLIP_WORKSPACES_JSON",
    "PAPERCLIP_WORKSPACE_AUTHORITATIVE_ROOT",
    "PAPERCLIP_WORKSPACE_BRANCH",
    "PAPERCLIP_WORKSPACE_CWD",
    "PAPERCLIP_WORKSPACE_ID",
    "PAPERCLIP_WORKSPACE_REALIZATION_MODE",
    "PAPERCLIP_WORKSPACE_REPO_REF",
    "PAPERCLIP_WORKSPACE_REPO_URL",
    "PAPERCLIP_WORKSPACE_SOURCE",
    "PAPERCLIP_WORKSPACE_WORKTREE_PATH",
    "PATH",
    "PERL5LIB",
    "PERL5OPT",
    "PYTHONHOME",
    "PYTHONPATH",
    "RUBYLIB",
    "RUBYOPT",
    "SHELL",
    "USER",
    "LOGNAME",
    "USERPROFILE",
    "XAI_API_KEY",
];

fn eligible_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    !key.is_empty()
        && key.len() <= 128
        && key
            .bytes()
            .enumerate()
            .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
        && !RESERVED.contains(&upper.as_str())
        && ![
            "LD_",
            "DYLD_",
            "GIT_CONFIG_",
            "PAPERCLIP_RUNNER_",
            "PAPERCLIP_NATIVE_",
            "PAPERCLIP_CURSOR_CLOUD_",
            "PAPERCLIP_GITHUB_",
            "PAPERCLIP_ACPX_",
            "PAPERCLIP_VERIFIED_",
        ]
        .iter()
        .any(|prefix| upper.starts_with(prefix))
}

pub(crate) fn apply_configured_environment(
    command: &mut Command,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<(), LocalRunnerError> {
    let Some(raw) = lookup(MARKER) else {
        return Ok(());
    };
    let invalid = || LocalRunnerError::invalid("invalid configured environment projection");
    if raw.len() > 20_000 {
        return Err(invalid());
    }
    let mut names: Vec<String> = serde_json::from_str(&raw).map_err(|_| invalid())?;
    if names.len() > 128 || names.iter().any(|name| !eligible_key(name)) {
        return Err(invalid());
    }
    names.sort();
    if names.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(invalid());
    }
    let mut bytes = 0;
    // Validate all values before modifying the child launch specification.
    let mut values = Vec::new();
    for name in &names {
        let value = lookup(name).ok_or_else(invalid)?;
        let size = name.len() + value.len();
        bytes += size;
        if value.contains('\0') || size > 65_536 || bytes > 262_144 {
            return Err(invalid());
        }
        values.push((name, value));
    }
    // The secret-name marker travels with the projection it describes. Only
    // names that this projection carries may cross.
    let secret_names = match lookup(SECRET_MARKER) {
        None => None,
        Some(raw) => {
            if raw.len() > 20_000 {
                return Err(invalid());
            }
            let secret: Vec<String> = serde_json::from_str(&raw).map_err(|_| invalid())?;
            if secret.len() > 128 || secret.iter().any(|name| !eligible_key(name)) {
                return Err(invalid());
            }
            Some(
                secret
                    .into_iter()
                    .filter(|name| names.contains(name))
                    .collect::<Vec<_>>(),
            )
        }
    };
    command.envs(values);
    command.env(
        MARKER,
        serde_json::to_string(&names).map_err(|_| invalid())?,
    );
    if let Some(secret) = secret_names {
        command.env(
            SECRET_MARKER,
            serde_json::to_string(&secret).map_err(|_| invalid())?,
        );
    }
    Ok(())
}

/// Ours: the shortest secret output form the server masks
/// (MIN_SECRET_OUTPUT_VALUE_LENGTH in agent-identity-redaction.ts).
const MIN_SECRET_OUTPUT_VALUE_LENGTH: usize = 8;

/// Ours: the output forms of the configured secret values this launch passes
/// to its child (the names in the secret-name marker that the projection
/// carries), as the server's `secretOutputForms` builds them: each value, its
/// trimmed form and, for a multi-line value, each trimmed line that is not a
/// PEM boundary, when at least 8 characters after trimming; each also in its
/// JSON-escaped form; longest first. Memory only: never persisted.
pub(crate) fn configured_secret_output_forms(
    lookup: impl Fn(&str) -> Option<String>,
) -> Vec<String> {
    let parse = |key: &str| {
        lookup(key)
            .filter(|raw| raw.len() <= 20_000)
            .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
            .unwrap_or_default()
    };
    let names = parse(MARKER);
    let mut secrets: Vec<String> = Vec::new();
    for name in parse(SECRET_MARKER) {
        if !names.contains(&name) {
            continue;
        }
        if let Some(value) = lookup(&name).filter(|value| !value.is_empty()) {
            if !secrets.contains(&value) {
                secrets.push(value);
            }
        }
    }
    let utf16_length = |text: &str| text.encode_utf16().count();
    let mut forms: Vec<String> = Vec::new();
    for value in &secrets {
        let lines: Vec<&str> = if value.contains(['\r', '\n']) {
            value
                .split("\r\n")
                .flat_map(|part| part.split(['\r', '\n']))
                .map(str::trim)
                .filter(|line| !line.starts_with("-----"))
                .collect()
        } else {
            Vec::new()
        };
        for form in [value.as_str(), value.trim()].into_iter().chain(lines) {
            if utf16_length(form.trim()) < MIN_SECRET_OUTPUT_VALUE_LENGTH {
                continue;
            }
            let quoted = serde_json::to_string(form).unwrap_or_default();
            let escaped = quoted
                .strip_prefix('"')
                .and_then(|inner| inner.strip_suffix('"'))
                .unwrap_or(form)
                .to_owned();
            for candidate in [form.to_owned(), escaped] {
                if !forms.contains(&candidate) {
                    forms.push(candidate);
                }
            }
        }
    }
    forms.sort_by_key(|form| std::cmp::Reverse(utf16_length(form)));
    forms
}

/// Ours: replace every configured secret output form in `text` (longest
/// first), before any pattern redaction can split one of them.
pub(crate) fn mask_configured_secret_values(text: &str, forms: &[String]) -> String {
    forms.iter().fold(text.to_owned(), |text, form| {
        text.replace(form.as_str(), "[REDACTED]")
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn rejects_reserved_malformed_missing_and_oversized_environment() {
        for raw in [
            "not-json",
            "[1]",
            "[\"NODE_OPTIONS\"]",
            "[\"USER\"]",
            "[\"LOGNAME\"]",
            "[\"BASH_ENV\"]",
            "[\"ZDOTDIR\"]",
            "[\"GH_CONFIG_DIR\"]",
            "[\"PAPERCLIP_API_KEY\"]",
            "[\"PAPERCLIP_RUNNER_BOOTSTRAP_TICKET\"]",
            "[\"PAPERCLIP_RUNTIME_NOTIFICATION_CONTEXT\"]",
            "[\"PAPERCLIP_RUNTIME_NOTIFICATION_HELPER\"]",
            "[\"OPENAI_API_KEY\"]",
            "[\"GOOGLE_API_KEY\"]",
            "[\"GROK_API_KEY\"]",
            "[\"KIMI_API_KEY\"]",
            "[\"PAPERCLIP_NATIVE_MCP_NAME\"]",
            "[\"PAPERCLIP_NATIVE_MCP_URL\"]",
            "[\"PAPERCLIP_NATIVE_MCP_TOKEN\"]",
            "[\"LD_PRELOAD\"]",
            "[\"bad=name\"]",
            "[\"CUSTOM\",\"CUSTOM\"]",
            "[\"MISSING\"]",
        ] {
            let mut command = Command::new("unused");
            assert!(
                apply_configured_environment(&mut command, |key| if key == MARKER {
                    Some(raw.into())
                } else {
                    None
                })
                .is_err()
            );
            assert_eq!(command.get_envs().count(), 0);
        }
        let mut command = Command::new("unused");
        assert!(apply_configured_environment(&mut command, |key| match key {
            MARKER => Some("[\"KIMI_API_KEY\"]".into()),
            "KIMI_API_KEY" => Some("selected-code-key".into()),
            _ => None,
        })
        .is_err());
        assert_eq!(command.get_envs().count(), 0);
        let mut command = Command::new("unused");
        assert!(
            apply_configured_environment(&mut command, |key| Some(if key == MARKER {
                "[\"CUSTOM\"]".into()
            } else {
                "x".repeat(65_536)
            }))
            .is_err()
        );
    }

    #[test]
    fn secret_name_marker_crosses_only_with_its_projection() {
        let source = BTreeMap::from([
            (MARKER, "[\"CUSTOM\",\"PLAIN\"]".to_string()),
            ("CUSTOM", "custom-secret-value".to_string()),
            ("PLAIN", "plain".to_string()),
            (SECRET_MARKER, "[\"CUSTOM\",\"NOT_CONFIGURED\"]".to_string()),
        ]);
        let mut command = Command::new("unused");
        apply_configured_environment(&mut command, |key| source.get(key).cloned()).unwrap();
        let envs: BTreeMap<_, _> = command
            .get_envs()
            .map(|(key, value)| {
                (
                    key.to_string_lossy().into_owned(),
                    value.map(|v| v.to_string_lossy().into_owned()),
                )
            })
            .collect();
        assert_eq!(
            envs.get(SECRET_MARKER),
            Some(&Some("[\"CUSTOM\"]".to_string()))
        );
        for raw in ["not-json", "[\"bad=name\"]", "[\"PAPERCLIP_API_KEY\"]"] {
            let mut source = source.clone();
            source.insert(SECRET_MARKER, raw.into());
            let mut command = Command::new("unused");
            assert!(
                apply_configured_environment(&mut command, |key| source.get(key).cloned()).is_err()
            );
            assert_eq!(command.get_envs().count(), 0);
        }
        let mut legacy = source.clone();
        legacy.remove(SECRET_MARKER);
        let mut command = Command::new("unused");
        apply_configured_environment(&mut command, |key| legacy.get(key).cloned()).unwrap();
        assert!(command.get_envs().all(|(key, _)| key != SECRET_MARKER));
    }

    #[test]
    #[cfg(unix)]
    fn child_receives_only_selected_task_values_across_configuration_changes() {
        for secret in [None, Some("first-secret"), Some("rotated-secret"), None] {
            let mut source = BTreeMap::from([
                ("HOST_SECRET", "unbound-secret".to_string()),
                ("NODE_OPTIONS", "unbound-loader".to_string()),
            ]);
            let names = if let Some(value) = secret {
                source.insert("PAPERCLIP_PAGE_AWS_SECRET_ACCESS_KEY", value.into());
                vec!["PAPERCLIP_PAGE_AWS_SECRET_ACCESS_KEY"]
            } else {
                vec![]
            };
            source.insert(MARKER, serde_json::to_string(&names).unwrap());
            let mut command = Command::new("/bin/sh");
            command.env_clear().args(["-c", "printf '%s|%s|%s' \"$PAPERCLIP_PAGE_AWS_SECRET_ACCESS_KEY\" \"$HOST_SECRET\" \"$NODE_OPTIONS\""]);
            apply_configured_environment(&mut command, |key| source.get(key).cloned()).unwrap();
            let output = command.output().unwrap();
            assert!(output.status.success());
            assert_eq!(
                String::from_utf8(output.stdout).unwrap(),
                format!("{}||", secret.unwrap_or_default())
            );
        }
    }
}
