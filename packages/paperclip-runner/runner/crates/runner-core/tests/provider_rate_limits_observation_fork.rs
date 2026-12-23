//! Fork regression: the Rust Codex rate-limit producer must carry an explicit
//! empty `rateLimitsObservedAt.windows` map when it knows no window was
//! observed, while legacy unmarked notices still omit the marker.
//!
//! Boundary: these public library helpers are the exact producer path called by
//! `provider_backend::normalize_provider_notification` for
//! `account/rateLimits/updated`. The synthetic old-format checkpoint is a
//! cached primary=70 snapshot with an empty observation-time map; a later
//! credits-only update merges that cached window without observing it.

use std::collections::BTreeMap;

use paperclip_runner_core::provider_rate_limits::{
    codex_rate_limit_snapshot, codex_rate_limit_window_observed_at, rate_limit_notice,
    rate_limit_notice_with_window_observed_at,
};
use serde_json::{json, Value};

const T0: &str = "2026-11-05T15:00:00Z";
const T1: &str = "2026-11-05T15:10:00Z";
const T2: &str = "2026-11-05T15:20:00Z";
const RESETS: i64 = 1_793_893_200; // 2026-11-05T15:40:00Z

fn primary_update(used_percent: i64) -> Value {
    json!({"rateLimits": {"limitId": "codex",
        "primary": {"usedPercent": used_percent, "windowDurationMins": 300, "resetsAt": RESETS}}})
}

fn credits_only_update() -> Value {
    json!({"rateLimits": {"limitId": "codex",
        "credits": {"hasCredits": true, "unlimited": false, "balance": "12.40"}}})
}

fn details(notice: &paperclip_runner_core::provider_events::NormalizedProviderEvent) -> Vec<Value> {
    notice.payload["details"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn detail_value(
    notice: &paperclip_runner_core::provider_events::NormalizedProviderEvent,
    name: &str,
) -> Option<Value> {
    details(notice)
        .into_iter()
        .find(|detail| detail["name"] == name)
        .and_then(|detail| detail["value"].as_str().map(str::to_owned))
        .map(|value| serde_json::from_str(&value).expect("detail value is JSON"))
}

#[test]
fn credits_only_update_after_old_checkpoint_emits_an_explicit_empty_observation_marker() {
    // Old-format checkpoint: cached primary=70 with no per-window observation times.
    let cached = codex_rate_limit_snapshot(&primary_update(70), None, T0).unwrap();
    let restored_times = BTreeMap::new();
    let update = credits_only_update();
    let next = codex_rate_limit_snapshot(&update, Some(&cached), T2).unwrap();
    assert_eq!(next["windows"].as_array().unwrap().len(), 1);
    assert_eq!(next["windows"][0]["id"], "codex.primary");
    assert_eq!(next["windows"][0]["usedPercent"], 70.0);
    assert_eq!(next["credits"]["balance"], "12.40");

    let observed = codex_rate_limit_window_observed_at(&restored_times, &update, &next, T2);
    assert!(
        observed.is_empty(),
        "the credits-only notice observed no window"
    );

    let notice =
        rate_limit_notice_with_window_observed_at(&next, "codex-rate-limits-2", Some(&observed));
    assert_eq!(notice.event_type, "provider.notice.recorded");
    assert_eq!(notice.payload["category"], "provider.rate_limits");
    assert_eq!(
        details(&notice)
            .iter()
            .map(|detail| detail["name"].clone())
            .collect::<Vec<_>>(),
        vec![json!("rateLimits"), json!("rateLimitsObservedAt")]
    );
    assert_eq!(detail_value(&notice, "rateLimits"), Some(next.clone()));
    assert_eq!(
        detail_value(&notice, "rateLimitsObservedAt"),
        Some(json!({"provider": "openai", "windows": {}}))
    );
}

#[test]
fn legacy_none_still_omits_the_observation_marker() {
    let cached = codex_rate_limit_snapshot(&primary_update(70), None, T0).unwrap();
    let next = codex_rate_limit_snapshot(&credits_only_update(), Some(&cached), T2).unwrap();

    let legacy = rate_limit_notice(&next, "codex-rate-limits-3");
    assert_eq!(details(&legacy).len(), 1);
    assert_eq!(details(&legacy)[0]["name"], "rateLimits");
    assert_eq!(detail_value(&legacy, "rateLimits"), Some(next.clone()));

    let explicit_none =
        rate_limit_notice_with_window_observed_at(&next, "codex-rate-limits-4", None);
    assert_eq!(details(&explicit_none).len(), 1);
    assert_eq!(details(&explicit_none)[0]["name"], "rateLimits");
}

#[test]
fn observed_single_window_still_carries_its_observation_time() {
    let update = primary_update(78);
    let next = codex_rate_limit_snapshot(&update, None, T1).unwrap();
    let observed = codex_rate_limit_window_observed_at(&BTreeMap::new(), &update, &next, T1);
    let notice =
        rate_limit_notice_with_window_observed_at(&next, "codex-rate-limits-5", Some(&observed));
    assert_eq!(
        detail_value(&notice, "rateLimitsObservedAt"),
        Some(json!({"provider": "openai", "windows": {"codex.primary": T1}}))
    );
    assert_eq!(detail_value(&notice, "rateLimits"), Some(next));
}
