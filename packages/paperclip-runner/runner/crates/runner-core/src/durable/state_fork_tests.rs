//! Fork-only tests of `redact_sensitive_text_values`, kept out of upstream's inline test module.

use super::redact_sensitive_text_values;

#[test]
fn sensitive_text_masks_values_but_not_camel_case_names_in_prose() {
    for (text, value) in [
        ("password: hunter2xyz", "hunter2xyz"),
        ("token: abcdef", "abcdef"),
        ("token abcdef123456", "abcdef123456"),
        ("Password hunter2xyz", "hunter2xyz"),
        ("secret value9876543", "value9876543"),
        ("--password hunter2", "hunter2"),
        ("MyToken=abc", "abc"),
        ("MyToken abcdef123456", "abcdef123456"),
        ("MyToken AbCdEf123456", "AbCdEf123456"),
        ("MyToken 'AbC'", "AbC"),
        ("GitHubToken ya29.a0AfB_byC", "ya29.a0AfB_byC"),
        ("DbPassword hunter2", "hunter2"),
        ("DbPassword Hunter", "Hunter"),
        ("MyToken AbCdEfGh", "AbCdEfGh"),
        ("AdminPassword Summer", "Summer"),
        ("ClientSecret QWERTYUIOPASDFGH", "QWERTYUIOPASDFGH"),
        ("AdminPassword Summer2026!", "Summer2026!"),
        (
            "AdminPassword Correct.Horse!Battery",
            "Correct.Horse!Battery",
        ),
        (
            "ClientSecret wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        ),
        ("1Password hunter2xyz", "hunter2xyz"),
        ("DB_PASSWORD hunter2xyz", "hunter2xyz"),
    ] {
        let redacted = redact_sensitive_text_values(text);
        assert!(
            !redacted.contains(value),
            "{text:?} kept its value: {redacted:?}"
        );
    }
    for text in [
        "1Password write actions",
        "the 1Password read tools",
        "use 1Password items",
        "MyToken budget",
        "GitHubToken scopes",
        "SessionCookie banner",
        "JiraTicket number",
        // The stated loss: a plain lowercase word after a CamelCase name stays visible.
        "MyToken hunter",
    ] {
        assert_eq!(redact_sensitive_text_values(text), text);
    }
    // A colon is an explicit assignment: the word after it masks, as "token: abcdef" does.
    assert!(!redact_sensitive_text_values("1Password: the item").contains("the item"));
}
