//! Fork-only tests of `redact_sensitive_text_values`, kept out of upstream's inline test module.

use super::redact_sensitive_text_values;

#[test]
fn sensitive_text_keeps_product_names_readable_in_prose() {
    for (text, value) in [
        ("password: hunter2xyz", "hunter2xyz"),
        ("token: abcdef", "abcdef"),
        ("--password hunter2", "hunter2"),
        ("DB_PASSWORD hunter2xyz", "hunter2xyz"),
        ("1Password hunter2xyz", "hunter2xyz"),
        ("1Password 'AbC'", "AbC"),
        ("1Password Hunter", "Hunter"),
        ("1Password AbCdEf123456", "AbCdEf123456"),
        ("1Password hunter!", "hunter!"),
        ("1Password=hunter", "hunter"),
        ("MyToken hunter", "hunter"),
        ("DbPassword hunter", "hunter"),
        ("DbPassword Hunter", "Hunter"),
        ("MyToken AbCdEfGh", "AbCdEfGh"),
        ("ClientSecret QWERTYUIOPASDFGH", "QWERTYUIOPASDFGH"),
        // Kept over-mask, as upstream: a CamelCase name still takes the next word as its value.
        ("MyToken budget", "budget"),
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
    ] {
        assert_eq!(redact_sensitive_text_values(text), text);
    }
    // A colon is an explicit assignment: the word after it masks, as "token: abcdef" does.
    assert!(!redact_sensitive_text_values("1Password: the item").contains("the item"));
}
