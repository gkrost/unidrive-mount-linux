//! The error for a malformed reply quotes its beginning and its length, never
//! the whole reply: the text goes to the log.
//!
//! One test per shape of "malformed": a line that is no JSON, and a JSON reply
//! without the field its verb must carry. A short reply is quoted whole.

use support::fake_jvm::{replies, FakeJvm};
use unidrive_mount::ipc::{IpcClient, IpcError};
mod support;

async fn list_error(reply: &str) -> String {
    let jvm = FakeJvm::spawn(replies(&[("hydration.list", reply)])).await;
    let mut client = IpcClient::connect(&jvm.socket_path).await.unwrap();
    let err = client.list("").await.expect_err("the reply is malformed");
    jvm.shutdown().await;
    assert!(matches!(err, IpcError::Malformed(_)), "another error than Malformed");
    err.to_string()
}

fn assert_cut(text: &str, reply_len: usize) {
    assert!(text.len() < 512, "the error carries {} bytes", text.len());
    assert!(text.contains(&format!("({reply_len} bytes in all)")), "{text}");
}

#[tokio::test]
async fn a_long_reply_that_is_no_json_is_cut_in_the_error() {
    let reply = format!("not json {}", "\u{00e4}".repeat(50_000));
    let text = list_error(&reply).await;
    assert_cut(&text, reply.len());
    assert!(text.contains("not json"), "{text}");
}

#[tokio::test]
async fn a_long_reply_without_its_field_is_cut_in_the_error() {
    let reply = format!(r#"{{"ok":true,"other":"{}"}}"#, "a".repeat(100_000));
    let text = list_error(&reply).await;
    assert_cut(&text, reply.len());
}

#[tokio::test]
async fn a_short_malformed_reply_is_quoted_whole() {
    let text = list_error(r#"{"ok":true,"other":1}"#).await;
    assert!(text.contains(r#""other":1"#), "{text}");
    assert!(!text.contains("bytes in all"), "{text}");
}
