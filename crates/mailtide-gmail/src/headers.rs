//! Minimal header extraction from raw messages: the eight header facts the
//! engine stores, as written. Encoded words (RFC 2047) are left as sent; the
//! other envelope facts (decoded sender, dates, list headers) and the
//! attachment summary come from `mailtide-mime`'s full parse.

use mailtide::gmail::{HeaderFacts, split_addresses};

/// Extract header facts from an RFC 822 message (the header block only).
#[must_use]
pub fn facts(rfc822: &[u8], snippet: Option<&str>) -> HeaderFacts {
    let headers = header_block(rfc822);
    let first = |name: &str| {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    };
    let addresses = |name: &str| {
        headers
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(name))
            .flat_map(|(_, v)| split_addresses(v))
            .collect()
    };
    HeaderFacts {
        rfc822_message_id: first("message-id"),
        in_reply_to: first("in-reply-to"),
        references: first("references")
            .map_or_default(|v| v.split_whitespace().map(str::to_owned).collect()),
        from: first("from"),
        to: addresses("to"),
        cc: addresses("cc"),
        subject: first("subject"),
        snippet: snippet.map(str::to_owned),
    }
}

/// Slice the raw header block before the first blank line so large or binary
/// attachment bodies are never scanned or converted to UTF-8.
fn header_bytes(rfc822: &[u8]) -> &[u8] {
    let mut offset = 0;
    for line in rfc822.split(|&b| b == b'\n') {
        let trimmed = line.strip_suffix(b"\r").unwrap_or(line);
        if trimmed.is_empty() {
            return &rfc822[..offset];
        }
        offset += line.len() + 1;
    }
    rfc822
}

/// Unfolded `(name, value)` pairs up to the first blank line.
fn header_block(rfc822: &[u8]) -> Vec<(String, String)> {
    let text = String::from_utf8_lossy(header_bytes(rfc822));
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in text.split('\n') {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            break;
        }
        if line.starts_with([' ', '\t']) {
            if let Some((_, value)) = headers.last_mut() {
                value.push(' ');
                value.push_str(line.trim());
            }
        } else if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_owned(), value.trim().to_owned()));
        }
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_unfolded_headers_and_address_lists() {
        let raw = b"Message-ID: <a@x>\r\nIn-Reply-To: <b@x>\r\nReferences: <c@x>\r\n <b@x>\r\nFrom: \"Doe, Jane\" <jane@x>\r\nTo: a@x, \"B, Bob\" <b@x>\r\nSubject: Quote\r\n renewal\r\n\r\nTo: not-a-header@x\r\n";
        let facts = facts(raw, Some("snip"));
        assert_eq!(facts.rfc822_message_id.as_deref(), Some("<a@x>"));
        assert_eq!(facts.references, vec!["<c@x>", "<b@x>"]);
        assert_eq!(facts.from.as_deref(), Some("\"Doe, Jane\" <jane@x>"));
        assert_eq!(facts.to, vec!["a@x", "\"B, Bob\" <b@x>"]);
        assert_eq!(facts.subject.as_deref(), Some("Quote renewal"));
        assert_eq!(facts.snippet.as_deref(), Some("snip"));
    }

    #[test]
    fn header_block_stops_before_binary_body_for_crlf_and_lf() {
        let mut crlf = b"From: alice@x\r\nSubject: binary\r\n\r\n".to_vec();
        crlf.extend_from_slice(&[0xff, 0xfe, 0x00, 0x80]);
        crlf.extend_from_slice(b"\r\nTo: body@x\r\n");
        assert_eq!(header_bytes(&crlf), b"From: alice@x\r\nSubject: binary\r\n");
        let parsed = facts(&crlf, None);
        assert_eq!(parsed.from.as_deref(), Some("alice@x"));
        assert_eq!(parsed.subject.as_deref(), Some("binary"));
        assert!(parsed.to.is_empty());

        let mut lf = b"From: bob@x\n\n".to_vec();
        lf.extend_from_slice(&[0xff, 0x00, 0xfe]);
        assert_eq!(header_bytes(&lf), b"From: bob@x\n");
        assert_eq!(facts(&lf, None).from.as_deref(), Some("bob@x"));

        assert_eq!(header_bytes(b"\r\nSubject: body"), b"");
        assert_eq!(header_bytes(b"\nSubject: body"), b"");
        assert!(header_block(b"\r\nSubject: body").is_empty());
    }
}
