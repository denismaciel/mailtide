//! MIME parsing, composition, reply/forward planning, and address/header helpers.

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use crate::errors::{compose_error, error, original_unavailable};

/// An attachment of a parsed message, or a part of one to compose.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct Attachment {
    pub(crate) filename: Option<String>,
    pub(crate) content_type: String,
    pub(crate) content_id: Option<String>,
    /// Its part reference in the raw message (as the attachment summary
    /// names it); `None` inside a transfer-encoded attached message, and
    /// for a part to compose.
    pub(crate) part: Option<String>,
    pub(crate) data: Py<PyBytes>,
}

#[pymethods]
impl Attachment {
    #[new]
    #[pyo3(signature = (content_type, data, *, filename=None, content_id=None))]
    fn new(
        content_type: String,
        data: Py<PyBytes>,
        filename: Option<String>,
        content_id: Option<String>,
    ) -> Self {
        Self {
            filename,
            content_type,
            content_id,
            part: None,
            data,
        }
    }
}

impl Attachment {
    fn to_mime(&self, py: Python<'_>) -> mailtide_mime::Attachment {
        mailtide_mime::Attachment {
            filename: self.filename.clone(),
            content_type: self.content_type.clone(),
            content_id: self.content_id.clone(),
            bytes: self.data.as_bytes(py).to_vec(),
        }
    }
}

/// A mailbox: an optional display name and an address.
#[pyclass(frozen, get_all, eq, module = "mailtide._core")]
#[derive(Clone, PartialEq)]
pub(crate) struct Address {
    pub(crate) name: Option<String>,
    pub(crate) email: String,
}

#[pymethods]
impl Address {
    #[new]
    #[pyo3(signature = (email, name=None))]
    fn new(email: String, name: Option<String>) -> Self {
        Self { name, email }
    }

    fn __repr__(&self) -> String {
        format!("Address(email={:?}, name={:?})", self.email, self.name)
    }
}

impl From<mailtide_mime::Address> for Address {
    fn from(address: mailtide_mime::Address) -> Self {
        Self {
            name: address.name,
            email: address.email,
        }
    }
}

impl From<&Address> for mailtide_mime::Address {
    fn from(address: &Address) -> Self {
        Self {
            name: address.name.clone(),
            email: address.email.clone(),
        }
    }
}

/// An `Address`, or a bare address string.
fn address(value: &Bound<'_, PyAny>) -> PyResult<Address> {
    if let Ok(address) = value.cast::<Address>() {
        return Ok(address.get().clone());
    }
    Ok(Address {
        name: None,
        email: value.extract()?,
    })
}

/// A list of `Address` or bare address strings (not one string).
fn addresses(values: &Bound<'_, PyAny>) -> PyResult<Vec<Address>> {
    values
        .extract::<Vec<Bound<'_, PyAny>>>()?
        .iter()
        .map(address)
        .collect()
}

/// A message to compose (see `compose_message`). `message_id=None` and
/// `tracking_id=None` mint one at each compose; `sent_at_ms=None` is the
/// time of the compose.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct OutgoingMessage {
    from_: Address,
    sender: Option<Address>,
    reply_to: Vec<Address>,
    to: Vec<Address>,
    cc: Vec<Address>,
    bcc: Vec<Address>,
    subject: Option<String>,
    sent_at_ms: Option<i64>,
    message_id: Option<String>,
    tracking_id: Option<String>,
    in_reply_to: Option<String>,
    references: Vec<String>,
    headers: Vec<(String, String)>,
    text: Option<String>,
    html: Option<String>,
    inline: Vec<Py<Attachment>>,
    attachments: Vec<Py<Attachment>>,
}

#[pymethods]
impl OutgoingMessage {
    /// Keyword arguments name the fields; addresses may be `Address` or
    /// a bare address string.
    #[new]
    #[pyo3(signature = (from_, **fields))]
    fn new(from_: &Bound<'_, PyAny>, fields: Option<&Bound<'_, PyDict>>) -> PyResult<Self> {
        let mut message = Self {
            from_: address(from_)?,
            sender: None,
            reply_to: Vec::new(),
            to: Vec::new(),
            cc: Vec::new(),
            bcc: Vec::new(),
            subject: None,
            sent_at_ms: None,
            message_id: None,
            tracking_id: None,
            in_reply_to: None,
            references: Vec::new(),
            headers: Vec::new(),
            text: None,
            html: None,
            inline: Vec::new(),
            attachments: Vec::new(),
        };
        for (key, value) in fields.into_iter().flatten() {
            let key: String = key.extract()?;
            match key.as_str() {
                "sender" if value.is_none() => message.sender = None,
                "sender" => message.sender = Some(address(&value)?),
                "reply_to" => message.reply_to = addresses(&value)?,
                "to" => message.to = addresses(&value)?,
                "cc" => message.cc = addresses(&value)?,
                "bcc" => message.bcc = addresses(&value)?,
                "subject" => message.subject = value.extract()?,
                "sent_at_ms" => message.sent_at_ms = value.extract()?,
                "message_id" => message.message_id = value.extract()?,
                "tracking_id" => message.tracking_id = value.extract()?,
                "in_reply_to" => message.in_reply_to = value.extract()?,
                "references" => message.references = value.extract()?,
                "headers" => message.headers = value.extract()?,
                "text" => message.text = value.extract()?,
                "html" => message.html = value.extract()?,
                "inline" => message.inline = value.extract()?,
                "attachments" => message.attachments = value.extract()?,
                other => {
                    return Err(PyTypeError::new_err(format!(
                        "OutgoingMessage() got an unexpected keyword argument {other:?}"
                    )));
                }
            }
        }
        Ok(message)
    }
}

/// A composed message: the RFC 5322 bytes Gmail takes as `raw`.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ComposedMessage {
    raw: Py<PyBytes>,
    message_id: Option<String>,
    tracking_id: Option<String>,
    recipients: Vec<String>,
}

/// A parsed RFC 822 message.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ParsedMessage {
    headers: Vec<(String, String)>,
    text: Option<String>,
    html: Option<String>,
    attachments: Vec<Py<Attachment>>,
}

/// Inputs for composing a reply.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ReplyPlan {
    subject: String,
    to: Vec<Address>,
    cc: Vec<Address>,
    in_reply_to: Option<String>,
    references: Vec<String>,
    quote_text: Option<String>,
}

impl From<mailtide_mime::ReplyPlan> for ReplyPlan {
    fn from(plan: mailtide_mime::ReplyPlan) -> Self {
        Self {
            subject: plan.subject,
            to: plan.to.into_iter().map(Address::from).collect(),
            cc: plan.cc.into_iter().map(Address::from).collect(),
            in_reply_to: plan.in_reply_to.map(|id| id.to_string()),
            references: plan.references.iter().map(ToString::to_string).collect(),
            quote_text: plan.quote_text,
        }
    }
}

/// Display headers for a forwarded message.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ForwardHeaders {
    #[pyo3(name = "from_")]
    from: Vec<Address>,
    date: Option<String>,
    subject: Option<String>,
    to: Vec<Address>,
    cc: Vec<Address>,
}

/// A carried attachment or inline part.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ForwardPart {
    attachment: Py<Attachment>,
    content_type_parameters: Vec<(String, String)>,
    part: String,
    inline: bool,
}

/// Inputs for composing a forward.
#[pyclass(frozen, get_all, module = "mailtide._core")]
pub(crate) struct ForwardPlan {
    subject: String,
    references: Vec<String>,
    original: Py<ForwardHeaders>,
    quote_text: Option<String>,
    html: Option<String>,
    parts: Vec<Py<ForwardPart>>,
}

pub(crate) fn forward_view(
    py: Python<'_>,
    plan: mailtide_mime::ForwardPlan,
) -> PyResult<ForwardPlan> {
    Ok(ForwardPlan {
        subject: plan.subject,
        references: plan.references.iter().map(ToString::to_string).collect(),
        original: Py::new(
            py,
            ForwardHeaders {
                from: plan.original.from.into_iter().map(Address::from).collect(),
                date: plan.original.date,
                subject: plan.original.subject,
                to: plan.original.to.into_iter().map(Address::from).collect(),
                cc: plan.original.cc.into_iter().map(Address::from).collect(),
            },
        )?,
        quote_text: plan.quote_text,
        html: plan.html,
        parts: plan
            .parts
            .into_iter()
            .map(|part| {
                let reference = part.part.to_string();
                Py::new(
                    py,
                    ForwardPart {
                        attachment: Py::new(
                            py,
                            Attachment {
                                filename: part.attachment.filename,
                                content_type: part.attachment.content_type,
                                content_id: part.attachment.content_id,
                                part: Some(reference.clone()),
                                data: PyBytes::new(py, &part.attachment.bytes).unbind(),
                            },
                        )?,
                        content_type_parameters: part.content_type_parameters,
                        part: reference,
                        inline: part.inline,
                    },
                )
            })
            .collect::<PyResult<_>>()?,
    })
}

/// 128 random bits, for the ids compose writes (the pure crate draws none).
fn entropy() -> PyResult<[u8; 16]> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|e| error("random source", e))?;
    Ok(bytes)
}

fn message_id(
    py: Python<'_>,
    value: &str,
    field: &'static str,
    index: Option<usize>,
) -> PyResult<mailtide_mime::MessageId> {
    mailtide_mime::MessageId::parse(value).map_err(|reason| {
        compose_error(
            py,
            &mailtide_mime::ComposeError {
                field,
                index,
                reason,
            },
        )
    })
}

/// Parse raw RFC 822 bytes into headers, bodies and attachments.
#[pyfunction]
pub(crate) fn parse_message(py: Python<'_>, raw: &[u8]) -> PyResult<ParsedMessage> {
    let parsed = py
        .detach(|| mailtide_mime::parse(raw))
        .map_err(|e| PyValueError::new_err(e.0))?;
    let attachments = parsed
        .attachments
        .into_iter()
        .zip(parsed.attachment_parts)
        .map(|(a, part)| {
            Py::new(
                py,
                Attachment {
                    filename: a.filename,
                    content_type: a.content_type,
                    content_id: a.content_id,
                    part: part.map(|part| part.to_string()),
                    data: PyBytes::new(py, &a.bytes).unbind(),
                },
            )
        })
        .collect::<PyResult<Vec<_>>>()?;
    Ok(ParsedMessage {
        headers: parsed.headers,
        text: parsed.text,
        html: parsed.html,
        attachments,
    })
}

/// Write `message` as RFC 5322 bytes for a draft or a send.
///
/// Pure but for the defaults: a missing `message_id` is minted on the
/// From domain, a missing `tracking_id` is minted, and a missing
/// `sent_at_ms` is now. Gmail replaces the Message-ID and the Date on
/// every draft save and send; `tracking_id` (the `X-Mailtide-Id` header)
/// is what identifies the message afterwards. Fix all three to get the
/// same bytes again. Raises `ComposeError` on invalid input.
#[pyfunction]
#[pyo3(signature = (message, *, purpose="send", max_bytes=None))]
pub(crate) fn compose_message(
    py: Python<'_>,
    message: &Bound<'_, OutgoingMessage>,
    purpose: &str,
    max_bytes: Option<usize>,
) -> PyResult<ComposedMessage> {
    let purpose = match purpose {
        "send" => mailtide_mime::Purpose::Send,
        "draft" => mailtide_mime::Purpose::Draft,
        other => return Err(PyValueError::new_err(format!("unknown purpose {other:?}"))),
    };
    let message = message.get();
    let from = mailtide_mime::Address::from(&message.from_);
    let sent_at_ms = message.sent_at_ms.unwrap_or_else(|| mailtide_io::now().0);
    let mut outgoing = mailtide_mime::OutgoingMessage::new(from, sent_at_ms.div_euclid(1000));
    outgoing.message_id = Some(match &message.message_id {
        Some(id) => message_id(py, id, "message_id", None)?,
        None => mailtide_mime::MessageId::from_entropy(entropy()?, &outgoing.from).map_err(
            |reason| {
                let e = mailtide_mime::ComposeError {
                    field: "from",
                    index: None,
                    reason,
                };
                compose_error(py, &e)
            },
        )?,
    });
    outgoing.tracking_id = Some(match &message.tracking_id {
        Some(token) => token.clone(),
        None => mailtide_mime::new_tracking_id(entropy()?),
    });
    outgoing.sender = message.sender.as_ref().map(Into::into);
    outgoing.reply_to = message.reply_to.iter().map(Into::into).collect();
    outgoing.to = message.to.iter().map(Into::into).collect();
    outgoing.cc = message.cc.iter().map(Into::into).collect();
    outgoing.bcc = message.bcc.iter().map(Into::into).collect();
    outgoing.subject.clone_from(&message.subject);
    outgoing.in_reply_to = message
        .in_reply_to
        .as_deref()
        .map(|id| message_id(py, id, "in_reply_to", None))
        .transpose()?;
    outgoing.references = message
        .references
        .iter()
        .enumerate()
        .map(|(index, id)| message_id(py, id, "references", Some(index)))
        .collect::<PyResult<_>>()?;
    outgoing.headers.clone_from(&message.headers);
    outgoing.text.clone_from(&message.text);
    outgoing.html.clone_from(&message.html);
    outgoing.inline = message
        .inline
        .iter()
        .map(|part| part.get().to_mime(py))
        .collect();
    outgoing.attachments = message
        .attachments
        .iter()
        .map(|part| part.get().to_mime(py))
        .collect();
    let options = mailtide_mime::ComposeOptions { purpose, max_bytes };
    let composed = py
        .detach(|| mailtide_mime::compose(&outgoing, &options))
        .map_err(|e| compose_error(py, &e))?;
    Ok(ComposedMessage {
        raw: PyBytes::new(py, &composed.raw).unbind(),
        message_id: composed.message_id,
        tracking_id: composed.tracking_id,
        recipients: composed.recipients,
    })
}

/// Derive a reply plan directly from the original RFC 5322 bytes.
#[pyfunction]
#[pyo3(signature = (raw, own_addresses=None, *, all=false))]
pub(crate) fn reply_plan(
    py: Python<'_>,
    raw: &[u8],
    own_addresses: Option<Vec<String>>,
    all: bool,
) -> PyResult<ReplyPlan> {
    let own_addresses = own_addresses.unwrap_or_default();
    let plan = py
        .detach(|| {
            let addresses: Vec<_> = own_addresses.iter().map(String::as_str).collect();
            mailtide_mime::reply_plan(raw, &addresses, all)
        })
        .map_err(|error| original_unavailable(error.0, "unreadable_part"))?;
    Ok(ReplyPlan::from(plan))
}

/// Derive a forward plan directly from the original RFC 5322 bytes.
#[pyfunction]
pub(crate) fn forward_plan(py: Python<'_>, raw: &[u8]) -> PyResult<ForwardPlan> {
    let plan = py
        .detach(|| mailtide_mime::forward_plan(raw))
        .map_err(|error| original_unavailable(error.0, "unreadable_part"))?;
    forward_view(py, plan)
}

/// Add a level of quoting to every plain-text line.
#[pyfunction]
pub(crate) fn quote_plain(text: &str) -> String {
    mailtide_mime::quote_plain(text)
}

/// A new Message-ID, `<32 hex digits@sender's domain>`, bracketed.
/// Gmail replaces it on send and on draft save; it serves other
/// transports and keeps the message well formed.
#[pyfunction]
pub(crate) fn new_message_id(py: Python<'_>, sender: &str) -> PyResult<String> {
    let sender = mailtide_mime::Address {
        name: None,
        email: sender.to_owned(),
    };
    mailtide_mime::MessageId::from_entropy(entropy()?, &sender)
        .map(|id| id.to_string())
        .map_err(|reason| {
            let e = mailtide_mime::ComposeError {
                field: "sender",
                index: None,
                reason,
            };
            compose_error(py, &e)
        })
}

/// A new tracking id: 128 random bits as base64url, 22 characters.
#[pyfunction]
pub(crate) fn new_tracking_id() -> PyResult<String> {
    Ok(mailtide_mime::new_tracking_id(entropy()?))
}

/// The `X-Mailtide-Id` of raw message bytes, read from the headers only;
/// None when there is no valid one.
#[pyfunction]
pub(crate) fn tracking_id(py: Python<'_>, raw: &[u8]) -> Option<String> {
    py.detach(|| mailtide_mime::tracking_id(raw))
}

/// The addresses in a header value as the mirror holds it
/// (`MessageContent.sender`, an entry of `to` or `cc`): groups flattened,
/// display names decoded, entries without an address left out.
#[pyfunction]
pub(crate) fn parse_addresses(value: &str) -> Vec<Address> {
    mailtide_mime::parse_addresses(value)
        .into_iter()
        .map(Address::from)
        .collect()
}

/// An unstructured header value (a `subject`) with its RFC 2047 encoded
/// words decoded.
#[pyfunction]
pub(crate) fn decode_header(value: &str) -> String {
    mailtide_mime::decode_header(value)
}

pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Address>()?;
    m.add_class::<Attachment>()?;
    m.add_class::<OutgoingMessage>()?;
    m.add_class::<ComposedMessage>()?;
    m.add_class::<ParsedMessage>()?;
    m.add_class::<ReplyPlan>()?;
    m.add_class::<ForwardHeaders>()?;
    m.add_class::<ForwardPart>()?;
    m.add_class::<ForwardPlan>()?;
    m.add_function(wrap_pyfunction!(parse_message, m)?)?;
    m.add_function(wrap_pyfunction!(compose_message, m)?)?;
    m.add_function(wrap_pyfunction!(reply_plan, m)?)?;
    m.add_function(wrap_pyfunction!(forward_plan, m)?)?;
    m.add_function(wrap_pyfunction!(quote_plain, m)?)?;
    m.add_function(wrap_pyfunction!(new_message_id, m)?)?;
    m.add_function(wrap_pyfunction!(new_tracking_id, m)?)?;
    m.add_function(wrap_pyfunction!(tracking_id, m)?)?;
    m.add_function(wrap_pyfunction!(parse_addresses, m)?)?;
    m.add_function(wrap_pyfunction!(decode_header, m)?)?;
    Ok(())
}
