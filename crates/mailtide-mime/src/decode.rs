//! Transfer decoding of one part's body as it arrives in chunks, with
//! exactly the output of the parser's whole-part decode
//! ([`mail_parser::Encoding::decode`]): the chunks a stream yields
//! concatenate to what reading the part whole returns.

use encodify::base64;
use mail_parser::Encoding;
use mailtide::gmail::{PartRef, TransferEncoding};

/// Decodes one part's encoded body, fed in pieces of any size.
#[derive(Debug)]
pub struct PartDecoder {
    state: State,
}

#[derive(Debug)]
enum State {
    /// No transfer encoding: bytes pass through.
    Identity,
    /// Base64: the decoder keeps the symbols of an incomplete quantum.
    Base64(base64::Decoder),
    /// Quoted-printable: single-pass streaming decoder matching
    /// `encodify::qp::BODY` for valid strict bodies.
    QuotedPrintable(QpDecoder),
    /// A body malformed for its encoding: kept whole and decoded at the end,
    /// best effort, exactly as the parser decodes it.
    Whole(Encoding, Vec<u8>),
}

/// Compact 1-bit-per-blank queue storing pending quoted-printable spaces (`0`)
/// and tabs (`1`) without 16-byte tuple amplification on alternating runs.
#[derive(Debug, Default)]
struct BlankBuffer {
    bits: Vec<u8>,
    len: usize,
    pos: usize,
}

impl BlankBuffer {
    fn is_empty(&self) -> bool {
        self.pos >= self.len
    }

    fn push(&mut self, byte: u8) {
        debug_assert!(matches!(byte, b' ' | b'\t'));
        debug_assert_eq!(self.pos, 0);
        let idx = self.len;
        let byte_idx = idx >> 3;
        let bit = idx & 7;
        if byte_idx == self.bits.len() {
            self.bits.push(0);
        }
        if byte == b'\t' {
            self.bits[byte_idx] |= 1u8 << bit;
        }
        self.len += 1;
    }

    fn clear(&mut self) {
        if self.bits.capacity() > 4096 {
            self.bits = Vec::new();
        } else {
            self.bits.clear();
        }
        self.len = 0;
        self.pos = 0;
    }

    fn drain_up_to(&mut self, max: usize, out: &mut Vec<u8>) -> usize {
        let avail = self.len.saturating_sub(self.pos);
        let take = avail.min(max);
        if take == 0 {
            return 0;
        }
        out.reserve(take);
        let end = self.pos + take;
        let mut idx = self.pos;
        while idx < end {
            if idx.trailing_zeros() >= 3 && end - idx >= 8 {
                let b = self.bits[idx >> 3];
                if b == 0 {
                    out.extend_from_slice(&[b' '; 8]);
                    idx += 8;
                    continue;
                }
                if b == 0xff {
                    out.extend_from_slice(&[b'\t'; 8]);
                    idx += 8;
                    continue;
                }
            }
            let is_tab = (self.bits[idx >> 3] >> (idx & 7)) & 1 != 0;
            out.push(if is_tab { b'\t' } else { b' ' });
            idx += 1;
        }
        self.pos = end;
        if self.pos == self.len {
            self.clear();
        }
        take
    }

    #[cfg(test)]
    fn allocated_bytes(&self) -> usize {
        self.bits.capacity()
    }
}

#[derive(Debug, Default)]
struct QpDecoder {
    mode: QpMode,
    /// Pending trailing spaces/tabs before a line break or non-blank byte;
    /// dropped at `\n` or EOF, flushed incrementally before anything else.
    blanks: BlankBuffer,
}

#[derive(Debug, Clone, Copy, Default)]
enum QpMode {
    #[default]
    Normal,
    Cr,
    Eq,
    EqHex(u8),
    SoftBreakBlanks,
    SoftBreakCr,
}

enum Step {
    Advance,
    Reprocess,
    Yield,
}

impl QpDecoder {
    fn feed(&mut self, encoded: &[u8], out: &mut Vec<u8>) {
        let mut rest = encoded;
        while !rest.is_empty() {
            let consumed = self.feed_bounded(rest, out, usize::MAX);
            rest = rest.get(consumed..).unwrap_or_default();
        }
    }

    /// Flush buffered blanks up to `rem` bytes. Returns `true` when all blanks
    /// have been drained.
    fn flush_blanks_bounded(&mut self, out: &mut Vec<u8>, rem: usize) -> bool {
        if !self.blanks.is_empty() {
            self.blanks.drain_up_to(rem, out);
        }
        self.blanks.is_empty()
    }

    /// Decode from `encoded` while appending at most `max_out` bytes (or a
    /// single 2-byte sequence when `out` has received nothing yet in this call)
    /// into `out`. Returns the number of bytes consumed from `encoded`.
    fn feed_bounded(&mut self, encoded: &[u8], out: &mut Vec<u8>, max_out: usize) -> usize {
        if max_out == 0 {
            return 0;
        }
        let start_out = out.len();
        let mut i = 0;
        while i < encoded.len() {
            let written = out.len().saturating_sub(start_out);
            let rem = max_out.saturating_sub(written);
            if rem == 0 {
                break;
            }
            if matches!(self.mode, QpMode::Normal)
                && !matches!(encoded[i], b'=' | b' ' | b'\t' | b'\r' | b'\n')
            {
                if !self.flush_blanks_bounded(out, rem) {
                    break;
                }
                let rem = max_out.saturating_sub(out.len().saturating_sub(start_out));
                if rem == 0 {
                    break;
                }
                let start = i;
                let limit = encoded.len().min(i.saturating_add(rem));
                while i < limit && !matches!(encoded[i], b'=' | b' ' | b'\t' | b'\r' | b'\n') {
                    i += 1;
                }
                out.extend_from_slice(&encoded[start..i]);
                continue;
            }
            match self.step_byte(encoded[i], out, written, rem) {
                Step::Advance => i += 1,
                Step::Reprocess => {}
                Step::Yield => break,
            }
        }
        i
    }

    fn step_byte(&mut self, byte: u8, out: &mut Vec<u8>, written: usize, rem: usize) -> Step {
        match self.mode {
            QpMode::Normal => match byte {
                b' ' | b'\t' => {
                    self.blanks.push(byte);
                    Step::Advance
                }
                b'\r' => {
                    self.mode = QpMode::Cr;
                    Step::Advance
                }
                b'\n' => {
                    self.blanks.clear();
                    out.push(b'\n');
                    Step::Advance
                }
                b'=' => {
                    if !self.flush_blanks_bounded(out, rem) {
                        return Step::Yield;
                    }
                    self.mode = QpMode::Eq;
                    Step::Advance
                }
                other => self.emit_after_blanks(other, out, rem, false),
            },
            QpMode::Cr => match byte {
                b'\n' => {
                    if written > 0 && rem < 2 {
                        return Step::Yield;
                    }
                    self.blanks.clear();
                    out.extend_from_slice(b"\r\n");
                    self.mode = QpMode::Normal;
                    Step::Advance
                }
                b'\r' => Step::Advance,
                b' ' | b'\t' => {
                    self.blanks.push(byte);
                    self.mode = QpMode::Normal;
                    Step::Advance
                }
                b'=' => {
                    if !self.flush_blanks_bounded(out, rem) {
                        return Step::Yield;
                    }
                    self.mode = QpMode::Eq;
                    Step::Advance
                }
                other => self.emit_after_blanks(other, out, rem, true),
            },
            QpMode::Eq | QpMode::EqHex(_) | QpMode::SoftBreakBlanks | QpMode::SoftBreakCr => {
                self.step_escape(byte, out, written, rem)
            }
        }
    }

    fn step_escape(&mut self, byte: u8, out: &mut Vec<u8>, written: usize, rem: usize) -> Step {
        match self.mode {
            QpMode::Eq => match byte {
                b' ' | b'\t' => {
                    self.mode = QpMode::SoftBreakBlanks;
                    Step::Advance
                }
                b'\r' => {
                    self.mode = QpMode::SoftBreakCr;
                    Step::Advance
                }
                b'\n' => {
                    self.mode = QpMode::Normal;
                    Step::Advance
                }
                h if hex_val(h).is_some() => {
                    self.mode = QpMode::EqHex(h);
                    Step::Advance
                }
                other => {
                    if written > 0 && rem < 2 {
                        return Step::Yield;
                    }
                    out.push(b'=');
                    out.push(other);
                    self.mode = QpMode::Normal;
                    Step::Advance
                }
            },
            QpMode::EqHex(high) => {
                if let (Some(h), Some(l)) = (hex_val(high), hex_val(byte)) {
                    out.push((h << 4) | l);
                    self.mode = QpMode::Normal;
                    Step::Advance
                } else {
                    if written > 0 && rem < 2 {
                        return Step::Yield;
                    }
                    out.push(b'=');
                    out.push(high);
                    self.mode = QpMode::Normal;
                    Step::Reprocess
                }
            }
            QpMode::SoftBreakBlanks => match byte {
                b' ' | b'\t' => Step::Advance,
                b'\r' => {
                    self.mode = QpMode::SoftBreakCr;
                    Step::Advance
                }
                b'\n' => {
                    self.mode = QpMode::Normal;
                    Step::Advance
                }
                _ => {
                    self.mode = QpMode::Normal;
                    Step::Reprocess
                }
            },
            QpMode::SoftBreakCr => {
                self.mode = QpMode::Normal;
                if byte == b'\n' {
                    Step::Advance
                } else {
                    Step::Reprocess
                }
            }
            QpMode::Normal | QpMode::Cr => unreachable!(),
        }
    }

    fn emit_after_blanks(
        &mut self,
        byte: u8,
        out: &mut Vec<u8>,
        rem: usize,
        reset_normal: bool,
    ) -> Step {
        let before = out.len();
        if !self.flush_blanks_bounded(out, rem) {
            return Step::Yield;
        }
        if rem.saturating_sub(out.len().saturating_sub(before)) == 0 {
            return Step::Yield;
        }
        out.push(byte);
        if reset_normal {
            self.mode = QpMode::Normal;
        }
        Step::Advance
    }
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

impl PartDecoder {
    /// A decoder for the part `part` names.
    #[must_use]
    pub fn new(part: &PartRef) -> Self {
        let encoding = match part.encoding {
            TransferEncoding::Identity => Encoding::None,
            TransferEncoding::QuotedPrintable => Encoding::QuotedPrintable,
            TransferEncoding::Base64 => Encoding::Base64,
        };
        let state = match (part.irregular, part.encoding) {
            (true, _) => State::Whole(encoding, Vec::new()),
            (false, TransferEncoding::Identity) => State::Identity,
            (false, TransferEncoding::Base64) => State::Base64(base64::MIME.decoder()),
            (false, TransferEncoding::QuotedPrintable) => {
                State::QuotedPrintable(QpDecoder::default())
            }
        };
        Self { state }
    }

    /// Whether the part is decoded only once it has all arrived.
    #[must_use]
    pub fn is_whole(&self) -> bool {
        matches!(self.state, State::Whole(..))
    }

    /// Decode the next piece of the body, appending what can be decoded so
    /// far to `out`.
    pub fn feed(&mut self, encoded: &[u8], out: &mut Vec<u8>) {
        match &mut self.state {
            State::Identity => out.extend_from_slice(encoded),
            State::Base64(decoder) => {
                let mut rest = encoded;
                loop {
                    rest = rest
                        .get(decoder.decode_symbols(rest, out)..)
                        .unwrap_or_default();
                    match rest.split_first() {
                        None => break,
                        Some((b'=', tail)) => {
                            decoder.pad(out);
                            rest = tail;
                        }
                        Some((_, tail)) => rest = tail,
                    }
                }
            }
            State::QuotedPrintable(decoder) => decoder.feed(encoded, out),
            State::Whole(_, pending) => pending.extend_from_slice(encoded),
        }
    }

    /// Decode from `encoded` while bounding how much is appended to `out`
    /// (near `max_out`), returning the number of bytes consumed from `encoded`.
    ///
    /// When a large quoted-printable blank run is flushing, this may return
    /// `0` consumed bytes while filling `out` up to `max_out`; drain `out` and
    /// call again with the unconsumed tail of `encoded`.
    pub fn feed_bounded(&mut self, encoded: &[u8], out: &mut Vec<u8>, max_out: usize) -> usize {
        if max_out == 0 {
            return 0;
        }
        match &mut self.state {
            State::Identity => {
                let take = encoded.len().min(max_out);
                out.extend_from_slice(&encoded[..take]);
                take
            }
            State::Base64(decoder) => {
                let max_in = max_out.saturating_mul(4).saturating_div(3).max(4);
                let take = encoded.len().min(max_in);
                let mut rest = &encoded[..take];
                loop {
                    rest = rest
                        .get(decoder.decode_symbols(rest, out)..)
                        .unwrap_or_default();
                    match rest.split_first() {
                        None => break,
                        Some((b'=', tail)) => {
                            decoder.pad(out);
                            rest = tail;
                        }
                        Some((_, tail)) => rest = tail,
                    }
                }
                take
            }
            State::QuotedPrintable(decoder) => decoder.feed_bounded(encoded, out, max_out),
            State::Whole(_, pending) => {
                pending.extend_from_slice(encoded);
                encoded.len()
            }
        }
    }

    #[cfg(test)]
    fn qp_blanks_allocated_bytes(&self) -> usize {
        match &self.state {
            State::QuotedPrintable(decoder) => decoder.blanks.allocated_bytes(),
            _ => 0,
        }
    }

    /// The body ended: append the rest of its decoding to `out`.
    pub fn finish(self, out: &mut Vec<u8>) {
        match self.state {
            // Trailing blanks, bare CR, and `=<blanks>` at EOF are discarded
            // by `encodify::qp::BODY` for valid strict quoted-printable bodies.
            State::Identity | State::QuotedPrintable(_) => {}
            State::Base64(decoder) => decoder.finish(out),
            State::Whole(encoding, pending) => encoding.decode_append(&pending, out),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(encoding: TransferEncoding, irregular: bool, body: &[u8]) -> PartRef {
        let length = u64::try_from(body.len()).unwrap_or(u64::MAX);
        let mut part = PartRef {
            offset: 0,
            length,
            encoding,
            irregular,
            size: 0,
            total: length,
        };
        part.size = u64::try_from(whole(&part, body).len()).unwrap_or(u64::MAX);
        part
    }

    fn whole(part: &PartRef, body: &[u8]) -> Vec<u8> {
        let encoding = match part.encoding {
            TransferEncoding::Identity => Encoding::None,
            TransferEncoding::QuotedPrintable => Encoding::QuotedPrintable,
            TransferEncoding::Base64 => Encoding::Base64,
        };
        encoding.decode(body).into_owned()
    }

    fn chunked(part: &PartRef, pieces: &[&[u8]]) -> Vec<u8> {
        let mut decoder = PartDecoder::new(part);
        let mut out = Vec::new();
        for piece in pieces {
            decoder.feed(piece, &mut out);
        }
        decoder.finish(&mut out);
        out
    }

    fn chunked_bounded(part: &PartRef, pieces: &[&[u8]], max_out: usize) -> Vec<u8> {
        let mut decoder = PartDecoder::new(part);
        let mut all = Vec::new();
        let mut step = Vec::new();
        for piece in pieces {
            let mut rest = *piece;
            while !rest.is_empty() {
                step.clear();
                let consumed = decoder.feed_bounded(rest, &mut step, max_out);
                assert!(
                    consumed > 0 || !step.is_empty(),
                    "feed_bounded must always make progress"
                );
                all.extend_from_slice(&step);
                rest = &rest[consumed..];
            }
        }
        decoder.finish(&mut all);
        all
    }

    /// splitmix64.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, n: usize) -> usize {
            usize::try_from(self.next() % u64::try_from(n.max(1)).unwrap_or(1)).unwrap_or(0)
        }
    }

    #[test]
    fn chunked_decoding_equals_the_whole_decode_at_every_split() {
        let alphabets: [(TransferEncoding, &[u8]); 3] = [
            (TransferEncoding::Identity, b"ab \t\r\n=\xc3\xa9"),
            (
                TransferEncoding::QuotedPrintable,
                b"ab \t\r\n=3D=E9=e9=\xc3\xa9",
            ),
            (TransferEncoding::Base64, b"QUJDRA==\r\n \tAZaz09+/-="),
        ];
        let mut rng = Rng(0x0dec_0de5_1234_5678);
        for _ in 0..20_000 {
            let (encoding, alphabet) = alphabets[rng.below(alphabets.len())];
            let body: Vec<u8> = (0..rng.below(40))
                .map(|_| alphabet[rng.below(alphabet.len())])
                .collect();
            let irregular = match encoding {
                TransferEncoding::Identity => false,
                TransferEncoding::QuotedPrintable => {
                    encodify::qp::BODY.strict().decoded_len(&body).is_err()
                }
                TransferEncoding::Base64 => base64::MIME.decoded_len(&body).is_err(),
            };
            let part = reference(encoding, irregular, &body);
            let expected = whole(&part, &body);
            for split in 0..=body.len() {
                let (a, b) = body.split_at(split);
                assert_eq!(
                    chunked(&part, &[a, b]),
                    expected,
                    "{encoding:?} {body:?} at {split}"
                );
            }
            let mut pieces = Vec::new();
            let mut rest = body.as_slice();
            while !rest.is_empty() {
                let (piece, tail) = rest.split_at(rng.below(rest.len()) + 1);
                pieces.push(piece);
                rest = tail;
            }
            assert_eq!(chunked(&part, &pieces), expected, "{encoding:?} {body:?}");
            assert_eq!(
                chunked_bounded(&part, &pieces, 1),
                expected,
                "bounded(1) {encoding:?} {body:?}"
            );
            assert_eq!(
                chunked_bounded(&part, &pieces, 3),
                expected,
                "bounded(3) {encoding:?} {body:?}"
            );
        }
    }

    #[test]
    fn a_soft_line_break_split_across_chunks_is_joined() {
        let part = reference(TransferEncoding::QuotedPrintable, false, b"caf=\r\n=E9");
        assert_eq!(
            chunked(&part, &[b"caf", b"=", b"\r", b"\n", b"=E9"]),
            b"caf\xe9"
        );
        assert_eq!(chunked(&part, &[b"caf=", b"\r", b"\n=E", b"9"]), b"caf\xe9");
    }

    #[test]
    fn base64_lines_that_are_not_multiples_of_four_carry_over() {
        let part = reference(
            TransferEncoding::Base64,
            false,
            b"SGVsbG8s\r\nIHdvcmxk\r\nIQ==",
        );
        assert_eq!(
            chunked(
                &part,
                &[b"SGV", b"sbG8s\r", b"\nIHdvc", b"mxk\r\nI", b"Q=", b"="]
            ),
            b"Hello, world!"
        );
        let mut decoder = PartDecoder::new(&part);
        let mut out = Vec::new();
        decoder.feed(b"SGVsb", &mut out);
        assert_eq!(out, b"Hel", "a whole quantum is decoded at once");
        decoder.feed(b"G8=", &mut out);
        assert_eq!(out, b"Hello", "padding completes the last quantum");
        decoder.finish(&mut out);
        assert_eq!(out, b"Hello");
    }

    #[test]
    fn an_irregular_part_is_decoded_whole() {
        let body = b"SGVs-bG8=";
        let part = reference(TransferEncoding::Base64, true, body);
        let decoder = PartDecoder::new(&part);
        assert!(decoder.is_whole());
        let mut decoder = decoder;
        let mut out = Vec::new();
        decoder.feed(b"SGVs", &mut out);
        decoder.feed(b"-bG8=", &mut out);
        assert!(out.is_empty(), "nothing before the end");
        decoder.finish(&mut out);
        assert_eq!(out, whole(&part, body));
        assert_eq!(out, b"Hello");
        let body = b"caf=E9 =ZZ";
        let part = reference(TransferEncoding::QuotedPrintable, true, body);
        assert_eq!(chunked(&part, &[b"caf=", b"E9 =Z", b"Z"]), b"caf\xe9 =ZZ");
    }

    #[test]
    fn qp_streaming_handles_long_blank_runs_in_linear_time_and_bounded_memory() {
        let mut body = vec![b' '; 200_000];
        body.push(b'x');
        let part = reference(TransferEncoding::QuotedPrintable, false, &body);
        let mut decoder = PartDecoder::new(&part);
        let mut out = Vec::new();
        for chunk in body.chunks(100) {
            decoder.feed(chunk, &mut out);
        }
        decoder.finish(&mut out);
        assert_eq!(out, body);

        // Long run of spaces ending at newline or EOF is stripped cleanly.
        let mut eof_spaces = vec![b' '; 200_000];
        eof_spaces.push(b'\n');
        let part = reference(TransferEncoding::QuotedPrintable, false, &eof_spaces);
        let mut decoder = PartDecoder::new(&part);
        let mut out = Vec::new();
        for chunk in eof_spaces.chunks(100) {
            decoder.feed(chunk, &mut out);
        }
        decoder.finish(&mut out);
        assert_eq!(out, b"\n");

        // Soft line break with a long run of spaces after `=`.
        let mut soft = vec![b'a', b'='];
        soft.resize(soft.len() + 200_000, b' ');
        soft.extend_from_slice(b"\r\nb");
        let part = reference(TransferEncoding::QuotedPrintable, false, &soft);
        let mut decoder = PartDecoder::new(&part);
        let mut out = Vec::new();
        for chunk in soft.chunks(100) {
            decoder.feed(chunk, &mut out);
        }
        decoder.finish(&mut out);
        assert_eq!(out, b"ab");
    }

    #[test]
    fn qp_alternating_blanks_stay_compact_and_drain_bounded() {
        const PAIRS: usize = 1_000_000;
        const CHUNK: usize = 4096;
        let mut body = Vec::with_capacity(PAIRS * 2 + 1);
        for _ in 0..PAIRS {
            body.extend_from_slice(b" \t");
        }
        body.push(b'x');

        let part = PartRef {
            offset: 0,
            length: u64::try_from(body.len()).expect("len"),
            encoding: TransferEncoding::QuotedPrintable,
            irregular: false,
            size: u64::try_from(body.len()).expect("size"),
            total: u64::try_from(body.len()).expect("total"),
        };
        let mut decoder = PartDecoder::new(&part);
        let mut output = Vec::with_capacity(body.len());
        let mut peak_blank_bytes = 0usize;
        let mut max_step_out = 0usize;
        let mut step = Vec::new();

        for piece in body.chunks(CHUNK) {
            let mut rest = piece;
            while !rest.is_empty() {
                step.clear();
                let consumed = decoder.feed_bounded(rest, &mut step, CHUNK);
                peak_blank_bytes = peak_blank_bytes.max(decoder.qp_blanks_allocated_bytes());
                max_step_out = max_step_out.max(step.len());
                assert!(
                    consumed > 0 || !step.is_empty(),
                    "bounded decode must make progress"
                );
                output.extend_from_slice(&step);
                rest = &rest[consumed..];
            }
        }
        decoder.finish(&mut output);

        assert_eq!(output, body);
        assert!(
            peak_blank_bytes <= PAIRS * 2,
            "pending blank storage ({peak_blank_bytes} bytes) must stay <= 1 byte/blank"
        );
        assert!(
            peak_blank_bytes <= PAIRS / 2,
            "1-bit bitset should use ~0.125 bytes/blank, got {peak_blank_bytes}"
        );
        assert!(
            max_step_out <= CHUNK,
            "per-call output ({max_step_out}) must stay bounded to {CHUNK}"
        );

        // Also exercise flushing alternating blanks triggered by bare CR + non-blank and `=`.
        let mut cr_body = Vec::with_capacity(40_002);
        for _ in 0..20_000 {
            cr_body.extend_from_slice(b" \t");
        }
        cr_body.extend_from_slice(b"\rx");
        let cr_part = reference(TransferEncoding::QuotedPrintable, false, &cr_body);
        assert_eq!(
            chunked_bounded(&cr_part, &[&cr_body], 1024),
            whole(&cr_part, &cr_body)
        );

        let mut eq_body = Vec::with_capacity(40_003);
        for _ in 0..20_000 {
            eq_body.extend_from_slice(b" \t");
        }
        eq_body.extend_from_slice(b"=3D");
        let eq_part = reference(TransferEncoding::QuotedPrintable, false, &eq_body);
        assert_eq!(
            chunked_bounded(&eq_part, &[&eq_body], 1024),
            whole(&eq_part, &eq_body)
        );
    }
}
