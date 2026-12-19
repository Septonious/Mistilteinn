//! MT/1 framing (spec §3.5, §3.7).
//!
//! The handshake response begins with a 4-byte big-endian SID, followed by its opaque payload.
//! Two additional formats:
//!   - The **data-plane batch** coalesces several record-layer frames into one carrier message
//!     (one JVB `EndpointMessage`), amortizing the carrier envelope. Layout:
//!     `[version:1] ( [len:uvarint][record] )*`.
//!   - The **control-plane TLV** (lane 0): `[type:u8][len:u16 BE][value]`. The high bit of `type`
//!     is the critical bit (`0x80`): an unknown critical type is rejected, an unknown non-critical
//!     type ignored.

use crate::session::Sid;
use crate::varint::{put_uvarint, read_uvarint};

/// First byte of every frame batch.
pub const BATCH_VERSION: u8 = 1;

/// The critical-bit mask on a TLV type.
pub const CRITICAL_BIT: u8 = 0x80;

/// Control TLV types (§3.7 registry). `OPEN`/`CLOSE`/`RESET` are the mandatory mux lifecycle types.
/// `PING`/`PONG` (liveness/RTT) and `CREDIT` (optional credit-based flow control) are reserved: the
/// v1 mux instead bounds memory with unbounded read channels plus inner-TCP backpressure (see
/// `mistilteinn_mux`), so it neither sends nor requires `CREDIT`.
pub mod tlv {
    pub const HELLO: u8 = 0x01;
    pub const AUTH: u8 = 0x02;
    pub const FEATURES: u8 = 0x03;
    pub const CONFIG: u8 = 0x84; // critical
    pub const MAINT_SCHEDULE: u8 = 0x05;
    pub const REVOKE: u8 = 0x86; // critical
    pub const PING: u8 = 0x07; // reserved: liveness/RTT, not handled by the v1 mux
    pub const PONG: u8 = 0x08; // reserved
    pub const OPEN: u8 = 0x09;
    pub const CLOSE: u8 = 0x0A;
    pub const RESET: u8 = 0x0B;
    pub const CREDIT: u8 = 0x0C; // reserved: optional credit-based flow control (see mux)
    pub const CARRIER_STATUS_REQ: u8 = 0x0D; // client→server: send the carrier manifest (§17.6)
    pub const MIGRATE: u8 = 0x0E; // session-migration barrier: old link drained, switch (mux §6.4)
}

/// Framing errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// Missing or zero SID in a handshake response.
    BadSessionResponse,
    /// A malformed frame batch.
    BadBatch,
    /// A malformed TLV sequence.
    MalformedTlv,
    /// An unknown TLV type with the critical bit set.
    UnknownCritical,
    /// A TLV value longer than the u16 length field allows.
    TlvTooLong,
}

// ---- handshake response ----

/// Encodes [SID:u32 BE][opaque server payload]. Zero is never a valid assigned SID.
pub fn session_response(sid: Sid, payload: &[u8]) -> Result<Vec<u8>, Error> {
    if sid == Sid::NONE {
        return Err(Error::BadSessionResponse);
    }
    let mut out = Vec::with_capacity(Sid::SIZE + payload.len());
    out.extend_from_slice(&sid.to_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

/// Decodes the SID prefix and returns the original opaque payload.
pub fn split_session_response(payload: &[u8]) -> Result<(Sid, &[u8]), Error> {
    let sid = Sid::from_bytes(payload).map_err(|_| Error::BadSessionResponse)?;
    Ok((sid, &payload[Sid::SIZE..]))
}

// ---- data-plane batch ----

/// Appends one length-prefixed record to a batch buffer.
pub fn append_record(dst: &mut Vec<u8>, record: &[u8]) {
    put_uvarint(dst, record.len() as u64);
    dst.extend_from_slice(record);
}

/// Packs records into one payload with a version prefix.
pub fn batch(records: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + records.iter().map(|r| r.len() + 5).sum::<usize>());
    out.push(BATCH_VERSION);
    for r in records {
        append_record(&mut out, r);
    }
    out
}

/// Returns the records packed in a payload (slices alias `payload`).
pub fn split_batch(payload: &[u8]) -> Result<Vec<&[u8]>, Error> {
    let Some((&ver, mut b)) = payload.split_first() else {
        return Err(Error::BadBatch);
    };
    if ver != BATCH_VERSION {
        return Err(Error::BadBatch);
    }
    let mut out = Vec::new();
    while !b.is_empty() {
        let (n, k) = read_uvarint(b).ok_or(Error::BadBatch)?;
        b = &b[k..];
        let n = n as usize;
        if n > b.len() {
            return Err(Error::BadBatch);
        }
        out.push(&b[..n]);
        b = &b[n..];
    }
    Ok(out)
}

// ---- control-plane TLV ----

/// One control record. `value` aliases the parsed buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tlv<'a> {
    pub typ: u8,
    pub value: &'a [u8],
}

impl Tlv<'_> {
    /// Whether the receiver must understand this type.
    pub fn critical(&self) -> bool {
        self.typ & CRITICAL_BIT != 0
    }
}

/// Appends one TLV record. Errors if `value` does not fit the u16 length field.
pub fn append_tlv(dst: &mut Vec<u8>, typ: u8, value: &[u8]) -> Result<(), Error> {
    let len: u16 = value.len().try_into().map_err(|_| Error::TlvTooLong)?;
    dst.push(typ);
    dst.extend_from_slice(&len.to_be_bytes());
    dst.extend_from_slice(value);
    Ok(())
}

/// Parses a TLV sequence. A critical type for which `known` returns false yields
/// `UnknownCritical`; `known` may be a closure returning true to skip the check.
pub fn parse_tlvs(data: &[u8], known: impl Fn(u8) -> bool) -> Result<Vec<Tlv<'_>>, Error> {
    let mut out = Vec::new();
    let mut b = data;
    while !b.is_empty() {
        if b.len() < 3 {
            return Err(Error::MalformedTlv);
        }
        let typ = b[0];
        let n = u16::from_be_bytes([b[1], b[2]]) as usize;
        b = &b[3..];
        if n > b.len() {
            return Err(Error::MalformedTlv);
        }
        let t = Tlv {
            typ,
            value: &b[..n],
        };
        if t.critical() && !known(typ) {
            return Err(Error::UnknownCritical);
        }
        out.push(t);
        b = &b[n..];
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_roundtrip() {
        let a = b"alpha".to_vec();
        let empty = Vec::new();
        let c = b"the third record".to_vec();
        let d = [0x00u8, 0xff];
        let ins: Vec<&[u8]> = vec![&a, &empty, &c, &d];
        let packed = batch(&ins);
        let out = split_batch(&packed).unwrap();
        assert_eq!(out, ins);
    }

    #[test]
    fn session_response_exact_bytes_and_invalid_sid() {
        let sid = Sid(0x0102_0304);
        let encoded = session_response(sid, b"abc").unwrap();
        assert_eq!(encoded, [1, 2, 3, 4, b'a', b'b', b'c']);
        assert_eq!(split_session_response(&encoded), Ok((sid, &b"abc"[..])));
        assert_eq!(session_response(sid, b"").unwrap().len(), 4);
        assert_eq!(
            split_session_response(&[1, 2, 3]),
            Err(Error::BadSessionResponse)
        );
        assert_eq!(
            split_session_response(&[0, 0, 0, 0]),
            Err(Error::BadSessionResponse)
        );
        assert_eq!(
            session_response(Sid::NONE, b""),
            Err(Error::BadSessionResponse)
        );
    }

    #[test]
    fn batch_empty() {
        assert_eq!(split_batch(&batch(&[])).unwrap(), Vec::<&[u8]>::new());
    }

    #[test]
    fn batch_bad() {
        assert_eq!(split_batch(&[]), Err(Error::BadBatch)); // empty
        assert_eq!(split_batch(&[2]), Err(Error::BadBatch)); // wrong version
        assert_eq!(
            split_batch(&[BATCH_VERSION, 0x05, b'h', b'i']),
            Err(Error::BadBatch)
        ); // len 5 but 2 bytes
    }

    #[test]
    fn tlv_roundtrip() {
        let mut buf = Vec::new();
        append_tlv(&mut buf, tlv::HELLO, b"hi").unwrap();
        append_tlv(&mut buf, tlv::CONFIG, b"cfg").unwrap();
        let known = |t: u8| t == tlv::CONFIG;
        let out = parse_tlvs(&buf, known).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].typ, tlv::HELLO);
        assert!(!out[0].critical());
        assert_eq!(out[1].value, b"cfg");
        assert!(out[1].critical());
    }

    #[test]
    fn tlv_unknown_critical() {
        let mut buf = Vec::new();
        append_tlv(&mut buf, CRITICAL_BIT | 0x40, b"x").unwrap();
        assert_eq!(parse_tlvs(&buf, |_| false), Err(Error::UnknownCritical));
        // unknown non-critical is ignored (returned, not an error)
        let mut buf2 = Vec::new();
        append_tlv(&mut buf2, 0x40, b"x").unwrap();
        assert!(parse_tlvs(&buf2, |_| false).is_ok());
    }

    #[test]
    fn tlv_malformed() {
        assert_eq!(
            parse_tlvs(&[0x01, 0x00], |_| true),
            Err(Error::MalformedTlv)
        ); // short header
        assert_eq!(
            parse_tlvs(&[0x01, 0x00, 0x05, b'h'], |_| true),
            Err(Error::MalformedTlv)
        ); // short value
    }

    #[test]
    fn tlv_too_long() {
        assert_eq!(
            append_tlv(&mut Vec::new(), 0x01, &vec![0u8; 65536]),
            Err(Error::TlvTooLong)
        );
    }
}
