//! Logical-session identity (spec §5).
//!
//! A session is addressed by a `Uid` (registered user) and a `Sid` (logical session). Neither is
//! secret or an authorization token — the MT/1 keys authorize. Both are session-bound, never on the
//! data wire. `StreamId` identifies an application stream within a session; stream 0 is control.

/// Errors parsing identity bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The buffer is too short for the identifier.
    Short,
    /// A SID of zero (reserved for "unassigned").
    ZeroSid,
}

/// Immutable 4-byte registered-user id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Uid(pub u32);

impl Uid {
    pub const SIZE: usize = 4;

    pub fn to_bytes(self) -> [u8; 4] {
        self.0.to_be_bytes()
    }

    pub fn from_bytes(b: &[u8]) -> Result<Uid, Error> {
        let a: [u8; 4] = b.get(..4).ok_or(Error::Short)?.try_into().unwrap();
        Ok(Uid(u32::from_be_bytes(a)))
    }
}

/// 8-byte logical-session id. Random and non-zero; survives transport/carrier/path changes. 64-bit
/// is collision-free at any realistic scale, and the SID is not secret, so no more bits are needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Sid(pub u64);

impl Sid {
    pub const SIZE: usize = 8;
    /// The reserved "unassigned" value.
    pub const NONE: Sid = Sid(0);

    /// Draws a fresh random non-zero SID from the OS RNG.
    pub fn random() -> Sid {
        loop {
            let mut b = [0u8; 8];
            getrandom::getrandom(&mut b).expect("OS RNG");
            let v = u64::from_be_bytes(b);
            if v != 0 {
                return Sid(v);
            }
        }
    }

    pub fn to_bytes(self) -> [u8; 8] {
        self.0.to_be_bytes()
    }

    pub fn from_bytes(b: &[u8]) -> Result<Sid, Error> {
        let a: [u8; 8] = b.get(..8).ok_or(Error::Short)?.try_into().unwrap();
        let v = u64::from_be_bytes(a);
        if v == 0 {
            return Err(Error::ZeroSid);
        }
        Ok(Sid(v))
    }
}

/// Application stream / datagram-association id within a session. Maps 1:1 to an MT/1 lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId(pub u64);

impl StreamId {
    /// The control stream (lane 0).
    pub const CONTROL: StreamId = StreamId(0);

    /// Whether this is a client-opened stream (odd) vs server-opened (even); control is neither.
    pub fn is_client_opened(self) -> bool {
        self.0 != 0 && self.0 % 2 == 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uid_roundtrip() {
        let u = Uid(0xDEAD_BEEF);
        assert_eq!(Uid::from_bytes(&u.to_bytes()), Ok(u));
        assert_eq!(Uid::from_bytes(&[1, 2]), Err(Error::Short));
    }

    #[test]
    fn sid_roundtrip_and_zero() {
        let s = Sid(0x0102_0304_0506_0708);
        assert_eq!(Sid::from_bytes(&s.to_bytes()), Ok(s));
        assert_eq!(Sid::from_bytes(&Sid::NONE.to_bytes()), Err(Error::ZeroSid));
        assert_eq!(Sid::from_bytes(&[1]), Err(Error::Short));
    }

    #[test]
    fn sid_random_nonzero_unique() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..1000 {
            let s = Sid::random();
            assert_ne!(s.0, 0);
            assert!(seen.insert(s.0), "duplicate SID");
        }
    }

    #[test]
    fn stream_parity() {
        assert!(StreamId(1).is_client_opened());
        assert!(!StreamId(2).is_client_opened());
        assert!(!StreamId::CONTROL.is_client_opened());
    }
}
