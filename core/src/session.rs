//! Logical-session identity (spec §5).
//!
//! A session is addressed by a `Uid` (registered user) and a `Sid` (logical session). Neither is
//! secret or an authorization token. Both are session-bound, never on the data wire.
//! The server assigns a SID once in the handshake response. `StreamId` identifies an application
//! stream within a session; stream 0 is control.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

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

/// 4-byte logical-session id. Random, non-zero and unique among active server sessions.
/// Survives transport/carrier/path changes; not a key, nonce or authorization token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Sid(pub u32);

impl Sid {
    pub const SIZE: usize = 4;
    /// The reserved "unassigned" value.
    pub const NONE: Sid = Sid(0);

    /// Draws a fresh random non-zero SID from the OS RNG.
    pub fn random() -> Sid {
        loop {
            let mut b = [0u8; Self::SIZE];
            getrandom::getrandom(&mut b).expect("OS RNG");
            let v = u32::from_be_bytes(b);
            if v != 0 {
                return Sid(v);
            }
        }
    }

    pub fn to_bytes(self) -> [u8; 4] {
        self.0.to_be_bytes()
    }

    pub fn from_bytes(b: &[u8]) -> Result<Sid, Error> {
        let a: [u8; 4] = b.get(..Self::SIZE).ok_or(Error::Short)?.try_into().unwrap();
        let v = u32::from_be_bytes(a);
        if v == 0 {
            return Err(Error::ZeroSid);
        }
        Ok(Sid(v))
    }
}

/// A process-local registry that reserves SIDs until their owning server session is dropped.
#[derive(Default)]
struct SidPool {
    active: Mutex<HashSet<Sid>>,
}

impl SidPool {
    fn reserve_with(&self, mut candidate: impl FnMut() -> Sid) -> SidLease<'_> {
        loop {
            let sid = candidate();
            if sid != Sid::NONE && self.active.lock().unwrap().insert(sid) {
                return SidLease { pool: self, sid };
            }
        }
    }
}

static SERVER_SIDS: OnceLock<SidPool> = OnceLock::new();

/// A non-cloneable reservation for a live server session, including across link migration.
pub struct SidLease<'a> {
    pool: &'a SidPool,
    sid: Sid,
}

impl SidLease<'static> {
    /// Allocates a server-process-unique SID, resampling on collision.
    pub fn allocate() -> Self {
        SERVER_SIDS
            .get_or_init(SidPool::default)
            .reserve_with(Sid::random)
    }
}

impl SidLease<'_> {
    pub fn sid(&self) -> Sid {
        self.sid
    }
}

impl Drop for SidLease<'_> {
    fn drop(&mut self) {
        self.pool.active.lock().unwrap().remove(&self.sid);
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
        let s = Sid(0x0102_0304);
        assert_eq!(Sid::SIZE, 4);
        assert_eq!(s.to_bytes(), [1, 2, 3, 4]);
        assert_eq!(Sid::from_bytes(&s.to_bytes()), Ok(s));
        assert_eq!(Sid::from_bytes(&Sid::NONE.to_bytes()), Err(Error::ZeroSid));
        assert_eq!(Sid::from_bytes(&[1]), Err(Error::Short));
    }

    #[test]
    fn sid_random_nonzero() {
        for _ in 0..1000 {
            assert_ne!(Sid::random(), Sid::NONE);
        }
    }

    #[test]
    fn sid_pool_rejects_zero_and_collision_then_releases() {
        let pool = SidPool::default();
        let first = pool.reserve_with(|| Sid(7));
        let mut candidates = [Sid::NONE, Sid(7), Sid(8)].into_iter();
        let second = pool.reserve_with(|| candidates.next().unwrap());
        assert_eq!(second.sid(), Sid(8));
        drop(first);
        let reused = pool.reserve_with(|| Sid(7));
        assert_eq!(reused.sid(), Sid(7));
    }

    #[test]
    fn stream_parity() {
        assert!(StreamId(1).is_client_opened());
        assert!(!StreamId(2).is_client_opened());
        assert!(!StreamId::CONTROL.is_client_opened());
    }
}
