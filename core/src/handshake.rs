//! MT/1 session handshake: Noise NKpsk0 / X25519 / ChaCha20-Poly1305 / SHA-256.
//!
//! The client pins the server static public key and proves possession of a per-user 32-byte PSK.
//! The four-byte UID prefix selects the credential and is bound into the Noise prologue.
//! Only the completed, secret Noise Split output feeds the MT/1 record root. No early application
//! operations are authorized by message 1; fresh transport keys are required for every record.

use crate::session::Uid;
use hkdf::Hkdf;
use sha2::Sha256;
use snow::{Builder, HandshakeState};
use std::collections::{HashSet, VecDeque};
use std::sync::{Mutex, OnceLock};

const PARAMS: &str = "Noise_NKpsk0_25519_ChaChaPoly_SHA256";
const PROLOGUE: &[u8] = b"MT/1 NKpsk0 SID32";
const NOISE_OVERHEAD: usize = 32 + 16; // ephemeral public key + full authentication tag
pub const MAX_PAYLOAD: usize = 1024;
pub const MSG1_MIN: usize = Uid::SIZE + NOISE_OVERHEAD;
pub const MSG2_MIN: usize = NOISE_OVERHEAD;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Noise,
    NotFinished,
    Length,
    Credential,
    Replay,
}

impl From<snow::Error> for Error {
    fn from(_: snow::Error) -> Self {
        Error::Noise
    }
}

pub type Root = [u8; 32];
pub type Psk = [u8; 32];

pub struct Keypair {
    pub private: [u8; 32],
    pub public: [u8; 32],
}

pub fn generate_keypair() -> Keypair {
    let kp = Builder::new(PARAMS.parse().expect("valid params"))
        .generate_keypair()
        .expect("keygen");
    Keypair {
        private: kp.private.try_into().expect("32-byte key"),
        public: kp.public.try_into().expect("32-byte key"),
    }
}

/// Generates a unique user credential using the OS CSPRNG. Never use a profile wrapping password.
pub fn generate_psk() -> Psk {
    loop {
        let mut psk = [0; 32];
        getrandom::getrandom(&mut psk).expect("OS RNG");
        if psk != [0; 32] {
            return psk;
        }
    }
}

fn prologue(uid: Uid) -> Vec<u8> {
    let mut p = Vec::with_capacity(PROLOGUE.len() + Uid::SIZE);
    p.extend_from_slice(PROLOGUE);
    p.extend_from_slice(&uid.to_bytes());
    p
}

fn derive_root(hs: &mut HandshakeState) -> Result<Root, Error> {
    if !hs.is_handshake_finished() {
        return Err(Error::NotFinished);
    }
    // Noise transport mode is NOT used in this protocol. Domain-separate the custom MT/1
    // record root from both secret split keys and bind to the handshake transcript.
    let (a, b) = hs.dangerously_get_raw_split();
    let mut secret = [0u8; 64];
    secret[..32].copy_from_slice(&a);
    secret[32..].copy_from_slice(&b);
    let hk = Hkdf::<Sha256>::new(Some(hs.get_handshake_hash()), &secret);
    let mut root = [0u8; 32];
    hk.expand(b"MT/1 NKpsk0 record root", &mut root)
        .expect("32 bytes");
    Ok(root)
}

/// Read the unauthenticated routing hint. Do not trust it until Responder::read_msg1 succeeds.
pub fn peek_uid(msg: &[u8]) -> Result<Uid, Error> {
    if !(MSG1_MIN..=MSG1_MIN + MAX_PAYLOAD).contains(&msg.len()) {
        return Err(Error::Length);
    }
    Uid::from_bytes(msg).map_err(|_| Error::Length)
}

// A bounded replay cache, touched only after PSK authentication. A replay outside the cache
// still cannot reproduce the fresh responder ephemeral or authorize any transport record.
const REPLAY_CAPACITY: usize = 4096;

#[derive(Default)]
struct RecentHandshakes {
    seen: HashSet<[u8; 32]>,
    order: VecDeque<[u8; 32]>,
}

impl RecentHandshakes {
    fn insert(&mut self, ephemeral: [u8; 32]) -> Result<(), Error> {
        if !self.seen.insert(ephemeral) {
            return Err(Error::Replay);
        }
        self.order.push_back(ephemeral);
        if self.order.len() > REPLAY_CAPACITY {
            let removed = self.order.pop_front().expect("nonempty cache");
            self.seen.remove(&removed);
        }
        Ok(())
    }
}

static RECENT: OnceLock<Mutex<RecentHandshakes>> = OnceLock::new();

/// Call only after successful Responder::read_msg1, before allocating a live session.
pub fn remember_authenticated_msg1(msg: &[u8]) -> Result<(), Error> {
    peek_uid(msg)?;
    let ephemeral: [u8; 32] = msg[Uid::SIZE..Uid::SIZE + 32].try_into().unwrap();
    RECENT
        .get_or_init(Mutex::default)
        .lock()
        .unwrap()
        .insert(ephemeral)
}

pub struct Initiator {
    hs: HandshakeState,
    uid: Uid,
}

impl Initiator {
    pub fn new(uid: Uid, psk: &Psk, server_pub: &[u8; 32]) -> Result<Self, Error> {
        if *psk == [0; 32] {
            return Err(Error::Credential);
        }
        let p = prologue(uid);
        let hs = Builder::new(PARAMS.parse().expect("valid params"))
            .prologue(&p)
            .psk(0, psk)
            .remote_public_key(server_pub)
            .build_initiator()?;
        Ok(Self { hs, uid })
    }

    /// The UID is public metadata; payload is authenticated and encrypted, not replay-safe early data.
    pub fn write_msg1(&mut self, payload: &[u8]) -> Result<Vec<u8>, Error> {
        if payload.len() > MAX_PAYLOAD {
            return Err(Error::Length);
        }
        let mut buf = vec![0u8; MSG1_MIN + payload.len()];
        buf[..Uid::SIZE].copy_from_slice(&self.uid.to_bytes());
        let n = self.hs.write_message(payload, &mut buf[Uid::SIZE..])?;
        buf.truncate(Uid::SIZE + n);
        Ok(buf)
    }

    pub fn read_msg2(mut self, msg: &[u8]) -> Result<(Vec<u8>, Root), Error> {
        if !(MSG2_MIN..=MSG2_MIN + MAX_PAYLOAD).contains(&msg.len()) {
            return Err(Error::Length);
        }
        let mut buf = vec![0u8; msg.len()];
        let n = self.hs.read_message(msg, &mut buf)?;
        buf.truncate(n);
        Ok((buf, derive_root(&mut self.hs)?))
    }
}

pub struct Responder {
    hs: HandshakeState,
    uid: Uid,
}

impl Responder {
    pub fn new(uid: Uid, psk: &Psk, server_static_priv: &[u8; 32]) -> Result<Self, Error> {
        if *psk == [0; 32] {
            return Err(Error::Credential);
        }
        let p = prologue(uid);
        let hs = Builder::new(PARAMS.parse().expect("valid params"))
            .prologue(&p)
            .psk(0, psk)
            .local_private_key(server_static_priv)
            .build_responder()?;
        Ok(Self { hs, uid })
    }

    pub fn read_msg1(&mut self, msg: &[u8]) -> Result<Vec<u8>, Error> {
        if peek_uid(msg)? != self.uid {
            return Err(Error::Credential);
        }
        let mut buf = vec![0u8; msg.len()];
        let n = self.hs.read_message(&msg[Uid::SIZE..], &mut buf)?;
        buf.truncate(n);
        Ok(buf)
    }

    pub fn write_msg2(mut self, payload: &[u8]) -> Result<(Vec<u8>, Root), Error> {
        if payload.len() > MAX_PAYLOAD {
            return Err(Error::Length);
        }
        let mut buf = vec![0u8; MSG2_MIN + payload.len()];
        let n = self.hs.write_message(payload, &mut buf)?;
        buf.truncate(n);
        Ok((buf, derive_root(&mut self.hs)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{Direction, Opener, Sealer};
    use crate::session::Sid;
    use crate::wire;

    const UID: Uid = Uid(0x0123_4567);
    const PSK: Psk = [42; 32]; // test fixture only

    #[test]
    fn exact_minimum_wire_and_secret_root_agreement() {
        let server = generate_keypair();
        let mut i = Initiator::new(UID, &PSK, &server.public).unwrap();
        let mut r = Responder::new(UID, &PSK, &server.private).unwrap();
        let m1 = i.write_msg1(b"").unwrap();
        assert_eq!(m1.len(), 52);
        assert_eq!(&m1[..4], &UID.to_bytes());
        assert_eq!(r.read_msg1(&m1).unwrap(), b"");
        let p2 = wire::session_response(Sid(17), b"").unwrap();
        let (m2, rs) = r.write_msg2(&p2).unwrap();
        assert_eq!(m2.len(), 52);
        let (p2, rc) = i.read_msg2(&m2).unwrap();
        assert_eq!(wire::split_session_response(&p2).unwrap().0, Sid(17));
        assert_eq!(rc, rs);
        assert_ne!(rc, [0; 32]);
        let mut s = Sealer::new(rc, 0, Direction::ClientToServer);
        let mut o = Opener::new(rs, 0, Direction::ClientToServer);
        assert_eq!(o.open(&s.seal(1, b"secret").unwrap()).unwrap().1, b"secret");
    }

    #[test]
    fn wrong_psk_key_uid_and_tampering_rejected() {
        let server = generate_keypair();
        let other = generate_keypair();
        let mut i = Initiator::new(UID, &PSK, &server.public).unwrap();
        let m1 = i.write_msg1(b"hello").unwrap();
        assert!(Responder::new(UID, &[41; 32], &server.private)
            .unwrap()
            .read_msg1(&m1)
            .is_err());
        assert!(Responder::new(UID, &PSK, &other.private)
            .unwrap()
            .read_msg1(&m1)
            .is_err());
        let mut wrong_uid = m1.clone();
        wrong_uid[..4].copy_from_slice(&Uid(8).to_bytes());
        assert!(Responder::new(Uid(8), &PSK, &server.private)
            .unwrap()
            .read_msg1(&wrong_uid)
            .is_err());
        let mut tampered = m1.clone();
        *tampered.last_mut().unwrap() ^= 1;
        assert!(Responder::new(UID, &PSK, &server.private)
            .unwrap()
            .read_msg1(&tampered)
            .is_err());
        assert!(peek_uid(&m1[..51]).is_err());
        assert!(peek_uid(&vec![0; MSG1_MIN + MAX_PAYLOAD + 1]).is_err());
        assert!(Initiator::new(UID, &[0; 32], &server.public).is_err());
    }

    #[test]
    fn fresh_responder_rejects_old_session_records_even_if_msg1_is_replayed() {
        let server = generate_keypair();
        let mut i = Initiator::new(UID, &PSK, &server.public).unwrap();
        let m1 = i.write_msg1(b"").unwrap();
        let mut r1 = Responder::new(UID, &PSK, &server.private).unwrap();
        r1.read_msg1(&m1).unwrap();
        let (m2, a) = r1.write_msg2(b"one").unwrap();
        let (_, client_root) = i.read_msg2(&m2).unwrap();
        assert_eq!(a, client_root);
        let mut r2 = Responder::new(UID, &PSK, &server.private).unwrap();
        r2.read_msg1(&m1).unwrap();
        let (_, b) = r2.write_msg2(b"two").unwrap();
        assert_ne!(a, b);
        let old = Sealer::new(a, 0, Direction::ClientToServer)
            .seal(1, b"x")
            .unwrap();
        assert!(Opener::new(b, 0, Direction::ClientToServer)
            .open(&old)
            .is_err());
    }

    #[test]
    fn replay_cache_is_bounded_and_rejects_duplicate() {
        let mut cache = RecentHandshakes::default();
        for n in 0..REPLAY_CAPACITY as u32 {
            let mut key = [0; 32];
            key[..4].copy_from_slice(&n.to_be_bytes());
            assert!(cache.insert(key).is_ok());
            assert_eq!(cache.insert(key), Err(Error::Replay));
        }
        assert_eq!(cache.seen.len(), REPLAY_CAPACITY);
        assert!(cache.insert([255; 32]).is_ok());
        assert_eq!(cache.seen.len(), REPLAY_CAPACITY);
        assert!(cache.insert([0; 32]).is_ok()); // oldest expired
    }

    #[test]
    fn tampered_response_rejected() {
        let server = generate_keypair();
        let mut i = Initiator::new(UID, &PSK, &server.public).unwrap();
        let mut r = Responder::new(UID, &PSK, &server.private).unwrap();
        r.read_msg1(&i.write_msg1(b"").unwrap()).unwrap();
        let (mut m2, _) = r.write_msg2(b"response").unwrap();
        *m2.last_mut().unwrap() ^= 1;
        assert!(i.read_msg2(&m2).is_err());
    }

    /// Run in release mode on the same host to measure CPU-only handshake latency.
    #[test]
    #[ignore]
    fn benchmark_handshake_cpu() {
        use std::time::Instant;
        const N: usize = 1000;
        let server = generate_keypair();
        let client = generate_keypair();
        let mut old_us = Vec::with_capacity(N);
        let mut new_us = Vec::with_capacity(N);
        for _ in 0..N {
            let now = Instant::now();
            let mut i = Builder::new("Noise_IK_25519_ChaChaPoly_SHA256".parse().unwrap())
                .local_private_key(&client.private)
                .remote_public_key(&server.public)
                .build_initiator()
                .unwrap();
            let mut r = Builder::new("Noise_IK_25519_ChaChaPoly_SHA256".parse().unwrap())
                .local_private_key(&server.private)
                .build_responder()
                .unwrap();
            let mut m = [0; 256];
            let mut p = [0; 256];
            let n = i.write_message(&UID.to_bytes(), &mut m).unwrap();
            r.read_message(&m[..n], &mut p).unwrap();
            let n = r.write_message(b"", &mut m).unwrap();
            i.read_message(&m[..n], &mut p).unwrap();
            // Reproduce the old root derivation solely for the timing baseline (not production).
            for state in [&i, &r] {
                let mut root = [0; 32];
                Hkdf::<Sha256>::new(None, state.get_handshake_hash())
                    .expand(b"MT/1 root", &mut root)
                    .unwrap();
                std::hint::black_box(root);
            }
            old_us.push(now.elapsed().as_micros());

            let now = Instant::now();
            let mut i = Initiator::new(UID, &PSK, &server.public).unwrap();
            let mut r = Responder::new(UID, &PSK, &server.private).unwrap();
            r.read_msg1(&i.write_msg1(b"").unwrap()).unwrap();
            let (m2, rs) = r.write_msg2(&Sid(1).to_bytes()).unwrap();
            let (_, rc) = i.read_msg2(&m2).unwrap();
            assert_eq!(rc, rs);
            new_us.push(now.elapsed().as_micros());
        }
        old_us.sort_unstable();
        new_us.sort_unstable();
        println!(
            "IK CPU p50/p95 {} / {} us; NKpsk0 CPU p50/p95 {} / {} us",
            old_us[N / 2],
            old_us[N * 95 / 100],
            new_us[N / 2],
            new_us[N * 95 / 100]
        );
    }

    #[test]
    fn legacy_ik_rejected() {
        let server = generate_keypair();
        let client = generate_keypair();
        let mut legacy = Builder::new("Noise_IK_25519_ChaChaPoly_SHA256".parse().unwrap())
            .local_private_key(&client.private)
            .remote_public_key(&server.public)
            .build_initiator()
            .unwrap();
        let mut msg = vec![0; 128];
        msg[..4].copy_from_slice(&UID.to_bytes());
        let n = legacy.write_message(b"", &mut msg[4..]).unwrap();
        msg.truncate(4 + n);
        assert!(Responder::new(UID, &PSK, &server.private)
            .unwrap()
            .read_msg1(&msg)
            .is_err());
    }
}
