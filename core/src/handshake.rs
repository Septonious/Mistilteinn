//! MT/1 session handshake (spec §4).
//!
//! A Noise-**IK** exchange over X25519 / ChaCha20-Poly1305 / SHA-256 (via the vetted `snow` crate):
//! the client (initiator) knows the server's static public key from its profile, authenticating the
//! server; the client authenticates via its handshake payload (§5.4). Two messages, forward secrecy
//! from the ephemerals. The 32-byte record **root** is derived from the final handshake hash, after
//! which the §3.2 key schedule applies.

use hkdf::Hkdf;
use sha2::Sha256;
use snow::{Builder, HandshakeState};

const PARAMS: &str = "Noise_IK_25519_ChaChaPoly_SHA256";
const OVERHEAD: usize = 128; // Noise framing headroom over a payload

/// Handshake errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// A Noise-level failure (bad message, wrong key, tampering).
    Noise,
    /// The handshake did not complete after the expected message.
    NotFinished,
}

impl From<snow::Error> for Error {
    fn from(_: snow::Error) -> Self {
        Error::Noise
    }
}

/// The derived 32-byte MT/1 record root.
pub type Root = [u8; 32];

/// A static X25519 identity keypair.
pub struct Keypair {
    pub private: [u8; 32],
    pub public: [u8; 32],
}

/// Generates a fresh static keypair (server or client identity).
pub fn generate_keypair() -> Keypair {
    let kp = Builder::new(PARAMS.parse().expect("valid params"))
        .generate_keypair()
        .expect("keygen");
    Keypair {
        private: kp.private.try_into().expect("32-byte key"),
        public: kp.public.try_into().expect("32-byte key"),
    }
}

fn derive_root(hs: &HandshakeState) -> Root {
    let hk = Hkdf::<Sha256>::new(None, hs.get_handshake_hash());
    let mut root = [0u8; 32];
    hk.expand(b"MT/1 root", &mut root).expect("32 bytes");
    root
}

fn builder() -> Builder<'static> {
    Builder::new(PARAMS.parse().expect("valid params"))
}

/// Client side of the handshake (initiator).
pub struct Initiator {
    hs: HandshakeState,
}

impl Initiator {
    /// `server_pub` is the server's static public key from the client profile.
    pub fn new(client_static_priv: &[u8; 32], server_pub: &[u8; 32]) -> Result<Self, Error> {
        let hs = builder()
            .local_private_key(client_static_priv)
            .remote_public_key(server_pub)
            .build_initiator()?;
        Ok(Self { hs })
    }

    /// Writes msg1 carrying `payload1` (version, UID, features, client auth token — §4.1).
    pub fn write_msg1(&mut self, payload: &[u8]) -> Result<Vec<u8>, Error> {
        let mut buf = vec![0u8; payload.len() + OVERHEAD];
        let n = self.hs.write_message(payload, &mut buf)?;
        buf.truncate(n);
        Ok(buf)
    }

    /// Consumes msg2, returning the server's `payload2` and the derived root.
    pub fn read_msg2(mut self, msg: &[u8]) -> Result<(Vec<u8>, Root), Error> {
        let mut buf = vec![0u8; msg.len()];
        let n = self.hs.read_message(msg, &mut buf)?;
        buf.truncate(n);
        if !self.hs.is_handshake_finished() {
            return Err(Error::NotFinished);
        }
        Ok((buf, derive_root(&self.hs)))
    }
}

/// Server side of the handshake (responder).
pub struct Responder {
    hs: HandshakeState,
}

impl Responder {
    pub fn new(server_static_priv: &[u8; 32]) -> Result<Self, Error> {
        let hs = builder()
            .local_private_key(server_static_priv)
            .build_responder()?;
        Ok(Self { hs })
    }

    /// Reads msg1, returning the client's `payload1`.
    pub fn read_msg1(&mut self, msg: &[u8]) -> Result<Vec<u8>, Error> {
        let mut buf = vec![0u8; msg.len()];
        let n = self.hs.read_message(msg, &mut buf)?;
        buf.truncate(n);
        Ok(buf)
    }

    /// Writes msg2 carrying `payload2` (assigned SID, accepted features, epoch 0 — §4.1), returning
    /// msg2 and the derived root.
    pub fn write_msg2(mut self, payload: &[u8]) -> Result<(Vec<u8>, Root), Error> {
        let mut buf = vec![0u8; payload.len() + OVERHEAD];
        let n = self.hs.write_message(payload, &mut buf)?;
        buf.truncate(n);
        if !self.hs.is_handshake_finished() {
            return Err(Error::NotFinished);
        }
        Ok((buf, derive_root(&self.hs)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_handshake_agrees_on_root_and_payloads() {
        let server = generate_keypair();
        let client = generate_keypair();
        let mut init = Initiator::new(&client.private, &server.public).unwrap();
        let mut resp = Responder::new(&server.private).unwrap();

        let msg1 = init.write_msg1(b"payload1: uid+features").unwrap();
        assert_eq!(resp.read_msg1(&msg1).unwrap(), b"payload1: uid+features");

        let (msg2, root_server) = resp.write_msg2(b"payload2: sid+epoch").unwrap();
        let (p2, root_client) = init.read_msg2(&msg2).unwrap();
        assert_eq!(p2, b"payload2: sid+epoch");

        assert_eq!(root_client, root_server); // same transcript → same root
        assert_ne!(root_client, [0u8; 32]);
    }

    #[test]
    fn wrong_server_key_rejected() {
        let server = generate_keypair();
        let other = generate_keypair();
        let client = generate_keypair();
        // client dials the wrong server static key; the real server cannot process es.
        let mut init = Initiator::new(&client.private, &other.public).unwrap();
        let mut resp = Responder::new(&server.private).unwrap();
        let msg1 = init.write_msg1(b"x").unwrap();
        assert!(resp.read_msg1(&msg1).is_err());
    }

    #[test]
    fn tampered_msg1_rejected() {
        let server = generate_keypair();
        let client = generate_keypair();
        let mut init = Initiator::new(&client.private, &server.public).unwrap();
        let mut resp = Responder::new(&server.private).unwrap();
        let mut msg1 = init.write_msg1(b"hello").unwrap();
        let n = msg1.len();
        msg1[n - 1] ^= 1;
        assert!(resp.read_msg1(&msg1).is_err());
    }

    #[test]
    fn distinct_sessions_differ() {
        let server = generate_keypair();
        let client = generate_keypair();
        let root = |()| {
            let mut i = Initiator::new(&client.private, &server.public).unwrap();
            let mut r = Responder::new(&server.private).unwrap();
            let m1 = i.write_msg1(b"a").unwrap();
            r.read_msg1(&m1).unwrap();
            let (m2, rs) = r.write_msg2(b"b").unwrap();
            let (_, rc) = i.read_msg2(&m2).unwrap();
            assert_eq!(rc, rs);
            rc
        };
        assert_ne!(root(()), root(())); // fresh ephemerals → different roots
    }
}
