//! MT/1 authenticated record layer (spec §3).
//!
//! A data record on the wire is `[lane: uvarint][counter: u32 BE][ciphertext][tag]`.
//! Keys are derived per `(epoch, lane, direction)` with HKDF-SHA256 from a 32-byte root; the
//! nonce is `salt(8) || counter(4 BE)`. The AEAD is ChaCha20-Poly1305 (RFC 8439), built here from
//! the stream cipher and MAC primitives so the Poly1305 tag can be **truncated to 8 bytes** on data
//! lanes (`>= 1`) while the control lane (`0`) keeps the full 16-byte tag (§3.8). A sliding replay
//! window per lane rejects stale/duplicate counters while accepting legitimate reordering (§3.6).
//!
//! Nonce-reuse rule (§3.2): a given `(epoch, lane, direction, counter)` is used at most once. Each
//! new `Link` for an existing session MUST use a fresh `epoch`.

use chacha20::cipher::{KeyInit, KeyIvInit, StreamCipher};
use chacha20::ChaCha20;
use hkdf::Hkdf;
use poly1305::universal_hash::UniversalHash;
use poly1305::Poly1305;
use sha2::Sha256;
use std::collections::HashMap;
use subtle::ConstantTimeEq;

use crate::varint::{put_uvarint, read_uvarint};

/// Truncated tag length on data lanes.
pub const DATA_TAG: usize = 8;
/// Full tag length on the control lane and handshake.
pub const CONTROL_TAG: usize = 16;
/// The reserved control lane.
pub const CONTROL_LANE: u64 = 0;

const WINDOW: u32 = 64;

/// The sending side of a session; the two directions use independent keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    ClientToServer,
    ServerToClient,
}

impl Direction {
    fn label(self) -> &'static str {
        match self {
            Direction::ClientToServer => "c2s",
            Direction::ServerToClient => "s2c",
        }
    }
}

/// Record-layer errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The frame is too short to contain a header, counter and tag.
    ShortFrame,
    /// Authentication failed (wrong key/epoch/direction, or tampered bytes).
    Auth,
    /// A replayed or stale counter.
    Replay,
    /// The 32-bit counter is spent; the caller must rekey (advance the epoch).
    CounterExhausted,
}

fn tag_len(lane: u64) -> usize {
    if lane == CONTROL_LANE {
        CONTROL_TAG
    } else {
        DATA_TAG
    }
}

// ---- key schedule (§3.2) ----

fn derive_lane(root: &[u8; 32], epoch: u32, dir: Direction, lane: u64) -> ([u8; 32], [u8; 8]) {
    let mut info = Vec::with_capacity(32);
    info.extend_from_slice(b"MT/1 ");
    info.extend_from_slice(dir.label().as_bytes());
    info.extend_from_slice(b" e");
    put_uvarint(&mut info, epoch as u64);
    info.extend_from_slice(b" l");
    put_uvarint(&mut info, lane);

    let hk = Hkdf::<Sha256>::new(None, root);
    let mut okm = [0u8; 40];
    hk.expand(&info, &mut okm).expect("40 <= 255*32");

    let mut key = [0u8; 32];
    key.copy_from_slice(&okm[..32]);
    let mut salt = [0u8; 8];
    salt.copy_from_slice(&okm[32..]);
    (key, salt)
}

fn nonce(salt: &[u8; 8], counter: u32) -> [u8; 12] {
    let mut n = [0u8; 12];
    n[..8].copy_from_slice(salt);
    n[8..].copy_from_slice(&counter.to_be_bytes());
    n
}

fn header(lane: u64, counter: u32) -> Vec<u8> {
    let mut h = Vec::with_capacity(9);
    put_uvarint(&mut h, lane);
    h.extend_from_slice(&counter.to_be_bytes());
    h
}

// ---- RFC 8439 ChaCha20-Poly1305 with truncatable tag ----

/// Derives the one-time Poly1305 key (ChaCha20 block 0) and leaves the returned cipher positioned
/// at block counter 1, ready to (de)crypt the payload.
fn poly_key_and_cipher(key: &[u8; 32], nonce: &[u8; 12]) -> ([u8; 32], ChaCha20) {
    let mut cipher = ChaCha20::new_from_slices(key, nonce).expect("32-byte key, 12-byte nonce");
    let mut block0 = [0u8; 64];
    cipher.apply_keystream(&mut block0); // consume block 0 → cipher now at block 1
    let mut pk = [0u8; 32];
    pk.copy_from_slice(&block0[..32]);
    (pk, cipher)
}

fn compute_tag(poly_key: &[u8; 32], aad: &[u8], ct: &[u8]) -> [u8; 16] {
    let mut mac = Poly1305::new_from_slice(poly_key).expect("32-byte poly1305 key");
    mac.update_padded(aad);
    mac.update_padded(ct);
    let mut lens = [0u8; 16];
    lens[..8].copy_from_slice(&(aad.len() as u64).to_le_bytes());
    lens[8..].copy_from_slice(&(ct.len() as u64).to_le_bytes());
    mac.update_padded(&lens);
    let mut tag = [0u8; 16];
    tag.copy_from_slice(mac.finalize().as_slice());
    tag
}

fn seal_body(
    key: &[u8; 32],
    nonce: &[u8; 12],
    aad: &[u8],
    plaintext: &[u8],
    tlen: usize,
) -> Vec<u8> {
    let (poly_key, mut cipher) = poly_key_and_cipher(key, nonce);
    let mut ct = plaintext.to_vec();
    cipher.apply_keystream(&mut ct);
    let tag = compute_tag(&poly_key, aad, &ct);
    ct.extend_from_slice(&tag[..tlen]);
    ct
}

fn open_body(
    key: &[u8; 32],
    nonce: &[u8; 12],
    aad: &[u8],
    ct_tag: &[u8],
    tlen: usize,
) -> Result<Vec<u8>, Error> {
    if ct_tag.len() < tlen {
        return Err(Error::ShortFrame);
    }
    let (ct, tag) = ct_tag.split_at(ct_tag.len() - tlen);
    let (poly_key, mut cipher) = poly_key_and_cipher(key, nonce);
    let full = compute_tag(&poly_key, aad, ct);
    if full[..tlen].ct_eq(tag).unwrap_u8() != 1 {
        return Err(Error::Auth);
    }
    let mut pt = ct.to_vec();
    cipher.apply_keystream(&mut pt);
    Ok(pt)
}

// ---- Sealer / Opener ----

struct SealLane {
    key: [u8; 32],
    salt: [u8; 8],
    counter: u32,
}

/// Encrypts outgoing records for one `(epoch, direction)` across many lanes. Not thread-safe.
pub struct Sealer {
    root: [u8; 32],
    epoch: u32,
    dir: Direction,
    lanes: HashMap<u64, SealLane>,
}

impl Sealer {
    pub fn new(root: [u8; 32], epoch: u32, dir: Direction) -> Self {
        Self {
            root,
            epoch,
            dir,
            lanes: HashMap::new(),
        }
    }

    fn lane(&mut self, id: u64) -> &mut SealLane {
        let (root, epoch, dir) = (self.root, self.epoch, self.dir);
        self.lanes.entry(id).or_insert_with(|| {
            let (key, salt) = derive_lane(&root, epoch, dir, id);
            SealLane {
                key,
                salt,
                counter: 0,
            }
        })
    }

    /// Encrypts `plaintext` for `lane` and returns the full wire record.
    pub fn seal(&mut self, lane: u64, plaintext: &[u8]) -> Result<Vec<u8>, Error> {
        let tlen = tag_len(lane);
        let l = self.lane(lane);
        if l.counter == u32::MAX {
            return Err(Error::CounterExhausted);
        }
        l.counter += 1;
        let ctr = l.counter;
        let h = header(lane, ctr);
        let n = nonce(&l.salt, ctr);
        let body = seal_body(&l.key, &n, &h, plaintext, tlen);
        let mut frame = h;
        frame.extend_from_slice(&body);
        Ok(frame)
    }
}

struct OpenLane {
    key: [u8; 32],
    salt: [u8; 8],
    win: Window,
}

/// Decrypts incoming records for one `(epoch, direction)` across many lanes. Not thread-safe.
pub struct Opener {
    root: [u8; 32],
    epoch: u32,
    dir: Direction,
    lanes: HashMap<u64, OpenLane>,
}

impl Opener {
    pub fn new(root: [u8; 32], epoch: u32, dir: Direction) -> Self {
        Self {
            root,
            epoch,
            dir,
            lanes: HashMap::new(),
        }
    }

    fn lane(&mut self, id: u64) -> &mut OpenLane {
        let (root, epoch, dir) = (self.root, self.epoch, self.dir);
        self.lanes.entry(id).or_insert_with(|| {
            let (key, salt) = derive_lane(&root, epoch, dir, id);
            OpenLane {
                key,
                salt,
                win: Window::default(),
            }
        })
    }

    /// Authenticates and decrypts a wire record, returning `(lane, plaintext)`. Authentication runs
    /// before the replay window, so a forged counter can neither advance the window nor drop a
    /// valid frame.
    pub fn open(&mut self, frame: &[u8]) -> Result<(u64, Vec<u8>), Error> {
        let (lane, hlen) = read_uvarint(frame).ok_or(Error::ShortFrame)?;
        let rest = &frame[hlen..];
        let tlen = tag_len(lane);
        if rest.len() < 4 + tlen {
            return Err(Error::ShortFrame);
        }
        let counter = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
        if counter == 0 {
            return Err(Error::Auth); // counter 0 is reserved and never sealed
        }
        let aad = &frame[..hlen + 4];
        let ct_tag = &rest[4..];
        let l = self.lane(lane);
        let n = nonce(&l.salt, counter);
        let pt = open_body(&l.key, &n, aad, ct_tag, tlen)?;
        if !l.win.accept(counter) {
            return Err(Error::Replay);
        }
        Ok((lane, pt))
    }
}

/// A 64-counter sliding anti-replay window (§3.6).
#[derive(Default)]
struct Window {
    max: u32,
    bits: u64, // bit i set => counter (max - i) seen; bit 0 => max
}

impl Window {
    fn accept(&mut self, seq: u32) -> bool {
        if seq > self.max {
            let d = seq - self.max;
            self.bits = if d >= WINDOW { 1 } else { (self.bits << d) | 1 };
            self.max = seq;
            true
        } else {
            let d = self.max - seq;
            if d >= WINDOW {
                return false; // too old
            }
            let mask = 1u64 << d;
            if self.bits & mask != 0 {
                return false; // duplicate
            }
            self.bits |= mask;
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair() -> (Sealer, Opener) {
        let mut root = [0u8; 32];
        for (i, b) in root.iter_mut().enumerate() {
            *b = i as u8 + 1;
        }
        (
            Sealer::new(root, 7, Direction::ClientToServer),
            Opener::new(root, 7, Direction::ClientToServer),
        )
    }

    #[test]
    fn roundtrip_and_overhead() {
        let (mut s, mut o) = pair();
        let msg = b"the quick brown fox";
        let frame = s.seal(3, msg).unwrap();
        // data lane: uvarint lane (1) + counter (4) + tag (8) = 13 overhead
        assert_eq!(frame.len() - msg.len(), 1 + 4 + DATA_TAG);
        let (lane, pt) = o.open(&frame).unwrap();
        assert_eq!(lane, 3);
        assert_eq!(pt, msg);
    }

    #[test]
    fn control_lane_uses_full_tag() {
        let (mut s, mut o) = pair();
        let frame = s.seal(CONTROL_LANE, b"hi").unwrap();
        assert_eq!(frame.len() - 2, 1 + 4 + CONTROL_TAG); // lane 0 → 16-byte tag
        assert_eq!(o.open(&frame).unwrap().1, b"hi");
    }

    #[test]
    fn lanes_independent() {
        let (mut s, mut o) = pair();
        let f1 = s.seal(1, b"one").unwrap();
        let f2 = s.seal(2, b"two").unwrap(); // same counter value, different lane keys
        assert_eq!(o.open(&f1).unwrap().1, b"one");
        assert_eq!(o.open(&f2).unwrap().1, b"two");
    }

    #[test]
    fn tamper_ciphertext_or_tag() {
        let (mut s, mut o) = pair();
        let mut frame = s.seal(1, b"secret").unwrap();
        let n = frame.len();
        frame[n - 1] ^= 1; // flip a tag bit
        assert_eq!(o.open(&frame), Err(Error::Auth));
    }

    #[test]
    fn tamper_header_counter() {
        let (mut s, mut o) = pair();
        let mut frame = s.seal(5, b"secret").unwrap();
        // header = uvarint(5)[1] + counter[4]; flip the low counter byte (index 4)
        frame[4] ^= 1;
        assert_eq!(o.open(&frame), Err(Error::Auth));
    }

    #[test]
    fn replay_rejected() {
        let (mut s, mut o) = pair();
        let frame = s.seal(1, b"x").unwrap();
        assert!(o.open(&frame).is_ok());
        assert_eq!(o.open(&frame), Err(Error::Replay));
    }

    #[test]
    fn reorder_accepted() {
        let (mut s, mut o) = pair();
        let frames: Vec<_> = (0..5u8).map(|i| s.seal(1, &[i]).unwrap()).collect();
        for &i in &[4usize, 0, 2, 1, 3] {
            let (_, pt) = o.open(&frames[i]).unwrap();
            assert_eq!(pt, [i as u8]);
        }
    }

    #[test]
    fn stale_beyond_window() {
        let (mut s, mut o) = pair();
        let mut first = None;
        for i in 0..70 {
            let f = s.seal(1, b"x").unwrap();
            if i == 0 {
                first = Some(f.clone());
            }
            o.open(&f).unwrap();
        }
        assert_eq!(o.open(&first.unwrap()), Err(Error::Replay));
    }

    #[test]
    fn wrong_key_epoch_dir_fail() {
        let (mut s, _) = pair();
        let frame = s.seal(1, b"x").unwrap();
        let mut root = [0u8; 32];
        for (i, b) in root.iter_mut().enumerate() {
            *b = i as u8 + 1;
        }
        assert_eq!(
            Opener::new([0u8; 32], 7, Direction::ClientToServer).open(&frame),
            Err(Error::Auth)
        );
        assert_eq!(
            Opener::new(root, 8, Direction::ClientToServer).open(&frame),
            Err(Error::Auth)
        );
        assert_eq!(
            Opener::new(root, 7, Direction::ServerToClient).open(&frame),
            Err(Error::Auth)
        );
    }

    #[test]
    fn counter_exhausted() {
        let (mut s, _) = pair();
        s.lane(1).counter = u32::MAX;
        assert_eq!(s.seal(1, b"x"), Err(Error::CounterExhausted));
    }

    #[test]
    fn short_frame() {
        let (_, mut o) = pair();
        assert_eq!(o.open(&[]), Err(Error::ShortFrame));
        assert_eq!(o.open(&[0x01, 0x00]), Err(Error::ShortFrame)); // lane + 1 byte
    }

    #[test]
    fn window_unit() {
        let mut w = Window::default();
        assert!(w.accept(1) && w.accept(2));
        assert!(!w.accept(1)); // duplicate
        assert!(w.accept(100)); // jump forward
        assert!(!w.accept(1)); // now stale
        assert!(w.accept(99) && w.accept(50)); // in-window reorder
    }

    #[test]
    fn empty_plaintext() {
        let (mut s, mut o) = pair();
        let frame = s.seal(1, b"").unwrap();
        assert_eq!(o.open(&frame).unwrap().1, b"");
    }

    // Proves our hand-built AEAD is exactly RFC 8439 ChaCha20-Poly1305, not merely self-consistent.
    #[test]
    fn rfc8439_known_answer() {
        let key: [u8; 32] = core::array::from_fn(|i| 0x80 + i as u8);
        let nonce = [
            0x07, 0, 0, 0, 0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47,
        ];
        let aad = [
            0x50, 0x51, 0x52, 0x53, 0xc0, 0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7,
        ];
        let pt = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
        let expect_ct: [u8; 114] = [
            0xd3, 0x1a, 0x8d, 0x34, 0x64, 0x8e, 0x60, 0xdb, 0x7b, 0x86, 0xaf, 0xbc, 0x53, 0xef,
            0x7e, 0xc2, 0xa4, 0xad, 0xed, 0x51, 0x29, 0x6e, 0x08, 0xfe, 0xa9, 0xe2, 0xb5, 0xa7,
            0x36, 0xee, 0x62, 0xd6, 0x3d, 0xbe, 0xa4, 0x5e, 0x8c, 0xa9, 0x67, 0x12, 0x82, 0xfa,
            0xfb, 0x69, 0xda, 0x92, 0x72, 0x8b, 0x1a, 0x71, 0xde, 0x0a, 0x9e, 0x06, 0x0b, 0x29,
            0x05, 0xd6, 0xa5, 0xb6, 0x7e, 0xcd, 0x3b, 0x36, 0x92, 0xdd, 0xbd, 0x7f, 0x2d, 0x77,
            0x8b, 0x8c, 0x98, 0x03, 0xae, 0xe3, 0x28, 0x09, 0x1b, 0x58, 0xfa, 0xb3, 0x24, 0xe4,
            0xfa, 0xd6, 0x75, 0x94, 0x55, 0x85, 0x80, 0x8b, 0x48, 0x31, 0xd7, 0xbc, 0x3f, 0xf4,
            0xde, 0xf0, 0x8e, 0x4b, 0x7a, 0x9d, 0xe5, 0x76, 0xd2, 0x65, 0x86, 0xce, 0xc6, 0x4b,
            0x61, 0x16,
        ];
        let expect_tag: [u8; 16] = [
            0x1a, 0xe1, 0x0b, 0x59, 0x4f, 0x09, 0xe2, 0x6a, 0x7e, 0x90, 0x2e, 0xcb, 0xd0, 0x60,
            0x06, 0x91,
        ];
        let out = seal_body(&key, &nonce, &aad, pt, 16);
        let (ct, tag) = out.split_at(out.len() - 16);
        assert_eq!(ct, expect_ct);
        assert_eq!(tag, expect_tag);
        // and it opens back
        assert_eq!(open_body(&key, &nonce, &aad, &out, 16).unwrap(), pt);
    }
}
