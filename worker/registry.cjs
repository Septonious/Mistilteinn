'use strict';

// File-backed room registry for the Kontur worker (spec §9.4, §10 — persistent room links).
//
// Kontur discovery (reading the space chooser) only reliably shows *recent* rooms, so deriving or
// re-discovering a room each run is fragile. Instead, on first run the worker generates ONE fresh
// room link per discovered space and writes the set to a local file; those links are then reused
// indefinitely (a Kontur room never expires — only the 40-minute meeting timer, which resets once the
// room is left with a single participant). The file is the single source of truth the server mutates
// on any change (degrade / reprovision), and the server→client links message is formed from it.
// A room is regenerated for its space only when it is marked dead (the server could not reconnect).
//
// `RoomCache` stays pure (no I/O); this module is the I/O + generation shell around it.

const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { RoomCache } = require('./roomcache.cjs');

// A fresh, non-guessable room short for a space. A Kontur short is a free-form path that resolves
// anonymously, so generating a room is just picking an unused name — no UI creation needed. Random
// (not derived from the space) so a new room after a death does not collide with the dead one and is
// not guessable by a passer-by on the space.
function freshRoomUrl(space) {
    return 'https://' + space + '/mt1' + crypto.randomBytes(6).toString('hex');
}

// Load the registry file into a RoomCache; a missing file yields an empty cache (first run).
function load(file) {
    const cache = new RoomCache();
    let raw;
    try {
        raw = fs.readFileSync(file, 'utf8');
    } catch (e) {
        if (e.code === 'ENOENT') return cache;
        throw e;
    }
    for (const r of JSON.parse(raw)) {
        cache.set(r.space, r.url);
        if (r.dead) cache.markDead(r.space);
    }
    return cache;
}

// Atomically persist the cache's per-space state. `account` (space -> label) tags each row. This is
// the exact file the server reads to build its client links message.
function save(file, cache, account) {
    fs.mkdirSync(path.dirname(file), { recursive: true });
    const tmp = file + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(cache.snapshot(account), null, 2) + '\n');
    fs.renameSync(tmp, file);
}

// Ensure every space has one live room, generating a fresh link for any space that has none or whose
// room is dead. Returns true if anything was generated (so the caller persists).
function ensure(cache, spaces) {
    let changed = false;
    for (const space of spaces) {
        if (cache.decide(space).action === 'create') {
            cache.set(space, freshRoomUrl(space));
            changed = true;
        }
    }
    return changed;
}

// Default registry path: alongside the gitignored browser profiles, so links never reach the repo.
function defaultFile() {
    const root = process.env.KONTUR_PROFILE_DIR || path.join(__dirname, 'profiles');
    return process.env.KONTUR_ROOMS_FILE || path.join(root, 'rooms.json');
}

module.exports = { freshRoomUrl, load, save, ensure, defaultFile };
