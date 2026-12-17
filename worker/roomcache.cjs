'use strict';

// Pure, DOM-independent room-lifecycle decisions for the Kontur provisioning worker (spec §9.4,
// §10). No Playwright, no I/O — this is the part that is correct regardless of Kontur's UI, so it is
// unit-tested offline.
//
// Kontur rooms are persistent and reusable: the 40-minute free-tariff cap limits a *meeting*, not
// the room, and the native data endpoints simply re-join the same URL each cycle. So the worker's
// job is find-and-reuse — hand out one stable room URL per space and keep reusing it — and create a
// replacement only when a room is reliably dead (space broken / server reports it unusable). Room
// creation is the rare exception, not a per-cycle event.

class RoomCache {
    constructor() {
        this.rooms = new Map(); // space -> { url, dead }
    }

    // What to do for a provision request on `space`: reuse the cached live room, or create one.
    decide(space) {
        const r = this.rooms.get(space);
        if (r && !r.dead) return { action: 'reuse', url: r.url };
        return { action: 'create' };
    }

    // Record a freshly provisioned (or re-verified) room for a space.
    set(space, url) {
        this.rooms.set(space, { url, dead: false });
    }

    // Mark the space's current room reliably dead; the next decide() will create a replacement.
    markDead(space) {
        const r = this.rooms.get(space);
        if (r) r.dead = true;
    }

    forget(space) {
        this.rooms.delete(space);
    }

    // Current per-space state, for status reporting (no secrets). `account`, if given, maps a space
    // to its account label.
    snapshot(account) {
        return [...this.rooms].map(([space, r]) =>
            ({ account: account?.get(space), space, url: r.url, dead: r.dead }));
    }
}

module.exports = { RoomCache };
