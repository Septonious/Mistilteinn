'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { freshRoomUrl, load, save, ensure } = require('./registry.cjs');
const { RoomCache } = require('./roomcache.cjs');

test('freshRoomUrl is a fresh, space-scoped, non-guessable short', () => {
    const a = freshRoomUrl('x.ktalk.ru');
    const b = freshRoomUrl('x.ktalk.ru');
    assert.match(a, /^https:\/\/x\.ktalk\.ru\/mt1[0-9a-f]{12}$/);
    assert.notEqual(a, b); // random, so a replacement never collides with the dead room
});

test('ensure generates one room per space, then is idempotent', () => {
    const c = new RoomCache();
    assert.equal(ensure(c, ['a.ktalk.ru', 'b.ktalk.ru']), true);
    const urlA = c.decide('a.ktalk.ru').url;
    // Second call creates nothing and keeps the same links (reuse forever).
    assert.equal(ensure(c, ['a.ktalk.ru', 'b.ktalk.ru']), false);
    assert.equal(c.decide('a.ktalk.ru').url, urlA);
});

test('ensure regenerates only the dead space', () => {
    const c = new RoomCache();
    ensure(c, ['a.ktalk.ru', 'b.ktalk.ru']);
    const keepB = c.decide('b.ktalk.ru').url;
    c.markDead('a.ktalk.ru'); // server could not reconnect
    assert.equal(ensure(c, ['a.ktalk.ru', 'b.ktalk.ru']), true);
    assert.equal(c.decide('a.ktalk.ru').action, 'reuse'); // fresh live room
    assert.equal(c.decide('b.ktalk.ru').url, keepB); // untouched
});

test('load of a missing file is an empty cache (first run)', () => {
    const c = load(path.join(os.tmpdir(), 'does-not-exist-' + Date.now() + '.json'));
    assert.deepEqual(c.snapshot(), []);
});

test('save then load round-trips links and dead flags', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'reg-'));
    const file = path.join(dir, 'sub', 'rooms.json'); // dir created by save
    const c = new RoomCache();
    ensure(c, ['a.ktalk.ru', 'b.ktalk.ru']);
    c.markDead('b.ktalk.ru');
    const account = new Map([['a.ktalk.ru', 'acc1'], ['b.ktalk.ru', 'acc2']]);
    save(file, c, account);

    const back = load(file);
    assert.equal(back.decide('a.ktalk.ru').url, c.decide('a.ktalk.ru').url);
    assert.equal(back.decide('b.ktalk.ru').action, 'create'); // dead survived the round-trip
    fs.rmSync(dir, { recursive: true, force: true });
});
