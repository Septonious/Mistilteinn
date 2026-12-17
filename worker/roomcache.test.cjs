'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { RoomCache } = require('./roomcache.cjs');

test('creates when no room is cached for the space', () => {
    const c = new RoomCache();
    assert.deepEqual(c.decide('a.ktalk.ru'), { action: 'create' });
});

test('reuses a cached live room', () => {
    const c = new RoomCache();
    c.set('a.ktalk.ru', 'https://a.ktalk.ru/room1');
    assert.deepEqual(c.decide('a.ktalk.ru'), { action: 'reuse', url: 'https://a.ktalk.ru/room1' });
    // Reuse is stable across repeated requests — creation is the rare exception.
    assert.deepEqual(c.decide('a.ktalk.ru'), { action: 'reuse', url: 'https://a.ktalk.ru/room1' });
});

test('creates a replacement only after a room is marked dead', () => {
    const c = new RoomCache();
    c.set('a.ktalk.ru', 'https://a.ktalk.ru/room1');
    c.markDead('a.ktalk.ru');
    assert.deepEqual(c.decide('a.ktalk.ru'), { action: 'create' });
    // After re-provisioning, the new room is reused again.
    c.set('a.ktalk.ru', 'https://a.ktalk.ru/room2');
    assert.deepEqual(c.decide('a.ktalk.ru'), { action: 'reuse', url: 'https://a.ktalk.ru/room2' });
});

test('spaces are independent', () => {
    const c = new RoomCache();
    c.set('a.ktalk.ru', 'https://a.ktalk.ru/r');
    assert.deepEqual(c.decide('b.ktalk.ru'), { action: 'create' });
    c.markDead('a.ktalk.ru');
    c.set('b.ktalk.ru', 'https://b.ktalk.ru/r');
    assert.deepEqual(c.decide('a.ktalk.ru'), { action: 'create' });
    assert.deepEqual(c.decide('b.ktalk.ru'), { action: 'reuse', url: 'https://b.ktalk.ru/r' });
});

test('snapshot reports per-space state without secrets', () => {
    const c = new RoomCache();
    c.set('a.ktalk.ru', 'https://a.ktalk.ru/r');
    c.markDead('a.ktalk.ru');
    assert.deepEqual(c.snapshot(),
        [{ account: undefined, space: 'a.ktalk.ru', url: 'https://a.ktalk.ru/r', dead: true }]);
});

test('snapshot tags each space with its account when given a map', () => {
    const c = new RoomCache();
    c.set('a.ktalk.ru', 'https://a.ktalk.ru/r');
    const account = new Map([['a.ktalk.ru', 'account1']]);
    assert.deepEqual(c.snapshot(account),
        [{ account: 'account1', space: 'a.ktalk.ru', url: 'https://a.ktalk.ru/r', dead: false }]);
});
