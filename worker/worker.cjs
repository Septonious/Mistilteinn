'use strict';

// Kontur provisioning worker (spec §10). A long-running child of the Mistilteinn server: one
// authenticated headless-Chromium context per account, spaces discovered dynamically after login,
// and one stable room URL derived per space. It hands out those URLs on request and never joins the
// data path (the native endpoints carry traffic). Rooms are not created through the UI: a Kontur
// short is a free-form path that resolves anonymously, so the URL is derived deterministically and
// reused forever — the worker never breeds a new room.
//
// Accounts come from KONTUR_ACC<N>_MAIL + KONTUR_COMMON_PASSWORD (N = 1, 2, …), or the single pair
// KONTUR_EMAIL + KONTUR_PASSWORD. No space is configured: each account's spaces are read from the
// "choose a space" entrance, and each gets one room.
//
// Control protocol: newline-delimited JSON on stdin/stdout (stdout is protocol only; all logs go to
// stderr). Requests carry an id, echoed in the reply:
//   {"cmd":"list"}                      -> {id, ok, rooms:[{account, space, url, dead}]}
//   {"cmd":"provision","space":"X"}     -> {id, ok, room}      (the space's stable room)
//   {"cmd":"recycle","space":"X"}       -> {id, ok}            (next provision replaces it)
//   {"cmd":"status"}                    -> same as list
//   {"cmd":"shutdown"}                  -> {id, ok}
// Replies never carry Playwright messages or URLs with tokens — only error names.

const { chromium } = require('playwright');
const path = require('node:path');
const crypto = require('node:crypto');
const registry = require('./registry.cjs');

process.umask(0o077);

const TIMEOUT = 60_000;
const APP = process.env.KONTUR_APP_URL || 'https://app.ktalk.ru';
const AUTH = process.env.KONTUR_AUTH_URL || 'https://auth.kontur.ru';
const PROFILE_ROOT = process.env.KONTUR_PROFILE_DIR || path.join(__dirname, 'profiles');

function log(message) {
    process.stderr.write(new Date().toISOString() + ' ' + message + '\n');
}
function reply(obj) {
    process.stdout.write(JSON.stringify(obj) + '\n');
}
function urlOf(page) {
    try { return new URL(page.url()); } catch { return null; }
}
const visible = (p, label) => p.getByText(label, { exact: true }).isVisible();
const isSpaceHost = (host) => /\.ktalk\.ru$/.test(host) && 'https://' + host !== APP;

// Accounts to drive, as { label, email, password }. KONTUR_ACC<N>_MAIL + a shared password, or the
// single KONTUR_EMAIL/KONTUR_PASSWORD pair.
function accounts() {
    const list = [];
    const shared = process.env.KONTUR_COMMON_PASSWORD;
    for (const [key, email] of Object.entries(process.env)) {
        const m = key.match(/^KONTUR_ACC(\d+)_MAIL$/);
        if (m && email && shared) list.push({ label: 'account' + m[1], email, password: shared });
    }
    if (!list.length && process.env.KONTUR_EMAIL && process.env.KONTUR_PASSWORD)
        list.push({ label: 'account1', email: process.env.KONTUR_EMAIL, password: process.env.KONTUR_PASSWORD });
    list.sort((a, b) => a.label.localeCompare(b.label));
    return list;
}

async function waitFor(scope, check, timeout = TIMEOUT) {
    const end = Date.now() + timeout;
    while (Date.now() < end) {
        for (const p of scope.pages()) {
            try {
                const state = await check(p);
                if (state) return { page: p, state };
            } catch (e) {
                if (p.isClosed()) continue;
                throw e;
            }
        }
        await new Promise(r => setTimeout(r, 250));
    }
    throw new Error('Expected page not reached before timeout');
}

// Which login/entrance state a page is in. Space-agnostic, since spaces are not known in advance.
async function pageState(p) {
    const u = urlOf(p);
    if (!u) return false;
    if (u.origin === APP && await p.getByText('Choose a space', { exact: false }).count()) return 'chooser';
    if (u.origin === APP && await visible(p, 'Sign in')) return 'sign-in';
    if (u.origin === AUTH && await p.locator('input[type="password"]:visible').isVisible()) return 'password-form';
    if (isSpaceHost(u.host) && await visible(p, 'Start quick call')) return 'space';
    return false;
}

// Log one account's context in, on its own page, leaving it on the space chooser (or the single
// space). Returns that page. Does not touch other pages — many may be open per context.
async function login(context, email, password) {
    const p = await context.newPage();
    log('Opening Kontur Talk');
    await p.goto(APP, { waitUntil: 'domcontentloaded', timeout: TIMEOUT });
    let result = await waitFor(context, pageState);
    if (result.state === 'sign-in') {
        log('Opening account sign-in');
        await result.page.getByText('Sign in', { exact: true }).click({ timeout: TIMEOUT });
        result = await waitFor(context, async pg => {
            const s = await pageState(pg);
            return s && s !== 'sign-in' ? s : false;
        });
    }
    if (result.state === 'password-form') {
        log('Submitting account credentials');
        const form = result.page;
        if (urlOf(form)?.origin !== AUTH) throw new Error('Unexpected login origin');
        await form.locator(
            'input[type="email"]:visible, input[autocomplete="username"]:visible, input[type="text"]:visible'
        ).first().fill(email, { timeout: TIMEOUT });
        await form.locator('input[type="password"]:visible').fill(password, { timeout: TIMEOUT });
        await form.getByRole('button', { name: 'Войти', exact: true }).click({ timeout: TIMEOUT });
        result = await waitFor(context, async pg => {
            const s = await pageState(pg);
            return s === 'chooser' || s === 'space' ? s : false;
        });
        log('Account authentication confirmed');
    } else {
        log('Existing authenticated profile reused');
    }
    return result.page;
}

// Every space this account can enter, read from the chooser (or the one space it landed on).
async function discoverSpaces(page) {
    if (await pageState(page) === 'space') return [urlOf(page).host];
    const hosts = await page.evaluate(() =>
        (document.body.innerText.match(/[a-z0-9-]+\.ktalk\.ru/g) || []));
    return [...new Set(hosts.filter(isSpaceHost))];
}

// The one stable room per space: a deterministic short that is a pure function of the space host, so
// every restart reuses the same room instead of breeding a new one. A Kontur room short is just a
// free-form path — `GET /api/rooms/{short}` resolves any name anonymously, and the 40-minute cap
// ends a meeting, not the room — so no UI creation is needed; the worker only logs in to discover
// the spaces. The hash keeps the name from being trivially guessable by a passer-by on the space.
function roomUrl(space, i = 0) {
    // i === 0 keeps the historic single-room short; i > 0 derives further stable rooms in the same
    // space (same free-form-path trick), for driving several tunnels per account.
    const tag = i ? space + '#' + i : space;
    const short = 'mt1' + crypto.createHash('sha256').update(tag).digest('hex').slice(0, 12);
    return 'https://' + space + '/' + short;
}

function provision(ctx, space) {
    const decision = ctx.cache.decide(space);
    if (decision.action === 'reuse') return decision.url;
    if (!ctx.spaces.has(space)) throw new Error('Unknown space');
    const url = registry.freshRoomUrl(space);
    ctx.cache.set(space, url);
    registry.save(ctx.file, ctx.cache, ctx.account); // persist the new link
    return url;
}

async function handle(ctx, msg) {
    switch (msg.cmd) {
        case 'provision':
            return { id: msg.id, ok: true, room: provision(ctx, msg.space) };
        case 'recycle':
            // The server could not reconnect: mark the room dead and persist, so the next provision
            // generates and caches a replacement for this space.
            ctx.cache.markDead(msg.space);
            registry.save(ctx.file, ctx.cache, ctx.account);
            return { id: msg.id, ok: true };
        case 'list':
        case 'status':
            return { id: msg.id, ok: true, rooms: ctx.cache.snapshot(ctx.account) };
        case 'shutdown':
            ctx.stop = true;
            return { id: msg.id, ok: true };
        default:
            return { id: msg.id, ok: false, error: 'unknown command' };
    }
}

async function main() {
    const list = accounts();
    if (!list.length) throw new Error('No accounts: set KONTUR_ACC<N>_MAIL + KONTUR_COMMON_PASSWORD');

    const file = registry.defaultFile();
    const cache = registry.load(file); // reuse the persisted links; empty on first run
    const spaces = new Map();  // space host -> the context that can provision it
    const account = new Map(); // space host -> account label
    const contexts = [];
    for (const acc of list) {
        const context = await chromium.launchPersistentContext(
            path.join(PROFILE_ROOT, acc.label),
            { headless: true, viewport: { width: 1920, height: 1080 } }
        );
        contexts.push(context);
        const entrance = await login(context, acc.email, acc.password);
        const found = await discoverSpaces(entrance);
        await entrance.close().catch(() => {});
        log(acc.label + ': ' + found.length + ' spaces');
        for (const space of found) {
            spaces.set(space, context);
            account.set(space, acc.label);
        }
    }
    if (!spaces.size) throw new Error('No spaces discovered');
    // First run (or a newly discovered space): generate one room per space and persist it.
    if (registry.ensure(cache, [...spaces.keys()])) registry.save(file, cache, account);
    const ctx = { cache, spaces, account, file, stop: false };
    log('Worker ready: ' + cache.snapshot(account).length + ' rooms (' + file + ')');
    reply({ ready: true });

    const rl = require('node:readline').createInterface({ input: process.stdin });
    try {
        for await (const line of rl) {
            if (!line.trim()) continue;
            let msg;
            try { msg = JSON.parse(line); } catch { reply({ ok: false, error: 'bad json' }); continue; }
            try {
                reply(await handle(ctx, msg));
            } catch (e) {
                reply({ id: msg.id, ok: false, error: e.name }); // never leak messages with tokens
            }
            if (ctx.stop) break;
        }
    } finally {
        rl.close();
        for (const context of contexts) await context.close().catch(() => {});
        log('Chromium closed');
    }
}

// Reused by fleet.cjs (the multi-room provisioning one-shot); only the daemon runs main().
module.exports = { accounts, login, discoverSpaces, roomUrl, PROFILE_ROOT, log };

if (require.main === module) {
    main().catch(error => {
        log('FATAL (' + error.name + ')');
        if (error.name === 'Error' &&
            /^(No accounts|No spaces|Unknown space|Expected page|Unexpected login)/.test(error.message))
            log(error.message);
        process.exitCode = 1;
    });
}
