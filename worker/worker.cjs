'use strict';

// Production Kontur provisioning worker (spec §10). A long-running child of the Mistilteinn server:
// one authenticated headless-Chromium context per account, one page per space, handing out stable
// room URLs on request and never joining the data path (the native endpoints carry traffic).
//
// Control protocol: newline-delimited JSON on stdin/stdout (stdout is protocol only; all logs go to
// stderr). Requests: {"cmd":"provision","space":"X","id":N} | {"cmd":"recycle","space":"X","id":N}
// | {"cmd":"status","id":N} | {"cmd":"shutdown","id":N}. Replies carry the same id.
//
// The auth + "Start quick call" + URL-extraction flow is reused verbatim from the proven one-shot
// (baseline-oneshot.cjs). The pieces marked VALIDATE-LIVE are new orchestration that must be checked
// against real Kontur on the VPS: direct per-space navigation, and the reuse/replacement cycle.

const { chromium } = require('playwright');
const path = require('node:path');
const { RoomCache } = require('./roomcache.cjs');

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

async function waitFor(context, check, timeout = TIMEOUT) {
    const end = Date.now() + timeout;
    while (Date.now() < end) {
        for (const p of context.pages()) {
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

// Proven selector logic from the one-shot, parameterized by the target space.
async function accountState(p, space) {
    const u = urlOf(p);
    if (!u) return false;
    if (u.origin === APP && await visible(p, space)) return 'entrance';
    if (u.origin === 'https://' + space && await visible(p, 'Start quick call')) return 'space';
    if (u.origin === APP && await visible(p, 'Sign in')) return 'sign-in';
    if (u.origin === AUTH && await p.locator('input[type="password"]:visible').isVisible())
        return 'password-form';
    return false;
}

// Authenticate the context once, landing on `space`. Reused from the proven one-shot.
async function authenticate(context, space, email, password) {
    const p = await context.newPage();
    for (const old of context.pages()) if (old !== p) await old.close();
    log('Opening Kontur Talk');
    await p.goto(APP, { waitUntil: 'domcontentloaded', timeout: TIMEOUT });
    let result = await waitFor(context, pg => accountState(pg, space));
    if (result.state === 'sign-in') {
        log('Opening account sign-in');
        await result.page.getByText('Sign in', { exact: true }).click({ timeout: TIMEOUT });
        result = await waitFor(context, async pg => {
            const s = await accountState(pg, space);
            return s && s !== 'sign-in' ? s : false;
        });
    }
    if (result.state === 'password-form') {
        log('Submitting account credentials');
        const login = result.page;
        await login.locator(
            'input[type="email"]:visible, input[autocomplete="username"]:visible, input[type="text"]:visible'
        ).fill(email, { timeout: TIMEOUT });
        await login.locator('input[type="password"]:visible').fill(password, { timeout: TIMEOUT });
        if (urlOf(login)?.origin !== AUTH) throw new Error('Unexpected login origin');
        await login.getByRole('button', { name: 'Войти', exact: true }).click({ timeout: TIMEOUT });
        result = await waitFor(context, async pg => {
            const s = await accountState(pg, space);
            return s === 'entrance' || s === 'space' ? s : false;
        });
        log('Account authentication confirmed');
    } else {
        log('Existing authenticated profile reused');
    }
    if (result.state === 'entrance') {
        log('Entering configured personal space');
        const entrance = result.page.getByText('Enter', { exact: true });
        if (await entrance.count() !== 1) throw new Error('Multiple space entries; stopping');
        await entrance.click({ timeout: TIMEOUT });
        result = await waitFor(context, async pg =>
            (await accountState(pg, space)) === 'space' ? 'space' : false);
    }
    if (result.state !== 'space') throw new Error('Space not reached');
    log('Space confirmed: ' + space);
    return result.page;
}

// Create one room in the space page and return its URL. Reused from the proven one-shot.
async function createRoom(context, page, space) {
    log('Creating a room in ' + space);
    await page.getByText('Start quick call', { exact: true }).click({ timeout: TIMEOUT });
    const result = await waitFor(context, async p => {
        const u = urlOf(p);
        if (u?.origin !== 'https://' + space || !/^\/[a-zA-Z0-9_-]{3,64}\/?$/.test(u.pathname))
            return false;
        return await visible(p, 'Join the conference') ? u.origin + u.pathname : false;
    });
    log('Room link ready');
    return result.state;
}

// Ensure a warm page sitting on `space`, so provisioning never waits on navigation.
// VALIDATE-LIVE: direct navigation to a space URL relies on the context's shared auth cookie; if
// Kontur bounces it through the app entrance, fall back to authenticate().
async function spacePage(ctx, space) {
    if (ctx.pages.has(space)) return ctx.pages.get(space);
    const page = await ctx.context.newPage();
    await page.goto('https://' + space, { waitUntil: 'domcontentloaded', timeout: TIMEOUT });
    const { page: ready } = await waitFor(ctx.context, async p =>
        p === page && (await accountState(p, space)) === 'space' ? 'space' : false)
        .catch(async () => ({ page: await authenticate(ctx.context, space, ctx.email, ctx.password) }));
    ctx.pages.set(space, ready);
    return ready;
}

async function provision(ctx, space) {
    const decision = ctx.cache.decide(space);
    if (decision.action === 'reuse') return decision.url;
    const page = await spacePage(ctx, space);
    const url = await createRoom(ctx.context, page, space);
    ctx.cache.set(space, url);
    return url;
}

async function handle(ctx, msg) {
    switch (msg.cmd) {
        case 'provision': {
            const room = await provision(ctx, msg.space);
            return { id: msg.id, ok: true, room };
        }
        case 'recycle': {
            // The server reported this room reliably dead: a replacement is made on next provision.
            ctx.cache.markDead(msg.space);
            return { id: msg.id, ok: true };
        }
        case 'status':
            return { id: msg.id, ok: true, rooms: ctx.cache.snapshot() };
        case 'shutdown':
            ctx.stop = true;
            return { id: msg.id, ok: true };
        default:
            return { id: msg.id, ok: false, error: 'unknown command' };
    }
}

async function main() {
    const email = process.env.KONTUR_EMAIL;
    const password = process.env.KONTUR_PASSWORD;
    const account = process.env.KONTUR_ACCOUNT || 'account1';
    if (!email || !password) throw new Error('KONTUR_EMAIL and KONTUR_PASSWORD are required');

    const context = await chromium.launchPersistentContext(
        path.join(PROFILE_ROOT, account),
        { headless: true, viewport: { width: 1920, height: 1080 } }
    );
    const ctx = { context, email, password, cache: new RoomCache(), pages: new Map(), stop: false };

    // Warm the context now so the first provision is instant (login happens here, not on demand).
    if (process.env.KONTUR_WARM_SPACE) {
        const warm = await authenticate(context, process.env.KONTUR_WARM_SPACE, email, password);
        ctx.pages.set(process.env.KONTUR_WARM_SPACE, warm);
    }
    log('Worker ready');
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
        await context.close();
        log('Chromium closed');
    }
}

main().catch(error => {
    log('FATAL (' + error.name + ')');
    if (error.name === 'Error' &&
        /^(KONTUR_|Expected page|Multiple space|Space not reached|Unexpected login)/.test(error.message))
        log(error.message);
    process.exitCode = 1;
});
