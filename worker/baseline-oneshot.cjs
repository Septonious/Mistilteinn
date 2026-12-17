'use strict';

const { chromium } = require('playwright');
const readline = require('node:readline/promises');
const fs = require('node:fs/promises');
const path = require('node:path');
const os = require('node:os');
const { randomBytes } = require('node:crypto');
const { spawn } = require('node:child_process');

process.umask(0o077);
const SPACE = process.env.KONTUR_SPACE || 'your-space.ktalk.ru'; // scrubbed; set KONTUR_SPACE
const PROFILE = path.join(__dirname, 'profiles', 'account1');
const APP = 'https://app.ktalk.ru';
const AUTH = 'https://auth.kontur.ru';
const TIMEOUT = 60_000;
let stage = 'initialization';

function log(message) {
    console.log(new Date().toISOString(), message);
}
function report(name) {
    stage = name;
    log(name);
}
function urlOf(page) {
    try { return new URL(page.url()); } catch { return null; }
}
const visible = (p, label) =>
    p.getByText(label, { exact: true }).isVisible();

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
        await new Promise(resolve => setTimeout(resolve, 250));
    }
    throw new Error('Expected page not reached before timeout');
}
async function accountState(p) {
    const u = urlOf(p);
    if (!u) return false;
    if (u.origin === APP && await visible(p, SPACE)) return 'entrance';
    if (u.origin === 'https://' + SPACE && await visible(p, 'Start quick call'))
        return 'space';
    if (u.origin === APP && await visible(p, 'Sign in')) return 'sign-in';
    if (u.origin === AUTH) {
        if (await p.locator('input[type="password"]:visible').isVisible())
            return 'password-form';
    }
    return false;
}
async function authenticate(context, email, password) {
    const p = await context.newPage();
    for (const old of context.pages()) if (old !== p) await old.close();
    report('Opening Kontur Talk');
    await p.goto(APP, { waitUntil: 'domcontentloaded', timeout: TIMEOUT });
    let result = await waitFor(context, accountState);
    if (result.state === 'sign-in') {
        report('Opening account sign-in');
        await result.page.getByText('Sign in', { exact: true }).click({ timeout: TIMEOUT });
        result = await waitFor(context, async p => {
            const state = await accountState(p);
            return state && state !== 'sign-in' ? state : false;
        });
    }
    if (result.state === 'password-form') {
        report('Submitting account credentials');
        const login = result.page;
        const emailField = login.locator(
            'input[type="email"]:visible, input[autocomplete="username"]:visible, input[type="text"]:visible'
        );
        await emailField.fill(email, { timeout: TIMEOUT });
        await login.locator('input[type="password"]:visible').fill(password, { timeout: TIMEOUT });
        if (urlOf(login)?.origin !== AUTH) throw new Error('Unexpected login origin');
        await login.getByRole('button', { name: 'Войти', exact: true }).click({ timeout: TIMEOUT });
        result = await waitFor(context, async p => {
            const state = await accountState(p);
            return state === 'entrance' || state === 'space' ? state : false;
        });
        log('Account authentication confirmed');
    } else {
        log('Existing authenticated profile reused');
    }
    if (result.state === 'entrance') {
        report('Entering configured personal space');
        const entrance = result.page.getByText('Enter', { exact: true });
        if (await entrance.count() !== 1) throw new Error('Multiple space entries; stopping');
        await entrance.click({ timeout: TIMEOUT });
        result = await waitFor(context, async p =>
            (await accountState(p)) === 'space' ? 'space' : false);
    }
    if (result.state !== 'space') throw new Error('Space not reached');
    log('Space confirmed: ' + SPACE);
    return result.page;
}
async function createRoom(email, password) {
    await fs.mkdir(PROFILE, { recursive: true, mode: 0o700 });
    const context = await chromium.launchPersistentContext(PROFILE, {
        headless: true, viewport: { width: 1920, height: 1080 }
    });
    let room;
    try {
        const space = await authenticate(context, email, password);
        report('Creating one authorized test room');
        await space.getByText('Start quick call', { exact: true }).click({ timeout: TIMEOUT });
        const result = await waitFor(context, async p => {
            const u = urlOf(p);
            if (u?.origin !== 'https://' + SPACE ||
                !/^\/[a-zA-Z0-9_-]{3,64}\/?$/.test(u.pathname)) return false;
            return await visible(p, 'Join the conference') ? u.origin + u.pathname : false;
        });
        room = result.state;
        log('Room lobby confirmed');
        log('Room link: ' + room);
    } finally {
        await context.close();
        log('Chromium closed; browser did not join the conference');
    }
    return room;
}
// Optional native smoke test: wait for the real Proofkit Jitsi engine to
// report MUC admission. A second participant is needed to validate a bridge.
async function nativeProbe(binary, room) {
    report('Native Proofkit admission probe');
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'rtctt-admission-'));
    const config = path.join(dir, 'server.yaml');
    const key = randomBytes(32).toString('hex');
    await fs.writeFile(config,
        'mode: srv\nauth:\n  provider: ktalk\nroom:\n  id: ' + JSON.stringify(room) +
        '\ncrypto:\n  key: ' + JSON.stringify(key) +
        '\nnet:\n  transport: datachannel\n  dns: "8.8.8.8:53"\ndebug: false\n',
        { mode: 0o600 });
    try {
        await new Promise((resolve, reject) => {
            const child = spawn(binary, [config], { stdio: ['ignore', 'pipe', 'pipe'] });
            let admitted = false;
            let stopping = false;
            let tail = '';
            let timeout, killTimer;
            const stop = () => {
                if (stopping) return;
                stopping = true;
                child.kill('SIGTERM');
                killTimer = setTimeout(() => child.kill('SIGKILL'), 5000);
            };
            const consume = data => {
                tail = (tail + data.toString()).slice(-8192);
                if (!admitted && /jitsi: MUC joined/.test(tail)) {
                    admitted = true;
                    log('Native MUC admission confirmed (not a DataChannel readiness test)');
                    stop();
                }
            };
            child.stdout.on('data', consume);
            child.stderr.on('data', consume);
            child.once('error', () => {
                clearTimeout(timeout);
                clearTimeout(killTimer);
                reject(new Error('Could not launch Proofkit'));
            });
            child.once('close', () => {
                clearTimeout(timeout);
                clearTimeout(killTimer);
                if (admitted) resolve();
                else reject(new Error('Proofkit exited or timed out before confirming admission'));
            });
            timeout = setTimeout(stop, 90000);
        });
    } finally {
        await fs.rm(dir, { recursive: true, force: true });
        log('Native probe stopped; temporary configuration removed');
    }
}
async function main() {
    const args = process.argv.slice(2);
    if (args.length && (args.length !== 2 || args[0] !== '--probe'))
        throw new Error('Usage: node rtctt-room-worker.cjs [--probe /absolute/path/to/olcrtc]');
    const binary = args.length ? args[1] : null;
    if (binary) {
        if (!path.isAbsolute(binary)) throw new Error('Provide an absolute Proofkit executable path');
        await fs.access(binary, require('node:fs').constants.X_OK);
    }
    const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
    let email, password;
    try {
        email = await rl.question('Kontur email: ');
        password = await rl.question('Kontur password (visible): ');
    } finally { rl.close(); }
    if (!email || !password) throw new Error('Both credentials are required');
    let room;
    try { room = await createRoom(email, password); }
    finally { email = password = undefined; }
    if (binary) await nativeProbe(binary, room);
    else log('Native admission test skipped: no --probe executable supplied');
    log('SUCCESS: ' + room);
}
main().catch(error => {
    console.error('FAILED at ' + stage + ' (' + error.name + ')');
    // Do not dump Playwright call logs, URLs with tokens, or credential values.
    if (error.name === 'Error' &&
        /^(Expected page|Multiple space|Space not reached|Could not launch|Proofkit exited|Provide an absolute|Both credentials|Usage:)/.test(error.message))
        console.error(error.message);
    process.exitCode = 1;
});
