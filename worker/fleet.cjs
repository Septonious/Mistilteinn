'use strict';

// One-shot fleet provisioner: logs each configured account in (reusing the daemon's login and space
// discovery), then hands out KONTUR_ROOMS_PER_ACCOUNT (default 5) stable rooms per account, spread
// across that account's discovered spaces. Rooms are the same deterministic free-form shorts the
// worker uses, so "discover vs. create" is just whether the short has been seen before — either way
// it resolves anonymously. Prints one JSON array of {account, space, url, index} to stdout (protocol
// only); all logs go to stderr. Does not join the data path.
//
//   source ./env && node worker/fleet.cjs   # needs KONTUR_ACC<N>_MAIL + KONTUR_COMMON_PASSWORD
//
// Only account1 has a persisted profile here; account2's first headless login is unproven and may
// stall on a challenge. If it does, log that account in once interactively to seed its profile.

const path = require('node:path');
const { chromium } = require('playwright');
const { accounts, login, discoverSpaces, roomUrl, PROFILE_ROOT, log } = require('./worker.cjs');

const PER_ACCOUNT = Number(process.env.KONTUR_ROOMS_PER_ACCOUNT || 5);

// n stable rooms for one account, cycling its spaces so each space carries a fair share.
function roomsFor(account, spaces, n) {
    const out = [];
    for (let i = 0; i < n; i++) {
        const space = spaces[i % spaces.length];
        const index = Math.floor(i / spaces.length);
        out.push({ account, space, index, url: roomUrl(space, index) });
    }
    return out;
}

async function main() {
    const list = accounts();
    if (!list.length) throw new Error('No accounts: set KONTUR_ACC<N>_MAIL + KONTUR_COMMON_PASSWORD');

    const fleet = [];
    for (const acc of list) {
        const context = await chromium.launchPersistentContext(
            path.join(PROFILE_ROOT, acc.label),
            { headless: true, viewport: { width: 1920, height: 1080 } }
        );
        try {
            const entrance = await login(context, acc.email, acc.password);
            const spaces = await discoverSpaces(entrance);
            if (!spaces.length) throw new Error('No spaces discovered for ' + acc.label);
            log(acc.label + ': ' + spaces.length + ' spaces -> ' + PER_ACCOUNT + ' rooms');
            fleet.push(...roomsFor(acc.label, spaces, PER_ACCOUNT));
        } finally {
            await context.close().catch(() => {});
        }
    }
    process.stdout.write(JSON.stringify(fleet) + '\n');
}

main().catch(error => {
    log('FATAL (' + error.name + ')');
    if (error.name === 'Error' && /^(No accounts|No spaces|Expected page|Unexpected login)/.test(error.message))
        log(error.message);
    process.exitCode = 1;
});
