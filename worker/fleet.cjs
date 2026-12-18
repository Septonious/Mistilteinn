'use strict';

// One-shot fleet provisioner: logs each configured account in (reusing the daemon's login and space
// discovery), then returns ONE persistent room per discovered space, from the file-backed registry —
// generating and caching a fresh link the first time a space is seen, reusing it forever after. This
// drops the old derive-a-short-each-run reuse (Kontur discovery only reliably shows recent rooms); a
// room is only ever regenerated when it is marked dead. Prints one JSON array of
// {account, space, url, dead} to stdout (protocol only); all logs go to stderr. Does not join data.
//
//   source ./env && node worker/fleet.cjs   # needs KONTUR_ACC<N>_MAIL + KONTUR_COMMON_PASSWORD
//
// The registry file is KONTUR_ROOMS_FILE (default worker/profiles/rooms.json, gitignored).
// Only account1 has a persisted profile here; account2's first headless login is unproven and may
// stall on a challenge. If it does, log that account in once interactively to seed its profile.

const path = require('node:path');
const { chromium } = require('playwright');
const { accounts, login, discoverSpaces, PROFILE_ROOT, log } = require('./worker.cjs');
const registry = require('./registry.cjs');

async function main() {
    const list = accounts();
    if (!list.length) throw new Error('No accounts: set KONTUR_ACC<N>_MAIL + KONTUR_COMMON_PASSWORD');

    const file = registry.defaultFile();
    const cache = registry.load(file);
    const account = new Map(); // space -> account label
    for (const acc of list) {
        const context = await chromium.launchPersistentContext(
            path.join(PROFILE_ROOT, acc.label),
            { headless: true, viewport: { width: 1920, height: 1080 } }
        );
        try {
            const entrance = await login(context, acc.email, acc.password);
            const spaces = await discoverSpaces(entrance);
            if (!spaces.length) throw new Error('No spaces discovered for ' + acc.label);
            for (const space of spaces) account.set(space, acc.label);
            registry.ensure(cache, spaces); // generate a room for any space without one
            log(acc.label + ': ' + spaces.length + ' spaces');
        } finally {
            await context.close().catch(() => {});
        }
    }
    registry.save(file, cache, account); // persist newly generated links
    process.stdout.write(JSON.stringify(cache.snapshot(account)) + '\n');
}

main().catch(error => {
    log('FATAL (' + error.name + ')');
    if (error.name === 'Error' && /^(No accounts|No spaces|Expected page|Unexpected login)/.test(error.message))
        log(error.message);
    process.exitCode = 1;
});
