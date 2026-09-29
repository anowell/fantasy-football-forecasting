import { createRequire } from 'node:module';

const require = createRequire(new URL('../web/package.json', import.meta.url));
const [league, team, season] = process.argv.slice(2);
let browser;
try {
  const { chromium } = require('playwright');
  browser = await chromium.launch({ headless: false });
  const context = await browser.newContext();
  const page = await context.newPage();
  await page.goto(`https://fantasy.espn.com/football/team?leagueId=${league}&teamId=${team}`, {
    waitUntil: 'domcontentloaded', timeout: 60000,
  });
  let previous = '';
  let checkedAt = 0;
  let connected = false;
  const deadline = Date.now() + 600000;
  while (browser.isConnected() && Date.now() < deadline) {
    const cookies = await context.cookies('https://fantasy.espn.com');
    const swid = cookies.find((cookie) => cookie.name === 'SWID')?.value;
    const s2 = cookies.find((cookie) => cookie.name === 'espn_s2')?.value;
    const identity = `${swid}|${s2}`;
    if (swid && s2 && (identity !== previous || Date.now() - checkedAt > 15000)) {
      previous = identity;
      checkedAt = Date.now();
      const response = await context.request.get(
        `https://lm-api-reads.fantasy.espn.com/apis/v3/games/ffl/seasons/${season}/segments/0/leagues/${league}?view=mTeam`,
        { headers: { Cookie: `SWID=${swid}; espn_s2=${s2}` }, maxRedirects: 0, timeout: 10000 },
      ).catch(() => null);
      const payload = response?.ok() ? await response.json().catch(() => null) : null;
      await response?.dispose();
      if (payload?.id === Number(league) && payload.seasonId === Number(season)
          && payload.teams?.some((entry) => entry.id === Number(team))) {
        process.stdout.write(JSON.stringify({ ESPN_SWID: swid, ESPN_S2: s2 }));
        connected = true;
        break;
      }
    }
    await new Promise((resolve) => setTimeout(resolve, 1500));
  }
  if (!connected) process.exitCode = 1;
} catch {
  process.stderr.write('Could not complete the ESPN browser login. Use just login-espn --manual if needed.\n');
  process.exitCode = 1;
} finally {
  await browser?.close().catch(() => {});
}
