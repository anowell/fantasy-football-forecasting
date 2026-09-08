// Opt-in integration against an explicitly supplied disposable store and running API.
import { chromium, expect } from '@playwright/test';
import { execFileSync } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
const store = process.env.FFF_INTEGRATION_STORE;
if (!store)
  throw new Error(
    'Set FFF_INTEGRATION_STORE to the disposable server store before running this script.',
  );
const cli = (binary: string, args: string[]) =>
  execFileSync(`../target/release/${binary}`, ['--store', store, '--json', ...args], {
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024,
  });
const exported = () => JSON.parse(cli('fff', ['data', 'export']));
const browser = await chromium.launch();
const page = await browser.newPage({ viewport: { width: 1512, height: 982 } });
const errors: string[] = [];
page.on('pageerror', (e) => errors.push(e.message));
try {
  const original = exported().state.rosters.length;
  await page.goto('http://127.0.0.1:5173/draft');
  await expect(page.getByRole('heading', { name: 'Draft room' })).toBeVisible();
  await expect(
    page.locator('th').getByRole('button', { name: /^Projected(?:\s|$)/ }),
  ).toBeVisible();
  const first = page.locator('.assignments button:not(:disabled)').first();
  const pickedName = await first
    .locator('xpath=ancestor::tr')
    .locator('.player-name')
    .textContent();
  await first.click();
  await expect.poll(() => exported().state.rosters.length).toBe(original + 1);
  const picked = exported().state.rosters.at(-1);
  expect(exported().state.players[picked.player_id].name).toBe(pickedName);
  await page.goto('http://127.0.0.1:5173/rosters');
  await page.getByRole('combobox', { name: 'Team', exact: true }).selectOption(picked.team_id);
  const selected = page.getByLabel(`Lineup slot for ${pickedName}`);
  const slot = await selected.locator('option').nth(1).getAttribute('value');
  if (slot) {
    await selected.selectOption(slot);
    await expect
      .poll(() => exported().state.rosters.find((r: any) => r.player_id === picked.player_id)?.slot)
      .toBe(slot);
  }
  cli('fffmgr', ['drop', `${picked.team_id}/${picked.player_id}`]);
  await expect(
    page
      .locator('.roster-row')
      .filter({ has: page.getByRole('combobox', { name: `Lineup slot for ${pickedName}` }) }),
  ).toHaveCount(0, { timeout: 12000 });
  const free = Object.values(exported().state.players).find(
    (p: any) =>
      p.id !== picked.player_id && !exported().state.rosters.some((r: any) => r.player_id === p.id),
  ) as { id: string; name: string };
  cli('fffmgr', ['add', `${picked.team_id}/${free.id}`, '--from', 'integration']);
  await expect(page.getByRole('combobox', { name: `Lineup slot for ${free.name}` })).toBeVisible({
    timeout: 12000,
  });
  await page.goto('http://127.0.0.1:5173/settings');
  await page.getByLabel('League name').fill('Browser + CLI integration · synthetic');
  await page.getByRole('button', { name: 'Save settings' }).click();
  await expect
    .poll(() => exported().state.config.name)
    .toBe('Browser + CLI integration · synthetic');
  const importedId = `integration-${Date.now()}`;
  const now = Math.floor(Date.now() / 1000);
  await page.getByLabel('Or paste JSON').fill(
    JSON.stringify({
      players: [
        {
          id: importedId,
          name: 'Integration Example',
          nfl_team: 'BUF',
          position: 'QB',
          number: 99,
        },
      ],
      evidence: [
        {
          player_id: importedId,
          season: 2026,
          week: 1,
          kind: 'projection',
          source: 'integration-explicit-scored-points',
          known_at: now,
          effective_at: now,
          points: 21,
        },
      ],
    }),
  );
  await page.getByRole('button', { name: 'Import data', exact: true }).click();
  await expect.poll(() => exported().state.players[importedId]?.name).toBe('Integration Example');
  for (const [path, title] of [
    ['teams', 'Team analysis'],
    ['moves/waivers', 'Work the waiver wire'],
    ['moves/trades', 'Find a better trade'],
  ]) {
    await page.goto(`http://127.0.0.1:5173/${path}`);
    await expect(page.getByRole('heading', { name: title, exact: true })).toBeVisible();
    await expect(page.locator('.notice')).toHaveCount(0);
  }
  await page.goto('http://127.0.0.1:5173/draft');
  await expect(page.locator('.assignments button').first()).toBeVisible();
  await mkdir('test-results', { recursive: true });
  await page.screenshot({ path: '/tmp/fff-tempo-desktop.png', fullPage: true });
  await page.setViewportSize({ width: 390, height: 844 });
  await page.screenshot({ path: '/tmp/fff-tempo-mobile.png', fullPage: true });
  expect(errors).toEqual([]);
  const apiMeasurements = [];
  for (const endpoint of [
    '/api/snapshot',
    `/api/analysis/board?team=brc&season=2026&week=1&as_of=${Math.floor(Date.now() / 1000)}`,
  ]) {
    const samples = [];
    let bytes = 0;
    for (let i = 0; i < 10; i++) {
      const started = performance.now();
      const response = await fetch(`http://127.0.0.1:3001${endpoint}`);
      if (!response.ok) throw new Error(`Benchmark endpoint failed: ${endpoint}`);
      const body = await response.text();
      samples.push(performance.now() - started);
      bytes = new TextEncoder().encode(body).byteLength;
    }
    samples.sort((a, b) => a - b);
    apiMeasurements.push({
      endpoint,
      p50_ms: samples[5],
      p95_ms: samples[9],
      bytes,
      samples_ms: samples,
    });
  }
  const processLine = execFileSync('ps', ['-ax', '-o', 'pid,command'], { encoding: 'utf8' })
    .split('\n')
    .find((line) => line.includes(`fff-api --store ${store} --listen`));
  const apiPid = processLine?.trim().split(/\s+/)[0];
  const apiRss = apiPid
    ? Number(execFileSync('ps', ['-o', 'rss=', '-p', apiPid], { encoding: 'utf8' }).trim()) * 1024
    : null;
  const result = {
    timestamp: new Date().toISOString(),
    api: apiMeasurements,
    api_rss_bytes: apiRss,
    fixture: 'Synthetic demo; real release Rust API over loopback; Svelte development server',
    store,
    checks: [
      'browser draft visible in CLI export',
      'browser lineup slot visible in CLI export',
      'CLI drop reflected by browser poll',
      'CLI add reflected by browser poll',
      'settings configure persisted',
      'player and sourced projection imported',
      'analysis/waiver/trade routes loaded',
    ],
    page_errors: errors,
    final_revision: exported().state.revision,
  };
  await writeFile('benchmarks/integration.json', JSON.stringify(result, null, 2));
  console.log(JSON.stringify(result, null, 2));
} finally {
  await browser.close();
}
