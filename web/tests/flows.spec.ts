import { expect, test } from '@playwright/test';
import { fixture, mock, players } from './fixture';
test('draft supports instant assignment, team lock, local filters, correction and aggregate roster', async ({
  page,
}) => {
  const h = await mock(page);
  await page.goto('/draft');
  await expect(page.getByRole('heading', { name: 'Draft room' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Draft Josh Allen to Foxes' })).toBeDisabled();
  await page.getByRole('button', { name: 'Draft Josh Allen to Brew Crew' }).click();
  await expect(page.getByText('Overall pick 2')).toBeVisible();
  await expect(page.locator('.roster-panel').getByText('Josh Allen')).toBeVisible();
  await page.getByRole('textbox', { name: 'Search players' }).fill('qb drk');
  await expect(page.getByRole('button', { name: 'Draft Drake Maye to Foxes' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Draft Kenneth Walker to Foxes' })).toHaveCount(0);
  await page.getByRole('button', { name: '● Locked', exact: true }).click();
  await page.getByRole('button', { name: 'Correct a pick' }).click();
  await page.getByLabel('Overall pick', { exact: true }).fill('1');
  await page.getByRole('combobox', { name: 'Team', exact: true }).selectOption('owl');
  await page.getByRole('combobox', { name: 'Player', exact: true }).selectOption('allen');
  await page.getByRole('button', { name: 'Save correction' }).click();
  await expect.poll(() => h.snapshot.draft[0].team_id).toBe('owl');
  await page.getByRole('button', { name: 'By position', exact: true }).click();
  await expect(page.locator('.roster-panel').getByText('Josh Allen')).toBeVisible();
  await page.screenshot({ path: 'test-results/draft-board.png', fullPage: true });
});
test('offline assignments survive reload and resume without losing local intent', async ({
  page,
}) => {
  const h = await mock(page);
  await page.goto('/draft');
  await expect(page.getByRole('heading', { name: 'Draft room' })).toBeVisible();
  h.offline = true;
  await page.getByRole('button', { name: 'Draft Josh Allen to Brew Crew' }).click();
  await expect(page.getByText('Pending changes are retained.')).toBeVisible();
  await page.reload();
  await expect(page.locator('.roster-panel').getByText('Josh Allen')).toBeVisible();
  h.offline = false;
  await page.getByRole('button', { name: 'Retry', exact: true }).click();
  await expect.poll(() => h.snapshot.draft.length).toBe(1);
  await expect(page.getByText('Pending changes are retained.')).toHaveCount(0);
});
test('settings edits league, teams, my team, strategy columns and imports data', async ({
  page,
}) => {
  const h = await mock(page);
  await page.goto('/settings');
  await page.getByLabel('League name').fill('Weekend League');
  await page.getByLabel('New team ID').fill('ace');
  await page.getByLabel('New team name').fill('Aces');
  await page.getByRole('button', { name: 'Add team', exact: true }).click();
  await page.getByRole('combobox', { name: 'My team', exact: true }).selectOption('ace');
  await page.getByRole('button', { name: 'Save settings' }).click();
  await expect.poll(() => h.snapshot.config.name).toBe('Weekend League');
  expect(h.snapshot.config.my_team).toBe('ace');
  await page
    .getByLabel('Or paste JSON')
    .fill(
      JSON.stringify({ players: [{ ...players[0], id: 'new', name: 'New Player' }], evidence: [] }),
    );
  await page.getByRole('button', { name: 'Import data', exact: true }).click();
  await expect.poll(() => h.snapshot.players.new?.name).toBe('New Player');
});
test('roster management changes slots and preserves transaction provenance', async ({ page }) => {
  const initial = fixture();
  initial.rosters = [
    {
      player_id: 'allen',
      team_id: 'brc',
      slot: null,
      acquired_at: 1788652800,
      source: 'draft',
      draft_pick: 1,
    },
  ];
  const h = await mock(page, initial);
  await page.goto('/rosters');
  await page.getByLabel('Lineup slot for Josh Allen').selectOption('qb');
  await expect.poll(() => h.snapshot.rosters[0].slot).toBe('qb');
  await page.getByLabel('Reason / provenance').fill('Observed free-agent pickup');
  await page.getByRole('button', { name: 'Add', exact: true }).first().click();
  await expect.poll(() => h.snapshot.rosters.length).toBe(2);
  expect(h.commands.at(-1)?.reason).toBe('Observed free-agent pickup');
  await page.getByRole('heading', { name: 'Transaction history' }).scrollIntoViewIfNeeded();
  await expect(page.getByText('Observed free-agent pickup', { exact: true })).toBeVisible();
});
test('waiver replacement is one atomic command', async ({ page }) => {
  const initial = fixture();
  initial.rosters = [
    {
      player_id: 'allen',
      team_id: 'brc',
      slot: 'qb',
      acquired_at: 1788652800,
      source: 'draft',
      draft_pick: 1,
    },
  ];
  const h = await mock(page, initial);
  await page.goto('/moves/waivers');
  await page.getByRole('button', { name: 'Record acquisition' }).click();
  await expect.poll(() => h.commands.length).toBe(1);
  expect(h.commands[0].action.action).toBe('batch');
  expect(h.snapshot.rosters.map((r) => r.player_id)).toEqual(['maye']);
});
test('trade builder compares both sides before recording', async ({ page }) => {
  const initial = fixture();
  initial.rosters = [
    {
      player_id: 'allen',
      team_id: 'brc',
      slot: 'qb',
      acquired_at: 1788652800,
      source: 'draft',
      draft_pick: 1,
    },
    {
      player_id: 'maye',
      team_id: 'fox',
      slot: 'qb',
      acquired_at: 1788652800,
      source: 'draft',
      draft_pick: 2,
    },
  ];
  const h = await mock(page, initial);
  await page.goto('/moves/trades');
  await page.getByLabel('Player to move').selectOption('allen');
  await page.getByLabel('Receiving team').selectOption('fox');
  await page.getByRole('button', { name: 'Add transfer' }).click();
  await page.getByLabel('Player to move').selectOption('maye');
  await page.getByLabel('Receiving team').selectOption('brc');
  await page.getByRole('button', { name: 'Add transfer' }).click();
  await page.getByRole('button', { name: 'Compare trade', exact: true }).click();
  await expect(page.getByText('Trade acceptance is unknown.')).toBeVisible();
  expect(h.commands).toHaveLength(0);
  await page.getByRole('button', { name: 'Record executed trade' }).click();
  await expect
    .poll(() => h.snapshot.rosters.find((r) => r.player_id === 'allen')?.team_id)
    .toBe('fox');
});
test('team comparison shows unknown outcomes without fabricated zeros', async ({ page }) => {
  await mock(page);
  await page.goto('/teams');
  await expect(page.getByRole('heading', { name: 'League comparison' })).toBeVisible();
  await expect(page.locator('tbody tr').first()).toContainText('25.0');
  await expect(page.locator('tbody tr').first()).toContainText('—');
  await page.getByRole('button', { name: 'Foxes', exact: true }).first().click();
  await expect(page.getByRole('heading', { name: 'Foxes', exact: true })).toBeVisible();
});

test('virtual draft rows remain reachable and search returns to the first result', async ({
  page,
}) => {
  const snapshot = fixture();
  snapshot.players = Object.fromEntries(
    Array.from({ length: 600 }, (_, i) => {
      const p = {
        ...players[i % players.length],
        id: `p${i}`,
        name: `Player ${i} ${players[i % players.length].name}`,
      };
      return [p.id, p];
    }),
  );
  await mock(page, snapshot);
  await page.goto('/draft');
  await expect(page.locator('.assignments button').first()).toBeVisible();
  const viewport = page.locator('.table-scroll').first();
  await viewport.evaluate((el) => (el.scrollTop = el.scrollHeight));
  await expect(page.locator('.draft-table')).toContainText('Player 599');
  expect(await page.locator('.draft-table tbody tr').count()).toBeLessThan(30);
  await page.getByRole('textbox', { name: 'Search players' }).fill('Player 0 Josh');
  await expect(page.locator('.draft-table')).toContainText('Player 0 Josh Allen');
  await expect.poll(() => viewport.evaluate((el) => el.scrollTop)).toBe(0);
});

test('new strategy metadata becomes sortable columns without UI-specific code', async ({
  page,
}) => {
  const snapshot = fixture();
  snapshot.config.strategies = ['custom'];
  await mock(page, snapshot);
  await page.route('**/api/analysis/board*', (route) =>
    route.fulfill({
      json: {
        team_id: 'brc',
        strategies: [
          {
            id: 'custom',
            version: '2',
            label: 'Custom opportunity',
            unit: 'role units',
            higher_is_better: true,
          },
        ],
        players: players.map((player, i) => ({
          player,
          owner: null,
          pick: null,
          projected_points: null,
          recent_points: null,
          scores: [
            { strategy: 'custom', value: i, explanation: 'Explicit custom strategy output' },
          ],
        })),
        meta: {
          as_of: 1788652800,
          revision: 0,
          season: 2026,
          week: null,
          evidence_count: 4,
          latest_known_at: 1788652000,
          warnings: [],
        },
      },
    }),
  );
  await page.goto('/draft');
  await expect(page.getByRole('button', { name: /Custom opportunity/ })).toBeVisible();
  await expect(page.locator('.draft-table tbody tr').first()).toContainText('JaMarr Chase');
  await page.getByRole('button', { name: /Custom opportunity/ }).click();
  await expect(page.locator('.draft-table tbody tr').first()).toContainText('Josh Allen');
});

test('unlocked skipped pick stays empty while keyboard captures the next player', async ({
  page,
}) => {
  const h = await mock(page);
  await page.goto('/draft');
  await page.getByRole('button', { name: '● Locked', exact: true }).click();
  await page.getByRole('button', { name: 'Skip missing pick' }).click();
  const search = page.getByRole('textbox', { name: 'Search players' });
  await search.fill('drake patriots');
  await search.press('Enter');
  await expect.poll(() => h.snapshot.draft[0]?.pick).toBe(2);
  expect(h.snapshot.draft.some((p) => p.pick === 1)).toBe(false);
  await expect(search).toBeFocused();
});

test('a later-dropped drafted player is excluded from available draft picks', async ({ page }) => {
  const snapshot = fixture();
  snapshot.draft = [{ pick: 1, player_id: 'allen', team_id: 'brc' }];
  await mock(page, snapshot);
  await page.goto('/draft');
  await expect(page.getByRole('heading', { name: 'Draft room' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Draft Josh Allen to Foxes' })).toHaveCount(0);
  await page.getByRole('button', { name: 'Available', exact: true }).click();
  await expect(page.getByRole('button', { name: 'Draft Josh Allen to Foxes' })).toBeDisabled();
});

test('settings preserve edits and refuse to overwrite a newer remote configuration', async ({
  page,
}) => {
  const h = await mock(page);
  await page.goto('/settings');
  await page.getByLabel('League name').fill('My unsaved form');
  h.snapshot.config.name = 'Updated by another client';
  h.snapshot.revision++;
  await expect(page.locator('.app-header')).toContainText('Updated by another client', {
    timeout: 12000,
  });
  await page.getByRole('button', { name: 'Save settings' }).click();
  await expect(page.getByRole('alert')).toContainText('Your edits are preserved');
  await expect(page.getByLabel('League name')).toHaveValue('My unsaved form');
  expect(h.commands).toHaveLength(0);
  expect(h.snapshot.config.name).toBe('Updated by another client');
  await page.getByRole('button', { name: 'Reset form' }).click();
  await expect(page.getByLabel('League name')).toHaveValue('Updated by another client');
});
