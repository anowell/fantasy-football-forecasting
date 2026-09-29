import { expect, test } from '@playwright/test';
import { fixture, mock, players } from './fixture';

for (const width of [1280, 390]) {
  test(`draft metric values remain uncovered with 14 teams at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 982 });
    const state = fixture();
    state.config.teams = Array.from({ length: 14 }, (_, index) => ({
      id: `t${index + 1}`,
      name: `Team ${index + 1}`,
    }));
    state.config.my_team = 't1';
    state.config.draft_order = state.config.teams.map((team) => team.id);
    state.config.strategies = ['projected', 'vor', 'roster_marginal'];
    await mock(page, state);
    await page.route('**/api/analysis/board*', (route) =>
      route.fulfill({
        json: {
          team_id: 't1',
          selected_projection_sources: null,
          last_season: 2025,
          strategies: [
            {
              id: 'projected',
              version: '1',
              label: 'Projected points',
              unit: 'points',
              higher_is_better: true,
            },
            {
              id: 'roster_marginal',
              version: '1',
              label: 'Roster-aware value',
              unit: 'starting points gained',
              higher_is_better: true,
            },
            {
              id: 'vor',
              version: '1',
              label: 'Value over available replacement',
              unit: 'points above replacement',
              higher_is_better: true,
            },
          ],
          projection_sources: [
            {
              source: 'ESPN weekly projections',
              players: 4,
              latest_known_at: 1788652000,
              scoring_basis: 'Raw stats scored with league rules',
            },
          ],
          players: players.map((player) => ({
            player,
            owner: null,
            pick: null,
            projected_points: 370.6,
            upside_points: 370.6,
            last_season_points: 305,
            last_season_covered_weeks: 17,
            recent_points: null,
            scores: [
              { strategy: 'projected', value: 370.6, explanation: 'Forecast' },
              { strategy: 'roster_marginal', value: 370.6, explanation: 'Empty starting slot' },
              { strategy: 'vor', value: 48, explanation: 'Available replacement difference' },
            ],
            source_projections: [
              {
                source: 'ESPN weekly projections',
                points: 370.6,
                covered_weeks: 17,
                expected_weeks: 18,
                latest_known_at: 1788652000,
              },
            ],
          })),
          meta: {
            revision: 0,
            as_of: 1788652800,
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
    await page.getByRole('textbox', { name: 'Search players' }).fill('Josh Allen');
    const cell = page
      .locator('.draft-table tbody tr')
      .first()
      .locator('td.num')
      .filter({ hasText: /^48\.0$/ });
    await expect(cell).toHaveCount(1);
    if (width < 800) {
      await expect(page.getByText('Scroll for more columns', { exact: true })).toBeVisible();
      await page.getByRole('button', { name: 'Scroll draft table right' }).click();
      await cell.scrollIntoViewIfNeeded();
    }
    expect(
      await cell.evaluate((element) => {
        const range = document.createRange();
        range.selectNodeContents(element);
        const bounds = range.getBoundingClientRect();
        return (
          document
            .elementFromPoint(bounds.x + bounds.width / 2, bounds.y + bounds.height / 2)
            ?.closest('td') === element
        );
      }),
    ).toBe(true);
    await expect(page.getByRole('button', { name: 'VOR', exact: true })).toHaveAttribute(
      'title',
      /configured same-position baseline/,
    );
    await page.locator('.draft-columns > summary').click();
    await expect(page.getByText(/Value over replacement:.*above the configured/)).toBeVisible();
    await expect(
      page.getByText(/With an empty starting slot, this can match the chosen forecast/),
    ).toBeVisible();
  });
}

test('draft supports instant assignment, team lock, local filters, correction and aggregate roster', async ({
  page,
}) => {
  const h = await mock(page);
  await page.goto('/draft');
  await expect(page.getByRole('heading', { name: 'Draft room' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Draft Josh Allen to Foxes' })).toBeDisabled();
  await page.getByRole('button', { name: 'Draft Josh Allen to Brew Crew' }).click();
  await expect(page.getByText('Overall pick 2')).toBeVisible();
  await page.getByRole('tab', { name: 'The field', exact: true }).click();
  await expect(page.locator('.roster-panel').getByText('Josh Allen')).toBeVisible();
  await page.getByRole('textbox', { name: 'Search players' }).fill('qb drk');
  await expect(page.getByRole('button', { name: 'Draft Drake Maye to Foxes' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Draft Kenneth Walker to Foxes' })).toHaveCount(0);
  await page.getByRole('button', { name: '● Locked', exact: true }).click();
  await page.getByRole('tab', { name: 'Draft history', exact: true }).click();
  await page.getByRole('button', { name: 'Move pick 1', exact: true }).click();
  await page.getByRole('button', { name: 'Move to pick 3', exact: true }).click();
  await expect.poll(() => h.snapshot.draft[0].team_id).toBe('owl');
  await page.getByRole('tab', { name: 'The field', exact: true }).click();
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
  await page.getByRole('tab', { name: 'The field', exact: true }).click();
  await expect(page.locator('.roster-panel').getByText('Josh Allen')).toBeVisible();
  await expect(page.getByRole('button', { name: 'Retry', exact: true })).toBeVisible();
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
      reserve: false,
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
      reserve: false,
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
      reserve: false,
    },
    {
      player_id: 'maye',
      team_id: 'fox',
      slot: 'qb',
      acquired_at: 1788652800,
      source: 'draft',
      draft_pick: 2,
      reserve: false,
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
  const comparison = page
    .locator('section')
    .filter({ has: page.getByRole('heading', { name: 'League comparison' }) });
  await expect(comparison.locator('tbody tr').first()).toContainText('25.0');
  await expect(comparison.locator('tbody tr').first()).toContainText('—');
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
        projection_sources: [],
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
          source_projections: [],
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

test('selected projection inputs control forecasts without provider columns and preserve numeric sorting', async ({
  page,
}) => {
  const initial = fixture();
  initial.config.strategies = ['projected'];
  const h = await mock(page, initial);
  const sources = ['provider-alpha', 'provider-beta'];
  const sourceValues = [
    [10, 30, null, 20],
    [40, 5, 15, null],
  ];
  const projectedValues = () => {
    const selected = h.snapshot.config.projection_columns;
    if (selected === null || selected.length === 2) return [25, 17.5, 15, 20];
    if (!selected.length) return [null, null, null, null];
    return sourceValues[selected[0] === 'provider-alpha' ? 0 : 1];
  };
  await page.route('**/api/analysis/board*', (route) =>
    route.fulfill({
      json: {
        team_id: 'brc',
        selected_projection_sources: h.snapshot.config.projection_columns,
        last_season: 2025,
        strategies: [
          {
            id: 'projected',
            version: '1',
            label: 'Projected points',
            unit: 'points',
            higher_is_better: true,
          },
        ],
        projection_sources: sources.map((source) => ({
          source,
          latest_known_at: 1788652000,
          players: 3,
          scoring_basis: 'Raw stats scored with league rules',
        })),
        players: players.map((player, index) => ({
          player,
          owner: null,
          pick: null,
          projected_points: projectedValues()[index],
          upside_points: (() => {
            const average = projectedValues()[index];
            if (average == null) return null;
            const selected = h.snapshot.config.projection_columns ?? sources;
            const values = sourceValues
              .filter((_, i) => selected.includes(sources[i]))
              .map((values) => values[index])
              .filter((value): value is number => value != null);
            return average + h.snapshot.config.upside_optimism * (Math.max(...values) - average);
          })(),
          last_season_points: [305, 260, null, 320][index],
          last_season_covered_weeks: index === 2 ? 0 : 17,
          recent_points: null,
          scores: [
            {
              strategy: 'projected',
              value: projectedValues()[index],
              explanation: 'Selected source average',
            },
          ],
          source_projections: sources.map((source, sourceIndex) => ({
            source,
            points: sourceValues[sourceIndex][index],
            covered_weeks:
              sourceValues[sourceIndex][index] === null
                ? 0
                : sourceIndex === 0 && index === 0
                  ? 1
                  : 2,
            expected_weeks: 2,
            latest_known_at: sourceValues[sourceIndex][index] === null ? null : 1788652000,
          })),
        })),
        meta: {
          as_of: 1788652800,
          revision: 0,
          season: 2026,
          week: null,
          evidence_count: 12,
          latest_known_at: 1788652000,
          warnings: [],
        },
      },
    }),
  );
  await page.goto('/draft');
  const alpha = page.locator('th').getByRole('button', { name: /^provider-alpha/ });
  const beta = page.locator('th').getByRole('button', { name: /^provider-beta/ });
  await expect(alpha).toHaveCount(0);
  await expect(beta).toHaveCount(0);
  expect(h.snapshot.config.projection_columns).toBeNull();
  const lastSeason = page.locator('th').getByRole('button', { name: /2025 points/ });
  await lastSeason.click();
  await expect(page.locator('.draft-table tbody tr').first()).toContainText('JaMarr Chase');
  await expect(
    page
      .locator('.draft-table tbody tr')
      .filter({ hasText: 'Kenneth Walker' })
      .locator('td[title*="2025"]'),
  ).toHaveText('—');
  const projected = page.locator('th').getByRole('button', { name: /^Projected/ });
  await projected.click();
  await expect(page.locator('.draft-table tbody tr').first()).toContainText('Josh Allen');
  await projected.click();
  await expect(page.locator('.draft-table tbody tr').first()).toContainText('Kenneth Walker');
  await projected.click();
  await expect(page.locator('.draft-table tbody tr').first()).toContainText('Josh Allen');
  const allen = page.locator('.draft-table tbody tr').filter({ hasText: 'Josh Allen' });
  const projectedValue = allen.locator('td[title^="Selected source average"] .metric-primary');
  await expect(projectedValue).toHaveText('25.0');
  await page.getByText('Columns', { exact: true }).click();
  await page
    .getByRole('group', { name: 'Projection sources', exact: true })
    .getByRole('checkbox', { name: 'provider-beta', exact: true })
    .uncheck();
  await expect.poll(() => h.snapshot.config.projection_columns).toEqual(['provider-alpha']);
  await expect(beta).toHaveCount(0);
  await expect(projectedValue).toHaveText('10.0');
  await expect(page.locator('.draft-table tbody tr').first()).toContainText('Drake Maye');
  await expect(page.locator('.draft-table tbody tr').last()).toContainText('Kenneth Walker');
  const alphaCheckbox = page
    .getByRole('group', { name: 'Projection sources', exact: true })
    .getByRole('checkbox', { name: 'provider-alpha', exact: true });
  await alphaCheckbox.uncheck();
  await expect.poll(() => h.snapshot.config.projection_columns).toEqual([]);
  await expect(projectedValue).toHaveText('—');
  await alphaCheckbox.check();
  await expect(projectedValue).toHaveText('10.0');
  await page
    .getByRole('group', { name: 'Analysis', exact: true })
    .getByRole('checkbox', { name: 'Projected', exact: true })
    .uncheck();
  await expect.poll(() => h.snapshot.config.analysis_columns).toEqual([]);
  expect(h.snapshot.config.strategies).toEqual(['projected']);
  await page.reload();
  await expect(alpha).toHaveCount(0);
  await expect(beta).toHaveCount(0);
  await expect(page.locator('th').getByRole('button', { name: /^Projected(?:\s|$)/ })).toHaveCount(
    0,
  );
  await page.getByText('Columns', { exact: true }).click();
  const chooser = page.getByRole('group', { name: 'Projection sources', exact: true });
  await expect(
    chooser.getByRole('checkbox', { name: 'provider-alpha', exact: true }),
  ).toBeChecked();
  await expect(
    chooser.getByRole('checkbox', { name: 'provider-beta', exact: true }),
  ).not.toBeChecked();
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

test('different scoring shows dimmed reference values while sorting by league points', async ({
  page,
}) => {
  const initial = fixture();
  initial.config.scoring.receptions = 0.5;
  initial.config.strategies = ['projected', 'vor', 'roster_marginal'];
  await mock(page, initial);
  await page.route('**/api/analysis/board*', (route) => {
    expect(new URL(route.request().url()).searchParams.get('reference_scoring')).toBe('ppr');
    const definitions = initial.config.strategies.map((id) => ({
      id,
      label: id,
      version: '1',
      unit: 'points',
      higher_is_better: true,
    }));
    return route.fulfill({
      json: {
        team_id: 'brc',
        last_season: 2025,
        selected_projection_sources: null,
        reference_scoring: {
          id: 'ppr',
          label: 'PPR',
          scoring: {},
          scoring_fingerprint: 'fixture',
          basis: 'Reference rules',
        },
        strategies: definitions,
        projection_sources: [],
        players: players.map((player, index) => ({
          player,
          owner: null,
          pick: null,
          projected_points: [50, 60, 20, 10][index],
          upside_points: [55, 65, 25, 15][index],
          reference_upside_points: [110, 90, 40, 30][index],
          last_season_points: 150,
          last_season_covered_weeks: 17,
          last_season_reference_points: 200,
          last_season_reference_covered_weeks: 17,
          reference_projected_covered_weeks: 17,
          projected_covered_weeks: 17,
          reference_projected_points: [100, 80, 30, 20][index],
          source_projections: [],
          recent_points: null,
          scores: definitions.map((s) => ({
            strategy: s.id,
            value: [50, 60, 20, 10][index],
            explanation: 'League score',
          })),
          reference_scores: definitions.map((s) => ({
            strategy: s.id,
            value: [100, 80, 30, 20][index],
            explanation: 'Reference score',
          })),
        })),
        meta: {
          revision: 0,
          as_of: 1788652800,
          season: 2026,
          week: null,
          evidence_count: 8,
          latest_known_at: 1788652000,
          warnings: [],
        },
      },
    });
  });
  await page.goto('/draft');
  await expect(page.locator('.draft-table tbody tr').first()).toContainText('Drake Maye');
  const allen = page.locator('.draft-table tbody tr').filter({ hasText: 'Josh Allen' });
  await expect(allen.locator('.metric-primary')).toHaveText([
    '150.0',
    '50.0',
    '55.0',
    '50.0',
    '50.0',
  ]);
  await expect(allen.locator('.metric-reference')).toHaveText([
    '200.0 PPR',
    '100.0 PPR',
    '110.0 PPR',
    '100.0 PPR',
    '100.0 PPR',
  ]);
  for (const metric of ['Upside', 'VOR', 'Lineup gain']) {
    await page.locator('th').getByRole('button', { name: metric, exact: true }).click();
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('Drake Maye');
  }
  expect(await allen.evaluate((row) => row.getBoundingClientRect().height)).toBe(64);
  await page.screenshot({ path: '/tmp/fff-gl3-reference-desktop.png' });
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
});
