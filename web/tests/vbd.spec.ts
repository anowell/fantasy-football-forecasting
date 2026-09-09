import { expect, test } from '@playwright/test';
import { fixture, mock, players } from './fixture';

for (const width of [1280, 390]) {
  test(`draft value assumptions persist and independently control sortable metrics at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const initial = fixture();
    initial.config.analysis_columns = ['projected', 'vor'];
    const h = await mock(page, initial);
    const definitions = [
      { id: 'projected', label: 'Projected points' },
      { id: 'vor', label: 'Value over replacement' },
      { id: 'vona', label: 'Value over next available' },
    ].map((s) => ({ ...s, version: '1', unit: 'points', higher_is_better: true }));
    const assumption =
      'Assume passing the current pick; eligible opponents follow the selected policy.';
    await page.route('**/api/analysis/board*', (route) => {
      const config = h.snapshot.config;
      const values =
        config.vona_model === 'same_position_run'
          ? [9, 0, 14, 2]
          : config.vona_model === 'roster_needs_espn_rank'
            ? [5, 8, 2, 15]
            : config.vona_model === 'espn_rank'
              ? [9, 4, 10, 2]
              : [12, 0, 6, 1];
      const ranks = config.espn_rank_format === 'standard' ? [4, 20, null, 6] : [18, 25, null, 3];
      return route.fulfill({
        json: {
          team_id: 'brc',
          espn_rank_source: {
            source: 'ESPN',
            source_url:
              'https://lm-api-reads.fantasy.espn.com/apis/v3/games/ffl/seasons/2026/players',
            field: `draftRanksByRankType.${config.espn_rank_format.toUpperCase()}.rank`,
            format: config.espn_rank_format,
            season: 2026,
            horizon: 'pre_draft',
            players: 3,
            latest_known_at: 1788652800,
            latest_effective_at: 1788640000,
          },
          selected_projection_sources: config.projection_columns,
          last_season: 2025,
          reference_scoring: null,
          strategies: definitions,
          projection_sources: [],
          vor_baselines: [
            {
              position: 'QB',
              player_id: 'maye',
              rank: config.vor_depth_overrides.QB ?? 2,
              points: 20,
              basis: config.vor_baseline,
            },
          ],
          reference_vor_baselines: [],
          vona: {
            model: config.vona_model,
            current_pick: 1,
            next_pick: 8,
            intervening_picks: [2, 3, 4, 5, 6, 7].map((pick, index) => ({
              pick,
              team_id: ['fox', 'owl', 'ram', 'ram', 'owl', 'fox'][index],
            })),
            assumption,
            warnings: [],
          },
          players: players.map((player, i) => ({
            player,
            espn_rank: ranks[i],
            espn_rank_known_at: ranks[i] == null ? null : 1788652800,
            espn_rank_effective_at: ranks[i] == null ? null : 1788640000,
            owner: null,
            pick: null,
            projected_points: 30 - i * 4,
            last_season_points: null,
            recent_points: null,
            source_projections: [],
            vona_baseline_player_id: player.position === 'QB' ? 'maye' : player.id,
            vona_baseline_points: 20,
            scores: [
              {
                strategy: 'projected',
                value: 30 - i * 4,
                explanation: 'Selected projection average',
              },
              {
                strategy: 'vor',
                value: config.vor_baseline === 'waiver' ? 20 - i : 10 - i,
                explanation: 'Shared positional baseline',
              },
              { strategy: 'vona', value: values[i], explanation: 'Projected loss from waiting' },
            ],
          })),
          meta: {
            as_of: 1788652800,
            revision: h.snapshot.revision,
            season: 2026,
            week: null,
            warnings: [],
          },
        },
      });
    });
    await page.goto('/draft');
    await page.getByText('Columns', { exact: true }).click();
    const baseline = page.getByRole('combobox', { name: 'VOR baseline', exact: true });
    await expect(baseline).toHaveValue('last_starter');
    await baseline.selectOption('waiver');
    await expect.poll(() => h.snapshot.config.vor_baseline).toBe('waiver');
    await page.getByText('Custom replacement ranks', { exact: true }).click();
    const rank = page.getByRole('spinbutton', { name: 'QB replacement rank', exact: true });
    await rank.fill('3');
    await rank.blur();
    await expect.poll(() => h.snapshot.config.vor_depth_overrides).toEqual({ QB: 3 });
    const allen = page.locator('.draft-table tbody tr').filter({ hasText: 'Josh Allen' });
    await expect(allen.locator('td[title^="Shared positional baseline"]')).toHaveAttribute(
      'title',
      /Drake Maye.*QB #3/,
    );
    await rank.fill('');
    await rank.blur();
    await expect.poll(() => h.snapshot.config.vor_depth_overrides).toEqual({});
    await page
      .getByRole('group', { name: 'Analysis', exact: true })
      .getByRole('checkbox', { name: 'VONA', exact: true })
      .check();
    await expect.poll(() => h.snapshot.config.analysis_columns).toContain('vona');
    expect(h.snapshot.config.strategies).toEqual(['projected', 'vor']);
    await expect(page.getByText('Next turn: #8', { exact: false })).toContainText(
      '6 intervening picks',
    );
    const vonaHeader = page.locator('th').getByRole('button', { name: /^VONA/ });
    await vonaHeader.click();
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('Josh Allen');
    await expect(allen.locator('td[title^="Projected loss from waiting"]')).toHaveText('12.0');
    await expect(allen.locator('td[title^="Projected loss from waiting"]')).toHaveAttribute(
      'title',
      /Next available: Drake Maye/,
    );
    const model = page.getByRole('combobox', {
      name: 'Opponent selection assumption',
      exact: true,
    });
    await expect(model.locator('option')).toHaveText([
      'Roster needs · projection',
      'Roster needs · ESPN rank',
      'Highest projected points',
      'Highest ESPN rank',
      'Same-position run',
    ]);
    for (const [value, first] of [
      ['roster_needs_espn_rank', 'JaMarr Chase'],
      ['espn_rank', 'Kenneth Walker'],
    ] as const) {
      await model.selectOption(value);
      await expect.poll(() => h.snapshot.config.vona_model).toBe(value);
      await expect(page.locator('.draft-table tbody tr').first()).toContainText(first);
    }
    const espnCheckbox = page.getByRole('checkbox', { name: 'ESPN rank', exact: true });
    await espnCheckbox.check();
    const espnHeader = page.locator('th').getByRole('button', { name: /^ESPN rank/ });
    await espnHeader.click();
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('JaMarr Chase');
    const walker = page.locator('.draft-table tbody tr').filter({ hasText: 'Kenneth Walker' });
    await expect(walker.locator('td[title^="ESPN PPR overall draft rank"]')).toHaveText('—');
    await expect(allen.locator('td[title^="ESPN PPR overall draft rank"]')).toHaveText('18');
    await expect(allen.locator('td[title^="ESPN PPR overall draft rank"]')).toHaveAttribute(
      'title',
      /Lower means earlier.*not fantasy points or ADP.*Effective.*Imported\/available/,
    );
    await espnHeader.click();
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('Drake Maye');
    await expect(page.locator('.draft-table tbody tr').last()).toContainText('Kenneth Walker');
    await espnHeader.click();
    const format = page.getByRole('combobox', { name: 'ESPN ranking format', exact: true });
    await format.selectOption('standard');
    await expect.poll(() => h.snapshot.config.espn_rank_format).toBe('standard');
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('Josh Allen');
    await expect(allen.locator('td[title^="ESPN Standard overall draft rank"]')).toHaveText('4');
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(
      width,
    );
    await page.screenshot({ path: `/tmp/fff-espn-rank-${width}.png`, fullPage: true });
    expect(h.snapshot.config.projection_columns).toBeNull();
    expect(h.snapshot.config.strategies).toEqual(['projected', 'vor']);
    await page.reload();
    await page.getByText('Columns', { exact: true }).click();
    await expect(format).toHaveValue('standard');
    await expect(espnCheckbox).toBeChecked();
    await expect(model).toHaveValue('espn_rank');
    await espnCheckbox.uncheck();
    await expect(espnHeader).toHaveCount(0);
    await vonaHeader.click();
    await model.selectOption('same_position_run');
    await expect.poll(() => h.snapshot.config.vona_model).toBe('same_position_run');
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('Kenneth Walker');
    await page.reload();
    await page.getByText('Columns', { exact: true }).click();
    await expect(baseline).toHaveValue('waiver');
    await expect(model).toHaveValue('same_position_run');
    await expect(vonaHeader).toBeVisible();
    await page
      .getByRole('group', { name: 'Analysis', exact: true })
      .getByRole('checkbox', { name: 'VOR', exact: true })
      .uncheck();
    await expect(page.locator('th').getByRole('button', { name: /^VOR(?:\s|$)/ })).toHaveCount(0);
    await expect(vonaHeader).toBeVisible();
  });
}
