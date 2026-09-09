import { expect, test } from '@playwright/test';
import { fixture, mock, players } from './fixture';

for (const width of [1280, 390]) {
  test(`Upside and VBD projection preferences persist and recalculate at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 900 });
    const initial = fixture();
    initial.config.analysis_columns = ['projected', 'vor', 'vona', 'roster_marginal'];
    const h = await mock(page, initial);
    const sourceNames = ['Steady forecast', 'High forecast'];
    const forecasts = [
      [20, 40],
      [34, 34],
      [15, 25],
      [10, 20],
    ];
    const strategies = ['projected', 'vor', 'vona', 'roster_marginal'].map((id) => ({
      id,
      label: id,
      version: '1',
      unit: 'points',
      higher_is_better: true,
    }));
    let release: (() => void) | undefined;
    let pending: Promise<void> | undefined;
    await page.route('**/api/analysis/board*', async (route) => {
      await pending;
      const config = h.snapshot.config;
      const selected = config.projection_columns ?? sourceNames;
      await route.fulfill({
        json: {
          team_id: 'brc',
          strategies,
          value_projection: config.value_projection,
          upside_optimism: config.upside_optimism,
          upside_basis:
            'Selected-source mean plus optimism times the gap to the highest forecast; scenario preference, not probability.',
          projection_sources: sourceNames.map((source) => ({
            source,
            players: 4,
            latest_known_at: 1788652800,
            scoring_basis: 'League scoring',
            horizons: ['season_total'],
          })),
          reference_scoring: {
            id: 'standard',
            label: 'Standard',
            basis: 'Reference rules',
            scoring: {},
            scoring_fingerprint: 'reference',
          },
          selected_projection_sources: selected,
          last_season: 2025,
          vor_baselines: [],
          reference_vor_baselines: [],
          players: players.map((player, index) => {
            const values = forecasts[index].filter((_, i) => selected.includes(sourceNames[i]));
            const average = values.length
              ? values.reduce((sum, value) => sum + value, 0) / values.length
              : null;
            const upside =
              average == null
                ? null
                : average + config.upside_optimism * (Math.max(...values) - average);
            const basis =
              typeof config.value_projection === 'object'
                ? forecasts[index][sourceNames.indexOf(config.value_projection.source)]
                : config.value_projection === 'upside'
                  ? upside
                  : average;
            return {
              player,
              owner: null,
              pick: null,
              projected_points: average,
              upside_points: upside,
              value_projected_points: basis,
              reference_upside_points: upside == null ? null : upside - 2,
              source_projections: sourceNames.map((source, i) => ({
                source,
                points: forecasts[index][i],
                horizon: 'season_total',
                latest_known_at: 1788652800,
              })),
              scores: strategies.map(({ id }) => ({
                strategy: id,
                value: id === 'projected' ? average : basis,
                explanation: `Forecast for ${id}`,
              })),
              reference_scores: [],
            };
          }),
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
    const headers = page.locator('.draft-table th button');
    const projectedHeader = headers.filter({ hasText: /^Projected/ });
    const upsideHeader = headers.filter({ hasText: /^Upside/ });
    await expect(upsideHeader).toBeVisible();
    for (const source of sourceNames)
      await expect(headers.filter({ hasText: source })).toHaveCount(0);
    const labels = await headers.allTextContents();
    expect(labels.findIndex((label) => label.startsWith('Upside'))).toBe(
      labels.findIndex((label) => label.startsWith('Projected')) + 1,
    );
    const allen = page.locator('.draft-table tbody tr').filter({ hasText: 'Josh Allen' });
    const upsideCell = allen.locator('td[title^="Upside"]');
    const projectedCell = allen.locator('td[title^="Forecast for projected"]');
    await expect(upsideCell.locator('.metric-primary')).toHaveText('35.0');
    await expect(upsideCell.locator('.metric-reference')).toHaveText('33.0 Standard');
    await upsideHeader.click();
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('Josh Allen');
    await upsideHeader.click();
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('JaMarr Chase');
    await projectedHeader.click();
    await expect(page.locator('.draft-table tbody tr').first()).toContainText('Drake Maye');
    await page.getByText('Columns', { exact: true }).click();
    const slider = page.getByRole('slider', { name: /Upside optimism/ });
    const basis = page.getByRole('combobox', { name: 'Projection basis', exact: true });
    await expect(basis.locator('option')).toHaveText([
      'Average of selected sources',
      'Upside',
      ...sourceNames,
    ]);
    await expect(slider).toHaveValue('50');
    await expect(page.locator('#upside-description')).toContainText(
      'not a probability or confidence level',
    );
    await slider.fill('0');
    await expect(upsideCell.locator('.metric-primary')).toHaveText('30.0');
    const beforeInput = h.commands.length;
    await slider.evaluate((element) => {
      (element as HTMLInputElement).value = '100';
      element.dispatchEvent(new Event('input', { bubbles: true }));
    });
    expect(h.commands.length).toBe(beforeInput);
    pending = new Promise<void>((resolve) => {
      release = resolve;
    });
    await slider.dispatchEvent('change');
    await expect.poll(() => h.snapshot.config.upside_optimism).toBe(1);
    await expect(
      allen.locator('td[title="Updating for current projection settings"] .metric-primary').first(),
    ).toHaveText('—');
    release!();
    pending = undefined;
    await expect(upsideCell.locator('.metric-primary')).toHaveText('40.0');
    await expect(projectedCell.locator('.metric-primary')).toHaveText('30.0');
    pending = new Promise<void>((resolve) => {
      release = resolve;
    });
    await basis.selectOption('upside');
    await expect(
      allen.locator('td[title="Updating for current projection settings"] .metric-primary').first(),
    ).toHaveText('—');
    release!();
    pending = undefined;
    for (const metric of ['vor', 'vona', 'roster_marginal']) {
      await expect(allen.locator(`td[title^="Forecast for ${metric}"] .metric-primary`)).toHaveText(
        '40.0',
      );
    }
    await expect(page.locator('.draft-table-guide')).toContainText('VBD projection basis: Upside');
    await page.getByRole('checkbox', { name: sourceNames[1], exact: true }).uncheck();
    await expect(upsideCell.locator('.metric-primary')).toHaveText('20.0');
    await basis.selectOption(`source:${sourceNames[1]}`);
    await expect.poll(() => h.snapshot.config.value_projection).toEqual({ source: sourceNames[1] });
    await expect(allen.locator('td[title^="Forecast for vor"] .metric-primary')).toHaveText('40.0');
    await page.getByRole('checkbox', { name: sourceNames[0], exact: true }).uncheck();
    await expect(upsideCell.locator('.metric-primary')).toHaveText('—');
    await expect(projectedCell.locator('.metric-primary')).toHaveText('—');
    await expect(allen.locator('td[title^="Forecast for vor"] .metric-primary')).toHaveText('40.0');
    await expect(allen.locator('td[title^="Forecast for vor"]')).toHaveAttribute(
      'title',
      /Projection basis: High forecast/,
    );
    const checkbox = page.getByRole('checkbox', { name: 'Upside', exact: true });
    await checkbox.uncheck();
    await expect(upsideHeader).toHaveCount(0);
    await page.reload();
    await page.getByText('Columns', { exact: true }).click();
    await expect(checkbox).not.toBeChecked();
    await expect(slider).toHaveValue('100');
    await expect(basis).toHaveValue(`source:${sourceNames[1]}`);
    await checkbox.check();
    await expect(upsideHeader).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(
      width,
    );
    await page.screenshot({ path: `/tmp/fff-upside-${width}.png`, fullPage: true });
  });
}
