import { expect, test } from '@playwright/test';
import { mkdir, writeFile } from 'node:fs/promises';
import { cpus, release, totalmem } from 'node:os';
import { fixture, mock, players } from './fixture';

test('draft sidebar tabs, history navigation, fuzzy filter and structural edit performance', async ({
  browser,
  baseURL,
}) => {
  test.skip(
    !process.env.FFF_REPAIR_BENCHMARK,
    'Run FFF_REPAIR_BENCHMARK=1 bunx playwright test --config tests/repair.config.ts draft-repair-performance',
  );
  test.setTimeout(120000);
  const results = [];
  for (const teams of [4, 8, 14])
    for (const count of [500, 2000]) {
      const page = await browser.newPage({ viewport: { width: 1512, height: 982 } });
      try {
        const snapshot = fixture();
        snapshot.config.teams = Array.from({ length: teams }, (_, index) => ({
          id: `t${index}`,
          name: `Team ${index + 1}`,
        }));
        snapshot.config.draft_order = snapshot.config.teams.map((team) => team.id);
        snapshot.config.my_team = 't0';
        snapshot.config.bench_slots = 10;
        snapshot.config.draft_locked = false;
        snapshot.players = Object.fromEntries(
          Array.from({ length: count }, (_, index) => {
            const player = {
              ...players[index % players.length],
              id: `p${index}`,
              name: `Player ${String(index).padStart(4, '0')} ${players[index % players.length].name}`,
            };
            return [player.id, player];
          }),
        );
        for (let index = 0; index < teams * 3; index++) {
          const round = Math.floor(index / teams) + 1;
          const team = round % 2 === 0 ? teams - 1 - (index % teams) : index % teams;
          snapshot.draft.push({ pick: index + 1, player_id: `p${index}`, team_id: `t${team}` });
          snapshot.rosters.push({
            player_id: `p${index}`,
            team_id: `t${team}`,
            slot: null,
            source: 'draft',
            acquired_at: 1788652800,
            draft_pick: index + 1,
            reserve: false,
          });
        }
        const h = await mock(page, snapshot);
        const readinessStart = performance.now();
        await page.goto(`${baseURL}/draft`);
        await expect(
          page.getByRole('article', { name: 'Draft pick 1', exact: true }),
        ).toBeVisible();
        const readiness_ms = performance.now() - readinessStart;
        const session = await page.context().newCDPSession(page);
        await session.send('Performance.enable');
        const metrics = async () => {
          const performance = await session.send('Performance.getMetrics');
          const dom = await session.send('Memory.getDOMCounters');
          return {
            js_heap_used_bytes:
              performance.metrics.find((metric) => metric.name === 'JSHeapUsedSize')?.value ?? null,
            dom_nodes: dom.nodes,
          };
        };
        const before = await metrics();
        const samples: {
          tabs_ms: number[];
          navigation_ms: number[];
          filter_ms: number[];
          edit_ms: number[];
        } = {
          tabs_ms: [],
          navigation_ms: [],
          filter_ms: [],
          edit_ms: [],
        };
        const paint = async (kind: 'tabs' | 'navigation' | 'filter' | 'edit', iteration: number) =>
          page.evaluate(
            async ({ kind, iteration }) => {
              const start = performance.now();
              if (kind === 'tabs') {
                const tabs = document.querySelectorAll<HTMLButtonElement>(
                  '[role="tablist"] [role="tab"]',
                );
                const target = Array.from(tabs).find(
                  (tab) =>
                    tab.textContent?.trim() === (iteration % 2 ? 'Draft history' : 'The field'),
                );
                if (!target) throw new Error('Draft sidebar tab is missing');
                target.click();
              } else if (kind === 'navigation') {
                (
                  document.querySelector(
                    `button[aria-label="${iteration % 2 ? 'Previous' : 'Next'} draft round"]`,
                  ) as HTMLButtonElement
                ).click();
              } else if (kind === 'filter') {
                const input = document.querySelector('dialog input') as HTMLInputElement;
                input.value = iteration % 2 ? 'qb buf' : '';
                input.dispatchEvent(new Event('input', { bubbles: true }));
              } else {
                const select = document.querySelector(
                  'select[aria-label="Slot actions for pick 2"]',
                ) as HTMLSelectElement;
                select.value = iteration % 2 ? 'remove' : 'insert';
                select.dispatchEvent(new Event('change', { bubbles: true }));
              }
              await new Promise<void>((resolve) =>
                requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
              );
              return performance.now() - start;
            },
            { kind, iteration },
          );
        for (let iteration = 0; iteration < 20; iteration++) {
          samples.tabs_ms.push(await paint('tabs', iteration));
          await expect(
            page.getByRole('tab', {
              name: iteration % 2 ? 'Draft history' : 'The field',
              exact: true,
            }),
          ).toHaveAttribute('aria-selected', 'true');
          await expect(page.getByRole('tabpanel')).toHaveCount(1);
        }
        const after_tabs = await metrics();
        for (let iteration = 0; iteration < 20; iteration++) {
          samples.navigation_ms.push(await paint('navigation', iteration));
          await expect(
            page.getByRole('combobox', { name: 'Draft history round', exact: true }),
          ).toHaveValue(iteration % 2 ? '1' : '2');
        }
        await page
          .getByRole('combobox', { name: 'Draft history round', exact: true })
          .selectOption('4');
        await page
          .getByRole('button', { name: `Add player at pick ${teams * 3 + 1}`, exact: true })
          .click();
        for (let iteration = 0; iteration < 20; iteration++)
          samples.filter_ms.push(await paint('filter', iteration));
        expect(
          await page
            .getByRole('dialog')
            .getByRole('button', { name: /^Select / })
            .count(),
        ).toBeLessThanOrEqual(60);
        await page.getByRole('button', { name: 'Close player picker', exact: true }).click();
        await page
          .getByRole('combobox', { name: 'Draft history round', exact: true })
          .selectOption('1');
        for (let iteration = 0; iteration < 20; iteration++) {
          samples.edit_ms.push(await paint('edit', iteration));
          await expect(page.locator('.app-header')).toContainText('All changes saved');
          expect(h.snapshot.draft.some((pick) => pick.pick === 2)).toBe(iteration % 2 === 1);
        }
        const after = await metrics();
        const percentile = (values: number[], percentile: number) =>
          values.toSorted((a, b) => a - b)[
            Math.min(values.length - 1, Math.floor(values.length * percentile))
          ];
        const result = {
          teams,
          players: count,
          history_picks: teams * 3,
          readiness_ms,
          tabs_p50_ms: percentile(samples.tabs_ms, 0.5),
          tabs_p95_ms: percentile(samples.tabs_ms, 0.95),
          navigation_p50_ms: percentile(samples.navigation_ms, 0.5),
          navigation_p95_ms: percentile(samples.navigation_ms, 0.95),
          filter_p50_ms: percentile(samples.filter_ms, 0.5),
          filter_p95_ms: percentile(samples.filter_ms, 0.95),
          edit_p50_ms: percentile(samples.edit_ms, 0.5),
          edit_p95_ms: percentile(samples.edit_ms, 0.95),
          before,
          after_tabs,
          after,
          mounted_history_slots: await page.locator('.history-slot').count(),
          raw: samples,
        };
        results.push(result);
        console.log(JSON.stringify(result));
        expect(result.mounted_history_slots).toBe(teams);
        expect(result.tabs_p95_ms).toBeLessThan(100);
        expect(result.navigation_p95_ms).toBeLessThan(100);
        expect(result.filter_p95_ms).toBeLessThan(100);
        expect(result.edit_p95_ms).toBeLessThan(100);
      } finally {
        await page.close();
      }
    }
  await mkdir('benchmarks', { recursive: true });
  await writeFile(
    'benchmarks/draft-sidebar.json',
    JSON.stringify(
      {
        timestamp: new Date().toISOString(),
        command:
          'FFF_REPAIR_BENCHMARK=1 bunx playwright test --config tests/repair.config.ts draft-repair-performance',
        browser: browser.version(),
        platform: process.platform,
        architecture: process.arch,
        cpu: cpus()[0]?.model,
        cpu_count: cpus().length,
        system_memory_bytes: totalmem(),
        os_release: release(),
        viewport: { width: 1512, height: 982 },
        fixture:
          'Deterministic synthetic players and three draft rounds; mocked API; production build on isolated port5194',
        method:
          '20 sequential dispatch-to-two-requestAnimationFrame samples for sidebar tab switches, round navigation, local fuzzy picker filtering, and alternating slot insert/delete. Edit samples include optimistic rendering; mocked acknowledgement is awaited before the next sample.',
        memory:
          'CDP JSHeapUsedSize snapshots before interactions, after 20 tab switches, and after all interactions; not peak heap, process RSS, or forced-GC retained memory.',
        results,
      },
      null,
      2,
    ),
  );
});
