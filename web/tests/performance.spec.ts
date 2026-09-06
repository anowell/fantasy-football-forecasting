import { test, expect } from '@playwright/test';
import { writeFile, mkdir } from 'node:fs/promises';
import { cpus, totalmem, release } from 'node:os';
import { fixture, mock, players } from './fixture';
for (const teams of [4, 8, 14])
  for (const count of [500, 2000])
    test(`@benchmark ${teams} teams ${count} players`, async ({ page, browser }) => {
      test.skip(
        !process.env.FFF_BENCHMARK,
        'Run bun run benchmark for reproducible performance measurements.',
      );
      const snapshot = fixture();
      snapshot.config.teams = Array.from({ length: teams }, (_, i) => ({
        id: `t${i}`,
        name: `Team ${i + 1}`,
      }));
      snapshot.config.my_team = 't0';
      snapshot.config.draft_order = snapshot.config.teams.map((t) => t.id);
      snapshot.config.bench_slots = 100;
      snapshot.players = Object.fromEntries(
        Array.from({ length: count }, (_, i) => {
          const p = {
            ...players[i % players.length],
            id: `p${i}`,
            name: `Player ${i} ${players[i % players.length].name}`,
          };
          return [p.id, p];
        }),
      );
      await mock(page, snapshot);
      const started = Date.now();
      await page.goto('/draft');
      await expect(page.locator('.assignments button:not(:disabled)').first()).toBeVisible();
      const readiness = Date.now() - started;
      const paint = async (kind: 'pick' | 'filter', iteration: number) =>
        page.evaluate(
          async ({ kind, iteration }) => {
            const start = performance.now();
            if (kind === 'pick')
              (
                document.querySelector('.assignments button:not(:disabled)') as HTMLButtonElement
              ).click();
            else {
              const input = document.querySelector(
                'input[aria-label="Search players"]',
              ) as HTMLInputElement;
              input.value = iteration % 2 ? 'allen' : '';
              input.dispatchEvent(new Event('input', { bubbles: true }));
            }
            await new Promise<void>((resolve) =>
              requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
            );
            return performance.now() - start;
          },
          { kind, iteration },
        );
      const picks: number[] = [],
        filters: number[] = [];
      for (let i = 0; i < 20; i++) {
        picks.push(await paint('pick', i));
        await expect(page.locator('.app-header')).toContainText('All changes saved');
        filters.push(await paint('filter', i));
      }
      const session = await page.context().newCDPSession(page);
      await session.send('Performance.enable');
      const { metrics } = await session.send('Performance.getMetrics');
      const counters = await session.send('Memory.getDOMCounters');
      const heap = metrics.find((m) => m.name === 'JSHeapUsedSize')?.value ?? 0;
      const percentile = (values: number[], p: number) =>
        values.toSorted((a, b) => a - b)[
          Math.min(values.length - 1, Math.floor(values.length * p))
        ];
      const result = {
        timestamp: new Date().toISOString(),
        browser: browser.version(),
        platform: process.platform,
        architecture: process.arch,
        cpu: cpus()[0]?.model,
        cpu_count: cpus().length,
        system_memory_bytes: totalmem(),
        os_release: release(),
        viewport: { width: 1512, height: 982 },
        sample_method:
          '20 sequential dispatch-to-two-requestAnimationFrame samples per action; network mocked; includes paint scheduling',
        teams,
        players: count,
        fixture:
          'generated player cycling four synthetic identities; mock HTTP service; production build',
        readiness_ms: readiness,
        pick_p50_ms: percentile(picks, 0.5),
        pick_p95_ms: percentile(picks, 0.95),
        filter_p50_ms: percentile(filters, 0.5),
        filter_p95_ms: percentile(filters, 0.95),
        js_heap_bytes: heap,
        dom_nodes: counters.nodes,
        mounted_rows: await page.locator('tbody tr').count(),
        raw: { picks_ms: picks, filters_ms: filters },
      };
      await mkdir('test-results/benchmarks', { recursive: true });
      await writeFile(
        `test-results/benchmarks/${teams}-${count}.json`,
        JSON.stringify(result, null, 2),
      );
      console.log(JSON.stringify(result));
      expect(result.mounted_rows).toBeLessThan(30);
      expect(result.pick_p95_ms).toBeLessThan(100);
      expect(result.filter_p95_ms).toBeLessThan(100);
    });
