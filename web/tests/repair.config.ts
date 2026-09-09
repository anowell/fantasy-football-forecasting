import { defineConfig } from '@playwright/test';

const port = 5194;
const benchmark = !!process.env.FFF_REPAIR_BENCHMARK;
export default defineConfig({
  testDir: '.',
  testMatch: [
    'flows.spec.ts',
    'draft-repair.spec.ts',
    'sources.spec.ts',
    'vbd.spec.ts',
    'draft-repair-performance.spec.ts',
  ],
  fullyParallel: false,
  workers: 1,
  use: {
    baseURL: `http://127.0.0.1:${port}`,
    viewport: { width: 1512, height: 982 },
    trace: 'retain-on-failure',
  },
  webServer: {
    command: benchmark
      ? `bun run build && bun run preview --port ${port} --strictPort`
      : `bun run dev --port ${port} --strictPort`,
    url: `http://127.0.0.1:${port}`,
    reuseExistingServer: false,
  },
  reporter: 'list',
});
