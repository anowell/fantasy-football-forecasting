import { defineConfig } from '@playwright/test';
export default defineConfig({
  testDir: './tests',
  fullyParallel: true,
  use: {
    baseURL: 'http://127.0.0.1:5173',
    viewport: { width: 1512, height: 982 },
    trace: 'retain-on-failure',
  },
  webServer: {
    command: process.env.FFF_BENCHMARK
      ? 'bun run build && bun run preview --port 5173'
      : 'bun run dev',
    url: 'http://127.0.0.1:5173',
    reuseExistingServer: !process.env.CI && !process.env.FFF_BENCHMARK,
  },
  reporter: 'list',
});
