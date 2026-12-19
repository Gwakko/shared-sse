import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: 'e2e',
  fullyParallel: false,
  workers: 1,
  retries: 0,
  timeout: 30_000,
  use: { baseURL: 'http://localhost:3101' },
  // E2E_BROWSER=firefox|webkit|chromium (default chromium); E2E_CHANNEL=chrome uses an installed Chrome.
  projects: [
    {
      name: process.env.E2E_BROWSER || 'chromium',
      use: { browserName: (process.env.E2E_BROWSER as 'chromium' | 'firefox' | 'webkit') || 'chromium', channel: process.env.E2E_CHANNEL || undefined },
    },
  ],
  webServer: [
    {
      command: 'node examples/node/server.mjs',
      url: 'http://localhost:3100/health',
      reuseExistingServer: false,
      env: { PORT: '3100', ALLOWED_ORIGIN: 'http://localhost:3101', KEEPALIVE_MS: '500', TICK_MS: '0', BUFFER_SIZE: '50' },
    },
    { command: 'node e2e/static.mjs', url: 'http://localhost:3101/', reuseExistingServer: false, env: { PORT: '3101' } },
  ],
});
