// Playwright configuration for the rsmad UI (docs/spec/07-ui.md §5).
// Run inside the dev image: ./dev e2e
import { defineConfig, devices } from '@playwright/test';

const port = 4646;

export default defineConfig({
  testDir: './tests',
  fullyParallel: false,
  forbidOnly: !!process.env.CI,
  retries: 0,
  workers: 1,
  reporter: [['list'], ['html', { open: 'never', outputFolder: 'playwright-report' }]],
  use: {
    baseURL: `http://127.0.0.1:${port}`,
    trace: 'retain-on-failure',
  },
  projects: [
    { name: 'chromium', use: { ...devices['Desktop Chrome'] } },
    { name: 'firefox', use: { ...devices['Desktop Firefox'] } },
    { name: 'webkit', use: { ...devices['Desktop Safari'] } },
  ],
  webServer: {
    command: `cargo run -q -p rsmad-ui --example spike -- 127.0.0.1:${port}`,
    cwd: '..',
    url: `http://127.0.0.1:${port}/ui/spike`,
    reuseExistingServer: false,
    timeout: 600_000,
    stdout: 'ignore',
    stderr: 'pipe',
  },
});
