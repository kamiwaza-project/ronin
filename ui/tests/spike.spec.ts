// End-to-end tests of the UI pattern spike (docs/spec/07-ui.md; ADR-0005).
// req: UI-001, UI-003, UI-004, UI-005, UI-006
import { test, expect, type Page } from '@playwright/test';
import AxeBuilder from '@axe-core/playwright';

/** Collects CSP violations and console errors for the lifetime of the page. */
async function watchForProblems(page: Page): Promise<string[]> {
  const problems: string[] = [];
  page.on('console', (msg) => {
    if (msg.type() === 'error') problems.push(`console: ${msg.text()}`);
  });
  page.on('pageerror', (err) => problems.push(`pageerror: ${err.message}`));
  await page.addInitScript(() => {
    document.addEventListener('securitypolicyviolation', (e) => {
      console.error(`CSP violation: ${e.violatedDirective} ${e.blockedURI}`);
    });
  });
  return problems;
}

/** A unique item name per test run, so tests do not depend on order. */
function unique(prefix: string): string {
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 6)}`;
}

test('page loads with htmx active and no CSP violations or errors', async ({ page }) => {
  const problems = await watchForProblems(page);
  await page.goto('/ui/spike');
  await expect(page.getByRole('heading', { name: 'Items' })).toBeVisible();
  // htmx processed the page: the CSP extension accepted the nonce-stamped elements.
  await expect.poll(() => page.evaluate(() => typeof (window as any).htmx)).toBe('object');
  await page.waitForTimeout(500);
  expect(problems).toEqual([]);
});

for (const theme of ['light', 'dark'] as const) {
  test(`no accessibility violations in ${theme} theme`, async ({ page, context }) => {
    if (theme === 'dark') {
      await context.addCookies([{ name: 'ronin_theme', value: 'dark', url: 'http://127.0.0.1:4646/ui' }]);
    }
    await page.goto('/ui/spike');
    await expect(page.locator('html')).toHaveAttribute('data-bs-theme', theme);
    const results = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa']).analyze();
    expect(results.violations.map((v) => `${v.id}: ${v.nodes.map((n) => n.target).join(', ')}`)).toEqual([]);
  });
}

test('adding an item updates the list in place without navigation', async ({ page }) => {
  const problems = await watchForProblems(page);
  await page.goto('/ui/spike');
  // A marker that would be lost on a full page load.
  await page.evaluate(() => ((window as any).__marker = 'still-here'));

  const name = unique('web');
  await page.getByLabel('Item name').fill(name);
  await page.getByRole('button', { name: 'Add' }).click();

  await expect(page.getByRole('listitem').filter({ hasText: name })).toBeVisible();
  await expect(page.getByLabel('Item name')).toHaveValue('');
  expect(await page.evaluate(() => (window as any).__marker)).toBe('still-here');
  expect(problems).toEqual([]);
});

test('validation errors are shown accessibly', async ({ page }) => {
  await page.goto('/ui/spike');
  await page.getByLabel('Item name').fill('   ');
  await page.getByRole('button', { name: 'Add' }).click();
  const input = page.getByLabel('Item name');
  await expect(input).toHaveAttribute('aria-invalid', 'true');
  await expect(page.locator('#item-error')).toHaveText('Enter a name.');
});

test('other browsers see new items live over SSE', async ({ browser }) => {
  const watcher = await browser.newPage();
  const problems = await watchForProblems(watcher);
  await watcher.goto('/ui/spike');
  await watcher.waitForTimeout(500); // let the SSE connection open

  const writer = await browser.newPage();
  await writer.goto('/ui/spike');
  const name = unique('live');
  await writer.getByLabel('Item name').fill(name);
  await writer.getByRole('button', { name: 'Add' }).click();

  await expect(watcher.getByRole('listitem').filter({ hasText: name })).toBeVisible({ timeout: 5000 });
  expect(problems).toEqual([]);
  await watcher.close();
  await writer.close();
});

test('refresh button fetches the list fragment', async ({ page }) => {
  await page.goto('/ui/spike');
  const response = page.waitForResponse((r) => r.url().endsWith('/ui/spike') && r.request().headers()['hx-request-type'] === 'partial');
  await page.getByRole('button', { name: 'Refresh' }).click();
  expect((await response).status()).toBe(200);
  await expect(page.getByRole('heading', { name: 'Items' })).toBeVisible();
});

test('theme toggle switches to dark and back', async ({ page }) => {
  await page.goto('/ui/spike');
  await page.getByRole('button', { name: 'Switch to dark theme' }).click();
  await expect(page.locator('html')).toHaveAttribute('data-bs-theme', 'dark');
  await page.getByRole('button', { name: 'Switch to light theme' }).click();
  await expect(page.locator('html')).toHaveAttribute('data-bs-theme', 'light');
});

test.describe('without JavaScript', () => {
  test.use({ javaScriptEnabled: false });

  test('the form still adds items', async ({ page }) => {
    await page.goto('/ui/spike');
    const name = unique('nojs');
    await page.getByLabel('Item name').fill(name);
    await page.getByRole('button', { name: 'Add' }).click();
    await expect(page).toHaveURL(/\/ui\/spike$/);
    await expect(page.getByRole('listitem').filter({ hasText: name })).toBeVisible();
  });
});
