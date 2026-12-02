import assert from 'node:assert/strict';
import { chromium } from 'playwright-core';

const { BRIDGE_CHROME, BRIDGE_PORT, BRIDGE_READER_TOKEN } = process.env;
const browser = await chromium.launch({ executablePath: BRIDGE_CHROME });
try {
  const page = await browser.newPage();
  const external = [];
  const errors = [];
  const origin = 'http://127.0.0.1:' + BRIDGE_PORT;
  page.on('request', request => {
    if (new URL(request.url()).origin !== origin) external.push(request.url());
  });
  page.on('pageerror', error => errors.push(error.message));
  await page.goto(origin);
  await page.getByLabel('Access token').fill(BRIDGE_READER_TOKEN);
  await page.getByRole('cell', { name: 'completed', exact: true }).waitFor({ timeout: 8000 });
  await page.locator('tbody button').first().click();
  await page.getByText(/delivery_attempt/).first().waitFor({ timeout: 8000 });
  assert.deepEqual(external, []);
  assert.deepEqual(errors, []);
  console.log('Dashboard displayed a completed workflow and its audit, with no external requests.');
} finally {
  await browser.close();
}
