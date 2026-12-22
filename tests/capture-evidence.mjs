import { mkdir } from "node:fs/promises";
import path from "node:path";
import { chromium } from "playwright-core";

const TRINO_URL = (process.env.TRINO_URL ?? "http://trino:8080").replace(/\/$/, "");
const DAGSTER_URL = (process.env.DAGSTER_URL ?? "http://dagster:3000").replace(/\/$/, "");
const NESSIE_URL = (process.env.NESSIE_URL ?? "http://nessie:19120").replace(/\/$/, "");
const SEAWEEDFS_URL = (process.env.SEAWEEDFS_URL ?? "http://seaweedfs:8888").replace(/\/$/, "");
const SCREENSHOT_DIR = process.env.SCREENSHOT_DIR ?? "/workspace/docs/evidence/screenshots";
const EXECUTABLE_PATH = process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH ?? "/usr/bin/chromium";

async function shot(page, fileName) {
  await page.screenshot({ path: path.join(SCREENSHOT_DIR, fileName), type: "jpeg", quality: 80, fullPage: false });
  console.log(`captured ${fileName}`);
}

async function runSql(sql) {
  let response = await (
    await fetch(`${TRINO_URL}/v1/statement`, {
      method: "POST",
      headers: {
        "X-Trino-User": "dlh15",
        "X-Trino-Source": "dlh15-ui-evidence",
        "X-Trino-Catalog": "lakehouse",
      },
      body: sql,
    })
  ).json();
  const queryId = response.id;
  while (true) {
    if (response.error) throw new Error(JSON.stringify(response.error));
    if (!response.nextUri) return queryId;
    response = await (
      await fetch(response.nextUri, { headers: { "X-Trino-User": "dlh15" } })
    ).json();
  }
}

async function trinoLogin(page) {
  await page.goto(`${TRINO_URL}/`, { waitUntil: "domcontentloaded", timeout: 30000 });
  await page.locator("input[type=text]").fill("dlh15");
  await page.getByRole("button", { name: "LOG IN" }).click();
  await page.waitForTimeout(2500);
}

async function captureTrinoQuery(page, sql, fileName) {
  const queryId = await runSql(sql);
  await page.goto(`${TRINO_URL}/ui/#/queries/${queryId}`, { waitUntil: "domcontentloaded", timeout: 30000 });
  await page.getByText(queryId).first().waitFor({ timeout: 20000 });
  await page.waitForTimeout(2500);
  await shot(page, fileName);
}

let activeBrowser = null;

async function main() {
  await mkdir(SCREENSHOT_DIR, { recursive: true });
  const browser = await chromium.launch({
    headless: true,
    executablePath: EXECUTABLE_PATH,
    args: ["--no-sandbox", "--disable-dev-shm-usage"],
  });
  activeBrowser = browser;
  const context = await browser.newContext({
    viewport: { width: 1920, height: 1080 },
    deviceScaleFactor: 1,
    colorScheme: "light",
    locale: "en-US",
  });
  context.setDefaultTimeout(30000);
  const page = await context.newPage();

  await page.goto(`${SEAWEEDFS_URL}/buckets/warehouse/`, { waitUntil: "domcontentloaded" });
  await page.getByText("bronze").first().waitFor();
  await shot(page, "01-seaweedfs-warehouse-buckets.jpg");

  await page.goto(`${SEAWEEDFS_URL}/buckets/warehouse/gold/`, { waitUntil: "domcontentloaded" });
  const tableLink = page.locator("a[href*='daily_category_revenue']").first();
  await tableLink.waitFor();
  await page.goto(new URL(await tableLink.getAttribute("href"), SEAWEEDFS_URL).toString(), { waitUntil: "domcontentloaded" });
  const metadataLink = page.locator("a[href$='/metadata/']").first();
  await metadataLink.waitFor();
  await page.goto(new URL(await metadataLink.getAttribute("href"), SEAWEEDFS_URL).toString(), { waitUntil: "domcontentloaded" });
  await page.getByText(".metadata.json").first().waitFor();
  await shot(page, "02-seaweedfs-iceberg-metadata.jpg");

  await page.goto(`${NESSIE_URL}/tree/main/`, { waitUntil: "domcontentloaded" });
  await page.getByText("Commit History").waitFor();
  await page.waitForTimeout(2000);
  await shot(page, "03-nessie-tables.jpg");

  await page.goto(`${NESSIE_URL}/commits/main/`, { waitUntil: "domcontentloaded" });
  await page.getByText("merge feature-price-correction into main").waitFor();
  await page.waitForTimeout(1500);
  await shot(page, "04-nessie-commit-history.jpg");

  await page.goto(`${DAGSTER_URL}/asset-groups`, { waitUntil: "domcontentloaded" });
  await page.getByText("Global asset lineage").waitFor();
  await page.waitForTimeout(5000);
  await shot(page, "05-dagster-asset-lineage.jpg");

  await page.goto(`${DAGSTER_URL}/runs`, { waitUntil: "domcontentloaded" });
  const runLink = page.locator("a[href^='/runs/']").first();
  await runLink.waitFor();
  await page.goto(`${DAGSTER_URL}${await runLink.getAttribute("href")}`, { waitUntil: "domcontentloaded" });
  await page.getByText("Success").first().waitFor();
  await page.waitForTimeout(3000);
  await shot(page, "06-dagster-run-details.jpg");

  await trinoLogin(page);
  await captureTrinoQuery(
    page,
    "SELECT 'customers' AS entity, count(*) AS rows FROM lakehouse.silver.customers " +
      "UNION ALL SELECT 'orders', count(*) FROM lakehouse.silver.orders " +
      "UNION ALL SELECT 'order_items', count(*) FROM lakehouse.silver.order_items " +
      "ORDER BY entity",
    "07-trino-silver-query.jpg",
  );
  await captureTrinoQuery(
    page,
    "SELECT category, sum(gross_revenue) AS revenue, sum(units_sold) AS units, sum(order_count) AS orders " +
      "FROM lakehouse.gold.daily_category_revenue GROUP BY category ORDER BY revenue DESC",
    "08-trino-gold-revenue.jpg",
  );
  await captureTrinoQuery(
    page,
    "SELECT file_path, record_count, file_size_in_bytes FROM lakehouse.gold.\"daily_category_revenue$files\" ORDER BY file_path",
    "09-trino-iceberg-files.jpg",
  );
  await captureTrinoQuery(
    page,
    "SELECT id, note FROM lakehouse.sandbox.branch_demo ORDER BY id",
    "10-trino-branch-merge.jpg",
  );

  await browser.close();
}

main().catch(async (error) => {
  console.error(error.stack ?? error.message);
  if (activeBrowser) await activeBrowser.close().catch(() => {});
  process.exitCode = 1;
});
