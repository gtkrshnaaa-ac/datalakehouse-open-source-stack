import { createHash } from "node:crypto";
import { mkdir, readFile, readdir, stat, writeFile } from "node:fs/promises";
import path from "node:path";

const EVIDENCE_DIR = process.env.EVIDENCE_DIR ?? "/workspace/docs/evidence";
const SCREENSHOT_DIR = process.env.SCREENSHOT_DIR ?? path.join(EVIDENCE_DIR, "screenshots");
const WIDTH = 1920;
const HEIGHT = 1080;
const MIN_BYTES = 20_000;

const descriptions = new Map([
  ["01-seaweedfs-warehouse-buckets.jpg", "SeaweedFS Filer UI showing warehouse bucket namespaces bronze, gold, sandbox, and silver."],
  ["02-seaweedfs-iceberg-metadata.jpg", "SeaweedFS Filer UI showing physical Iceberg metadata files for the gold daily category revenue table."],
  ["03-nessie-tables.jpg", "Nessie UI showing catalog namespaces and tables on the main branch."],
  ["04-nessie-commit-history.jpg", "Nessie UI commit history showing branch merge and table commits."],
  ["05-dagster-asset-lineage.jpg", "Dagster global asset lineage showing landing, bronze, silver, gold, and audit asset groups."],
  ["06-dagster-run-details.jpg", "Dagster run details for the latest successful materialization run."],
  ["07-trino-silver-query.jpg", "Trino Web UI query details for silver layer row counts."],
  ["08-trino-gold-revenue.jpg", "Trino Web UI query details for gold daily category revenue."],
  ["09-trino-iceberg-files.jpg", "Trino Web UI query details for Iceberg $files metadata."],
  ["10-trino-branch-merge.jpg", "Trino Web UI query details for the merged branch demo table."],
]);

function jpegSize(buffer) {
  if (buffer.length < 4 || buffer[0] !== 0xff || buffer[1] !== 0xd8) return null;
  let offset = 2;
  while (offset + 9 < buffer.length) {
    if (buffer[offset] !== 0xff) {
      offset += 1;
      continue;
    }
    const marker = buffer[offset + 1];
    if (marker === 0xd8 || marker === 0xd9) {
      offset += 2;
      continue;
    }
    const segmentLength = buffer.readUInt16BE(offset + 2);
    const isStartOfFrame =
      (marker >= 0xc0 && marker <= 0xc3) ||
      (marker >= 0xc5 && marker <= 0xc7) ||
      (marker >= 0xc9 && marker <= 0xcb) ||
      (marker >= 0xcd && marker <= 0xcf);
    if (isStartOfFrame) {
      return { height: buffer.readUInt16BE(offset + 5), width: buffer.readUInt16BE(offset + 7) };
    }
    if (segmentLength < 2) return null;
    offset += 2 + segmentLength;
  }
  return null;
}

async function main() {
  await mkdir(SCREENSHOT_DIR, { recursive: true });
  const available = new Set(await readdir(SCREENSHOT_DIR));
  const entries = [];
  const failures = [];

  for (const [fileName, description] of descriptions) {
    if (!available.has(fileName)) {
      failures.push(`${fileName}: missing`);
      continue;
    }
    const filePath = path.join(SCREENSHOT_DIR, fileName);
    const [buffer, fileStat] = await Promise.all([readFile(filePath), stat(filePath)]);
    const dimensions = jpegSize(buffer);
    if (fileStat.size < MIN_BYTES) failures.push(`${fileName}: ${fileStat.size} bytes is below ${MIN_BYTES}`);
    if (!dimensions) {
      failures.push(`${fileName}: not a readable JPEG`);
    } else if (dimensions.width !== WIDTH || dimensions.height !== HEIGHT) {
      failures.push(`${fileName}: ${dimensions.width}x${dimensions.height} does not match ${WIDTH}x${HEIGHT}`);
    }
    entries.push({
      file: fileName,
      description,
      width: dimensions?.width ?? null,
      height: dimensions?.height ?? null,
      bytes: fileStat.size,
      captured_at: fileStat.mtime.toISOString(),
      sha256: createHash("sha256").update(buffer).digest("hex"),
    });
  }

  const unexpected = [...available].filter(
    (fileName) => /\.(jpg|jpeg|png)$/i.test(fileName) && !descriptions.has(fileName),
  );
  if (unexpected.length > 0) failures.push(`unexpected screenshots: ${unexpected.join(", ")}`);

  const manifest = {
    generated_at: new Date().toISOString(),
    viewport: { width: WIDTH, height: HEIGHT },
    format: "JPEG quality 80",
    capture_tool: "Playwright-core 1.65.2 with Chromium in Docker",
    summary: { expected: descriptions.size, present: entries.length, failed: failures.length },
    screenshots: entries,
  };
  await writeFile(path.join(SCREENSHOT_DIR, "manifest.json"), `${JSON.stringify(manifest, null, 2)}\n`, "utf8");

  const lines = [
    "# Visual Evidence",
    "",
    `Generated at: ${manifest.generated_at}`,
    "",
    `All screenshots were captured with ${manifest.capture_tool} at ${WIDTH}x${HEIGHT} and stored as ${manifest.format}.`,
    "",
    `Present: ${entries.length} of ${descriptions.size}. Failures: ${failures.length}.`,
    "",
  ];
  for (const entry of entries) {
    lines.push(
      `## ${entry.file}`,
      "",
      entry.description,
      "",
      `Dimensions: ${entry.width}x${entry.height}. Size: ${entry.bytes} bytes. SHA-256: \`${entry.sha256}\`.`,
      "",
      `![${entry.file}](screenshots/${entry.file})`,
      "",
    );
  }
  await writeFile(path.join(EVIDENCE_DIR, "screenshots.md"), lines.join("\n"), "utf8");
  console.log(`screenshots: ${entries.length}/${descriptions.size} valid`);
  for (const entry of entries) console.log(`  ${entry.file}: ${entry.width}x${entry.height}, ${entry.bytes} bytes`);
  if (failures.length > 0) {
    for (const failure of failures) console.error(`FAIL ${failure}`);
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error.stack ?? error.message);
  process.exitCode = 1;
});
