// Run with Node.js and drive9@0.5.0 in a disposable Drive9 workspace.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { Client, isMergeConflict, isTransactionOutcomeUnknown } from "drive9";

function testClient() {
  const args = process.argv.slice(2);
  const { DRIVE9_SERVER, DRIVE9_BASE, DRIVE9_API_KEY, DRIVE9_CONFIG } = process.env;
  if (args.length === 1 && args[0] === "--use-current-context") {
    if ([DRIVE9_SERVER, DRIVE9_BASE, DRIVE9_API_KEY, DRIVE9_CONFIG].some(v => v?.trim())) {
      throw new Error("Unset DRIVE9_SERVER, DRIVE9_BASE, DRIVE9_API_KEY and DRIVE9_CONFIG before using the current context.");
    }
    const client = Client.defaultClient();
    if (!client.apiKey) throw new Error("Select a disposable workspace with the Drive9 CLI first.");
    return client;
  }
  if (args.length) throw new Error("Usage: node transaction.mjs [--use-current-context]");
  if (!DRIVE9_SERVER?.trim() || !DRIVE9_API_KEY?.trim()) {
    throw new Error("Set DRIVE9_SERVER and DRIVE9_API_KEY for a test workspace or pass --use-current-context.");
  }
  return new Client(DRIVE9_SERVER.trim(), DRIVE9_API_KEY.trim());
}

const main = testClient();
const dir = `/release-${randomUUID()}/`;
const manifest = `${dir}manifest.txt`;
const notes = `${dir}notes.txt`;
const options = { baseRootPath: dir };
const bytes = value => new TextEncoder().encode(value);
const read = async path => new TextDecoder().decode(await main.read(path));

async function check(event, expected) {
  const actual = [await read(manifest), await read(notes)];
  assert.deepEqual(actual, expected);
  console.log(event.padEnd(20), actual[0].padEnd(12), actual[1]);
}

async function run() {
  console.log("Demo directory", dir);
  await main.mkdir(dir);
  await main.write(manifest, bytes("v1"));
  await main.write(notes, bytes("v1"));
  console.log("Event                Manifest     Notes");
  await check("Start", ["v1", "v1"]);

  // The generator fails after its first write.
  const failure = new Error("notes generator failed");
  try {
    await main.transaction(async tx => {
      await tx.write(manifest, bytes("v2"));
      throw failure;
    }, options);
    assert.fail("Expected the callback error");
  } catch (error) {
    if (error !== failure) throw error;
  }
  await check("Callback threw", ["v1", "v1"]);

  // Pause between staging both files and publishing them.
  await main.transaction(async tx => {
    await tx.write(manifest, bytes("v2"));
    await tx.write(notes, bytes("v2"));
    await check("Before merge", ["v1", "v1"]);
  }, options);
  await check("After merge", ["v2", "v2"]);

  // A second writer puts the release on hold. Only the manifest conflicts.
  try {
    await main.transaction(async tx => {
      await tx.write(notes, bytes("v3"));
      await tx.write(manifest, bytes("v3"));
      await main.write(manifest, bytes("v2-hold"));
    }, options);
    assert.fail("Expected a merge conflict");
  } catch (error) {
    if (!isMergeConflict(error)) throw error;
  }
  await check("Merge conflict", ["v2-hold", "v2"]);

  await main.deleteFile(notes);
  await main.deleteFile(manifest);
  await main.deleteDir(dir);
}

run().catch(error => {
  if (isTransactionOutcomeUnknown(error)) {
    console.error("Check the files and layer before retrying.", error.layerId);
  } else {
    console.error(error.name, error.message);
  }
  process.exitCode = 1;
});
