import { strict as assert } from "node:assert";
import { randomUUID } from "node:crypto";
import { pathToFileURL } from "node:url";
import { createBashTool } from "bash-tool";
import { Bash, InMemoryFs, MountableFs } from "just-bash";
import { Client } from "drive9";
import { Drive9Fs } from "drive9/just-bash";

/** Keep the client and credentials in trusted host code, outside the shell. */
export function createWorkspaceTools(client, root) {
  const fs = new MountableFs({ base: new InMemoryFs() });
  fs.mount("/workspace", new Drive9Fs(client, { root }));
  return createBashTool({
    sandbox: new Bash({ fs, cwd: "/workspace" }),
    destination: "/workspace",
  });
}

/** Exercise the AI SDK tools without a model call; change only a unique directory. */
export async function runExample(client, { cleanup = false } = {}) {
  const root = `/bash-tool-example-${randomUUID()}`;
  await client.mkdir(root);
  const options = { toolCallId: "drive9-example", messages: [] };
  try {
    const first = await createWorkspaceTools(client, root);
    await first.tools.writeFile.execute({ path: "notes.txt", content: "persistent notes\n" }, options);
    const result = await first.tools.bash.execute({ command: "cat notes.txt | grep persistent" }, options);
    assert.equal(result.exitCode, 0, result.stderr);
    assert.equal(result.stdout, "persistent notes\n");
    const scratch = await first.tools.bash.execute({ command: "printf scratch > /tmp/scratch.txt" }, options);
    assert.equal(scratch.exitCode, 0, scratch.stderr);

    // A new Bash and toolkit share remote files, not their in-memory /tmp.
    const fresh = await createWorkspaceTools(client, root);
    const persisted = await fresh.tools.readFile.execute({ path: "notes.txt" }, options);
    assert.equal(persisted.content, "persistent notes\n");
    const absent = await fresh.tools.bash.execute({ command: "test ! -e /tmp/scratch.txt" }, options);
    assert.equal(absent.exitCode, 0, "Scratch file survived a fresh runtime");
    return { root, stdout: result.stdout, persisted: persisted.content };
  } finally {
    if (cleanup) await client.removeAll(root);
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const client = Client.defaultClient();
    if (!client.apiKey) throw new Error("Run drive9 create, or set DRIVE9_SERVER and DRIVE9_API_KEY first.");
    const cleanup = process.argv.includes("--cleanup");
    const result = await runExample(client, { cleanup });
    process.stdout.write(result.stdout);
    process.stdout.write(`Fresh tool read: ${result.persisted}`);
    process.stdout.write(`Remote directory ${cleanup ? "removed" : "retained"}: ${result.root}\n`);
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
