import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import test from "node:test";
import { fileURLToPath } from "node:url";
import ts from "typescript";

const require = createRequire(import.meta.url);

test("exec examples compile against the built SDK with exact optional properties", () => {
  function example(path, heading) {
    const section = readFileSync(new URL(path, import.meta.url), "utf8").split(heading)[1];
    return section.split("```typescript\n")[1].split("```")[0];
  }
  const source = [
    example("../README.md", "### Remote exec"),
    example("../../../docs/guides/runtime-exec.md", "## TypeScript SDK"),
    'await client.exec({ command: "true", sandbox: undefined, workspace: { deps_fs_id: undefined } });',
  ].join("\n");
  const file = fileURLToPath(new URL("exec-examples.mts", import.meta.url));
  const options = {
    strict: true, exactOptionalPropertyTypes: true, noEmit: true, skipLibCheck: true,
    module: ts.ModuleKind.NodeNext, target: ts.ScriptTarget.ES2022, types: ["node"],
  };
  const host = ts.createCompilerHost(options);
  const getSourceFile = host.getSourceFile;
  host.getSourceFile = (path, ...args) => path === file
    ? ts.createSourceFile(file, source, options.target)
    : getSourceFile(path, ...args);
  const diagnostics = ts.getPreEmitDiagnostics(ts.createProgram([file], options, host));
  assert.equal(diagnostics.length, 0, ts.formatDiagnostics(diagnostics, host));
});

// Exercise the published entry points together. Unit tests importing src cannot
// catch duplicated error classes when the SDK and adapter are bundled separately.
for (const format of ["import", "require"]) {
  test(`built ${format} SDK and adapter share error handling`, async (t) => {
    const sdk = format === "import" ? await import("drive9") : require("drive9");
    const { Drive9Fs } = format === "import" ? await import("drive9/just-bash") : require("drive9/just-bash");
    const { Drive9UnkernelFs } = format === "import" ? await import("drive9/unkernel") : require("drive9/unkernel");
    const server = createServer((req, res) => {
      const path = new URL(req.url, "http://localhost").pathname;
      if (path === "/v1/fs/missing") res.statusCode = 404;
      else if (path === "/v1/fs/denied") res.statusCode = 403;
      else if (req.method === "HEAD") {
        res.setHeader("X-Dat9-IsDir", String(path === "/v1/fs/"));
        res.setHeader("X-Dat9-Revision", "1");
        res.setHeader("Content-Length", "0");
      } else if (req.method === "DELETE") res.statusCode = 404;
      else {
        res.statusCode = 409;
        res.setHeader("Content-Type", "application/json");
        res.end(JSON.stringify({ error: "revision mismatch", server_revision: 2 }));
        return;
      }
      res.end();
    });
    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    t.after(() => new Promise((resolve, reject) => {
      server.close((error) => error ? reject(error) : resolve());
      server.closeAllConnections();
    }));
    const client = new sdk.Client(`http://127.0.0.1:${server.address().port}`, "test-key");
    assert.equal(typeof client.transaction, "function");
    assert.equal(typeof client.createLayer, "function");
    assert.equal(typeof client.mergeLayer, "function");
    const fs = new Drive9Fs(client);
    assert.equal(await fs.exists("/missing"), false);
    await assert.rejects(fs.readFile("/denied"), { code: "EACCES" });
    await assert.rejects(fs.appendFile("/conflict", "new"), { code: "EAGAIN" });
    await fs.rm("/concurrently-removed", { force: true });
    const ufs = new Drive9UnkernelFs(client);
    await assert.rejects(ufs.getattr("/missing"), { code: "ENOENT" });
    await assert.rejects(ufs.open("/denied", { read: true, write: false, truncate: false, append: false }), { code: "EACCES" });
  });
}
