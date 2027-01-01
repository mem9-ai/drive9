// Run the smoke tests outside the source tree so Node must resolve the
// published files. An SDK self-import can pass even if the tarball is broken.
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const dir = mkdtempSync(join(tmpdir(), "drive9-consumer-"));
const npm = process.env.npm_execpath;
try {
  execFileSync(process.execPath, [npm, "pack", "--silent", "--pack-destination", dir], {
    stdio: "inherit",
  });
  const [archive] = readdirSync(dir);
  writeFileSync(join(dir, "package.json"), JSON.stringify({ private: true }));
  execFileSync(process.execPath, [
    npm, "install", "--offline", "--ignore-scripts", "--no-audit", "--no-fund", "./" + archive,
  ], { cwd: dir, stdio: "inherit" });
  copyFileSync(new URL("./package-smoke.mjs", import.meta.url), join(dir, "package-smoke.mjs"));
  execFileSync(process.execPath, ["--test", "package-smoke.mjs"], { cwd: dir, stdio: "inherit" });
} finally {
  rmSync(dir, { recursive: true, force: true });
}
