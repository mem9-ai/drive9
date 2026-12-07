// Linux in WebAssembly (unkernel) with a TiDB Cloud Filesystem directory mounted at /mnt/tidb.
// Two VMs boot one after the other: what the first writes, the second reads. Then a third VM
// works on a copy-on-write layer of the same directory: the base stays as it was until the
// layer is merged.
//   DRIVE9_SERVER=... DRIVE9_API_KEY=... node examples/unkernel.mjs [--cleanup]
// Needs Node 24+ and `npm install unkernel`. Creates /unkernel-demo-<time> on the filesystem.
import { createKernel, fetchDistro } from "unkernel";
import { Client } from "drive9";
import { Drive9UnkernelFs } from "drive9/unkernel";

const client = new Client(process.env.DRIVE9_SERVER, process.env.DRIVE9_API_KEY);
const root = `/unkernel-demo-${Date.now()}`;

async function boot(distro, label, script, on = client) {
  const t = Date.now();
  const vm = await createKernel({ distro, mounts: { "/mnt/tidb": new Drive9UnkernelFs(on, { root }) } });
  try {
    const { stdout, stderr, exitCode } = await vm.exec("sh", ["-c", script], { user: "root" });
    console.log(`--- ${label} (exit ${exitCode}, ${((Date.now() - t) / 1000).toFixed(1)} s)\n${stdout}${stderr}`);
    if (exitCode !== 0) throw new Error(`${label}: exit ${exitCode}`);
    return stdout;
  } finally {
    await shutdown(vm);
  }
}

/** Power the guest off (its file systems sync), or stop it if it does not go within 30 s. */
async function shutdown(vm) {
  // exec may fail as the guest goes down: only whether it exits counts.
  const poweroff = vm.exec("poweroff", [], { user: "root" }).catch((error) => error);
  let timer;
  const exited = await Promise.race([
    vm.exited.then(() => true),
    new Promise((resolve) => { timer = setTimeout(resolve, 30_000, false); }),
  ]);
  clearTimeout(timer);
  if (!exited) {
    await vm.stop();
    const error = await poweroff;
    throw new Error("the VM did not power off within 30 s; stopped it", { cause: error instanceof Error ? error : undefined });
  }
}

function check(ok, what) {
  if (!ok) throw new Error(`check failed: ${what}`);
  console.log(`ok: ${what}`);
}

const sha = (out) => /^([0-9a-f]{64})\s+numbers\.txt$/m.exec(out)?.[1];

await client.mkdir(root);
try {
  const distro = await fetchDistro("alpine");
  const wrote = await boot(distro, "VM 1 writes", `
    cd /mnt/tidb && uname -sr > kernel.txt && date -u > booted.txt
    mkdir -p notes && printf 'hello from %s\\n' "$(cat /etc/alpine-release)" > notes/hello.txt
    echo line2 >> notes/hello.txt && ln -s notes/hello.txt latest && cp kernel.txt kernel.bak && mv kernel.bak notes/
    seq 1 50000 > numbers.txt && sha256sum numbers.txt && ls -lR .`);
  const read = await boot(distro, "VM 2 reads", `
    cd /mnt/tidb && cat latest && cat kernel.txt && sha256sum numbers.txt && tail -1 numbers.txt && rm notes/kernel.bak && ls -l notes`);
  check(sha(wrote) && sha(wrote) === sha(read), "VM 2 reads numbers.txt with VM 1's sha256");
  check(/^50000$/m.test(read) && /line2/.test(read), "VM 2 sees VM 1's files");

  const layer = await client.createLayer({ base_root_path: root + "/", name: "unkernel-demo" });
  const onLayer = client.withView({ layerId: layer.layer_id, fence: layer.fence });
  await boot(distro, `VM 3 on layer ${layer.layer_id}`, `
    cd /mnt/tidb && echo "edited on a layer" > notes/hello.txt && echo draft > draft.txt && rm numbers.txt && ls`, onLayer);
  const before = await boot(distro, "VM 4 on the base: unchanged", `cd /mnt/tidb && cat notes/hello.txt && ls`);
  check(!before.includes("edited on a layer") && before.includes("numbers.txt") && !before.includes("draft.txt"),
    "the base is unchanged before the merge");
  await client.mergeLayer(layer.layer_id);
  const after = await boot(distro, "VM 5 on the base after the merge", `cd /mnt/tidb && cat notes/hello.txt && ls`);
  check(after.includes("edited on a layer") && !after.includes("numbers.txt") && after.includes("draft.txt"),
    "the base has the layer's changes after the merge");
  console.log("files left by the VMs:", (await client.list(root + "/")).map((f) => f.name).join(", "));
} finally {
  if (process.argv.includes("--cleanup")) await client.removeAll(root + "/");
}
