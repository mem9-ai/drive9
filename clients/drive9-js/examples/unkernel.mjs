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
await client.mkdir(root);
const distro = await fetchDistro("alpine");

async function boot(label, script, on = client) {
  const t = Date.now();
  const vm = await createKernel({ distro, mounts: { "/mnt/tidb": new Drive9UnkernelFs(on, { root }) } });
  const { stdout, stderr, exitCode } = await vm.exec("sh", ["-c", script], { user: "root" });
  console.log(`--- ${label} (exit ${exitCode}, ${((Date.now() - t) / 1000).toFixed(1)} s)\n${stdout}${stderr}`);
  await vm.exec("poweroff", [], { user: "root" }).catch(() => {});
  await vm.exited;
}

await boot("VM 1 writes", `
  cd /mnt/tidb && uname -sr > kernel.txt && date -u > booted.txt
  mkdir -p notes && printf 'hello from %s\\n' "$(cat /etc/alpine-release)" > notes/hello.txt
  echo line2 >> notes/hello.txt && ln -s notes/hello.txt latest && cp kernel.txt kernel.bak && mv kernel.bak notes/
  seq 1 50000 > numbers.txt && sha256sum numbers.txt && ls -lR .`);
await boot("VM 2 reads", `
  cd /mnt/tidb && cat latest && cat kernel.txt && sha256sum numbers.txt && tail -1 numbers.txt && rm notes/kernel.bak && ls -l notes`);
const layer = await client.createLayer({ base_root_path: root + "/", name: "unkernel-demo" });
const onLayer = client.withView({ layerId: layer.layer_id, fence: layer.fence });
await boot(`VM 3 on layer ${layer.layer_id}`, `
  cd /mnt/tidb && echo "edited on a layer" > notes/hello.txt && echo draft > draft.txt && rm numbers.txt && ls`, onLayer);
await boot("VM 4 on the base: unchanged", `cd /mnt/tidb && cat notes/hello.txt && ls`);
await client.mergeLayer(layer.layer_id);
await boot("VM 5 on the base after the merge", `cd /mnt/tidb && cat notes/hello.txt && ls`);
console.log("files left by the VMs:", (await client.list(root + "/")).map((f) => f.name).join(", "));
if (process.argv.includes("--cleanup")) await client.removeAll(root + "/");
