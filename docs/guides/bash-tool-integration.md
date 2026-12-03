# Persistent workspaces for bash-tool and AI SDK

Use Drive9's existing Just Bash filesystem adapter with `bash-tool`. File tools
read and write a remote directory over HTTP. A new tool instance can reconnect
to those files, while `/tmp` stays in memory for each runtime.

This uses Just Bash's supported commands. It does not provide arbitrary native
program execution, preserve processes, or make a shell script transactional.

## Run the example

Use Node.js 20.19 or later. Install the Drive9 CLI using the instructions on
[drive9.ai](https://drive9.ai/), or use an existing installation. No FUSE mount,
local Drive9 server, or model API key is needed for this example.

If you do not have a workspace yet, run:

```bash
drive9 create
```

This creates a workspace on the default Drive9 service and saves credentials
in `~/.drive9/config`. Skip this step if you already have the context you want.
The SDK reads that configuration in trusted host code. Keep credentials out of
prompts, source control, and the guest filesystem.

From a checkout of this repository, run:

```bash
cd clients/drive9-js
npm install
npm run example:bash-tool -- --cleanup
```

The example calls the actual `writeFile`, `bash`, and `readFile` AI SDK tools
directly, without a model call. It creates a unique remote directory, writes a
file, creates a fresh Bash/tool instance, reads the file back, and checks that
a scratch file did not survive. Expected output includes:

```text
persistent notes
Fresh tool read: persistent notes
Remote directory removed: /bash-tool-example-...
```

Omit `--cleanup` to keep that directory. Cleanup removes only the unique
example directory, including when a tool fails.

The example is tested with `drive9` 0.4.0, Just Bash 3.6.0, and `bash-tool`
1.3.19. `bash-tool` is a development dependency for this example. Importing the
Drive9 SDK does not add it to an application's runtime dependencies.

## Connect the tools to an agent

In your application, install the public packages:

```bash
npm install drive9@0.4.0 just-bash@3.6.0 bash-tool@1.3.19 ai
```

Create the remote directory in advance. Construct the adapter in trusted host
code before running any shell commands:

```typescript
import { createBashTool } from "bash-tool";
import { Bash, InMemoryFs, MountableFs } from "just-bash";
import { Client } from "drive9";
import { Drive9Fs } from "drive9/just-bash";

const client = Client.defaultClient();
const fs = new MountableFs({ base: new InMemoryFs() });
fs.mount("/workspace", new Drive9Fs(client, { root: "/agent-work" }));
const { tools } = await createBashTool({
  sandbox: new Bash({ fs, cwd: "/workspace" }),
  destination: "/workspace",
});
```

Pass `tools` to your existing AI SDK agent or `generateText` call. Model selection
and model-provider credentials stay in your application. See
[bash-tool's AI SDK example](https://github.com/vercel-labs/bash-tool#usage).

For production, construct `Client` with a server-issued token scoped to the
remote directory and required operations. Keep it in host code, not in the
shell environment or mounted files. Client-side path routing does not replace
server authorization. A trusted provisioning step may need to create the
directory before handing its scoped token to a worker.

## Use a managed TiDB Cloud Filesystem

The default service used by `drive9 create` and TiDB Cloud Filesystem are
different services. Creating a managed filesystem does not move source files
or convert a source token.

1. Create or select a filesystem using the
   [TiDB Cloud Filesystem documentation](https://docs.pingcap.com/tidbcloud-filesystem/).
2. Use that filesystem's region endpoint and filesystem token. Cloud API keys
   and credentials saved by `ti` are not filesystem data-access tokens.
3. Set `DRIVE9_SERVER` and `DRIVE9_API_KEY` in the trusted host environment, or
   pass the endpoint and token to `Client`. Environment settings override the
   SDK's local context configuration.
4. Copy the project files you need to the target, verify their contents and
   access permissions, and rerun the example against the target.

For example, the `aws-us-east-1` endpoint is
`https://aws-us-east-1.drive9.ai`. The default SDK endpoint
`https://api.drive9.ai` does not accept that filesystem's token. Check the
[official endpoint table](https://docs.pingcap.com/tidbcloud-filesystem/filesystem-sdks/)
and the service's current limits and billing before production use.

## Limits and validation

All [Drive9Fs limits](just-bash-integration.md#behavior-and-limits) still apply.
Commands can partially succeed. An in-flight remote write may complete after
shell cancellation. No automatic retry is added for uncertain writes.

Run the HTTP-fixture checks and package checks from `clients/drive9-js`:

```bash
npm run lint
npm test
```

These checks run the real SDK, Just Bash, and bash-tool against an HTTP fixture.
They verify fresh-runtime reads, remote permission failures, credential
separation, and cleanup after failure. They do not validate hosted billing,
availability, or retention. For a provisioned server, run the example above and
use the existing [live-server tests](just-bash-integration.md#tests).
