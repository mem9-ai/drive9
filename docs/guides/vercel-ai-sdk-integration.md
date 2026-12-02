# Using Drive9 with the Vercel AI SDK (`drive9/ai`)

`drive9/ai` exports `createDrive9Tools`, a Vercel AI SDK (v5+) `ToolSet` that gives agents persistent cross-session file storage and hybrid semantic/BM25 search backed by Drive9.

## Installation

```bash
npm install drive9 ai
```

## Quick Start

```ts
import { generateText, stepCountIs } from "ai";
import { openai } from "@ai-sdk/openai";
import { Client } from "drive9";
import { createDrive9Tools } from "drive9/ai";

const client = new Client(
  process.env.DRIVE9_SERVER ?? "https://api.drive9.ai",
  process.env.DRIVE9_API_KEY!,
);

const tools = createDrive9Tools(client, {
  root: "/workspace",
  readOnly: false,
  maxReadBytes: 256 * 1024,
});

const { text } = await generateText({
  model: openai("gpt-4.1"),
  tools,
  stopWhen: stepCountIs(5),
  prompt: "Search /notes for our Q4 launch plan and save a summary to /summaries/q4.md.",
});
```

## Exposed Tools

| Tool | Read-only | Description |
| --- | --- | --- |
| `drive9_ls` | Yes | List directory entries |
| `drive9_stat` | Yes | Inspect file/directory metadata and tags |
| `drive9_read` | Yes | Read UTF-8 text files up to `maxReadBytes` (hard ceiling) |
| `drive9_grep` | Yes | Hybrid semantic + BM25 + keyword search |
| `drive9_find` | Yes | Structural search by filename glob, tag, date, or size |
| `drive9_write` | No | Create or overwrite UTF-8 text files (optional tags & description) |
| `drive9_append` | No | Append UTF-8 text to a file (creates if missing) |
| `drive9_mkdir` | No | Create directories (`0755` default permissions) |
| `drive9_mv` | No | Move or rename files/directories |
| `drive9_rm` | No | Remove files or directory trees (root deletion refused) |

## Security Boundaries

- Vault secrets, admin endpoints, and raw SQL are never exposed.
- Set `readOnly: true` to omit all mutating tools (`drive9_write`, `drive9_append`, `drive9_mkdir`, `drive9_mv`, `drive9_rm`).
- `root` enforces a client-side path prefix and filters search results to that prefix; server-side symlinks are still resolved by the server, so issue a workspace-scoped `fs_scoped` token (`drive9 token issue`) for server-enforced isolation.
- `maxReadBytes` acts as a hard ceiling per `drive9_read` call, rejecting larger caller requests and non-UTF-8 binary files.
