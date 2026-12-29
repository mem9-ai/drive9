---
name: drive9
description: Use the connected TiDB Cloud Filesystem workspace to read, write, and search project files.
---

On first use, ask the user to connect their TiDB Cloud Filesystem account through the host's authorization screen. Keep credentials in the authorization flow. Use the connected list tool on `/` to confirm access. If access fails, report the error and direct the user to the connection settings.

Use only tools advertised by the current connection. Operate on the paths requested by the user. Confirm the intended file before deleting or overwriting ambiguous targets. To resume in a later conversation, read the saved file from the same workspace.
