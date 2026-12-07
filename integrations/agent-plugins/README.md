# Submit TiDB Cloud Filesystem to a plugin directory

The Claude Code and Codex repository plugin ID is `drive9@drive9`. The listing name is **TiDB Cloud Filesystem**. For installation from Git and the first filesystem read, see the [host setup guide](../../docs/guides/mcp-and-agent-platforms.md).

## Claude plugin bundle

1. Run the three checks in the [Claude plugin workflow](../../.github/workflows/claude-plugin.yml) against the commit you plan to submit.
2. Open the [Claude developer portal](https://claude.ai/directory/manage) using a submission-enabled account with a connected GitHub identity that can push to this repository. Choose **Submit new → Plugin bundle**. Enter `mem9-ai/drive9`, leave the plugin path empty, and select the reviewed branch or tag.
3. Select **Validate**, check the imported listing, and complete the data-handling questions, publisher contact, and directory terms. Select **Submit for review**. The publisher can request publication after the portal clears that version.

The repository bundle starts a local CLI. For a hosted server, submit the HTTPS endpoint separately as an **MCP connector** after testing it in Claude. See the [plugin submission guide](https://claude.com/docs/plugins/submit) and [connector guide](https://claude.com/docs/connectors/building/submission).

## Optional OpenAI desktop package with bundled CLI

From the repository root, build the CLI for the target operating system and architecture. Package that executable with the portable manifest and skill:

```sh
make build-cli
python3 integrations/agent-plugins/package.py filesystem-desktop.zip --binary bin/drive9
```

The ZIP launches its bundled CLI. A user still needs an authorized filesystem context. Test the ZIP as the reviewer will install it on the target OS. The build produces a platform-specific package. Confirm the supported platform with the directory before submitting it.

OpenAI limits local MCP submissions to allowlisted partners. Once OpenAI confirms the submitting organization's eligibility, open the [Plugins dashboard](https://platform.openai.com/plugins) with the verified publisher identity and submission permissions. Choose **Skills only**, then upload the desktop ZIP with its local MCP configuration. See the [desktop-only workflow](https://developers.openai.com/plugins/deploy/desktop-only).

## OpenAI hosted package

The repository Codex plugin connects to AWS US West over HTTPS. For a hosted ZIP, set `MCP_ENDPOINT` to the regional HTTPS MCP URL. By default the host discovers OAuth and registers its client dynamically (DCR). If your deployment uses a pre-registered public client instead, register the callback shown by the host and pass `--client-id` and the appropriate `--scope`.

```sh
python3 integrations/agent-plugins/package.py filesystem-hosted.zip \
  --endpoint "$MCP_ENDPOINT"
```

The hosted ZIP includes the remote server and a skill that guides users through account authorization. Confirm that the login, workspace selection, tool calls, and revocation work with the service. In the Plugins dashboard choose **With MCP**, upload the ZIP, select OAuth with dynamic registration for the default package, complete the domain challenge, connect the account, and inspect the scanned tools. See the [submission guide](https://developers.openai.com/plugins/deploy/submission).

## Reviewer workspace

Prepare a dedicated workspace with `/review/notes.txt` containing the phrase **launch date**. The five positive cases in the [portable manifest](../../plugins/drive9/plugin.json) cover listing, reading, searching, writing a new note, and reading it back in a second session. Run them in order, then run the three out-of-scope requests. Record the actual user flow and supply the reviewer-accessible video URL. Enter any reviewer sign-in details directly in the portal. Reviewers need access to the same seeded workspace throughout review.

The icon uses the [product site's filesystem mark](https://github.com/mem9-ai/drive9-fe/blob/c2c332fefd4c6303350679e7cc368667d29c5866/site/favicon.svg). Confirm the verified publisher, logo and linked terms in each portal before submission. Keep the submission ID and review status. Publication is a separate portal action.
