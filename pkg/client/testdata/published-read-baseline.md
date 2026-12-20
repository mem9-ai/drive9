---
title: "Published FS read baseline before direct-read integration"
---

The 2026-12-19 FS probe uploaded the eight bytes `abcdefgh`. A normal
read plan had one block. With an injected published view, the real
`handleRead` returned HTTP 206 and the captured headers and raw body in
`published-extent-raw-plan.json` despite the plan request. This covers
the handler after view selection. The outer router, authorization, live
object read and FUSE still require joint verification.

The captured request was GET `/v1/published-fs/A/v1/fs/tool` with
`Range: bytes=0-7` and `X-Dat9-Extent-Read-Plan: 1`. The baseline SDK
opened without a seed. Plan decoding failed and ReadAt returned zero
bytes with an error. Keep this as a negative case. Verify valid plan and
raw requests separately against a paired FS build.

## Original SQL trace

The standalone TiDB v8.5.1 probe reset the statement recorder for each
operation on identical inline files under `/tools/src/runtime`. It checked
the returned bytes. Counts exclude authentication, MetaDB, HTTP and FUSE.
These observations are not a Shared benchmark or a performance threshold.

| Files | Frozen LayerReadInlineSiblings | Main StatForRead per file |
|---:|---:|---:|
| 2 | 5 | 2 |
| 8 | 5 | 8 |
| 16 | 5 | 16 |
| 32 | 5 | 32 |

## Provenance

See the FS read optimization audit, section on independent samples.
The following SHA-256 digests identify the original inputs.

| Input | SHA-256 |
|---|---|
| Captured wire JSON | `2d3fc40049b4487ff3c4385e07161180c31601f73f660e408e8d42abfde8d85a` |
| SQL probe source | `88fea4d103c4bd91c7d58794a847b4243bbd6d7f0ed988c9933d27c1af22d954` |
| SQL probe log | `55b677ca5be15baff00fafde01f07e029e37cd23a8efdcadcdf45683c308c942` |
