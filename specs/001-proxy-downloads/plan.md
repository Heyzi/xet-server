# Implementation
1. Add a streaming relay and credential-scoped download index. Use the existing FS/S3 backend.
2. Forward Git discovery and fetch. Rewrite basic LFS downloads to temporary local actions.
3. Serve a static explorer over the existing tree and resolve routes.
4. Test with local origins, Git clients, ranges, failures and race detection.

Use the existing storage.URLPresigner for Resolve, LFS and direct xorb GETs. Xet reconstructions already generate presigned fetch URLs. Test that the proxy never reads back model bytes from S3.

Stream S3 misses in parts, verify before completion and abort on error. Keep local metadata. Reuse prepared Xet ingestion for downloaded blocks.

## Review fixes
Protect publication against concurrent denial. Scope authorization by request and coalesce verified payloads by digest. Cancel shared work only after the last caller leaves. Bound active transfers, buffers, index entries and LFS actions. Validate CDN lengths and pipeline multipart reads with uploads. Run regression tests and the race detector.
