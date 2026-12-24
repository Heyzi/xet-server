# Proxy downloads
Support HTTP clients with Xet disabled, Git Smart HTTP fetch and Git LFS downloads. Keep Xet working. Show a plain folder browser on the Hub port. Cache verified full downloads across restarts. Never serve a private cached response under different credentials or after an upstream denial. Preserve no-cache mode.

When S3 is enabled, send model bytes directly from S3 to the client on cold and warm downloads. Coalesce concurrent fills, preserve Range across redirects and fail closed on signing or storage errors. Git negotiation and metadata remain on the proxy.

Keep the Hub on HTTP port 8421 for make run-proxy. Use one model@revision field. Keep S3 download payloads off local disk.
