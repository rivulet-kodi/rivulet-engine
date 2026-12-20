<!--
SPDX-FileCopyrightText: 2026 The rivulet-engine Authors

SPDX-License-Identifier: MIT
-->

# Stream Proxy

`rivulet-engine` ships a pure-Go HTTP stream proxy that augments the legacy
`/proxy` byte-forwarder (kept for stremio-web) with:

- **HLS (M3U8) manifest rewriting** — variant/media playlists, segments,
  `EXT-X-KEY`, `EXT-X-MAP`, and `EXT-X-MEDIA`/`EXT-X-I-FRAME-STREAM-INF` URIs are
  rewritten back through the proxy, with request/response header propagation.
- **MPEG-DASH (MPD) manifest rewriting** — `BaseURL`, `SegmentTemplate`
  (`$Number$`/`$RepresentationID$`/`$Time$` placeholders preserved), `SegmentURL`,
  and `SegmentBase` initialization URLs are routed through the proxy.
- **On-the-fly decryption** — HLS `AES-128` (full-segment CBC) and CENC
  (`cenc`/`cbcs`, per-sample AES-CTR/CBC over fMP4) when key material is
  supplied. (HLS `SAMPLE-AES` is not currently supported.)
- **Signed, expiring URLs**, an optional **API password**, and an **IP
  allowlist** so the proxy can be exposed publicly.
- **Segment caching + prefetch** for smoother playback.

CORS is permissive by default for non-browser callers: any request without an
`Origin` header (curl, native players) gets `Access-Control-Allow-Origin: *`.
Browser-originated requests to `/proxy/*` (and other state-changing routes)
are checked against the server-wide Origin allowlist before being routed — see
`RIVULET_ALLOWED_ORIGINS` in the [configuration reference](CONFIGURATION.md) — and get
`Access-Control-Allow-Origin: <that origin>` + `Vary: Origin` back instead of
`*`. A disallowed `Origin` (including `null`) is rejected with `403` before
the proxy ever dials out.

## Endpoints

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/proxy/stream` | Generic stream proxy with `Range`/seeking; decrypts when key params are present. The segment workhorse. |
| `GET` | `/proxy/hls/manifest.m3u8` | Fetch + rewrite an HLS playlist. |
| `GET` | `/proxy/mpd/manifest.m3u8` | Fetch + rewrite a DASH MPD. |
| `GET` | `/proxy/ip` | Return the proxy's public egress IP as `{"ip":"<addr>"}`. Reflects any configured upstream proxy. Requires auth (same as other `/proxy/*` endpoints). Cached 5 minutes per proxy. |
| `POST` | `/generate_url` | Mint a signed, expiring proxy URL. |
| `GET` | `/base64/encode` / `/base64/check` | Encode/inspect a destination URL. |
| `GET` | `/proxy/<opts>/<path>` | Legacy stremio-web forwarder (unchanged). |

## Query parameters

| Param | Meaning |
|---|---|
| `d` | Destination URL. Plain or base64url/base64-std (auto-detected); `+` decodes to space. |
| `h_<Name>` | Header sent to the upstream (e.g. `h_User-Agent=VLC`, `h_Referer=...`). |
| `r_<Name>` | Header forced on the response (`Access-Control-*` is ignored). |
| `api_password` | Required only when `RIVULET_PROXY_PASSWORD` is set. |
| `method`, `key`, `key_id`, `iv` | Decryption parameters (hex or base64). `method` is `AES-128`, `cenc`, or `cbcs`. (`SAMPLE-AES` is not currently supported and returns an error.) |
| `proxy` | Outbound upstream proxy for this request. Accepted schemes: `socks5`, `socks5h`, `http`, `https`. Example: `proxy=socks5://127.0.0.1:1080`. Ignored when the scheme is not one of the four above. |

Manifest endpoints propagate `d`/`h_`/`r_`/`api_password`/`proxy` onto every rewritten
child URL, so nested playlists, segments, and keys stay authorized, header-injected,
and routed through the same upstream proxy automatically.

## Decryption

- **HLS AES-128**: pass `method=AES-128&key=<hex|b64>&iv=<hex|b64>` on the
  `/proxy/stream` segment URL. The whole segment is AES-128-CBC decrypted and
  PKCS7-unpadded.
- **CENC (DASH)**: pass `method=cenc&key=<16-byte key>` (optionally
  `key_id`). Encrypted sample ranges inside the fMP4 (`moof`/`traf`/`senc`/
  `trun` + `mdat`) are decrypted with AES-CTR (or AES-CBC for `cbcs`), honoring
  clear/encrypted subsample spans.
- **SAMPLE-AES** (HLS TS NAL-level AES-128-CBC) is **not currently supported**;
  `method=SAMPLE-AES` returns an error rather than mis-decrypting.

Decryption is server-side and fully buffered per segment, so decrypted segments
are returned as a single `200` body (no `Range`/`206`).

## Authentication & access control

All three modes are optional and composable:

- **API password** (`RIVULET_PROXY_PASSWORD`) — clients must send a matching
  `api_password` (constant-time compared).
- **Signed URLs** — `POST /generate_url` with
  `{"endpoint":"/proxy/stream","params":{"d":"<url>"},"expiry_seconds":3600,"ip":"<optional client ip>"}`
  returns `{"url":"...?token=<tok>","expires_at":<unix>}`. The token is an
  AES-GCM sealed blob (signed with `RIVULET_PROXY_SECRET`) carrying the params,
  expiry, and optional pinned client IP. A valid `token` bypasses the password.
  The sealed `params` (including the destination `d`) are enforced against the
  live request: a token only authorizes the exact param values it was minted
  for, so it cannot be reused to proxy a different destination. `endpoint`
  must be `/proxy/stream`, `/proxy/ip`, or under `/proxy/hls/` / `/proxy/mpd/`;
  `expiry_seconds` is required (1 s to 1 year) and `d` must be an http(s) URL,
  otherwise the request gets `400`.
- **IP allowlist** (`RIVULET_PROXY_IP_ACL`) — comma-separated CIDRs; non-matching
  clients get `403`. `X-Forwarded-For` is honoured only from a loopback/private
  peer, using the right-most hop that is not itself a private address.

Independent of the three modes above, any browser-originated request (one
carrying an `Origin` header) to `/proxy/*` is also checked against the
server-wide Origin allowlist (`RIVULET_ALLOWED_ORIGINS`, see the
[configuration reference](CONFIGURATION.md)) before any proxy logic runs — this stops
an arbitrary web page from relaying through `/proxy` just because the port is
reachable from the browser. Non-browser callers (no `Origin` header) are
unaffected.

When nothing is configured, the proxy is open to any caller (consistent with the
server's localhost-trust model), but an SSRF guard still applies: the
cloud-metadata addresses (`169.254.169.254`, `169.254.170.2`, `100.100.100.200`,
`fd00:ec2::254`) are **always** blocked, and when the
proxy is "protected" (a password, IP-ACL, or secret is configured) private,
loopback, link-local, and ULA destinations are blocked as well.

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `RIVULET_PROXY_PASSWORD` | _(unset)_ | `api_password` required on proxy requests. Unset = no password. |
| `RIVULET_PROXY_SECRET` | _(auto)_ | Key for signed URLs (hex/base64). Auto-generated and persisted at `<APP_PATH>/proxy-secret` if unset. |
| `RIVULET_PROXY_IP_ACL` | _(unset)_ | Comma-separated CIDR allowlist. Unset = allow all. |
| `RIVULET_PROXY_PREBUFFER` | `3` | Number of upcoming segments to prefetch. `0` disables. |
| `RIVULET_PROXY_SEG_CACHE_TTL` | `300` | Segment cache TTL in seconds. `0` disables caching. |
| `RIVULET_PROXY_PUBLIC_URL` | _(derive)_ | External base URL written into rewritten manifests. Unset = derived from the request; `X-Forwarded-Proto`/`Host`/`Prefix` are honoured only from a loopback/trusted peer (a reverse proxy). |
| `RIVULET_PROXY_UPSTREAM` | _(unset)_ | Global outbound upstream proxy for all stream-proxy fetches. Overridden per-request by the `proxy` query param. Supported schemes: `socks5`, `socks5h`, `http`, `https`. Example: `socks5://user:pass@proxy.example:1080`. |

`RIVULET_PROXY_PUBLIC_URL` matters behind a reverse proxy or on a hosted
platform (e.g. a HuggingFace Space): set it to the externally reachable origin
so rewritten manifest URLs point back at a host the player can actually reach.

## Examples

```sh
# Proxy a stream with a custom User-Agent
curl "http://127.0.0.1:11470/proxy/stream?d=https://cdn.example/video.mp4&h_User-Agent=VLC"

# Rewrite an HLS master playlist (every child URL comes back proxied)
curl "http://127.0.0.1:11470/proxy/hls/manifest.m3u8?d=https://cdn.example/live/master.m3u8"

# Base64-encode a destination for safe embedding
curl "http://127.0.0.1:11470/base64/encode?d=https://cdn.example/path?a=1&b=2"

# Mint a signed, 1-hour URL
curl -X POST http://127.0.0.1:11470/generate_url \
  -H 'Content-Type: application/json' \
  -d '{"endpoint":"/proxy/stream","params":{"d":"https://cdn.example/video.mp4"},"expiry_seconds":3600}'
```

## Security

As with the rest of the server, this is a **localhost-trust** service by
default. If you expose the proxy to a network, set `RIVULET_PROXY_PASSWORD`
(and/or `RIVULET_PROXY_IP_ACL`) and prefer signed URLs — otherwise it is an
open relay that will fetch and decrypt arbitrary public URLs on behalf of any
caller. An SSRF guard always blocks cloud-metadata addresses
(`169.254.169.254`); configuring any auth mechanism (password, IP-ACL, or
secret) additionally blocks private/loopback/link-local/ULA destinations, and
the destination IP is re-validated at connect time to defeat DNS rebinding.
Respect copyright law and the terms of service of any host you deploy on.
