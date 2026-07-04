# Terabox Resolver + HLS Streaming API (Flask)

Resolves Terabox share URLs to direct download links AND production-grade,
browser-playable HLS streams, while pacing upstream calls to avoid the account
rate-limit / flag (errno 400210).

## Short streaming link (recommended)
1. Create a stream once:
   `GET /create?url=<terabox_share_url>`
   ->
   ```json
   {
     "id": "c843967",
     "stream": "https://<app>/h/c843967.m3u8",
     "master": "https://<app>/h/c843967/master.m3u8",
     "variants": [{"quality":"720","url":".../h/c843967/720.m3u8","duration_sec":97.0,"complete":true}, ...],
     "duration_sec": 97.0,
     "complete": true
   }
   ```
2. Give the short `stream` URL to any HLS player:
   `https://<app>/h/c843967.m3u8`   (that's the whole link)

`stream` / `master` return an **adaptive (ABR) master playlist** listing every
quality that resolved; the player auto-picks. `duration_sec` + `complete` tell
you if it's the full video (`complete:true` = `#EXT-X-ENDLIST` present) or a
non-VIP preview.

The `id` is a short hash of the share; you can also stream statelessly with the
raw share code: `GET /h/<surl>/720.m3u8`.

## All endpoints
| Endpoint | Purpose |
|---|---|
| `GET /create?url=` | Register a stream, return short links + metadata |
| `GET /h/<id>.m3u8` | Master (ABR) playlist  ← short link |
| `GET /h/<id>/master.m3u8` | Master (ABR) playlist |
| `GET /h/<id>/<quality>.m3u8` | Single quality (240/360/480/720/1080) |
| `GET /hls?url=&quality=720` | Media playlist directly from a URL (legacy) |
| `GET /seg?u=` | Internal .ts segment proxy (cookie + Referer + CORS + Range) |
| `GET /resolve?url=[&redirect=1]` | Direct download link(s) |
| `GET /healthz`, `GET /` | Health / usage |

## Play it
```html
<video id="v" controls></video>
<script src="https://cdn.jsdelivr.net/npm/hls.js@latest"></script>
<script>
  const hls = new Hls();
  hls.loadSource("https://<app>/h/c843967.m3u8");   // add ?key=... if API_KEY set
  hls.attachMedia(document.getElementById('v'));
</script>
```
or: `vlc "https://<app>/h/c843967.m3u8"`

## Why the segment proxy is required
Terabox HLS segments (on `*-vdata.1024tera.com`) enforce **two** checks:
1. the `ndus` cookie (403 without), and
2. a Terabox `Referer` (else `error 31426 "hotlinking forbidden"`), and
they send no CORS headers.
So a raw playlist can't play in a browser. `/seg` attaches the cookie + a
`Referer`, adds CORS, and honours `Range` (seeking). Segment fetches are NOT
rate-paced (bulk CDN); only the account-sensitive API calls are.

## Run locally
    pip install -r requirements.txt
    NDUS_COOKIE=xxxx API_KEY=secret PUBLIC_BASE=http://localhost:8000 python app.py
    curl "http://localhost:8000/create?url=https://terasharelink.com/s/...&key=secret"

## Deploy on Render
Push this folder to a repo -> New Web Service (render.yaml auto-detected).
Set env vars in the dashboard: `NDUS_COOKIE` (required), `API_KEY` (recommended),
`PUBLIC_BASE` (your Render URL, so /create returns absolute links).

## Keep it single-worker
`--workers 1 --threads 8`: threads give concurrency while keeping ONE shared
pacing lock + caches in memory. Multiple workers/instances each get their own
pacing = the account can burst = higher ban risk. Scale threads, not workers.

## Caveats
- Free Render tier: shared rotating datacenter IPs (more scrutinised than
  residential), app sleeps when idle (cold start + in-memory caches reset; the
  short-link map persists to .streams.json but that disk is ephemeral on free).
- Long videos may stream a non-VIP preview (check `complete`). The `/resolve`
  dlink is always the full file.
- Resolving/redistributing Terabox streams is against their ToS; keep the
  endpoint private (API_KEY) and treat the account as disposable.
