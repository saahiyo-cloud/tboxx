"""
Terabox resolver + production HLS streaming - Flask API (stealth + fast)

Short stream links
  GET /create?url=<share_url>              -> {id, stream, master, variants[], duration, complete}
  GET /h/<id>.m3u8                          -> master playlist (ABR)  [SHORT LINK]
  GET /h/<id>/master.m3u8                   -> master playlist (ABR)
  GET /h/<id>/<quality>.m3u8                -> single-quality media playlist
  <id> may be the short hash from /create OR the raw surl (stateless fallback)

Other
  GET /resolve?url=<share_url>[&redirect=1] -> direct download link(s)
  GET /hls?url=<share_url>[&quality=720]    -> media playlist (legacy, url-based)
  GET /seg?u=<encoded_segment_url>          -> proxies a .ts segment (cookie+CORS+Range)
  GET /healthz , GET /

Why the proxy: Terabox HLS segments require the ndus cookie (403 without) and
send no CORS headers, so a raw playlist isn't browser-playable. /h/* and /hls
rewrite segment URLs to /seg, which streams bytes with the cookie + CORS + Range.

Anti-flag: upstream API calls (shorturlinfo/streaming/sharedownload) are globally
serialized + paced behind one lock so the account never bursts. Segment (CDN)
fetches are NOT paced - they must be fast/parallel for playback.

Env (optional): NDUS_COOKIE, API_KEY, PUBLIC_BASE, CACHE_TTL, META_TTL, M3U8_TTL,
                MIN_INTERVAL, MAX_RETRIES, BACKOFF_BASE, QUALITY_LADDER
"""
import os
import re
import json
import time
import random
import hashlib
import threading
from urllib.parse import urlparse, quote

import requests
from flask import Flask, request, jsonify, redirect, Response
from dotenv import load_dotenv

load_dotenv()


# --- CONFIG ---------------------------------------------------------------
NDUS_COOKIE = os.environ.get("NDUS_COOKIE",
                             "YQ7FMLNpeHuiFnulqrnbJOzMCEEFsWvghsNdmyUB")
API_KEY = os.environ.get("API_KEY", "")
PUBLIC_BASE = os.environ.get("PUBLIC_BASE", "").rstrip("/")
CACHE_TTL = int(os.environ.get("CACHE_TTL", 8 * 3600 - 600))
META_TTL = int(os.environ.get("META_TTL", 1800))
M3U8_TTL = int(os.environ.get("M3U8_TTL", 300))
MIN_INTERVAL = float(os.environ.get("MIN_INTERVAL", 2.0))
MAX_RETRIES = int(os.environ.get("MAX_RETRIES", 3))
BACKOFF_BASE = int(os.environ.get("BACKOFF_BASE", 20))
RATELIMIT_ERRNO = 400210

QUALITY_MAP = {"240": "M3U8_AUTO_240", "360": "M3U8_AUTO_360",
               "480": "M3U8_AUTO_480", "720": "M3U8_AUTO_720",
               "1080": "M3U8_AUTO_1080"}
QUALITY_LADDER = os.environ.get("QUALITY_LADDER", "1080,720,480,360").split(",")
NOMINAL_BW = {"240": 400000, "360": 800000, "480": 1400000,
              "720": 2800000, "1080": 5000000}
NOMINAL_RES = {"240": "426x240", "360": "640x360", "480": "854x480",
               "720": "1280x720", "1080": "1920x1080"}
ALLOWED_SEG_SUFFIXES = ("terabox.app", "terabox.com", "1024tera.com",
                        "teraboxapp.com", "dubox.com", "teraboxcdn.com")
STREAMS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            ".streams.json")

CHROME_HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/149.0.0.0 Safari/537.36"),
    "Accept": ("text/html,application/xhtml+xml,application/xml;q=0.9,"
               "image/avif,image/webp,*/*;q=0.8"),
    "Accept-Language": "en-US,en;q=0.9",
    "sec-ch-ua": '"Chromium";v="149", "Not:A-Brand";v="24", "Google Chrome";v="149"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Upgrade-Insecure-Requests": "1",
}

app = Flask(__name__)


def _build_session():
    s = requests.Session()
    s.cookies.update({"ndus": NDUS_COOKIE, "PANWEB": "1"})
    s.headers.update(CHROME_HEADERS)
    a = requests.adapters.HTTPAdapter(pool_connections=30, pool_maxsize=30)
    s.mount("https://", a)
    s.mount("http://", a)
    return s

SESSION = _build_session()

# --- PACING (upstream API calls only) -------------------------------------
_call_lock = threading.Lock()
_last_call = [0.0]

def _paced(method, url, **kw):
    with _call_lock:
        for attempt in range(MAX_RETRIES + 1):
            gap = MIN_INTERVAL - (time.time() - _last_call[0])
            if gap > 0:
                time.sleep(gap + random.uniform(0.05, 0.35))
            try:
                r = SESSION.request(method, url, timeout=20, **kw)
            except Exception as e:
                _last_call[0] = time.time()
                return None, "upstream_request_failed: " + str(e)
            _last_call[0] = time.time()
            if "json" in r.headers.get("content-type", ""):
                try:
                    if r.json().get("errno") == RATELIMIT_ERRNO:
                        if attempt == MAX_RETRIES:
                            return r, "rate_limited"
                        time.sleep(BACKOFF_BASE * (2 ** attempt))
                        continue
                except Exception:
                    pass
            return r, None
    return None, "unreachable"

# --- CACHES + STREAM MAP --------------------------------------------------
_lock = threading.Lock()
_meta_cache = {}
_dlink_cache = {}
_m3u8_cache = {}
_qual_cache = {}

def _load_streams():
    try:
        with open(STREAMS_FILE, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return {}

_streams = _load_streams()

def _save_streams():
    try:
        with open(STREAMS_FILE, "w", encoding="utf-8") as fh:
            json.dump(_streams, fh)
    except Exception:
        pass

def _fresh(entry, ttl):
    return entry and (time.time() - entry.get("ts", 0) <= ttl)

def _short_id(surl):
    return hashlib.sha1(surl.encode()).hexdigest()[:7]

# --- SHARE META -----------------------------------------------------------
def _canonical_from_surl(surl):
    bare = surl[1:] if surl.startswith("1") else surl
    return "https://dm.terabox.app/sharing/link?surl=" + bare

def _get_meta(url, force=False):
    try:
        with _call_lock:
            gap = MIN_INTERVAL - (time.time() - _last_call[0])
            if gap > 0:
                time.sleep(gap)
            r = SESSION.get(url, allow_redirects=True, timeout=15)
            _last_call[0] = time.time()
    except Exception as e:
        return None, "redirect_failed: " + str(e)

    final_url = r.url
    p = urlparse(final_url)
    host = p.scheme + "://" + p.hostname
    m = re.findall(r'surl=([^&]+)', final_url) or re.findall(r'/s/([a-zA-Z0-9_-]+)', final_url)
    if not m:
        return None, "could_not_parse_surl"
    surl = m[0] if m[0].startswith("1") else "1" + m[0]

    if not force:
        with _lock:
            c = _meta_cache.get(surl)
        if _fresh(c, META_TTL):
            return c, None

    r2, err = _paced("GET", host + "/api/shorturlinfo",
                     params={"shorturl": surl, "root": "1"},
                     headers={"Referer": final_url,
                              "Accept": "application/json, text/plain, */*"})
    if err:
        return None, err
    try:
        info = r2.json()
    except Exception:
        return None, "shorturlinfo_non_json"
    if info.get("errno") != 0:
        return None, "api_errno_" + str(info.get("errno"))

    files = []
    for f in info.get("list", []):
        files.append({"fs_id": f.get("fs_id"),
                      "filename": f.get("server_filename", "?"),
                      "size_mb": round(int(f.get("size", 0)) / 1024 / 1024, 2),
                      "is_dir": bool(int(f.get("isdir", 0)))})
    meta = {"ts": time.time(), "host": host, "final_url": final_url,
            "surl": surl, "uk": info.get("uk"), "shareid": info.get("shareid"),
            "sign": info.get("sign"), "timestamp": info.get("timestamp"),
            "files": files}
    with _lock:
        _meta_cache[surl] = meta
    return meta, None

# --- DLINK ----------------------------------------------------------------
def resolve_share(url):
    meta, err = _get_meta(url)
    if err:
        return {"ok": False, "error": err}
    surl = meta["surl"]
    with _lock:
        dc = _dlink_cache.get(surl)
    if _fresh(dc, CACHE_TTL):
        return {"ok": True, "surl": surl, "host": meta["host"], "cached": True, "files": dc["files"]}
    out = []
    for f in meta["files"]:
        if f["is_dir"]:
            out.append({"filename": f["filename"], "is_dir": True, "dlink": None})
            continue
        r, e = _paced("POST", meta["host"] + "/api/sharedownload",
                      params={"sign": meta["sign"], "timestamp": meta["timestamp"],
                              "app_id": "250528", "web": "1", "channel": "dubox",
                              "clienttype": "1"},
                      data={"encrypt": "0", "product": "share", "uk": meta["uk"],
                            "primaryid": meta["shareid"],
                            "fid_list": json.dumps([int(f["fs_id"])])},
                      headers={"Referer": meta["final_url"],
                               "Content-Type": "application/x-www-form-urlencoded"})
        entry = {"filename": f["filename"], "size_mb": f["size_mb"], "is_dir": False, "dlink": None}
        if e:
            entry["error"] = e
        else:
            try:
                dl = r.json()
                if dl.get("errno") == 0 and dl.get("list"):
                    entry["dlink"] = dl["list"][0].get("dlink")
                else:
                    entry["error"] = "api_errno_" + str(dl.get("errno"))
            except Exception:
                entry["error"] = "dlink_non_json"
        out.append(entry)
    if any(x.get("dlink") for x in out):
        with _lock:
            _dlink_cache[surl] = {"ts": time.time(), "files": out}
    return {"ok": True, "surl": surl, "host": meta["host"], "cached": False, "files": out}

# --- HLS core -------------------------------------------------------------
def _pick_file(meta, fid=None):
    vids = [f for f in meta["files"] if not f["is_dir"]]
    if not vids:
        return None
    if fid:
        t = next((f for f in vids if str(f["fs_id"]) == str(fid)), None)
        if t:
            return t
    return vids[0]

def _fetch_upstream_m3u8(meta, fs_id, quality):
    q = QUALITY_MAP.get(str(quality), "M3U8_AUTO_720")
    ck = (meta["surl"], str(fs_id), q)
    with _lock:
        mc = _m3u8_cache.get(ck)
    if _fresh(mc, M3U8_TTL):
        return mc["body"], None
    r, e = _paced("GET", meta["host"] + "/share/streaming",
                  params={"uk": meta["uk"], "shareid": meta["shareid"], "type": q,
                          "fid": fs_id, "sign": meta["sign"], "timestamp": meta["timestamp"],
                          "esl": "1", "isplayer": "1", "clienttype": "0",
                          "app_id": "250528", "web": "1", "channel": "dubox"},
                  headers={"Referer": meta["final_url"]})
    if e:
        return None, e
    body = r.text
    if not body.lstrip().startswith("#EXTM3U"):
        return None, "no_m3u8: " + body[:100].replace("\n", " ")
    with _lock:
        _m3u8_cache[ck] = {"ts": time.time(), "body": body}
    return body, None

def _keyq(char="?"):
    return (char + "key=" + quote(API_KEY)) if API_KEY else ""

def _rewrite_media(body):
    out = []
    for line in body.splitlines():
        s = line.strip()
        if s.startswith("http"):
            out.append("/seg?u=" + quote(s, safe="") + _keyq("&"))
        elif 'URI="' in line:
            out.append(re.sub(r'URI="([^"]+)"',
                              lambda mm: 'URI="/seg?u=' + quote(mm.group(1), safe="") + _keyq("&") + '"',
                              line))
        else:
            out.append(line)
    return "\n".join(out) + "\n"

def _playlist_stats(body):
    durs = [float(x) for x in re.findall(r'#EXTINF:([0-9.]+)', body)]
    return {"duration_sec": round(sum(durs), 1),
            "segments": len(durs),
            "complete": "#EXT-X-ENDLIST" in body}

def _available_qualities(meta, fs_id):
    with _lock:
        qc = _qual_cache.get(meta["surl"])
    if _fresh(qc, META_TTL):
        return qc["quals"]
    avail = []
    for q in QUALITY_LADDER:
        q = q.strip()
        if q not in QUALITY_MAP:
            continue
        body, err = _fetch_upstream_m3u8(meta, fs_id, q)
        if not err and body:
            st = _playlist_stats(body)
            avail.append({"quality": q, "duration_sec": st["duration_sec"],
                          "segments": st["segments"], "complete": st["complete"]})
    with _lock:
        _qual_cache[meta["surl"]] = {"ts": time.time(), "quals": avail}
    return avail

def _build_master(sid, quals):
    lines = ["#EXTM3U", "#EXT-X-VERSION:3", "#EXT-X-INDEPENDENT-SEGMENTS"]
    for q in quals:
        ql = q["quality"]
        bw = NOMINAL_BW.get(ql, 1500000)
        res = NOMINAL_RES.get(ql, "")
        inf = "#EXT-X-STREAM-INF:BANDWIDTH=%d" % bw
        if res:
            inf += ",RESOLUTION=" + res
        lines.append(inf)
        lines.append("/h/" + sid + "/" + ql + ".m3u8" + _keyq("?"))
    return "\n".join(lines) + "\n"

def _resolve_id(sid):
    with _lock:
        rec = _streams.get(sid)
    if rec:
        return rec.get("url") or _canonical_from_surl(rec["surl"])
    if re.fullmatch(r'1?[A-Za-z0-9_-]{10,}', sid):
        surl = sid if sid.startswith("1") else "1" + sid
        return _canonical_from_surl(surl)
    return None

# --- AUTH / CORS ----------------------------------------------------------
def _authorized():
    if not API_KEY:
        return True
    return (request.args.get("key") == API_KEY or
            request.headers.get("X-API-Key") == API_KEY)

def _cors(resp):
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Range, X-API-Key"
    resp.headers["Access-Control-Expose-Headers"] = "Content-Length, Content-Range, Accept-Ranges"
    return resp

def _m3u8_resp(text, max_age=60):
    resp = Response(text, mimetype="application/vnd.apple.mpegurl")
    resp.headers["Cache-Control"] = "public, max-age=" + str(max_age)
    return _cors(resp)

def _base_url():
    if PUBLIC_BASE:
        return PUBLIC_BASE
    return request.host_url.rstrip("/")

# --- ROUTES ---------------------------------------------------------------
@app.route("/")
def index():
    return jsonify({"service": "terabox-resolver+hls",
                    "create": "/create?url={share_url}",
                    "stream": "/h/{id}.m3u8",
                    "resolve": "/resolve?url={share_url}[&redirect=1]",
                    "auth": "?key= or X-API-Key" if API_KEY else "open"})

@app.route("/healthz")
def healthz():
    return jsonify({"status": "ok"})

@app.route("/create")
def create_route():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    url = request.args.get("url", "").strip()
    if not re.match(r'^https?://', url):
        return jsonify({"ok": False, "error": "missing_or_invalid_url"}), 400
    meta, err = _get_meta(url)
    if err:
        return jsonify({"ok": False, "error": err}), 502
    target = _pick_file(meta, request.args.get("fid"))
    if not target:
        return jsonify({"ok": False, "error": "no_playable_file"}), 404

    sid = _short_id(meta["surl"])
    with _lock:
        _streams[sid] = {"url": url, "surl": meta["surl"], "ts": time.time()}
        _save_streams()

    quals = _available_qualities(meta, target["fs_id"])
    base = _base_url()
    kq = _keyq("?")
    best = quals[0] if quals else {}
    return jsonify({
        "ok": True,
        "id": sid,
        "stream": base + "/h/" + sid + ".m3u8" + kq,
        "master": base + "/h/" + sid + "/master.m3u8" + kq,
        "variants": [{"quality": q["quality"],
                      "url": base + "/h/" + sid + "/" + q["quality"] + ".m3u8" + kq,
                      "duration_sec": q["duration_sec"],
                      "complete": q["complete"]} for q in quals],
        "filename": target["filename"],
        "size_mb": target["size_mb"],
        "duration_sec": best.get("duration_sec"),
        "complete": best.get("complete"),
    })

@app.route("/h/<sid>.m3u8")
@app.route("/h/<sid>/master.m3u8")
def master_route(sid):
    if not _authorized():
        return Response("unauthorized", status=401)
    url = _resolve_id(sid)
    if not url:
        return Response("unknown_stream_id", status=404)
    meta, err = _get_meta(url)
    if err:
        return jsonify({"ok": False, "error": err}), 502
    target = _pick_file(meta)
    if not target:
        return Response("no_playable_file", status=404)
    quals = _available_qualities(meta, target["fs_id"])
    if not quals:
        return Response("no_qualities", status=502)
    return _m3u8_resp(_build_master(sid, quals), max_age=300)

@app.route("/h/<sid>/<quality>.m3u8")
def variant_route(sid, quality):
    if not _authorized():
        return Response("unauthorized", status=401)
    if quality not in QUALITY_MAP:
        return Response("bad_quality", status=400)
    url = _resolve_id(sid)
    if not url:
        return Response("unknown_stream_id", status=404)
    meta, err = _get_meta(url)
    if err:
        return jsonify({"ok": False, "error": err}), 502
    target = _pick_file(meta)
    if not target:
        return Response("no_playable_file", status=404)
    body, err = _fetch_upstream_m3u8(meta, target["fs_id"], quality)
    if err:
        return jsonify({"ok": False, "error": err}), 502
    return _m3u8_resp(_rewrite_media(body), max_age=60)

@app.route("/hls")
def hls_route():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    url = request.args.get("url", "").strip()
    if not re.match(r'^https?://', url):
        return jsonify({"ok": False, "error": "missing_or_invalid_url"}), 400
    meta, err = _get_meta(url)
    if err:
        return jsonify({"ok": False, "error": err}), 502
    target = _pick_file(meta, request.args.get("fid"))
    if not target:
        return jsonify({"ok": False, "error": "no_playable_file"}), 404
    body, err = _fetch_upstream_m3u8(meta, target["fs_id"], request.args.get("quality", "720"))
    if err:
        return jsonify({"ok": False, "error": err}), 502
    return _m3u8_resp(_rewrite_media(body), max_age=60)

@app.route("/resolve")
def resolve_route():
    if not _authorized():
        return jsonify({"ok": False, "error": "unauthorized"}), 401
    url = request.args.get("url", "").strip()
    if not re.match(r'^https?://', url):
        return jsonify({"ok": False, "error": "missing_or_invalid_url"}), 400
    result = resolve_share(url)
    if request.args.get("redirect") in ("1", "true", "yes") and result.get("ok"):
        first = next((f for f in result["files"] if f.get("dlink")), None)
        if first:
            return redirect(first["dlink"], code=302)
        return jsonify({"ok": False, "error": "no_downloadable_file"}), 404
    return jsonify(result), (200 if result.get("ok") else 502)

@app.route("/seg")
def seg_route():
    if not _authorized():
        return Response("unauthorized", status=401)
    # Flask already decodes query args once; do NOT decode again or the
    # %-encoded segment signature gets corrupted -> 403.
    seg_url = request.args.get("u", "")
    host = (urlparse(seg_url).hostname or "").lower()
    if not host.endswith(ALLOWED_SEG_SUFFIXES):
        return Response("forbidden_host", status=403)
    fwd = {"Referer": "https://www.terabox.app/"}   # required: CDN blocks no-referer (31426 hotlinking)
    if request.headers.get("Range"):
        fwd["Range"] = request.headers["Range"]
    try:
        up = SESSION.get(seg_url, headers=fwd, stream=True, timeout=30)
    except Exception as e:
        return Response("segment_fetch_failed: " + str(e), status=502)

    def gen():
        try:
            for chunk in up.iter_content(chunk_size=65536):
                if chunk:
                    yield chunk
        finally:
            up.close()

    resp = Response(gen(), status=up.status_code,
                    mimetype=up.headers.get("Content-Type", "video/MP2T"))
    for h in ("Content-Length", "Content-Range", "Accept-Ranges"):
        if h in up.headers:
            resp.headers[h] = up.headers[h]
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return _cors(resp)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    app.run(host="0.0.0.0", port=port, threaded=True)
