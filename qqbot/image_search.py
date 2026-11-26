"""以图搜图模块：
- IQDB（免费免 Key，命中 Danbooru / Gelbooru 时自动拉取角色/作品/画师 Tag）
- trace.moe（免费免 Key，番剧截图精确定位）
- SauceNAO（在 .env 填 SAUCENAO_API_KEY 自动启用，专攻 Pixiv/Danbooru/推特同人）
- Google Lens via SerpAPI（在 .env 填 SERPAPI_API_KEY 且有图片 URL 时自动启用，全网覆盖最强）

纯 Python 标准库 urllib.request，零新增依赖，自动沿用系统代理，同图缓存 15 分钟。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
import time
import urllib.parse
import urllib.request
import uuid

log = logging.getLogger("qqbot")

_CACHE: dict[tuple, tuple[float, str]] = {}
_CACHE_TTL = 900.0
_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def _guess_mime_ext(data: bytes) -> tuple[str, str]:
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png", "png"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp", "webp"
    if data[:3] == b"GIF":
        return "image/gif", "gif"
    return "image/jpeg", "jpg"


def _multipart_post_raw(url: str, fields: dict[str, str], file_field: str,
                        filename: str, content_type: str, data: bytes,
                        timeout: float = 15.0) -> str:
    boundary = f"----qqbot{uuid.uuid4().hex}"
    chunks: list[bytes] = []
    for k, v in fields.items():
        chunks.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{k}"\r\n\r\n'
            f"{v}\r\n".encode("utf-8")
        )
    chunks.append(
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="{file_field}"; filename="{filename}"\r\n'
        f"Content-Type: {content_type}\r\n\r\n".encode("utf-8")
    )
    chunks.append(data)
    chunks.append(f"\r\n--{boundary}--\r\n".encode("utf-8"))
    body = b"".join(chunks)

    req = urllib.request.Request(
        url,
        data=body,
        headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "User-Agent": _UA,
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def _multipart_post(url: str, fields: dict[str, str], file_field: str,
                    filename: str, content_type: str, data: bytes,
                    timeout: float = 15.0) -> dict:
    return json.loads(_multipart_post_raw(url, fields, file_field, filename, content_type, data, timeout))


def _fetch_danbooru_tags(url: str, timeout: float = 8.0) -> dict:
    """从 Danbooru 帖子 JSON 拉取精确的 character / copyright / artist 标签。"""
    m = re.search(r"danbooru\.donmai\.us/posts/(\d+)", url)
    if not m:
        return {}
    api_url = f"https://danbooru.donmai.us/posts/{m.group(1)}.json"
    try:
        req = urllib.request.Request(api_url, headers={"User-Agent": _UA})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            d = json.loads(resp.read().decode("utf-8", errors="replace"))
        return {
            "characters": str(d.get("tag_string_character") or "").replace("_", " ").strip(),
            "material": str(d.get("tag_string_copyright") or "").replace("_", " ").strip(),
            "author": str(d.get("tag_string_artist") or "").replace("_", " ").strip(),
        }
    except Exception:
        return {}


def _iqdb_sync(data: bytes, *, min_sim: float = 75.0, timeout: float = 14.0) -> list[dict]:
    """免费免 Key 的二次元图库反搜（Danbooru / Gelbooru / Konachan / Yande.re / Zerochan）。"""
    mime, ext = _guess_mime_ext(data)
    html = _multipart_post_raw("https://iqdb.org/", {}, "file", f"image.{ext}", mime, data, timeout=timeout)
    matches = re.findall(
        r"(Best match|Additional match|Possible match).*?href=\"([^\"]+)\".*?(\d+)% similarity",
        html, re.S,
    )
    hits: list[dict] = []
    seen_urls: set[str] = set()
    for _, href, sim_s in matches:
        sim = float(sim_s)
        if sim < min_sim:
            continue
        url = ("https:" + href) if href.startswith("//") else href
        if url in seen_urls:
            continue
        seen_urls.add(url)
        info = {"sim": sim, "characters": "", "material": "", "author": "", "url": url}
        if "danbooru.donmai.us/posts/" in url and len(hits) < 2:
            info.update({k: v for k, v in _fetch_danbooru_tags(url, timeout=6.0).items() if v})
        hits.append(info)
        if len(hits) >= 3:
            break
    hits.sort(key=lambda x: x["sim"], reverse=True)
    return hits


def _saucenao_sync(data: bytes, api_key: str, *, min_sim: float = 65.0,
                   timeout: float = 15.0) -> list[dict]:
    mime, ext = _guess_mime_ext(data)
    payload = _multipart_post(
        "https://saucenao.com/search.php",
        {"output_type": "2", "numres": "5", "api_key": api_key},
        "file", f"image.{ext}", mime, data, timeout=timeout,
    )
    header = payload.get("header") or {}
    if int(header.get("status", 0)) != 0 and not payload.get("results"):
        raise RuntimeError(str(header.get("message") or f"status={header.get('status')}"))

    hits: list[dict] = []
    for item in (payload.get("results") or []):
        h = item.get("header") or {}
        d = item.get("data") or {}
        try:
            sim = float(h.get("similarity") or 0)
        except (TypeError, ValueError):
            sim = 0.0
        if sim < min_sim:
            continue
        chars = str(d.get("characters") or "").strip()
        material = str(d.get("material") or d.get("source") or "").strip()
        title = str(d.get("title") or "").strip()
        author = str(d.get("member_name") or d.get("author_name") or d.get("creator") or "").strip()
        if isinstance(d.get("creator"), list):
            author = ", ".join(str(x) for x in d["creator"] if x)
        index_name = str(h.get("index_name") or "").strip()
        urls = d.get("ext_urls") if isinstance(d.get("ext_urls"), list) else []
        hits.append({
            "sim": sim,
            "characters": chars,
            "material": material,
            "title": title,
            "author": author,
            "index": index_name,
            "url": str(urls[0]) if urls else "",
        })
    hits.sort(key=lambda x: x["sim"], reverse=True)
    return hits[:3]


def _tracemoe_sync(data: bytes, *, min_sim: float = 0.87, timeout: float = 15.0) -> list[dict]:
    mime, ext = _guess_mime_ext(data)
    payload = _multipart_post(
        "https://api.trace.moe/search?anilistInfo",
        {},
        "image", f"image.{ext}", mime, data, timeout=timeout,
    )
    err = str(payload.get("error") or "").strip()
    if err and not payload.get("result"):
        raise RuntimeError(err)

    hits: list[dict] = []
    for item in (payload.get("result") or []):
        try:
            sim = float(item.get("similarity") or 0)
        except (TypeError, ValueError):
            sim = 0.0
        if sim < min_sim:
            continue
        ani = item.get("anilist") if isinstance(item.get("anilist"), dict) else {}
        titles = ani.get("title") if isinstance(ani.get("title"), dict) else {}
        title = str(titles.get("native") or titles.get("romaji") or titles.get("english") or item.get("filename") or "").strip()
        romaji = str(titles.get("romaji") or "").strip()
        ep = item.get("episode")
        sec = int(float(item.get("from") or 0))
        ts = f"{sec // 60:02d}:{sec % 60:02d}"
        hits.append({
            "sim": sim * 100.0,
            "title": title,
            "romaji": romaji if romaji and romaji != title else "",
            "episode": str(ep) if ep not in (None, "") else "",
            "time": ts,
        })
    hits.sort(key=lambda x: x["sim"], reverse=True)
    return hits[:2]


_TEMP_URL_CACHE: dict[str, tuple[float, str]] = {}
_TEMP_URL_TTL = 2400.0   # 临时图床链接缓存 40 分钟（uguu 3h / tmpfiles 1h）


def _upload_temp_image_sync(data: bytes, *, timeout: float = 10.0) -> str:
    """把图片字节上传到短期自动销毁的临时图床，供 Google Lens 拉取（优先 uguu.se，回退 tmpfiles.org）。"""
    digest = hashlib.sha1(data).hexdigest()[:16]
    now = time.monotonic()
    cached = _TEMP_URL_CACHE.get(digest)
    if cached and now - cached[0] < _TEMP_URL_TTL:
        return cached[1]

    mime, ext = _guess_mime_ext(data)
    filename = f"image.{ext}"

    # 1. uguu.se（3 小时自动过期，实测快且稳定）
    try:
        txt = _multipart_post_raw(
            "https://uguu.se/upload", {}, "files[]", filename, mime, data, timeout=timeout,
        )
        payload = json.loads(txt)
        files = payload.get("files") if isinstance(payload, dict) else None
        if isinstance(files, list) and files:
            url = str(files[0].get("url") or "").strip()
            if _is_public_http_url(url):
                _TEMP_URL_CACHE[digest] = (now, url)
                return url
    except Exception as exc:
        log.debug("uguu.se 临时传图失败：%s", exc)

    # 2. tmpfiles.org（1 小时自动过期，返回直链 /dl/）
    try:
        txt = _multipart_post_raw(
            "https://tmpfiles.org/api/v1/upload", {}, "file", filename, mime, data, timeout=timeout,
        )
        payload = json.loads(txt)
        u = str(((payload.get("data") or {}).get("url") if isinstance(payload, dict) else "") or "").strip()
        if u.startswith("http"):
            url = u.replace("tmpfiles.org/", "tmpfiles.org/dl/", 1)
            if _is_public_http_url(url):
                _TEMP_URL_CACHE[digest] = (now, url)
                return url
    except Exception as exc:
        log.debug("tmpfiles.org 临时传图失败：%s", exc)

    return ""


def _serpapi_lens_query_sync(image_url: str, api_key: str, *, timeout: float = 18.0) -> list[dict]:
    """向 SerpAPI Google Lens 发起单次 URL 查询，提取 knowledge_graph / exact_matches / visual_matches。"""
    qs = urllib.parse.urlencode({
        "engine": "google_lens",
        "url": image_url,
        "hl": "zh-cn",
        "api_key": api_key,
    })
    req = urllib.request.Request(f"https://serpapi.com/search.json?{qs}", headers={"User-Agent": _UA})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8", errors="replace"))
    err = str(payload.get("error") or "").strip()
    if err:
        raise RuntimeError(err)

    hits: list[dict] = []
    seen: set[str] = set()

    def _add(title: str, source: str, link: str) -> None:
        t = title.strip()
        if not t:
            return
        sig = f"{t}|{source.strip()}"
        if sig in seen:
            return
        seen.add(sig)
        hits.append({"title": t, "source": source.strip(), "link": link.strip()})

    kg = payload.get("knowledge_graph")
    if isinstance(kg, list):
        for item in kg[:2]:
            _add(str(item.get("title") or ""), str(item.get("subtitle") or ""), str(item.get("link") or ""))
    for em in (payload.get("exact_matches") or [])[:3]:
        _add(str(em.get("title") or ""), str(em.get("source") or ""), str(em.get("link") or ""))
    # visual_matches 取前 10 条：实测新角色推特/Reddit 标签常排在 5~9 位，只截前 4 条会漏掉关键出处
    for vm in (payload.get("visual_matches") or [])[:10]:
        _add(str(vm.get("title") or ""), str(vm.get("source") or ""), str(vm.get("link") or ""))
    return hits[:10]


def _serpapi_lens_sync(image_url: str, api_key: str, *, data: bytes = b"",
                       allow_upload: bool = True, timeout: float = 18.0) -> list[dict]:
    """通过 SerpAPI 调用 Google Lens；直链失败或无公网 URL 时自动走临时图床中转。"""
    if _is_public_http_url(image_url):
        try:
            hits = _serpapi_lens_query_sync(image_url, api_key, timeout=timeout)
            if hits:
                return hits
        except Exception as exc:
            log.debug("Google Lens 直链查询失败，尝试临时图床中转：%s", exc)
            if not (allow_upload and data):
                raise

    if allow_upload and data:
        temp_url = _upload_temp_image_sync(data, timeout=min(timeout, 10.0))
        if temp_url:
            return _serpapi_lens_query_sync(temp_url, api_key, timeout=timeout)
    return []


def _get_key(cfg: dict, direct_field: str, env_field: str, default_env: str) -> str:
    direct = str(cfg.get(direct_field) or "").strip()
    if direct:
        return direct
    env_name = str(cfg.get(env_field) or default_env).strip()
    return os.environ.get(env_name, "").strip() if env_name else ""


_HIGH_CONF_LINE_RE = re.compile(
    r"相似度\s*(\d+(?:\.\d+)?)%｜角色=([^｜\n]+)(?:｜作品=([^｜\n]+))?"
)
_TRACE_HIGH_CONF_RE = re.compile(
    r"相似度\s*(\d+(?:\.\d+)?)%｜番剧=([^｜\n]+)"
)


def extract_high_conf_subject(rev: str, *, min_sim: float = 85.0) -> tuple[str, str]:
    """从 format_results() 文本中提取高置信度（>=85%）的角色/番剧与作品名。

    命中时返回 (subject, work)（用于跳过视觉多轮“辟谣”式胡搜，直接按干净词查官方中文译名）。
    """
    if not rev:
        return "", ""
    for m in _HIGH_CONF_LINE_RE.finditer(rev):
        try:
            sim = float(m.group(1))
        except ValueError:
            continue
        if sim >= min_sim:
            char = m.group(2).strip()
            work = (m.group(3) or "").strip()
            if char:
                return char, work
    for m in _TRACE_HIGH_CONF_RE.finditer(rev):
        try:
            sim = float(m.group(1))
        except ValueError:
            continue
        if sim >= max(min_sim, 90.0):
            anime = m.group(2).strip()
            if anime:
                return anime, ""
    return "", ""


def build_official_query(char: str, work: str) -> str:
    """把 Danbooru 英文/罗马音角色名与作品名整理成不含画师名的干净中文查证词。"""
    c = re.sub(r"\([^)]*\)", "", char).strip()
    w = re.sub(r"\([^)]*\)", "", work).strip()
    # 多个作品标签取最核心的后一个（如 "key (company), summer pockets" -> "summer pockets"）
    if "," in w:
        parts = [p.strip() for p in w.split(",") if p.strip()]
        w = parts[-1] if parts else w
    tokens = [t for t in (w, c) if t]
    return " ".join(tokens) + " 角色" if tokens else ""


def format_results(sauce_hits: list[dict], trace_hits: list[dict],
                   iqdb_hits: list[dict] | None = None,
                   lens_hits: list[dict] | None = None) -> str:
    lines: list[str] = []
    if lens_hits:
        lines.append("Google Lens 全网以图搜图：")
        for h in lens_hits:
            parts = [h["title"]]
            if h.get("source"):
                parts.append(f"来源={h['source']}")
            lines.append("- " + "｜".join(parts))
    if sauce_hits:
        lines.append("SauceNAO 以图搜图（二创/插画库）：")
        for h in sauce_hits:
            parts = [f"相似度 {h['sim']:.1f}%"]
            if h["characters"]:
                parts.append(f"角色={h['characters']}")
            if h["material"]:
                parts.append(f"作品={h['material']}")
            if h["title"]:
                parts.append(f"标题={h['title']}")
            if h["author"]:
                parts.append(f"画师={h['author']}")
            lines.append("- " + "｜".join(parts))
    if iqdb_hits:
        lines.append("IQDB 以图搜图（Danbooru/Gelbooru 等二游图库）：")
        for h in iqdb_hits:
            parts = [f"相似度 {h['sim']:.0f}%"]
            if h.get("characters"):
                parts.append(f"角色={h['characters']}")
            if h.get("material"):
                parts.append(f"作品={h['material']}")
            if h.get("author"):
                parts.append(f"画师={h['author']}")
            if h.get("url"):
                parts.append(h["url"])
            lines.append("- " + "｜".join(parts))
    if trace_hits:
        lines.append("trace.moe 以图搜番（番剧截图库）：")
        for h in trace_hits:
            parts = [f"相似度 {h['sim']:.1f}%", f"番剧={h['title']}"]
            if h["romaji"]:
                parts.append(h["romaji"])
            if h["episode"]:
                parts.append(f"第{h['episode']}话 {h['time']}")
            else:
                parts.append(h["time"])
            lines.append("- " + "｜".join(parts))
    return "\n".join(lines)


def _is_public_http_url(url: str) -> bool:
    """只把公网可访问的 http(s) URL 传给 Google Lens，排除本机/内网地址。"""
    if not url or not url.startswith(("http://", "https://")):
        return False
    try:
        host = (urllib.parse.urlparse(url).hostname or "").lower()
    except ValueError:
        return False
    if not host or host in ("localhost", "127.0.0.1", "::1", "0.0.0.0"):
        return False
    if host.startswith(("127.", "10.", "192.168.")) or host.endswith(".local"):
        return False
    return True


async def search(data: bytes, cfg: dict | None = None, *,
                 include_tracemoe: bool = True,
                 image_url: str = "") -> str:
    """两级瀑布流以图搜图：
    1. 第一级（免费/高额度）：并发跑 SauceNAO + trace.moe（~1.3s），命中直接返回，省额度。
    2. 第二级（兜底）：第一级未命中时，再调 Google Lens（SerpAPI，支持临时图床中转）；
       若未配 SerpAPI 或 Lens 无结果，最后用 IQDB 兜底。
    """
    if not data:
        return ""
    c = cfg if isinstance(cfg, dict) else {}
    if not c.get("enable", True):
        return ""

    sauce_key = _get_key(c, "saucenao_api_key", "saucenao_api_key_env", "SAUCENAO_API_KEY")
    serp_key = _get_key(c, "serpapi_api_key", "serpapi_api_key_env", "SERPAPI_API_KEY")
    use_sauce = bool(sauce_key)
    use_iqdb = bool(c.get("iqdb", True))
    use_trace = bool(include_tracemoe and c.get("tracemoe", True))
    lens_upload = bool(c.get("serpapi_upload_fallback", True))
    use_lens = bool(serp_key and (lens_upload or _is_public_http_url(image_url)))
    if not (use_sauce or use_iqdb or use_trace or use_lens):
        return ""

    iqdb_fallback = bool(c.get("iqdb_fallback", True))
    lens_fallback = bool(c.get("lens_fallback", True))
    digest = hashlib.sha1(data).hexdigest()[:16]
    ckey = (digest, use_sauce, use_iqdb, use_trace, use_lens, iqdb_fallback, lens_fallback)
    now = time.monotonic()
    cached = _CACHE.get(ckey)
    if cached and now - cached[0] < _CACHE_TTL:
        return cached[1]

    timeout = float(c.get("timeout", 14.0))
    iqdb_timeout = min(timeout, float(c.get("iqdb_timeout", 8.0)))
    lens_timeout = max(timeout, float(c.get("lens_timeout", 18.0)))
    sauce_min = float(c.get("saucenao_min_sim", 65.0))
    iqdb_min = float(c.get("iqdb_min_sim", 75.0))
    trace_min = float(c.get("tracemoe_min_sim", 0.87))

    async def _run_sauce():
        if not use_sauce:
            return []
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(_saucenao_sync, data, sauce_key, min_sim=sauce_min, timeout=timeout),
                timeout=timeout + 2.0,
            )
        except Exception as exc:
            log.warning("SauceNAO 以图搜图失败：%s", exc)
            return []

    async def _run_iqdb():
        if not use_iqdb:
            return []
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(_iqdb_sync, data, min_sim=iqdb_min, timeout=iqdb_timeout),
                timeout=iqdb_timeout + 1.5,
            )
        except Exception as exc:
            log.debug("IQDB 以图搜图失败：%s", exc)
            return []

    async def _run_trace():
        if not use_trace:
            return []
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(_tracemoe_sync, data, min_sim=trace_min, timeout=timeout),
                timeout=timeout + 2.0,
            )
        except Exception as exc:
            log.debug("trace.moe 以图搜番失败：%s", exc)
            return []

    async def _run_lens():
        if not use_lens:
            return []
        try:
            return await asyncio.wait_for(
                asyncio.to_thread(
                    _serpapi_lens_sync, image_url, serp_key,
                    data=data, allow_upload=lens_upload, timeout=lens_timeout,
                ),
                timeout=lens_timeout + 12.0,
            )
        except Exception as exc:
            log.warning("Google Lens 以图搜图失败：%s", exc)
            return []

    if use_sauce and lens_fallback:
        # 第一级：免费/高额度优先（SauceNAO + trace.moe），命中直接返回不消耗 Lens 额度
        sauce_hits, trace_hits = await asyncio.gather(_run_sauce(), _run_trace())
        if sauce_hits or trace_hits:
            lens_hits, iqdb_hits = [], []
        else:
            lens_hits = await _run_lens() if use_lens else []
            iqdb_hits = await _run_iqdb() if (use_iqdb and not lens_hits) else []
    elif use_sauce and iqdb_fallback:
        sauce_hits, trace_hits, lens_hits = await asyncio.gather(
            _run_sauce(), _run_trace(), _run_lens()
        )
        iqdb_hits = await _run_iqdb() if (use_iqdb and not (sauce_hits or trace_hits or lens_hits)) else []
    else:
        sauce_hits, iqdb_hits, trace_hits, lens_hits = await asyncio.gather(
            _run_sauce(), _run_iqdb(), _run_trace(), _run_lens()
        )

    out = format_results(sauce_hits, trace_hits, iqdb_hits=iqdb_hits, lens_hits=lens_hits)
    _CACHE[ckey] = (now, out)
    if len(_CACHE) > 120:
        oldest = min(_CACHE, key=lambda k: _CACHE[k][0])
        _CACHE.pop(oldest, None)
    return out
