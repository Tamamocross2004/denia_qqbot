"""群友分享的视频：抓链接 → 读元数据 → 必要时听声音。

三层，按代价递增：

  links(evt)        从消息段里挖链接（text / json 卡片 / xml / share / video 段）
  fetch(url)        B站 API 拿标题、UP主、时长、播放、简介、热评（1 秒级）
  transcript(...)   下音频跑 ASR（分钟级），结果落库，同一个视频只跑一次

设计取舍：
- **只要音频**，不下整段视频。B站的 dash.audio 免登录就能拿（30216/30232），
  10 分钟视频约 5MB，比视频小两个数量级。
- **ASR 用 CPU int8**。这台机器的 8GB 显存要留给语音合成，而且 ctranslate2
  在 Windows 上还缺 cublas64_12.dll；实测 small 模型 CPU 上 RTF≈0.18
  （137 秒音频 25 秒出稿），够用。
- **绕开 PyAV**。av 19 与 faster-whisper 1.2 不兼容（decode_audio 传
  metadata_errors 会 TypeError），所以自己用 wave + numpy 喂 float32 数组。
- **模型走 hf-mirror，且禁掉 Xet**（hf-xet 对镜像返回 401）。
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import wave
import xml.etree.ElementTree as ET
import zlib
from collections import Counter
from pathlib import Path

import store

BASE = Path(__file__).resolve().parent
ROOT = BASE.parent
CACHE_DIR = BASE / "logs" / "video"

# 模型下载走镜像；Xet 存储对镜像返回 401，必须关掉
os.environ.setdefault("HF_ENDPOINT", "https://hf-mirror.com")
os.environ.setdefault("HF_HUB_DISABLE_XET", "1")
os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")

# B站的 WAF 对「完整的 Chrome UA」回 412，反而只认最朴素的 Mozilla/5.0（实测）。
# 普通网页再去用像浏览器的 UA。
UA = "Mozilla/5.0"
UA_BROWSER = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")

# 所有请求都显式绕开系统代理：本机的 Clash 会把 B站/CDN 也塞进代理，反而更慢
_OPEN = urllib.request.build_opener(urllib.request.ProxyHandler({}))

LINKS_RE = re.compile(r"https?://[^\s，。！？；：、）】」》\"'<>()\[\]]+")
BVID_RE = re.compile(r"(BV[0-9A-Za-z]{10})")
# 手机分享卡片的 title 常常只是 app 名，不是视频标题
APP_NAMES = {"哔哩哔哩", "bilibili", "哔哩哔哩弹幕网", "QQ", "微信"}
AVID_RE = re.compile(r"(?:^|/)av(\d+)", re.I)
SHORT_HOSTS = ("b23.tv", "bili2233.cn", "bili22.cn", "v.douyin.com", "xhslink.com")

MAX_DOWNLOAD = 60 * 1024 * 1024      # 音频最多下 60MB（约 2 小时 64kbps）
ASR_SAMPLE_RATE = 16000

_model_lock = threading.Lock()
_model = None
_model_cfg: tuple | None = None
_asr_lock = threading.Lock()          # 同一时刻只跑一个转写，别把 CPU 打满


# ---------- 从消息里挖链接 ----------

def _clean_url(u: str) -> str:
    u = (u or "").strip().strip("<>\"'")
    for tail in ("。", "，", "！", "？", "；", "：", ")", "）", "】", "》"):
        if u.endswith(tail):
            u = u[:-1]
    return u


def _urls_in(raw: str) -> list[str]:
    """把字符串里的 http(s) 链接都挖出来。

    小程序卡片经常把目标链接塞进 mqqapi:// 的查询参数里、还是 URL 编码过的
    （...%3A%2F%2Fwww.bilibili.com%2Fvideo%2FBV...），所以解一次码再找一遍。
    """
    if not raw:
        return []
    text = raw.replace("&amp;", "&").replace("\\/", "/")
    found = [_clean_url(u) for u in LINKS_RE.findall(text)]
    if not found:
        try:
            decoded = urllib.parse.unquote(text)
        except Exception:
            decoded = text
        if decoded != text:
            found = [_clean_url(u) for u in LINKS_RE.findall(decoded)]
    return found


def _from_json_seg(raw: str) -> list[dict]:
    """QQ 的分享卡片：json 段里的 data.data 是一串 JSON。"""
    out: list[dict] = []
    try:
        obj = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return [{"url": u, "title": ""} for u in _urls_in(raw)]

    meta = obj.get("meta") or {}
    # news/detail_1 是站外链接卡片，music/video 是站内内容卡片
    for key in ("news", "detail_1", "music", "video", "ark"):
        item = meta.get(key)
        if not isinstance(item, dict):
            continue
        url = (item.get("jumpUrl") or item.get("qqdocurl")
               or item.get("url") or "")
        title = (item.get("title") or "").strip()
        desc = (item.get("desc") or item.get("summary") or "").strip()
        # 手机分享的卡片 title 往往是「哔哩哔哩」这种 app 名，真标题在 desc 里
        if title in APP_NAMES and desc:
            title = desc
        if not url.startswith("http"):
            # 小程序卡片：mqqapi://... 里可能嵌着编码过的目标链接
            for u in _urls_in(str(item)):
                if "bilibili.com" in u or video_id(u):
                    url = u
                    break
        if url.startswith("http"):
            out.append({"url": _clean_url(url), "title": title[:120]})
    if not out:
        # 过滤地图位置卡片等明确非视频小程序，不刷 video-unparsed.jsonl
        app_id = str(obj.get("app") or "").lower()
        if app_id in ("com.tencent.map", "com.tencent.mobileqq.reading", "com.tencent.structmsg"):
            return []
        for u in _urls_in(raw):
            out.append({"url": u, "title": ""})
    return out


_VIDEO_HOSTS = (
    "bilibili.com", "b23.tv", "bili2233.cn", "bili22.cn",
    "douyin.com", "v.douyin.com", "iesdouyin.com",
    "youtube.com", "youtu.be", "kuaishou.com", "ixigua.com", "acfun.cn",
)


def is_video_link(item: dict) -> bool:
    """判断 links() 抽出来的条目是不是明确的视频卡片/直传视频/视频站链接。"""
    if not isinstance(item, dict):
        return False
    if item.get("direct"):
        return True
    url = str(item.get("url") or "")
    if not url.startswith("http"):
        return False
    if video_id(url):
        return True
    host = urllib.parse.urlparse(url).netloc.lower()
    return any(h in host for h in _VIDEO_HOSTS)


def _from_xml_seg(raw: str) -> list[dict]:
    """老式 xml 卡片：url 藏在属性里，标题在 <title> 里。"""
    text = (raw or "").replace("&amp;", "&")
    title = ""
    m = re.search(r"<title>([^<]{1,120})</title>", text)
    if m:
        title = m.group(1).strip()
    out = []
    for u in re.findall(r'url="(https?://[^"]+)"', text):
        out.append({"url": _clean_url(u), "title": title})
    if not out:
        for u in _urls_in(text):
            if "qun.qq.com" in u or "ti.qq.com" in u:      # 卡片自己的装饰链
                continue
            out.append({"url": u, "title": title})
    return out


def _dump_card(kind: str, data: dict) -> None:
    """认不出来的卡片存一份原始结构，下次照着它补解析。

    手机 QQ 和小程序的卡片结构跟电脑端不一样，光靠猜补不完。
    """
    try:
        path = BASE / "logs" / "video-unparsed.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and path.stat().st_size > 512 * 1024:
            path.replace(path.with_name("video-unparsed.1.jsonl"))
        trimmed = {}
        for k, v in (data or {}).items():
            trimmed[k] = v[:2000] if isinstance(v, str) else v
        line = json.dumps({"ts": int(time.time()), "type": kind, "data": trimmed},
                          ensure_ascii=False)
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except Exception:
        pass


def links(evt: dict) -> list[dict]:
    """把一条消息里能当视频/链接看的东西都挖出来，按出现顺序去重。"""
    raw: list[dict] = []
    for seg in evt.get("message") or []:
        if not isinstance(seg, dict):
            continue
        kind = seg.get("type")
        data = seg.get("data") or {}
        got: list[dict] = []
        if kind == "text":
            got = [{"url": u, "title": ""} for u in _urls_in(data.get("text") or "")]
        elif kind == "json":
            got = _from_json_seg(str(data.get("data") or ""))
        elif kind == "xml":
            got = _from_xml_seg(str(data.get("data") or ""))
        elif kind == "share":
            url = str(data.get("url") or "")
            if url.startswith("http"):
                got = [{"url": _clean_url(url),
                        "title": str(data.get("title") or "")[:120]}]
        elif kind == "video":
            url = str(data.get("url") or "")
            if url.startswith("http"):
                # 群友直接发的视频文件：不用元数据，下下来自己抽音轨
                got = [{"url": _clean_url(url), "title": "[群里的视频]",
                        "direct": True}]
        if kind in ("json", "xml", "share", "video") and not got:
            _dump_card(kind, data)
        raw += got

    seen: set[str] = set()
    out: list[dict] = []
    for item in raw:
        url = item.get("url") or ""
        if not url.startswith("http"):
            continue
        key = video_id(url) or url
        if key in seen:
            continue
        seen.add(key)
        item["url"] = url
        out.append(item)
    return out


def brief_of(seg: dict) -> str:
    """给群聊缓冲用的一行摘要，不联网。"""
    kind = seg.get("type")
    data = seg.get("data") or {}
    items: list[dict] = []
    if kind == "json":
        items = _from_json_seg(str(data.get("data") or ""))
    elif kind == "xml":
        items = _from_xml_seg(str(data.get("data") or ""))
    elif kind == "share":
        items = [{"url": str(data.get("url") or ""),
                  "title": str(data.get("title") or "")}]
    elif kind == "video":
        items = [{"url": str(data.get("url") or ""), "title": "[QQ 视频]"}]
    if not items:
        return "[链接]"
    first = items[0]
    title = (first.get("title") or "").strip()
    if title:
        return f"[视频] {title[:40]}"
    host = urllib.parse.urlparse(first.get("url") or "").netloc or "链接"
    return f"[链接] {host}"


# ---------- 平台识别 ----------

def video_id(url: str) -> str | None:
    """能一眼看出是哪个视频就返回稳定 id，否则 None（短链要先解析）。"""
    if not url:
        return None
    m = BVID_RE.search(url)
    if m:
        return m.group(1)
    if "bilibili.com" in url:
        m = AVID_RE.search(url)
        if m:
            return f"av{m.group(1)}"
    if "youtu.be/" in url or "youtube.com/watch" in url:
        m = re.search(r"(?:v=|youtu\.be/)([A-Za-z0-9_-]{11})", url)
        if m:
            return f"yt:{m.group(1)}"
    if "douyin.com" in url:
        m = re.search(r"/video/(\d+)", url)
        if m:
            return f"dy:{m.group(1)}"
    return None


def _resolve_short(url: str, timeout: float = 8.0) -> str:
    """b23.tv / v.douyin.com 这类短链跟一次跳转。"""
    host = urllib.parse.urlparse(url).netloc.lower()
    if not any(h in host for h in SHORT_HOSTS):
        return url
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with _OPEN.open(req, timeout=timeout) as resp:
            return resp.geturl() or url
    except Exception:
        return url


# ---------- 元数据 ----------

def _get_json(url: str, referer: str = "https://www.bilibili.com/",
              timeout: float = 10.0) -> dict:
    req = urllib.request.Request(url, headers={
        "User-Agent": UA, "Referer": referer, "Accept": "application/json"})
    with _OPEN.open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def _og_title(url: str, timeout: float = 10.0) -> str:
    """B站以外的页面：抓 og:title，拿不到就拉倒。"""
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with _OPEN.open(req, timeout=timeout) as resp:
            html = resp.read(400 * 1024).decode("utf-8", "replace")
    except Exception:
        return ""
    for pat in (r'property="og:title"\s+content="([^"]{1,160})"',
                r'content="([^"]{1,160})"\s+property="og:title"',
                r"<title>([^<]{1,160})</title>"):
        m = re.search(pat, html, re.I)
        if m:
            return m.group(1).strip()
    return ""


def _bili_meta(url: str) -> dict:
    bvid = video_id(url)
    if not bvid:
        return {}
    if bvid.startswith("av"):
        info = _get_json(f"https://api.bilibili.com/x/web-interface/view?aid={bvid[2:]}")
    else:
        info = _get_json(f"https://api.bilibili.com/x/web-interface/view?bvid={bvid}")
    if info.get("code") != 0:
        return {}
    d = info.get("data") or {}

    # 多 P：链接里带 ?p=2 就取第 2 个分 P 的 cid
    cid = d.get("cid")
    pages = d.get("pages") or []
    if pages:
        m = re.search(r"[?&]p=(\d+)", url)
        idx = int(m.group(1)) - 1 if m else 0
        if 0 <= idx < len(pages):
            cid = pages[idx].get("cid") or cid

    stat = d.get("stat") or {}
    cover = (d.get("pic") or "").strip()
    if cover.startswith("//"):
        cover = "https:" + cover
    elif cover.startswith("http://"):
        cover = "https://" + cover[len("http://"):]
    return {
        "platform": "bilibili",
        "id": d.get("bvid") or bvid,
        "aid": d.get("aid"),
        "cid": cid,
        "title": (d.get("title") or "").strip(),
        "up": ((d.get("owner") or {}).get("name") or "").strip(),
        "seconds": int(d.get("duration") or 0),
        "views": int(stat.get("view") or 0),
        "desc": (d.get("desc") or "").strip(),
        "cover": cover,
        "url": f"https://www.bilibili.com/video/{d.get('bvid') or bvid}",
    }


# ---------- B 站弹幕（高能定位 + 笑点摘要） ----------

_DM_NOISE_EXACT = {
    "打卡", "第一", "前排", "来了", "来啦", "完结撒花", "撒花", "前方高能",
    "高能预警", "弹幕护体", "下次一定", "已三连", "三连", "投币", "关注",
    "求bgm", "bgm", "省流", "空降", "空降成功", "泪目", "破防了", "好活",
    "哈哈", "哈哈哈", "233", "2333", "666", "？？？", "！！！", "。。。",
    "牛逼", "nb", "yyds", "awsl", "草", "艹", "乐", "典", "急", "孝", "蚌",
}
_DM_NOISE_SUBSTR = (
    "点点关注", "办卡", "房管", "超管", "粉丝牌", "礼物", "舰长", "上舰",
    "充电", "一键三连", "求歌名", "背景音乐", "几点下播", "空降坐标", "指路",
)
_DM_PURE_REPEAT_RE = re.compile(r"^(?:[6hH23?？!！.。~～哈呵嘿啊呀哦草艹乐典急wW\s]+)$")
_DM_COLLAPSE_RE = re.compile(r"(.)\1{3,}")


def _fmt_ts(sec: float) -> str:
    s = max(0, int(round(sec)))
    return f"{s // 60:02d}:{s % 60:02d}"


def _clean_danmaku(text: str) -> str:
    t = " ".join((text or "").split()).strip()
    t = _DM_COLLAPSE_RE.sub(r"\1\1\1", t)
    if not (2 <= len(t) <= 45):
        return ""
    low = t.lower()
    if low in _DM_NOISE_EXACT or _DM_PURE_REPEAT_RE.match(t):
        return ""
    if any(bad in low for bad in _DM_NOISE_SUBSTR):
        return ""
    if not re.search(r"[\u4e00-\u9fffA-Za-z]", t):
        return ""
    return t


def fetch_danmaku(cid: int) -> list[tuple[float, str]]:
    """免登录拉取 B 站视频时间轴弹幕 XML，返回按秒数排序的 [(sec, text), ...]。"""
    if not cid:
        return []
    raw = b""
    for u in (
        f"https://comment.bilibili.com/{cid}.xml",
        f"https://api.bilibili.com/x/v1/dm/list.so?oid={cid}",
    ):
        req = urllib.request.Request(
            u, headers={"User-Agent": UA, "Referer": "https://www.bilibili.com/"}
        )
        try:
            with _OPEN.open(req, timeout=10) as resp:
                raw = resp.read(8 * 1024 * 1024)
            if raw:
                break
        except Exception:
            continue
    if not raw:
        return []

    xml_bytes = raw
    for wbits in (-zlib.MAX_WBITS, zlib.MAX_WBITS | 16, zlib.MAX_WBITS):
        try:
            xml_bytes = zlib.decompress(raw, wbits)
            break
        except zlib.error:
            continue

    try:
        root = ET.fromstring(xml_bytes.decode("utf-8", "replace"))
    except ET.ParseError:
        return []

    items: list[tuple[float, str]] = []
    for d in root.findall("d"):
        txt = (d.text or "").strip()
        p_attr = d.attrib.get("p") or ""
        if not txt or not p_attr:
            continue
        try:
            sec = float(p_attr.split(",", 1)[0])
        except ValueError:
            continue
        items.append((sec, txt))
    items.sort(key=lambda x: x[0])
    return items


def analyze_danmaku(items: list[tuple[float, str]], duration: int = 0) -> dict:
    """按自适应时间窗口找出弹幕密度峰值（高能时刻）与代表弹幕。"""
    if not items:
        return {"count": 0, "peaks": [], "highlights": []}

    dur = max(int(duration or 0), int(items[-1][0]) + 1)
    win = max(6, min(20, int(dur / 12) or 10))
    buckets: dict[int, list[tuple[float, str]]] = {}
    cleaned_all: list[str] = []
    for sec, raw in items:
        if dur > 0 and sec > dur + 5:
            continue
        cleaned = _clean_danmaku(raw)
        if not cleaned:
            continue
        cleaned_all.append(cleaned)
        bidx = int(sec // win)
        buckets.setdefault(bidx, []).append((sec, cleaned))

    if not buckets:
        return {"count": len(items), "peaks": [], "highlights": []}

    # 按窗口内有效弹幕数倒序挑最多 3 个彼此拉开的峰值，防全挤在同一段
    ranked = sorted(buckets.items(), key=lambda kv: len(kv[1]), reverse=True)
    min_gap = max(10.0, dur * 0.14)
    chosen: list[tuple[float, list[tuple[float, str]]]] = []
    for _bidx, group in ranked:
        if len(group) < 2 and len(items) >= 15:
            continue
        center = group[len(group) // 2][0]
        if any(abs(center - prev_t) < min_gap for prev_t, _ in chosen):
            continue
        chosen.append((center, group))
        if len(chosen) >= 3:
            break
    chosen.sort(key=lambda x: x[0])

    peaks: list[float] = []
    highlights: list[str] = []
    for center, group in chosen:
        peaks.append(center)
        # 挑该高能窗口内最有代表性的 3 条去重弹幕（高频优先，其次适中长度）
        cnt = Counter(txt for _, txt in group)
        top_msgs = [
            msg for msg, _ in sorted(
                cnt.items(),
                key=lambda kv: (-kv[1], abs(len(kv[0]) - 10)),
            )[:3]
        ]
        if top_msgs:
            highlights.append(f"{_fmt_ts(center)}（{len(group)}条）：{' / '.join(top_msgs)}")

    # 若未形成明显局部峰（如超短视频或弹幕稀疏），至少摘几条全片高频有效弹幕
    if not highlights and cleaned_all:
        cnt = Counter(cleaned_all)
        top_all = [msg for msg, _ in cnt.most_common(4)]
        if top_all:
            highlights.append("全片弹幕：" + " / ".join(top_all))

    return {"count": len(items), "peaks": peaks, "highlights": highlights}


def _bili_hot(info: dict, limit: int = 3) -> list[str]:
    aid = info.get("aid")
    if not aid:
        return []
    try:
        data = _get_json("https://api.bilibili.com/x/v2/reply"
                         f"?type=1&oid={aid}&sort=2&ps={max(1, limit)}&pn=1")
    except Exception:
        return []
    if data.get("code") != 0:
        return []
    out = []
    for r in ((data.get("data") or {}).get("replies") or [])[:limit]:
        msg = ((r.get("content") or {}).get("message") or "").replace("\n", " ").strip()
        if msg:
            out.append(f"{r.get('like') or 0} 赞：{msg[:80]}")
    return out


def _direct_info(url: str, title: str = "") -> dict:
    """群友直接发的视频文件：没有页面元数据，靠 ffmpeg 抽音轨。"""
    import hashlib
    return {
        "platform": "QQ视频",
        "id": "qq:" + hashlib.md5(url.encode("utf-8")).hexdigest()[:16],
        "title": title or "群里发的视频",
        "up": "", "seconds": 0, "views": 0, "desc": "", "url": url,
        "hot": [], "audio": True, "direct": True,
    }


def fetch(url: str, title: str = "", direct: bool = False) -> dict:
    """同步抓元数据（在线程里跑）。失败返回带 error 的 dict。"""
    if direct:
        return _direct_info(url, title)
    url = _resolve_short(url)
    if "bilibili.com" in url or video_id(url) or "b23.tv" in url:
        info = _bili_meta(url)
        if info:
            info["hot"] = _bili_hot(info)
            try:
                dm = analyze_danmaku(fetch_danmaku(int(info.get("cid") or 0)),
                                     int(info.get("seconds") or 0))
                info["danmaku_count"] = dm["count"]
                info["danmaku_peaks"] = dm["peaks"]
                info["danmaku_highlights"] = dm["highlights"]
            except Exception:
                info["danmaku_count"] = 0
                info["danmaku_peaks"] = []
                info["danmaku_highlights"] = []
            info["audio"] = True
            return info
    title = _og_title(url)
    return {
        "platform": "其它",
        "id": video_id(url) or url,
        "title": title,
        "up": "",
        "seconds": 0,
        "views": 0,
        "desc": "",
        "url": url,
        "hot": [],
        "audio": False,
    }


# ---------- 音频 / ASR ----------

def _ffmpeg() -> str | None:
    for p in (ROOT / "tts" / "bin" / "ffmpeg.exe", ROOT / "tts" / "ffmpeg.exe"):
        if p.exists():
            return str(p)
    return shutil.which("ffmpeg")


def _bili_audio_url(info: dict) -> str:
    data = _get_json("https://api.bilibili.com/x/player/playurl"
                     f"?bvid={info['id']}&cid={info['cid']}&fnval=16",
                     referer=info.get("url") or "https://www.bilibili.com/")
    dash = ((data.get("data") or {}).get("dash") or {})
    audios = dash.get("audio") or []
    if not audios:
        return ""
    # 取码率最高的那路
    best = max(audios, key=lambda a: int(a.get("bandwidth") or 0))
    return best.get("baseUrl") or best.get("base_url") or ""


def _download(url: str, dst: Path, referer: str) -> int:
    req = urllib.request.Request(url, headers={
        "User-Agent": UA, "Referer": referer or "https://www.bilibili.com/"})
    total = 0
    with _OPEN.open(req, timeout=30) as resp, open(dst, "wb") as fh:
        while True:
            chunk = resp.read(256 * 1024)
            if not chunk:
                break
            fh.write(chunk)
            total += len(chunk)
            if total > MAX_DOWNLOAD:
                break
    return total


def _to_wav(src: Path, dst: Path, max_seconds: int) -> bool:
    exe = _ffmpeg()
    if not exe:
        return False
    cmd = [exe, "-hide_banner", "-loglevel", "error", "-y", "-i", str(src)]
    if max_seconds > 0:
        cmd += ["-t", str(max_seconds)]
    cmd += ["-ac", "1", "-ar", str(ASR_SAMPLE_RATE), str(dst)]
    r = subprocess.run(cmd, capture_output=True, text=True,
                       creationflags=0x08000000, encoding="utf-8", errors="ignore")
    return r.returncode == 0 and dst.exists()


def _read_wav(path: Path):
    with wave.open(str(path), "rb") as w:
        if w.getnchannels() != 1 or w.getframerate() != ASR_SAMPLE_RATE:
            raise ValueError("需要 16k 单声道 wav")
        raw = w.readframes(w.getnframes())
    import numpy as np
    return np.frombuffer(raw, dtype=np.int16).astype("float32") / 32768.0


def _whisper(asr: dict):
    """懒加载模型。第一次会读本地缓存（small 约 464MB）。"""
    global _model, _model_cfg
    key = (str(asr.get("model") or "small"),
           str(asr.get("device") or "cpu"),
           str(asr.get("compute_type") or "int8"))
    with _model_lock:
        if _model is None or _model_cfg != key:
            from faster_whisper import WhisperModel
            _model = WhisperModel(key[0], device=key[1], compute_type=key[2])
            _model_cfg = key
        return _model


def _format_timed_chunks(segs: list[tuple[float, str]], block_sec: int = 30) -> str:
    """把带时间戳的字幕/转写片段按每 ~30 秒归并成带 [MM:SS] 锚点的文本。

    短于 45 秒的视频不加时间戳，保持紧凑。
    """
    clean = [(float(s), (t or "").strip()) for s, t in segs if (t or "").strip()]
    if not clean:
        return ""
    max_sec = max(s for s, _ in clean)
    if max_sec < 45:
        return "".join(t for _, t in clean).strip()

    out: list[str] = []
    cur_mark = -1
    cur_buf: list[str] = []
    for sec, txt in clean:
        mark = int(sec // block_sec) * block_sec
        if mark != cur_mark:
            if cur_buf:
                out.append(f"[{_fmt_ts(cur_mark)}] " + "".join(cur_buf).strip())
                cur_buf = []
            cur_mark = mark
        cur_buf.append(txt)
    if cur_buf:
        out.append(f"[{_fmt_ts(cur_mark)}] " + "".join(cur_buf).strip())
    return "\n".join(out).strip()


def _bili_subtitle(info: dict, max_seconds: int = 600) -> str:
    """优先尝试拉取 B 站官方 CC / AI 字幕（1 秒出稿，免跑 CPU Whisper）。

    免登录可抓公开 CC 字幕；若在 .env 配置了 BILI_SESSDATA 也可顺带拿到 AI 字幕。
    拿不到则返回空串，自动回退本地 ASR。
    """
    if not info or info.get("platform") != "bilibili" or not info.get("cid"):
        return ""
    headers = {
        "User-Agent": UA,
        "Referer": info.get("url") or "https://www.bilibili.com/",
        "Accept": "application/json",
    }
    sess = (os.environ.get("BILI_SESSDATA") or "").strip()
    if sess:
        headers["Cookie"] = f"SESSDATA={sess}"
    try:
        req = urllib.request.Request(
            f"https://api.bilibili.com/x/player/v2?bvid={info['id']}&cid={info['cid']}",
            headers=headers,
        )
        with _OPEN.open(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8", "replace"))
    except Exception:
        return ""
    if data.get("code") != 0:
        return ""
    subs = ((data.get("data") or {}).get("subtitle") or {}).get("subtitles") or []
    if not subs:
        return ""

    # 语言优先级：简体中文 > AI 中文 > 繁体中文 > 英语 > 日语 > 第一条
    pref = ("zh-CN", "zh-Hans", "ai-zh", "zh-Hant", "zh", "en-US", "en", "ja")
    def _rank(item: dict) -> int:
        lan = str(item.get("lan") or "")
        for i, p in enumerate(pref):
            if lan.lower() == p.lower():
                return i
        return len(pref)

    chosen = sorted(subs, key=_rank)[0]
    sub_url = str(chosen.get("subtitle_url") or "").strip()
    if not sub_url:
        return ""
    if sub_url.startswith("//"):
        sub_url = "https:" + sub_url
    try:
        sub_json = _get_json(sub_url, referer=info.get("url") or "https://www.bilibili.com/", timeout=10)
    except Exception:
        return ""
    body = sub_json.get("body") or []
    segs: list[tuple[float, str]] = []
    for item in body:
        try:
            start = float(item.get("from") or 0)
        except (TypeError, ValueError):
            start = 0.0
        if max_seconds > 0 and start > max_seconds:
            break
        content = str(item.get("content") or "").strip()
        if content:
            segs.append((start, content + " "))
    return _format_timed_chunks(segs)


def _asr_file(wav: Path, asr: dict, hint: str = "") -> str:
    """转写（自动语言检测 + 按 ~30s 保留时间戳）。

    - 检测到中文时附带中文简体提示与视频标题当专有名词锚；
    - 检测到日语/英语等外语时按原语种转写，不再强行套 language="zh" 导致乱码同音字。
    """
    hint = (hint or "").strip()
    with _asr_lock:
        model = _whisper(asr)
        audio = _read_wav(wav)

        # 自动语言检测（仅编码前 30s，开销极低）
        detected_lang = "zh"
        detected_prob = 0.0
        try:
            if hasattr(model, "detect_language"):
                detected_lang, detected_prob, _ = model.detect_language(audio)
        except Exception:
            detected_lang, detected_prob = "zh", 0.0

        has_cn_title = bool(re.search(r"[\u4e00-\u9fff]", hint))
        use_zh = (
            detected_lang in ("zh", "yue")
            or (detected_prob < 0.55 and has_cn_title)
        )
        if use_zh:
            lang_arg = "zh"
            prompt = "以下是普通话的句子，用简体中文。"
            if hint:
                prompt += f"视频标题：{hint[:40]}。"
        else:
            lang_arg = detected_lang or None
            prompt = hint[:40] if hint else None

        segs, _info = model.transcribe(
            audio, language=lang_arg, vad_filter=True, beam_size=5,
            initial_prompt=prompt)
        timed = [(float(s.start), s.text) for s in segs if (s.text or "").strip()]
        text = _format_timed_chunks(timed)
        if text and not use_zh and detected_lang:
            return f"[音频语言：{detected_lang}]\n{text}"
        return text


# 转写策略一改（提示词、模型），旧缓存就不该再用了：把它编进 key
CACHE_VER = "v3"
_TRANSCRIBE_VER_DOC = "v3 优先B站字幕 + 自动语种检测 + 30s时间戳分段"


def cache_key(info: dict) -> str:
    vid = str(info.get("id") or "")
    return f"{vid}@{CACHE_VER}" if vid else ""


def cached(info: dict) -> str:
    """只取缓存，不触发转写。"""
    key = cache_key(info)
    if not key:
        return ""
    row = store.get_video(key)
    return (row or {}).get("transcript") or ""


def transcribe(info: dict, asr: dict, max_seconds: int = 600) -> str:
    """同步转写（线程里跑）。优先 B 站字幕，否则下载音频跑本地 ASR，结果落库缓存。"""
    vid = cache_key(info)
    if not vid:
        return ""
    cached_row = store.get_video(vid)
    if cached_row and cached_row.get("transcript"):
        return cached_row["transcript"]
    direct = bool(info.get("direct"))
    if not direct and (not info.get("audio") or not info.get("cid")):
        return ""

    # B 站视频先试官方/AI 字幕（免下载、1 秒出稿）
    if not direct and info.get("platform") == "bilibili":
        sub_text = _bili_subtitle(info, max_seconds=max_seconds)
        if sub_text:
            store.save_video(vid, info.get("title") or "", info.get("up") or "",
                             int(info.get("seconds") or 0), sub_text)
            return sub_text

    url = info.get("url") if direct else _bili_audio_url(info)
    if not url:
        return ""

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix="vid_", dir=str(CACHE_DIR)))
    try:
        raw = tmp / "a.m4s"
        wav = tmp / "a.wav"
        _download(url, raw, info.get("url") or "")
        if raw.stat().st_size < 1024:
            return ""
        if not _to_wav(raw, wav, max_seconds):
            return ""
        text = _asr_file(wav, asr, info.get("title") or "")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)

    if text:
        store.save_video(vid, info.get("title") or "", info.get("up") or "",
                         int(info.get("seconds") or 0), text)
    return text


def _get_bytes(url: str, referer: str = "https://www.bilibili.com/",
               timeout: float = 20.0, limit: int = 8 * 1024 * 1024) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": referer})
    with _OPEN.open(req, timeout=timeout) as resp:
        return resp.read(limit)


def _draw_badge(im, label: str) -> None:
    """在缩略图左上角画黑底白字 ASCII 时间/封面水印（不依赖系统中文字体）。"""
    if not label:
        return
    from PIL import ImageDraw
    draw = ImageDraw.Draw(im)
    pad_x, pad_y = 6, 4
    try:
        bbox = draw.textbbox((0, 0), label)
        tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
    except Exception:
        tw, th = len(label) * 7, 12
    draw.rectangle((4, 4, 4 + tw + pad_x * 2, 4 + th + pad_y * 2), fill=(18, 18, 18))
    draw.text((4 + pad_x, 4 + pad_y), label, fill=(255, 255, 255))


def _compose_grid(tiles: list[tuple[object, str]], tile_w: int = 480) -> bytes:
    """把 1~4 张画面统一缩放到同比例并合成单张 2x2（或 1x2）带时间水印网格图。"""
    import io
    from PIL import Image

    if not tiles:
        return b""
    tile_h = max(1, int(round(tile_w * 9 / 16)))
    norm: list[Image.Image] = []
    for im, label in tiles:
        src = im.convert("RGB")
        # 居中裁切到 16:9 或按比例缩进画布，保证 2x2 拼图严丝合缝
        sw, sh = src.size
        scale = min(tile_w / max(sw, 1), tile_h / max(sh, 1))
        nw, nh = max(1, int(round(sw * scale))), max(1, int(round(sh * scale)))
        resized = src.resize((nw, nh), Image.LANCZOS)
        frame = Image.new("RGB", (tile_w, tile_h), (24, 24, 24))
        frame.paste(resized, ((tile_w - nw) // 2, (tile_h - nh) // 2))
        _draw_badge(frame, label)
        norm.append(frame)

    n = len(norm)
    cols = 1 if n == 1 else 2
    rows = 1 if n <= 2 else 2
    gap = 6
    canvas = Image.new("RGB", (cols * tile_w + (cols - 1) * gap,
                               rows * tile_h + (rows - 1) * gap), (36, 36, 36))
    for i, tile in enumerate(norm[:4]):
        r, c = divmod(i, cols)
        canvas.paste(tile, (c * (tile_w + gap), r * (tile_h + gap)))

    buf = io.BytesIO()
    canvas.save(buf, format="JPEG", quality=85)
    return buf.getvalue()


def _probe_duration(src: Path) -> float:
    """用 ffmpeg 解析本地视频文件时长（秒），不依赖 ffprobe。"""
    exe = _ffmpeg()
    if not exe:
        return 0.0
    try:
        r = subprocess.run(
            [exe, "-hide_banner", "-i", str(src)],
            capture_output=True, text=True,
            creationflags=0x08000000, encoding="utf-8", errors="ignore",
            timeout=15,
        )
        m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", r.stderr or "")
        if m:
            return int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))
    except Exception:
        pass
    return 0.0


def _extract_local_frames(src: Path, count: int = 4, width: int = 640, *,
                          grid: bool = True) -> list[bytes]:
    """用 ffmpeg 从本地直传视频文件（QQ 群 .mp4 等）均匀抽取关键帧并可选拼成 2x2 网格图。"""
    exe = _ffmpeg()
    if not exe or count <= 0 or not src.is_file():
        return []

    import io
    from PIL import Image, ImageStat

    dur = _probe_duration(src)
    n = max(1, min(4, int(count)))
    if dur > 1.5:
        ratios = [0.5] if n == 1 else [0.12 + 0.76 * i / (n - 1) for i in range(n)]
        targets = [max(0.2, min(dur - 0.2, dur * r)) for r in ratios]
    else:
        targets = [0.2]

    tiles: list[tuple[Image.Image, str]] = []
    for idx, sec in enumerate(targets):
        out_jpg = src.parent / f"frame_{idx}.jpg"
        cmd = [
            exe, "-hide_banner", "-loglevel", "error", "-y",
            "-ss", f"{sec:.2f}", "-i", str(src),
            "-frames:v", "1", "-q:v", "3", str(out_jpg),
        ]
        try:
            r = subprocess.run(
                cmd, capture_output=True, text=True,
                creationflags=0x08000000, encoding="utf-8", errors="ignore",
                timeout=15,
            )
            if r.returncode != 0 or not out_jpg.is_file():
                continue
            im = Image.open(out_jpg).convert("RGB")
            if sum(ImageStat.Stat(im).stddev) / 3 < 6 and len(targets) > 1:
                continue
            tiles.append((im, _fmt_ts(sec)))
        except Exception:
            continue

    if not tiles:
        return []
    if grid:
        tile_w = min(max(360, int(width)), 520)
        composed = _compose_grid(tiles[:4], tile_w=tile_w)
        return [composed] if composed else []

    out: list[bytes] = []
    for im, _tag in tiles[:n]:
        w = min(width, im.width)
        h = max(1, int(im.height * w / im.width))
        buf = io.BytesIO()
        im.resize((w, h), Image.LANCZOS).save(buf, format="JPEG", quality=82)
        out.append(buf.getvalue())
    return out


def process_direct(info: dict, asr: dict, *, max_seconds: int = 600,
                   want_shots: int = 4, width: int = 640,
                   grid: bool = True, asr_enable: bool = True) -> tuple[str, list[bytes]]:
    """QQ 群直传小视频（direct=True）：一次下载同时完成音频转写 + 关键帧抽取。"""
    url = str(info.get("url") or "")
    vid = cache_key(info)
    cached_text = ""
    if vid:
        row = store.get_video(vid)
        if row and row.get("transcript"):
            cached_text = row["transcript"]

    if not url:
        return cached_text, []

    need_asr = bool(asr_enable and not cached_text)
    need_frames = want_shots > 0
    if not need_asr and not need_frames:
        return cached_text, []

    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix="qqvid_", dir=str(CACHE_DIR)))
    transcript = cached_text
    shots: list[bytes] = []
    try:
        raw = tmp / "v.mp4"
        _download(url, raw, "")
        if not raw.is_file() or raw.stat().st_size < 1024:
            return transcript, shots

        if not info.get("seconds"):
            dur = _probe_duration(raw)
            if dur > 0:
                info["seconds"] = int(round(dur))

        if need_frames:
            shots = _extract_local_frames(raw, count=want_shots, width=width, grid=grid)

        if need_asr:
            wav = tmp / "a.wav"
            if _to_wav(raw, wav, max_seconds):
                transcript = _asr_file(wav, asr, info.get("title") or "")
                if transcript and vid:
                    store.save_video(vid, info.get("title") or "", info.get("up") or "",
                                     int(info.get("seconds") or 0), transcript)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    return transcript, shots


async def process_direct_async(info: dict, asr: dict, *, max_seconds: int = 600,
                               want_shots: int = 4, width: int = 640,
                               grid: bool = True, asr_enable: bool = True) -> tuple[str, list[bytes]]:
    return await asyncio.to_thread(
        process_direct, info, asr,
        max_seconds=max_seconds, want_shots=want_shots, width=width,
        grid=grid, asr_enable=asr_enable,
    )


def frames(info: dict, count: int = 4, width: int = 640, *,
           grid: bool = True, include_cover: bool = True) -> list[bytes]:
    """抽取视频关键画面（B 站封面+弹幕高能帧+多雪碧图；QQ 直传 .mp4 用 ffmpeg 抽帧），默认拼成单张 2x2 时间戳网格图。"""
    if not info:
        return []
    if info.get("direct"):
        _, shots = process_direct(info, {}, want_shots=count, width=width,
                                  grid=grid, asr_enable=False)
        return shots
    if info.get("platform") != "bilibili" or not info.get("cid"):
        return []

    import io
    from PIL import Image, ImageStat

    tiles: list[tuple[Image.Image, str]] = []

    # 1. 高清封面图（占 1 个名额，便于识别封面党/主视觉）
    cover_url = str(info.get("cover") or "").strip()
    if include_cover and cover_url.startswith("http") and count >= 2:
        try:
            craw = _get_bytes(cover_url, info.get("url") or "https://www.bilibili.com/", timeout=12)
            cim = Image.open(io.BytesIO(craw)).convert("RGB")
            tiles.append((cim, "COVER"))
        except Exception:
            pass

    need_shots = max(1, count - len(tiles))

    try:
        data = _get_json("https://api.bilibili.com/x/player/videoshot"
                         f"?bvid={info['id']}&cid={info['cid']}&index=1",
                         referer=info.get("url") or "")
    except Exception:
        data = {}

    if data.get("code") == 0:
        d = data.get("data") or {}
        imgs = d.get("image") or []
        xl = int(d.get("img_x_len") or 10)
        yl = int(d.get("img_y_len") or 10)
        per_sheet = max(1, xl * yl)
        raw_index = d.get("index") or []
        total_cells = min(len(raw_index), len(imgs) * per_sheet) if raw_index else len(imgs) * per_sheet
        if imgs and total_cells > 0:
            dur = int(info.get("seconds") or 0)
            if raw_index and len(raw_index) >= total_cells:
                times = [float(raw_index[k]) for k in range(total_cells)]
            else:
                step_s = (dur / max(total_cells, 1)) if dur > 0 else 5.0
                times = [k * step_s for k in range(total_cells)]

            # 2. 先按时间戳挑选目标格子索引（弹幕高能峰值优先，再全片均匀补齐）
            picked_meta: list[tuple[int, float, bool]] = []  # (cell_k, sec, is_peak)
            used_k: set[int] = set()
            min_idx_gap = max(1, total_cells // (need_shots * 3))

            for peak_sec in (info.get("danmaku_peaks") or []):
                if len(picked_meta) >= need_shots:
                    break
                best_k = min(range(total_cells), key=lambda k: abs(times[k] - float(peak_sec)))
                if any(abs(best_k - prev_k) < min_idx_gap for prev_k, _, _ in picked_meta):
                    continue
                used_k.add(best_k)
                picked_meta.append((best_k, times[best_k], True))

            # 均匀锚点补齐剩余名额（避开最开头 0s 黑屏与最末尾 2% 结尾黑屏）
            if len(picked_meta) < need_shots:
                lo = 1 if total_cells > 4 else 0
                hi = max(lo, total_cells - (2 if total_cells > 6 else 1))
                anchors = [
                    lo + int(round((hi - lo) * (i + 1) / (need_shots + 1)))
                    for i in range(need_shots)
                ]
                for cand_k in anchors:
                    if len(picked_meta) >= need_shots:
                        break
                    if cand_k in used_k or any(abs(cand_k - pk) < min_idx_gap for pk, _, _ in picked_meta):
                        continue
                    used_k.add(cand_k)
                    picked_meta.append((cand_k, times[cand_k], False))

            # 兜底：名额还不够时放宽间距补齐
            if len(picked_meta) < need_shots:
                for k in range(total_cells):
                    if len(picked_meta) >= need_shots:
                        break
                    if k not in used_k:
                        used_k.add(k)
                        picked_meta.append((k, times[k], False))

            picked_meta.sort(key=lambda x: x[0])

            # 3. 仅按需下载命中的那 1~2 张雪碧图
            sheet_cache: dict[int, Image.Image] = {}
            def _load_sheet(sidx: int) -> Image.Image | None:
                if sidx in sheet_cache:
                    return sheet_cache[sidx]
                if not (0 <= sidx < len(imgs)):
                    return None
                su = str(imgs[sidx])
                if su.startswith("//"):
                    su = "https:" + su
                try:
                    raw = _get_bytes(su, info.get("url") or "", timeout=15)
                    im = Image.open(io.BytesIO(raw)).convert("RGB")
                    sheet_cache[sidx] = im
                    return im
                except Exception:
                    return None

            def _crop_cell(k: int) -> Image.Image | None:
                sidx = k // per_sheet
                local_k = k % per_sheet
                sheet = _load_sheet(sidx)
                if sheet is None:
                    return None
                cw, ch = sheet.width / xl, sheet.height / yl
                col, row = local_k % xl, local_k // xl
                cell = sheet.crop((col * cw, row * ch, (col + 1) * cw, (row + 1) * ch))
                if sum(ImageStat.Stat(cell).stddev) / 3 < 8:
                    return None   # 纯色/黑屏跳过
                return cell

            for k, sec, is_peak in picked_meta:
                cell = _crop_cell(k)
                # 恰好撞黑屏时顺移 ±1 格找有效画面
                if cell is None:
                    for delta in (1, -1, 2, -2):
                        nk = k + delta
                        if 0 <= nk < total_cells and nk not in used_k:
                            cell = _crop_cell(nk)
                            if cell is not None:
                                sec = times[nk]
                                break
                if cell is not None:
                    tag = f"{_fmt_ts(sec)} *" if is_peak else _fmt_ts(sec)
                    tiles.append((cell, tag))

    if not tiles:
        return []

    if grid:
        tile_w = min(max(360, int(width)), 520)
        composed = _compose_grid(tiles[:4], tile_w=tile_w)
        return [composed] if composed else []

    out: list[bytes] = []
    for cell, _tag in tiles[:count]:
        w = min(width, cell.width)
        h = max(1, int(cell.height * w / cell.width))
        buf = io.BytesIO()
        cell.resize((w, h), Image.LANCZOS).save(buf, format="JPEG", quality=82)
        out.append(buf.getvalue())
    return out


async def fetch_async(url: str, title: str = "", direct: bool = False) -> dict:
    return await asyncio.to_thread(fetch, url, title, direct)


async def transcript_async(info: dict, asr: dict, max_seconds: int) -> str:
    return await asyncio.to_thread(transcribe, info, asr, max_seconds)


# ---------- 给模型看的文本 ----------

def describe(info: dict, transcript: str = "", *, summary: str = "") -> str:
    if not info:
        return ""
    title = info.get("title") or "（没抓到标题）"
    lines = [f"【群友分享的视频】《{title}》"]
    meta = []
    if info.get("up"):
        meta.append(f"UP主：{info['up']}")
    secs = int(info.get("seconds") or 0)
    if secs:
        meta.append(f"时长 {secs // 60} 分 {secs % 60} 秒")
    if info.get("views"):
        meta.append(f"{info['views']} 播放")
    dm_cnt = int(info.get("danmaku_count") or 0)
    if dm_cnt:
        meta.append(f"{dm_cnt} 条弹幕")
    if info.get("platform") and info["platform"] != "bilibili":
        meta.append(f"平台：{info['platform']}")
    if meta:
        lines.append("｜".join(meta))
    desc = (info.get("desc") or "").strip().replace("\n", " ")
    if desc:
        lines.append(f"简介：{desc[:200]}")
    hot = info.get("hot") or []
    if hot:
        lines.append("【网友热评】")
        lines += [f"- {h}" for h in hot[:3]]
    dm_hi = info.get("danmaku_highlights") or []
    if dm_hi:
        lines.append("【高能弹幕（观众实时反应/笑点）】")
        lines += [f"- {h}" for h in dm_hi[:4]]
    if summary:
        lines.append("【长视频完整内容要点（由全片字幕/转写提炼）】")
        lines.append(summary.strip())
    elif transcript:
        body = transcript
        if len(body) > 1600:
            # 兜底三段采样（开头 + 中段 + 结尾），避免丢掉整个中段
            mid = len(body) // 2
            body = (body[:680]
                    + "\n……（省略）……\n"
                    + body[mid - 240:mid + 240]
                    + "\n……（省略）……\n"
                    + body[-360:])
        lines.append("【音频转写/字幕（按时间分段；机器识别偶有同音错字，大意为准）】")
        lines.append(body)
    elif info.get("audio"):
        lines.append("【音频还没转写，只有标题、热评和弹幕】")
    return "\n".join(lines)


def cleanup(keep_days: int = 7) -> None:
    """顺手清缓存：库里的旧转写 + 残留的临时目录。"""
    try:
        store.prune_video(keep_days)
    except Exception:
        pass
    if not CACHE_DIR.exists():
        return
    cutoff = time.time() - 86400
    for p in CACHE_DIR.iterdir():
        try:
            if p.is_dir() and p.stat().st_mtime < cutoff:
                shutil.rmtree(p, ignore_errors=True)
        except Exception:
            pass


# ---------- 群里发过的视频（主动捡来吐槽用） ----------

_shares: dict[int, list[dict]] = {}
PICKED: dict[int, float] = {}


def note_share(gid, link: dict, uid, nick: str) -> None:
    """记下"谁在哪个群发了什么链接"，只存内存，重启就忘。"""
    if not gid:
        return
    url = link.get("url") or ""
    if not url.startswith("http"):
        return
    bucket = _shares.setdefault(int(gid), [])
    vid = video_id(url) or url
    for item in bucket:
        if item["vid"] == vid:
            item["ts"] = time.time()
            return
    bucket.append({"vid": vid, "url": url, "title": link.get("title") or "",
                   "uid": uid, "nick": nick, "ts": time.time(), "done": False,
                   "direct": bool(link.get("direct"))})
    del bucket[:-8]


def pick_fresh(gid, within: float = 1800) -> dict | None:
    """挑一条还没被她评论过、且是最近发的视频。"""
    if not gid:
        return None
    now = time.time()
    for item in _shares.get(int(gid), []):
        if item.get("done"):
            continue
        if now - item["ts"] > within:
            continue
        return item
    return None


def pick_recent(gid, within: float = 600) -> dict | None:
    """最近发过的那一条，不管她有没有评论过。

    手机 QQ 分享是「先甩一条链接、再单独 @ 一句看看」两步，
    所以被问到时当前消息里多半没有链接，得回头去找上一条。
    """
    if not gid:
        return None
    now = time.time()
    best = None
    for item in _shares.get(int(gid), []):
        if now - item["ts"] <= within:
            best = item
    return best


def mark_done(gid, vid: str) -> None:
    for item in _shares.get(int(gid), []):
        if item["vid"] == vid:
            item["done"] = True
