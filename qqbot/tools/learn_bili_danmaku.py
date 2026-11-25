"""从 B 站主播录播/高能切片的「弹幕 + 热评 + 语音时间轴」中做离线泛化学习。

链路：
  1. 拉视频元数据、热评与全量时间轴弹幕 XML（免登录，绕本机代理）
  2. 规则清洗弹幕（去复读刷屏/抽奖/无意义符号），按 25s 窗口挑出高能爆发片段
  3. 下载音频跑 faster-whisper（可选 --no-asr 跳过），把主播原话与同期弹幕按秒数对齐
  4. 调 DeepSeek 离线泛化提炼（抹除特定主播名字、过滤 QQ 群风控违禁词）：
     - 通用活人接话套路 → 追加进 qqbot/style_examples.json（运行中的 bot 自动热重载）
     - 新鲜社区黑话/烂梗 → 作为待确认候选写入 memory.db（在 记忆管理.bat 中一键勾选入库）

用法示例：
  # 按关键词自动搜 B 站切片并预览提炼结果（不落盘）
  qqbot/.venv/Scripts/python.exe qqbot/tools/learn_bili_danmaku.py --search "异灵术 切片" --limit 2 --dry-run

  # 指定一个或多个 BV 号 / 链接，正式学习入库
  qqbot/.venv/Scripts/python.exe qqbot/tools/learn_bili_danmaku.py BV1xxxxxxxxx

  # 快速模式（只看弹幕 + 热评，不跑语音转写，1 秒一部）
  qqbot/.venv/Scripts/python.exe qqbot/tools/learn_bili_danmaku.py --search "玩机器 切片" --limit 3 --no-asr
"""

from __future__ import annotations

import argparse
import asyncio
import http.cookiejar
import json
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zlib
from collections import Counter
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent      # qqbot/
sys.path.insert(0, str(BASE))

from openai import AsyncOpenAI  # noqa: E402
import store  # noqa: E402
import video  # noqa: E402

STYLE_PATH = BASE / "style_examples.json"
GLOSSARY_PATH = BASE / "glossary.json"
AUTO_GLOSSARY_PATH = BASE / "glossary_auto.json"
MEME_DB_PATH = BASE / "memes.db"
LEARN_LOG_DIR = BASE / "logs" / "bili_learn"
SEARCH_URL = "https://api.deepseek.com/v1/tools/search"

ALLOWED_SCENES = {"战报", "吐槽", "互损", "闲聊"}

# 直播/视频弹幕里高频但对群聊接话毫无价值的纯噪音
NOISE_EXACT = {
    "打卡", "第一", "前排", "来了", "来啦", "完结撒花", "撒花", "前方高能",
    "高能预警", "弹幕护体", "下次一定", "已三连", "三连", "投币", "关注",
    "求bgm", "bgm", "省流", "空降", "空降成功", "泪目", "破防了", "好活",
    "哈哈", "哈哈哈", "233", "2333", "666", "？？？", "！！！", "。。。",
    "牛逼", "nb", "yyds", "awsl", "草", "艹", "乐", "典", "急", "孝", "蚌",
}
NOISE_SUBSTR = (
    "点点关注", "办卡", "房管", "超管", "粉丝牌", "礼物", "舰长", "上舰",
    "充电", "一键三连", "求歌名", "背景音乐", "几点下播", "空降坐标", "指路",
)
PURE_REPEAT_RE = re.compile(r"^(?:[6hH23?？!！.。~～哈呵嘿啊呀哦草艹乐典急wW\s]+)$")
COLLAPSE_REPEAT_RE = re.compile(r"(.)\1{3,}")

DISTILL_PROMPT = """你是中文游戏与直播社区的语感提炼助手。输入是一段视频的标题、热评，以及按时间轴对齐的「主播/视频原话 + 同期观众弹幕」。
你的任务是从中做**去主播化的泛化学习**，服务于一个常驻 QQ 游戏群的熟人乐子人机器人，严禁照搬带特定主播名字的粉丝内部黑话。

请同时输出两类提炼结果（JSON 对象）：

1. "style_examples"（最多 6 条，宁缺毋滥）：
   - 挑出弹幕或热评里**真正灵巧、接地气、像活人随口一刺或神捧哏**的句子，改写/提炼成可在普通 QQ 群复用的「上文情境 → 接话」样本。
   - 必须**彻底抹掉主播真名、外号、房间号和直播专属词**（例如把「戴佳伟又错斩怪发牌员」泛化成「打牌自己算错斩杀，输了还在怪发牌员针对」）。
   - "scene" 只能是：战报、吐槽、互损、闲聊 之一。
   - "prompt"：触发这句接话的通用群友发言或情境描述（10～36 字）。
   - "answer"：接地气的口语接话（5～36 字，少打句号，不要写「跟XX似的」工整作文比喻，不要复读原话加问号）。
   - "keywords"：3～6 个能触发该情境的关键词数组（每个词 2～6 字）。

2. "memes"（最多 4 条，没有就输出空数组 []）：
   - 只提取弹幕/语音里反复出现、具有**圈内特定典故/谐音/造词特征**的新黑话或烂梗。
   - 严禁把普通汉语词汇或常规战术术语（如「非常规」「假动作」「拉胯」「翻盘」「拉枪」）当成梗！跳过「666/破防/红温/急了」这类烂大街旧词，也跳过只有单一主播名字才成立的私人称呼。拿不准或没有新黑话时必须输出 []。
   - 每条包含：
     - "term"：词条名（2～10 字）
     - "meaning"：简明含义（40 字以内）
     - "usage"：群聊里什么情形下顺手能接这个梗（40 字以内）

【安全红线（必须严格过滤）】
- 绝不输出涉政、地域黑、性别对立、生殖器/父母直球脏话、极端人身攻击（避免触发腾讯 QQ 群封号风控）。

只输出合法 JSON 对象，格式如下：
{
  "style_examples": [
    {"scene": "战报", "prompt": "...", "answer": "...", "keywords": ["...", "..."]}
  ],
  "memes": [
    {"term": "...", "meaning": "...", "usage": "..."}
  ]
}"""


def load_env(path: Path) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def load_cfg() -> dict:
    p = BASE / "config.json"
    if not p.exists():
        p = BASE / "config.example.json"
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return {}


def fetch_danmaku(cid: int) -> list[tuple[float, str]]:
    """拉取 B 站视频全量弹幕 XML，返回按出现秒数排序的 [(sec, text), ...]。"""
    urls = (
        f"https://comment.bilibili.com/{cid}.xml",
        f"https://api.bilibili.com/x/v1/dm/list.so?oid={cid}",
    )
    raw = b""
    for u in urls:
        req = urllib.request.Request(
            u, headers={"User-Agent": video.UA, "Referer": "https://www.bilibili.com/"}
        )
        try:
            with video._OPEN.open(req, timeout=15) as resp:
                raw = resp.read(16 * 1024 * 1024)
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


def clean_danmaku_text(text: str) -> str:
    """单条弹幕清洗；属于纯噪音则返回空串。"""
    t = " ".join((text or "").split()).strip()
    t = COLLAPSE_REPEAT_RE.sub(r"\1\1\1", t)
    if not (3 <= len(t) <= 45):
        return ""
    low = t.lower()
    if low in NOISE_EXACT or PURE_REPEAT_RE.match(t):
        return ""
    if any(bad in low for bad in NOISE_SUBSTR):
        return ""
    # 纯数字或纯 ASCII 符号
    if not re.search(r"[\u4e00-\u9fffA-Za-z]", t):
        return ""
    return t


def build_high_energy_windows(
    danmaku: list[tuple[float, str]],
    speech_segs: list[tuple[float, float, str]],
    *,
    window_sec: int = 25,
    max_windows: int = 8,
) -> list[dict]:
    """按固定窗口聚合清洗后的弹幕，挑出信息密度最高的片段并对齐语音转写。"""
    buckets: dict[int, list[str]] = {}
    for sec, raw in danmaku:
        cleaned = clean_danmaku_text(raw)
        if not cleaned:
            continue
        idx = max(0, int(sec // window_sec))
        buckets.setdefault(idx, []).append(cleaned)

    scored: list[tuple[float, int, list[str]]] = []
    for idx, lines in buckets.items():
        counts = Counter(lines)
        # 25 秒内完全相同刷超过 20 次的多半是抽奖口令，剔掉
        valid = [(txt, cnt) for txt, cnt in counts.most_common() if cnt <= 20]
        if len(valid) < 3:
            continue
        # 优先挑既有不同观点又有适度共鸣复读（2~8 次）的高能窗口
        resonance = sum(min(cnt - 1, 4) for _, cnt in valid if cnt >= 2)
        score = len(valid) + 0.8 * resonance
        formatted = [f"{txt} (×{cnt})" if cnt >= 2 else txt for txt, cnt in valid[:18]]
        scored.append((score, idx, formatted))

    scored.sort(key=lambda x: x[0], reverse=True)
    chosen = sorted(scored[:max_windows], key=lambda x: x[1])

    windows: list[dict] = []
    for _score, idx, dm_lines in chosen:
        t0 = idx * window_sec
        t1 = t0 + window_sec
        spoken = [
            txt for s_start, s_end, txt in speech_segs
            if s_end >= (t0 - 5) and s_start <= (t1 + 2) and txt
        ]
        mm0, ss0 = divmod(t0, 60)
        mm1, ss1 = divmod(t1, 60)
        win = {
            "time": f"{mm0:02d}:{ss0:02d}-{mm1:02d}:{ss1:02d}",
            "danmaku": dm_lines,
        }
        if spoken:
            win["speech"] = " ".join(spoken)[:320]
        windows.append(win)
    return windows


def peak_danmaku_second(danmaku: list[tuple[float, str]], window_sec: int = 25) -> int:
    """找出全片有效弹幕最密集的时间窗口起点（秒），方便长视频精准截取高能音轨。"""
    buckets: Counter[int] = Counter()
    for sec, raw in danmaku:
        if clean_danmaku_text(raw):
            buckets[max(0, int(sec // window_sec))] += 1
    if not buckets:
        return 0
    best_idx, _ = buckets.most_common(1)[0]
    return best_idx * window_sec


def _to_wav_slice(src: Path, dst: Path, start_sec: int, max_seconds: int) -> bool:
    exe = video._ffmpeg()
    if not exe:
        return False
    import subprocess
    cmd = [exe, "-hide_banner", "-loglevel", "error", "-y"]
    if start_sec > 0:
        cmd += ["-ss", str(start_sec)]
    cmd += ["-i", str(src)]
    if max_seconds > 0:
        cmd += ["-t", str(max_seconds)]
    cmd += ["-ac", "1", "-ar", str(video.ASR_SAMPLE_RATE), str(dst)]
    r = subprocess.run(cmd, capture_output=True, text=True,
                       creationflags=0x08000000, encoding="utf-8", errors="ignore")
    return r.returncode == 0 and dst.exists()


def transcribe_segments(
    info: dict, asr_cfg: dict, max_seconds: int = 900, start_sec: int = 0
) -> list[tuple[float, float, str]]:
    """下载音频并跑 faster-whisper，返回带全片绝对秒数的 [(start, end, text), ...]。"""
    url = video._bili_audio_url(info)
    if not url:
        return []
    video.CACHE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix="dm_asr_", dir=str(video.CACHE_DIR)))
    try:
        raw = tmp / "a.m4s"
        wav = tmp / "a.wav"
        video._download(url, raw, info.get("url") or "")
        if not raw.exists() or raw.stat().st_size < 1024:
            return []
        if not _to_wav_slice(raw, wav, start_sec, max_seconds):
            return []
        prompt = "以下是普通话的句子，用简体中文。"
        title = (info.get("title") or "").strip()
        if title:
            prompt += f"视频标题：{title[:40]}。"
        with video._asr_lock:
            model = video._whisper(asr_cfg)
            audio = video._read_wav(wav)
            segs, _ = model.transcribe(
                audio, language="zh", vad_filter=True, beam_size=5, initial_prompt=prompt
            )
            return [
                (float(s.start) + start_sec, float(s.end) + start_sec, s.text.strip())
                for s in segs if s.text.strip()
            ]
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


_bili_cookie_cache: str = ""


def _bili_guest_cookie() -> str:
    global _bili_cookie_cache
    if _bili_cookie_cache:
        return _bili_cookie_cache
    req = urllib.request.Request(
        "https://api.bilibili.com/x/frontend/finger/spi",
        headers={"User-Agent": video.UA_BROWSER, "Referer": "https://www.bilibili.com/"},
    )
    try:
        with video._OPEN.open(req, timeout=10) as resp:
            spi = json.loads(resp.read().decode("utf-8", "replace")).get("data") or {}
        b3, b4 = spi.get("b_3") or "", spi.get("b_4") or ""
        if b3:
            _bili_cookie_cache = f"buvid3={b3}; buvid4={b4}"
    except Exception:
        pass
    return _bili_cookie_cache


def search_bili_bvids(
    query: str,
    api_key: str,
    limit: int = 3,
    min_danmaku: int = 30,
    *,
    skip_learned: bool = True,
    exclude: str = "",
) -> list[str]:
    """用 B 站原生搜索（综合近期热门 + 高播切片）挑选未学过的高弹幕切片，失败回退 DeepSeek 搜索。"""
    import math
    ranked: list[tuple[float, int, int, str, str]] = []
    seen: set[str] = set()
    cookie = _bili_guest_cookie()
    excl_words = [w.strip() for w in exclude.split(",") if w.strip()]

    # 1. B 站原生搜索：totalrank（近期热门个人切片优先）+ click（代表性高播切片）
    if cookie:
        kw = urllib.parse.quote(query)
        for order in ("totalrank", "click"):
            url = (
                f"https://api.bilibili.com/x/web-interface/search/type"
                f"?search_type=video&keyword={kw}&order={order}&page=1"
            )
            req = urllib.request.Request(
                url,
                headers={
                    "User-Agent": video.UA_BROWSER,
                    "Referer": "https://search.bilibili.com/",
                    "Cookie": cookie,
                },
            )
            try:
                with video._OPEN.open(req, timeout=12) as resp:
                    res = json.loads(resp.read().decode("utf-8", "replace"))
                for idx, row in enumerate((res.get("data") or {}).get("result") or []):
                    bvid = str(row.get("bvid") or "").strip()
                    if not bvid or bvid in seen:
                        continue
                    seen.add(bvid)
                    if skip_learned and (LEARN_LOG_DIR / f"{bvid}.json").exists():
                        continue
                    dm_cnt = int(row.get("video_review") or 0)
                    views = int(row.get("play") or 0)
                    title = re.sub(r"<[^>]+>", "", str(row.get("title") or "")).strip()
                    author = str(row.get("author") or "").strip()
                    if excl_words and any(w in title or w in author for w in excl_words):
                        continue
                    if dm_cnt >= min_danmaku:
                        # log 缩放避免数万弹幕的远古合集霸榜，优先兼顾近期相关度与弹幕密度
                        score = math.log1p(dm_cnt) * (2.2 if order == "totalrank" else 1.0) - idx * 0.08
                        ranked.append((score, dm_cnt, views, bvid, title))
            except Exception as exc:
                print(f"[!] B 站搜索 ({order}) 异常：{exc}")

    if ranked:
        ranked.sort(key=lambda x: (x[0], x[1]), reverse=True)
        for _sc, dm_cnt, views, bvid, title in ranked[:limit]:
            print(f"    选中候选 {bvid}: 弹幕 {dm_cnt}｜播放 {views}｜《{title[:34]}》")
        return [bvid for _, _, _, bvid, _ in ranked[:limit]]

    # 2. 兜底：DeepSeek 搜索接口
    candidates: list[str] = []
    if api_key:
        for q in (f"site:bilibili.com/video {query} 切片", f"site:bilibili.com/video {query}"):
            payload = json.dumps({"query": q}, ensure_ascii=False).encode("utf-8")
            req = urllib.request.Request(
                SEARCH_URL,
                data=payload,
                headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
                method="POST",
            )
            try:
                with urllib.request.urlopen(req, timeout=20) as resp:
                    data = json.loads(resp.read().decode("utf-8", "replace"))
                for row in data.get("results") or []:
                    for field in (row.get("url") or "", row.get("snippet") or "", row.get("title") or ""):
                        for bvid in video.BVID_RE.findall(str(field)):
                            if bvid not in candidates and not (
                                skip_learned and (LEARN_LOG_DIR / f"{bvid}.json").exists()
                            ):
                                candidates.append(bvid)
            except Exception as exc:
                print(f"[!] 搜索接口查询失败：{exc}")
    return candidates[:limit]


def known_terms() -> set[str]:
    terms: set[str] = set()
    for p in (GLOSSARY_PATH, AUTO_GLOSSARY_PATH):
        try:
            data = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                terms.update(k.casefold() for k in data)
        except Exception:
            pass
    if MEME_DB_PATH.is_file():
        try:
            with sqlite3.connect(f"file:{MEME_DB_PATH}?mode=ro", uri=True) as db:
                for (title,) in db.execute("SELECT title FROM memes"):
                    if title:
                        terms.add(str(title).casefold())
        except Exception:
            pass
    # 把 memory.db 里已保留/待确认的群梗词条也纳入去重集合，防止反复提炼出同一个词
    mem_db = BASE / "memory.db"
    if mem_db.is_file():
        try:
            with sqlite3.connect(f"file:{mem_db}?mode=ro", uri=True) as db:
                for (content,) in db.execute(
                    "SELECT m.content FROM memory m LEFT JOIN memory_review r ON r.memory_id=m.id "
                    "WHERE m.kind='meme' AND (r.status IS NULL OR r.status='pending')"
                ):
                    head = str(content or "").split("：", 1)[0]
                    for part in re.split(r"[、/／]", head):
                        t = part.strip(" 「」“”")
                        if t:
                            terms.add(t.casefold())
        except Exception:
            pass
    return terms


def _parse_json_obj(raw: str) -> dict:
    s = re.sub(r"^```(?:json)?\s*|\s*```$", "", (raw or "").strip(), flags=re.IGNORECASE)
    i, j = s.find("{"), s.rfind("}")
    if i < 0 or j <= i:
        return {}
    try:
        obj = json.loads(s[i:j + 1])
        return obj if isinstance(obj, dict) else {}
    except json.JSONDecodeError:
        return {}


async def distill_video(
    client: AsyncOpenAI,
    model: str,
    info: dict,
    windows: list[dict],
    hot_comments: list[str],
) -> tuple[list[dict], list[dict]]:
    payload = {
        "标题": info.get("title") or "",
        "UP主": info.get("up") or "",
        "简介": (info.get("desc") or "")[:200],
        "网友热评": hot_comments[:12],
        "高能片段": windows,
    }
    resp = await asyncio.wait_for(
        client.chat.completions.create(
            model=model,
            messages=[
                {"role": "system", "content": DISTILL_PROMPT},
                {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
            ],
            max_tokens=1800,
            temperature=0.25,
            extra_body={"thinking": {"type": "disabled"}},
        ),
        timeout=60,
    )
    obj = _parse_json_obj(resp.choices[0].message.content or "")

    # 校验并清洗 style_examples
    up_name = (info.get("up") or "").strip()
    clean_styles: list[dict] = []
    for item in obj.get("style_examples") or []:
        if not isinstance(item, dict):
            continue
        scene = str(item.get("scene") or "").strip()
        prompt = " ".join(str(item.get("prompt") or "").split()).strip()
        answer = " ".join(str(item.get("answer") or "").split()).strip()
        kws = item.get("keywords") or []
        if scene not in ALLOWED_SCENES or not (6 <= len(prompt) <= 60) or not (4 <= len(answer) <= 50):
            continue
        if up_name and len(up_name) >= 2 and (up_name in prompt or up_name in answer):
            continue
        keywords = [
            str(k).strip() for k in kws
            if isinstance(k, str) and 2 <= len(k.strip()) <= 8
        ][:6]
        clean_styles.append({
            "scene": scene,
            "prompt": prompt,
            "answer": answer,
            "source": info.get("url") or f"bili:{info.get('id')}",
            "keywords": keywords,
        })

    # 校验并去重 memes
    existing = known_terms()
    clean_memes: list[dict] = []
    for item in obj.get("memes") or []:
        if not isinstance(item, dict):
            continue
        term = str(item.get("term") or "").strip()
        meaning = " ".join(str(item.get("meaning") or "").split()).strip()[:80]
        usage = " ".join(str(item.get("usage") or "").split()).strip()[:80]
        if not (2 <= len(term) <= 12) or not meaning:
            continue
        if term.casefold() in existing or term.lower() in NOISE_EXACT:
            continue
        existing.add(term.casefold())
        clean_memes.append({"term": term, "meaning": meaning, "usage": usage})

    return clean_styles[:6], clean_memes[:4]


def save_results(
    bvid: str,
    info: dict,
    styles: list[dict],
    memes: list[dict],
    gid: int,
) -> tuple[int, int]:
    """把新提炼出的样本写入 style_examples.json，新梗写入 memory.db 待审核池。"""
    added_styles = 0
    if styles:
        try:
            existing = json.loads(STYLE_PATH.read_text(encoding="utf-8"))
            if not isinstance(existing, list):
                existing = []
        except Exception:
            existing = []
        seen_answers = {str(r.get("answer") or "").strip() for r in existing if isinstance(r, dict)}
        for s in styles:
            if s["answer"] not in seen_answers:
                existing.append(s)
                seen_answers.add(s["answer"])
                added_styles += 1
        if added_styles:
            STYLE_PATH.write_text(
                json.dumps(existing, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
            )

    added_memes = 0
    if memes and gid:
        base_id = int(time.time() * 1000) % 1000000000
        for idx, m in enumerate(memes):
            meaning = m["meaning"].rstrip("。.")
            usage = (m.get("usage") or "").rstrip("。.")
            content = f"「{m['term']}」：{meaning}"
            if usage:
                content += f"。用法：{usage}"
            source = {
                "id": -(base_id + idx),
                "uid": 0,
                "ts": int(time.time()),
                "text": f"[B站切片《{info.get('title', bvid)[:36]}》] {content[:80]}",
            }
            if store.add_memory(gid, 0, "meme", content, source=source, pending=True):
                added_memes += 1

    LEARN_LOG_DIR.mkdir(parents=True, exist_ok=True)
    (LEARN_LOG_DIR / f"{bvid}.json").write_text(
        json.dumps({
            "ts": int(time.time()),
            "bvid": bvid,
            "title": info.get("title"),
            "up": info.get("up"),
            "style_examples": styles,
            "memes": memes,
        }, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return added_styles, added_memes


async def run(args: argparse.Namespace) -> int:
    load_env(BASE / ".env")
    api_key = os.environ.get("DEEPSEEK_API_KEY", "")
    if not api_key:
        print("[!] 未找到 DEEPSEEK_API_KEY，请检查 qqbot/.env")
        return 1

    cfg = load_cfg()
    model = args.model or cfg.get("model", "deepseek-flash")
    asr_cfg = ((cfg.get("video") or {}).get("asr") or {
        "model": "small", "device": "cpu", "compute_type": "int8"
    })
    groups = (cfg.get("trigger") or {}).get("groups") or []
    gid = args.gid if args.gid is not None else (int(groups[0]) if groups else 0)

    targets: list[str] = list(args.targets or [])
    if args.file:
        for line in Path(args.file).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                targets.append(line)
    if args.search:
        for sq in args.search:
            print(f"[*] 正在搜索高弹幕 B 站视频：{sq!r}（最多 {args.limit} 条，最低弹幕 {args.min_danmaku}）…")
            searched = search_bili_bvids(
                sq, api_key, limit=args.limit, min_danmaku=args.min_danmaku,
                skip_learned=not args.force, exclude=args.exclude,
            )
            if not searched:
                print(f"[!] {sq!r} 没搜到满足条件的视频，跳过。")
                continue
            targets.extend(searched)

    if not targets:
        print("[!] 请传入至少一个 BV 号 / B 站链接，或使用 --search '主播 切片'")
        return 1

    client = AsyncOpenAI(api_key=api_key, base_url="https://api.deepseek.com")
    total_styles = 0
    total_memes = 0

    for raw_target in dict.fromkeys(targets):
        url = raw_target if raw_target.startswith("http") else f"https://www.bilibili.com/video/{raw_target}"
        info = video.fetch(url)
        bvid = info.get("id") or video.video_id(url) or ""
        if not info.get("cid") or info.get("platform") != "bilibili":
            print(f"[!] 跳过无法解析的 B 站视频：{raw_target}")
            continue

        done_marker = LEARN_LOG_DIR / f"{bvid}.json"
        if done_marker.exists() and not args.force and not args.dry_run:
            print(f"[-] 已学过 {bvid}《{info.get('title')}》，跳过（重跑可加 --force）")
            continue

        secs = int(info.get("seconds") or 0)
        print(f"\n=== [{bvid}] 《{info.get('title')}》 UP:{info.get('up')} ({secs // 60}m{secs % 60:02d}s) ===")

        danmaku = fetch_danmaku(int(info["cid"]))
        hot = video._bili_hot(info, limit=15)
        print(f"[*] 拉到原始弹幕 {len(danmaku)} 条，热评 {len(hot)} 条")
        if len(danmaku) < args.min_danmaku:
            print(f"[!] 弹幕数 ({len(danmaku)}) 低于阈值 {args.min_danmaku}，跳过（可用 --min-danmaku 调低）")
            continue

        speech_segs: list[tuple[float, float, str]] = []
        if not args.no_asr:
            start_sec = 0
            if secs > args.max_seconds and not args.asr_long:
                peak_sec = peak_danmaku_second(danmaku, args.window)
                start_sec = max(0, min(peak_sec - 20, secs - args.max_seconds))
                mm, ss = divmod(start_sec, 60)
                print(f"[*] 视频较长，定位到弹幕最高能区间 {mm:02d}:{ss:02d} 起转写 {args.max_seconds}s 语音（全片弹幕照常分析）")
            t0 = time.perf_counter()
            print("[*] 正在下载音轨并跑 faster-whisper 语音轴对齐…")
            speech_segs = await asyncio.to_thread(
                transcribe_segments, info, asr_cfg, args.max_seconds, start_sec
            )
            print(f"    语音转写完成：{len(speech_segs)} 句（耗时 {time.perf_counter() - t0:.1f}s）")

        windows = build_high_energy_windows(
            danmaku, speech_segs, window_sec=args.window, max_windows=args.windows
        )
        print(f"[*] 筛出高能弹幕窗口 {len(windows)} 个，正在调 {model} 做去主播化泛化提炼…")
        if not windows and not hot:
            print("[!] 清洗后无有效高能窗口，跳过")
            continue

        styles, memes = await distill_video(client, model, info, windows, hot)
        print(f"--- 提炼接话样本 ({len(styles)} 条) ---")
        for s in styles:
            print(f"  [{s['scene']}] 上文：{s['prompt']}\n         接话：{s['answer']}  (关键词: {', '.join(s['keywords'])})")
        print(f"--- 提炼新梗候选 ({len(memes)} 条) ---")
        for m in memes:
            print(f"  「{m['term']}」：{m['meaning']} ｜ 用法：{m['usage']}")

        if args.dry_run:
            print("[dry-run] 仅预览，未写入文件或数据库。")
        else:
            ns, nm = save_results(bvid, info, styles, memes, gid)
            total_styles += ns
            total_memes += nm
            print(f"[+] 已入库：新增接话样本 {ns} 条 → style_examples.json；新增待审核梗 {nm} 条 → memory.db (群 {gid})")

    if not args.dry_run:
        print(f"\n[完成] 本次共新增 {total_styles} 条通用接话样本，{total_memes} 条待审核新梗（可打开 记忆管理.bat 审核）。")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="从 B 站录播/高能切片弹幕+语音中离线泛化学习接话与新梗")
    ap.add_argument("targets", nargs="*", help="BV 号或 B 站视频链接（支持多个）")
    ap.add_argument("--search", action="append", help="按关键词自动搜 B 站切片（可重复传多个，如 --search '异灵术' --search '狗贼'）")
    ap.add_argument("--limit", type=int, default=2, help="--search 最多抓几部视频（默认 2）")
    ap.add_argument("--file", help="从文本文件按行读取 BV 号或链接")
    ap.add_argument("--no-asr", action="store_true", help="跳过语音转写，仅靠弹幕+热评快速提炼（1秒/部）")
    ap.add_argument("--max-seconds", type=int, default=600, help="单部视频语音转写最长秒数（默认 600s=10分钟）")
    ap.add_argument("--asr-long", action="store_true", help="允许对超长视频完整转写前 max-seconds")
    ap.add_argument("--window", type=int, default=25, help="弹幕聚合时间窗口秒数（默认 25s）")
    ap.add_argument("--windows", type=int, default=8, help="每部视频最多挑选几个高能窗口（默认 8）")
    ap.add_argument("--min-danmaku", type=int, default=30, help="最低原始弹幕条数门槛，过滤冷门切片（默认 30）")
    ap.add_argument("--exclude", default="", help="排除标题或UP主含指定词的视频（逗号分隔，如 '逗鱼时刻'）")
    ap.add_argument("--gid", type=int, default=None, help="新梗写入哪个群号待审核（默认取 config.json 第一个群）")
    ap.add_argument("--model", default="", help="提炼所用模型（默认跟随 config.json）")
    ap.add_argument("--dry-run", action="store_true", help="仅预览提炼结果，不写文件与数据库")
    ap.add_argument("--force", action="store_true", help="即使已学过该 BV 号也强制重跑")
    return asyncio.run(run(ap.parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
