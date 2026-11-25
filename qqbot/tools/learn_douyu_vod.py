"""从斗鱼视频站（v.douyu.com）直播录播/切片的原版房间弹幕中做离线泛化学习。

链路：
  1. 支持按关键词搜索斗鱼站内录播/切片，或直接传入 v.douyu.com/show/<hashId> 链接
  2. 分页拉取斗鱼原版直播间时间轴弹幕（getBarrageList，500 条/页，免登录）
  3. 清洗斗鱼特有表情码/抽奖口令/礼物刷屏，按 25s 窗口聚合出高能爆发片段
  4. 复用 DeepSeek 离线泛化提炼（去主播化 + QQ 风控过滤）：
     - 通用活人接话套路 → 追加进 qqbot/style_examples.json（运行中的 bot 自动热重载）
     - 新鲜社区黑话/烂梗 → 以 pending 待确认态写入 memory.db（记忆管理.bat 一键审核）

用法示例：
  # 按关键词搜斗鱼录播/切片并预览（不写库）
  qqbot/.venv/Scripts/python.exe qqbot/tools/learn_douyu_vod.py --search "异灵术" --limit 2 --dry-run

  # 批量跑多个主播正式入库
  qqbot/.venv/Scripts/python.exe qqbot/tools/learn_douyu_vod.py --search "异灵术" --search "驴哥" --search "狗贼" --limit 3

  # 直接喂斗鱼录播链接或 hashId
  qqbot/.venv/Scripts/python.exe qqbot/tools/learn_douyu_vod.py https://v.douyu.com/show/EO0XvNx8L4xMDrBd
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

TOOLS_DIR = Path(__file__).resolve().parent
BASE = TOOLS_DIR.parent                            # qqbot/
sys.path.insert(0, str(BASE))
sys.path.insert(0, str(TOOLS_DIR))

from openai import AsyncOpenAI  # noqa: E402
import learn_bili_danmaku as bili_tool  # noqa: E402
import store  # noqa: E402
import video  # noqa: E402

DOUYU_LOG_DIR = BASE / "logs" / "douyu_learn"
HASH_ID_RE = re.compile(r"/show/([A-Za-z0-9]{8,24})")
DOUYU_EMOT_RE = re.compile(r"\[emot:[^\]]+\]|\[dy\d+\]", re.IGNORECASE)
DOUYU_NOISE_SUBSTR = (
    "鱼丸", "鱼翅", "飞机", "火箭", "超火", "办卡", "钻粉", "续费",
    "抢宝箱", "抽奖", "中奖", "贵族", "骑士", "游侠", "弹幕抽奖",
    "点点关注", "房管", "超管", "粉丝牌", "礼物",
)


def _get_json(url: str, referer: str = "https://v.douyu.com/", timeout: float = 12.0) -> dict:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": video.UA_BROWSER,
            "Referer": referer,
            "Accept": "application/json",
        },
    )
    with video._OPEN.open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def _parse_count(val) -> int:
    if isinstance(val, (int, float)):
        return int(val)
    s = str(val or "").strip().replace(",", "")
    if not s:
        return 0
    try:
        if s.endswith("万"):
            return int(float(s[:-1]) * 10_000)
        if s.endswith("亿"):
            return int(float(s[:-1]) * 100_000_000)
        return int(float(s))
    except ValueError:
        return 0


def parse_duration(val) -> int:
    if isinstance(val, (int, float)):
        return int(val)
    s = str(val or "").strip()
    if s.isdigit():
        return int(s)
    parts = [int(p) for p in s.split(":") if p.isdigit()]
    if len(parts) == 2:
        return parts[0] * 60 + parts[1]
    if len(parts) == 3:
        return parts[0] * 3600 + parts[1] * 60 + parts[2]
    return 0


def search_douyu_vods(
    query: str,
    limit: int = 3,
    min_danmaku: int = 50,
    *,
    sort_type: int = 0,
    skip_learned: bool = True,
) -> list[dict]:
    """用斗鱼公开视频搜索接口挑选高弹幕未学过的录播/切片。"""
    kw = urllib.parse.quote(query)
    ranked: list[tuple[float, int, dict]] = []
    seen: set[str] = set()

    # 拉第 1~2 页综合与热播，避免已学过的视频占满前排
    orders = [(sort_type, 1), (sort_type, 2)] if sort_type != 0 else [(0, 1), (0, 2), (1, 1)]
    for st, page in orders:
        url = (
            f"https://www.douyu.com/japi/search/api/searchVideo"
            f"?kw={kw}&page={page}&pageSize=20&filterType=0&sortType={st}"
        )
        try:
            data = _get_json(url, referer="https://www.douyu.com/")
        except Exception as exc:
            print(f"[!] 斗鱼搜索异常 (sort={st}, p={page})：{exc}")
            continue
        for idx, row in enumerate((data.get("data") or {}).get("relateVideo") or []):
            hid = str(row.get("hashId") or "").strip()
            if not hid or hid in seen:
                continue
            seen.add(hid)
            if skip_learned and (DOUYU_LOG_DIR / f"{hid}.json").exists():
                continue
            dm = _parse_count(row.get("danmu"))
            if dm < min_danmaku:
                continue
            title = str(row.get("title") or "").strip()
            owner = str(row.get("owner") or "").strip()
            views = _parse_count(row.get("viewCount"))
            secs = parse_duration(row.get("duration"))
            score = math.log1p(dm) * (1.8 if st == 0 else 1.0) - (page - 1) * 0.4 - idx * 0.05
            info = {
                "platform": "douyu",
                "id": hid,
                "title": title,
                "up": owner,
                "seconds": secs,
                "views": views,
                "danmu": dm,
                "desc": "",
                "url": f"https://v.douyu.com/show/{hid}",
            }
            ranked.append((score, dm, info))

    ranked.sort(key=lambda x: (x[0], x[1]), reverse=True)
    chosen = [item for _, _, item in ranked[:limit]]
    for item in chosen:
        print(
            f"    选中候选 {item['id']}: 弹幕 {item['danmu']}｜播放 {item['views']}"
            f"｜UP:{item['up']}｜《{item['title'][:36]}》"
        )
    return chosen


def fetch_douyu_meta(target: str) -> dict:
    """从 v.douyu.com/show/<hashId> 页面解析视频元数据。"""
    m = HASH_ID_RE.search(target)
    hid = m.group(1) if m else target.strip()
    url = f"https://v.douyu.com/show/{hid}"
    req = urllib.request.Request(
        url, headers={"User-Agent": video.UA_BROWSER, "Referer": "https://v.douyu.com/"}
    )
    try:
        with video._OPEN.open(req, timeout=12) as resp:
            html = resp.read(250_000).decode("utf-8", "replace")
    except Exception as exc:
        print(f"[!] 抓斗鱼页面失败 ({hid})：{exc}")
        return {}

    title_m = re.search(r"<title>(.*?)</title>", html, re.S)
    title = (title_m.group(1).strip() if title_m else "").removesuffix("-斗鱼视频").strip()
    author_m = re.search(r'"author_name"\s*:\s*"([^"]+)"', html)
    author = ""
    if author_m:
        try:
            author = json.loads(f'"{author_m.group(1)}"')
        except Exception:
            author = author_m.group(1)
    dur_m = re.search(r'"video_duration"\s*:\s*(\d+)', html)
    secs = int(dur_m.group(1)) if dur_m else 0
    return {
        "platform": "douyu",
        "id": hid,
        "title": title or hid,
        "up": author,
        "seconds": secs,
        "views": 0,
        "desc": "",
        "url": url,
    }


def fetch_douyu_barrage(hid: str, max_pages: int = 12) -> list[tuple[float, str]]:
    """分页拉取斗鱼录播原版弹幕（每页 500 条），返回按秒数排序的 [(sec, text), ...]。"""
    items: list[tuple[float, str]] = []
    seen_mids: set[str] = set()
    cursor = 0
    referer = f"https://v.douyu.com/show/{hid}"

    for _ in range(max_pages):
        url = (
            f"https://v.douyu.com/wgapi/vod/center/getBarrageList"
            f"?vid={hid}&start_time={cursor}&end_time=-1"
        )
        try:
            data = _get_json(url, referer=referer, timeout=12)
        except Exception as exc:
            print(f"[!] 拉取弹幕分页失败 (cursor={cursor})：{exc}")
            break
        if data.get("error") != 0:
            break
        bd = data.get("data") or {}
        rows = bd.get("list") or []
        if not rows:
            break
        for row in rows:
            mid = str(row.get("mid") or "")
            if mid and mid in seen_mids:
                continue
            if mid:
                seen_mids.add(mid)
            txt = DOUYU_EMOT_RE.sub("", str(row.get("ctt") or "")).strip()
            if not txt or any(bad in txt for bad in DOUYU_NOISE_SUBSTR):
                continue
            sec = float(row.get("tl") or 0) / 1000.0
            items.append((sec, txt))
        next_end = bd.get("end_time")
        if next_end is None or int(next_end) == -1 or int(next_end) <= cursor:
            break
        cursor = int(next_end)

    items.sort(key=lambda x: x[0])
    return items


def save_douyu_results(
    hid: str,
    info: dict,
    styles: list[dict],
    memes: list[dict],
    gid: int,
) -> tuple[int, int]:
    """写入 style_examples.json 与 memory.db 待审核池，并记录斗鱼专属归档日志。"""
    added_styles = 0
    if styles:
        try:
            existing = json.loads(bili_tool.STYLE_PATH.read_text(encoding="utf-8"))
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
            bili_tool.STYLE_PATH.write_text(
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
                "text": f"[斗鱼录播《{info.get('title', hid)[:36]}》] {content[:80]}",
            }
            if store.add_memory(gid, 0, "meme", content, source=source, pending=True):
                added_memes += 1

    DOUYU_LOG_DIR.mkdir(parents=True, exist_ok=True)
    (DOUYU_LOG_DIR / f"{hid}.json").write_text(
        json.dumps({
            "ts": int(time.time()),
            "hashId": hid,
            "title": info.get("title"),
            "up": info.get("up"),
            "style_examples": styles,
            "memes": memes,
        }, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    return added_styles, added_memes


async def run(args: argparse.Namespace) -> int:
    bili_tool.load_env(BASE / ".env")
    api_key = os.environ.get("DEEPSEEK_API_KEY", "")
    if not api_key:
        print("[!] 未找到 DEEPSEEK_API_KEY，请检查 qqbot/.env")
        return 1

    cfg = bili_tool.load_cfg()
    model = args.model or cfg.get("model", "deepseek-flash")
    groups = (cfg.get("trigger") or {}).get("groups") or []
    gid = args.gid if args.gid is not None else (int(groups[0]) if groups else 0)

    queue: list[dict] = []
    seen_ids: set[str] = set()

    for raw in args.targets or []:
        info = fetch_douyu_meta(raw)
        if info and info["id"] not in seen_ids:
            seen_ids.add(info["id"])
            queue.append(info)

    if args.file:
        for line in Path(args.file).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#"):
                info = fetch_douyu_meta(line)
                if info and info["id"] not in seen_ids:
                    seen_ids.add(info["id"])
                    queue.append(info)

    if args.search:
        for sq in args.search:
            print(f"[*] 正在搜索高弹幕斗鱼录播：{sq!r}（最多 {args.limit} 条，最低弹幕 {args.min_danmaku}）…")
            found = search_douyu_vods(
                sq,
                limit=args.limit,
                min_danmaku=args.min_danmaku,
                sort_type=args.sort,
                skip_learned=not args.force,
            )
            for info in found:
                if info["id"] not in seen_ids:
                    seen_ids.add(info["id"])
                    queue.append(info)

    if not queue:
        print("[!] 没有找到可学习的斗鱼录播，请传入链接/hashId 或 --search 关键词。")
        return 1

    client = AsyncOpenAI(api_key=api_key, base_url="https://api.deepseek.com")
    total_styles = 0
    total_memes = 0

    for info in queue:
        hid = info["id"]
        if (DOUYU_LOG_DIR / f"{hid}.json").exists() and not args.force and not args.dry_run:
            print(f"[-] 已学过 {hid}《{info.get('title')}》，跳过（重跑可加 --force）")
            continue

        secs = int(info.get("seconds") or 0)
        print(f"\n=== [{hid}] 《{info.get('title')}》 UP:{info.get('up')} ({secs // 60}m{secs % 60:02d}s) ===")
        danmaku = fetch_douyu_barrage(hid, max_pages=args.max_pages)
        print(f"[*] 拉到斗鱼房间原版弹幕 {len(danmaku)} 条")
        if len(danmaku) < args.min_danmaku:
            print(f"[!] 有效弹幕 ({len(danmaku)}) 低于阈值 {args.min_danmaku}，跳过")
            continue

        windows = bili_tool.build_high_energy_windows(
            danmaku, [], window_sec=args.window, max_windows=args.windows
        )
        print(f"[*] 筛出高能弹幕窗口 {len(windows)} 个，正在调 {model} 做去主播化泛化提炼…")
        if not windows:
            print("[!] 清洗后无有效高能窗口，跳过")
            continue

        styles, memes = await bili_tool.distill_video(client, model, info, windows, [])
        print(f"--- 提炼接话样本 ({len(styles)} 条) ---")
        for s in styles:
            print(f"  [{s['scene']}] 上文：{s['prompt']}\n         接话：{s['answer']}  (关键词: {', '.join(s['keywords'])})")
        print(f"--- 提炼新梗候选 ({len(memes)} 条) ---")
        for m in memes:
            print(f"  「{m['term']}」：{m['meaning']} ｜ 用法：{m['usage']}")

        if args.dry_run:
            print("[dry-run] 仅预览，未写入文件或数据库。")
        else:
            ns, nm = save_douyu_results(hid, info, styles, memes, gid)
            total_styles += ns
            total_memes += nm
            print(f"[+] 已入库：新增接话样本 {ns} 条 → style_examples.json；新增待审核梗 {nm} 条 → memory.db (群 {gid})")

    if not args.dry_run:
        print(f"\n[完成] 本次共新增 {total_styles} 条通用接话样本，{total_memes} 条待审核新梗（可打开 记忆管理.bat 审核）。")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="从斗鱼视频站录播/切片的原版房间弹幕中离线泛化学习")
    ap.add_argument("targets", nargs="*", help="斗鱼录播链接（v.douyu.com/show/...）或 hashId")
    ap.add_argument("--search", action="append", help="按关键词搜索斗鱼站内录播/切片（可重复传多个）")
    ap.add_argument("--limit", type=int, default=3, help="每个 --search 最多抓几部录播（默认 3）")
    ap.add_argument("--sort", type=int, default=0, choices=(0, 1, 2), help="排序：0综合 1最多播放 2最新")
    ap.add_argument("--file", help="从文本文件按行读取斗鱼链接或 hashId")
    ap.add_argument("--max-pages", type=int, default=12, help="单部录播最多翻几页弹幕（500条/页，默认12页=6000条）")
    ap.add_argument("--window", type=int, default=25, help="弹幕聚合窗口秒数（默认 25s）")
    ap.add_argument("--windows", type=int, default=8, help="每部录播最多挑选几个高能窗口（默认 8）")
    ap.add_argument("--min-danmaku", type=int, default=50, help="最低弹幕数门槛（默认 50）")
    ap.add_argument("--gid", type=int, default=None, help="新梗写入哪个群号待审核（默认取 config.json 第一个群）")
    ap.add_argument("--model", default="", help="提炼所用模型（默认跟随 config.json）")
    ap.add_argument("--dry-run", action="store_true", help="仅预览提炼结果，不写文件与数据库")
    ap.add_argument("--force", action="store_true", help="即使已学过也强制重跑")
    return asyncio.run(run(ap.parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
