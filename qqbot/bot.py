"""QQ 机器人 x DeepSeek —— OneBot v11 反向 WebSocket 接入。

NapCat 主动反连本服务，事件走 JSON，回复通过 send_group_msg / send_private_msg 下发。
"""

import asyncio
import ast
import base64
import json
import logging
import math
import operator
import os
import random
import re
import socket
import sqlite3
import time
import urllib.error
import urllib.request
import uuid
from collections import OrderedDict, deque
from datetime import datetime, timedelta
from fractions import Fraction
from pathlib import Path

from openai import AsyncOpenAI

import store
import mailer
import persona
import video

try:
    from websockets.asyncio.server import serve as ws_serve
except ImportError:  # websockets < 13
    from websockets.server import serve as ws_serve

BASE = Path(__file__).resolve().parent
LOG_DIR = BASE / "logs"
LOG_DIR.mkdir(exist_ok=True)


def load_env(path: Path) -> None:
    """极简 .env 解析，避免额外依赖。

    注意：.env 优先级高于系统环境变量。本机系统里存着一个旧的
    DEEPSEEK_API_KEY，若用 setdefault 会让 .env 里填的 key 失效。
    """
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        val = val.strip().strip('"').strip("'")
        if val:
            os.environ[key.strip()] = val


load_env(BASE / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(LOG_DIR / "bot.log", encoding="utf-8"),
    ],
)
log = logging.getLogger("qqbot")

CFG_PATH = BASE / "config.json"
_cfg_cache: dict = {"mtime": -1.0, "data": {}}

# 给看门狗（tools/watchdog.py）看的存活信号：连上/断开+最后一次状态变化时间。
HB_PATH = LOG_DIR / "heartbeat.json"
_hb_state: dict = {"online": None, "since": 0.0}


def heartbeat(online: bool) -> None:
    """每 20 秒刷新一次心跳文件，看门狗据此判断要不要重启 NapCat。"""
    now = time.time()
    if _hb_state["online"] != online or not _hb_state["since"]:
        _hb_state["online"] = online
        _hb_state["since"] = now
    try:
        tmp = HB_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps({
            "online": online,
            "ts": now,
            "since": _hb_state["since"],
            "local": datetime.fromtimestamp(_hb_state["since"]).isoformat(timespec="seconds"),
        }), encoding="utf-8")
        os.replace(tmp, HB_PATH)
    except Exception:
        pass


async def heartbeat_loop() -> None:
    while True:
        heartbeat(bool(WS_CLIENTS))
        await asyncio.sleep(20)


# 掉线邮件提醒：只负责喊人，不负责修。跟看门狗分工——看门狗重生协议端，
# 这里保底通知。判据和看门狗一样只看 _hb_state，所以 NapCat / SnowLuma 通用。
_alert_state: dict = {"last_sent": 0.0, "notified": False, "since_offline": 0.0}


def backend_name() -> str:
    """猜现在跑的是哪个协议端——看谁的 WebUI 端口在听。

    只在发信时调用一次，探两个本地端口比拉进程列表便宜。
    """
    for port, name in ((6099, "NapCat（WebUI :6099）"),
                       (5099, "SnowLuma（WebUI :5099）")):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                return name
        except OSError:
            continue
    return "未知（6099 / 5099 都没在监听）"


async def offline_alert_loop() -> None:
    c = cfg().get("alert") or {}
    if not c.get("enable", True):
        log.info("掉线邮件提醒已关闭（config.alert.enable=false）")
        return
    offline_after = float(c.get("offline_after", 300))
    cooldown = float(c.get("cooldown", 3600))
    grace = float(c.get("startup_grace", 180))
    started = time.time()
    log.info("掉线邮件提醒：离线超 %d 秒发信，冷却 %d 分钟，启动宽限 %d 秒",
             offline_after, cooldown / 60, grace)

    while True:
        await asyncio.sleep(20)
        now = time.time()

        if _hb_state["online"]:
            if _alert_state["notified"]:
                log.info("连接恢复，掉线一共 %.0f 分钟",
                         (now - _alert_state["since_offline"]) / 60)
                _alert_state["notified"] = False
            continue

        if now - started < grace:
            continue                  # 刚启动还没连上，不算掉线
        since = float(_hb_state["since"] or now)
        offline_for = now - since
        if offline_for < offline_after or _alert_state["notified"]:
            continue
        if now - _alert_state["last_sent"] < cooldown:
            continue

        _alert_state["last_sent"] = now
        _alert_state["notified"] = True
        _alert_state["since_offline"] = since
        mins = offline_for / 60
        body = (
            f"连接断了，机器人现在是离线状态。\n\n"
            f"掉线时刻：{datetime.fromtimestamp(since).strftime('%Y-%m-%d %H:%M:%S')}\n"
            f"已掉线：{mins:.0f} 分钟\n"
            f"bot.py 还活着（不然你收不到这封信）\n"
            f"当前协议端：{backend_name()}\n\n"
            f"怎么恢复：\n"
            f"  · NapCat：双击 start-all.bat。看门狗若没暂停会自动重启；\n"
            f"    撞到验证码它会另发一封带二维码的邮件。\n"
            f"  · SnowLuma：看 http://127.0.0.1:5099 的账号状态；\n"
            f"    QQ 掉登录就重新登录，再在 processes 页对那个 PID 点 load。\n\n"
            f"这封信由 bot.py 自己发，冷却期内最多一封，连上后自动停止。\n"
        )
        try:
            ok, info = mailer.send(
                f"[达妮娅] {time.strftime('%H:%M')} 掉线了（已 {mins:.0f} 分钟）", body)
        except Exception as exc:
            ok, info = False, f"{type(exc).__name__}: {exc}"
        if ok:
            log.warning("掉线提醒邮件已发出：%s", info)
        else:
            log.error("掉线提醒邮件发不出去：%s", info)


def cfg() -> dict:
    """读 config.json；文件改动后按 mtime 自动重载。"""
    try:
        mtime = CFG_PATH.stat().st_mtime
    except OSError:
        return _cfg_cache["data"]
    if mtime != _cfg_cache["mtime"]:
        try:
            data = json.loads(CFG_PATH.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as exc:
            log.warning("config.json 读取失败，沿用旧配置：%s", exc)
            return _cfg_cache["data"]
        _cfg_cache["data"] = data
        _cfg_cache["mtime"] = mtime
        log.info("config.json 已重载")
    return _cfg_cache["data"]


def trigger_cfg() -> dict:
    return cfg().get("trigger") or {}


API_KEY = os.environ.get("DEEPSEEK_API_KEY", "").strip()
HOST = str(cfg().get("host") or "0.0.0.0")
PORT = int(cfg().get("port", 8080))

client = AsyncOpenAI(api_key=API_KEY or "missing", base_url="https://api.deepseek.com")

history: dict[str, list[dict]] = {}
locks: dict[str, asyncio.Lock] = {}
last_seen: dict[str, float] = {}
seen_ids = deque(maxlen=800)


# ---------- 消息解析 ----------

def segments(evt: dict) -> list[dict]:
    msg = evt.get("message")
    return msg if isinstance(msg, list) else []


# 引用的原文：QQ 在 reply 段里只给一个 message_id，正文得回头用 get_msg 取。
# 以前这一段直接压成 "[回复]" 就丢了，她只看到一个孤零零的「很有理解」，
# 根本不知道在夸哪句（2026-10-29 群友原话：「看不了引用也太蠢了」）。
QUOTE_CACHE: "OrderedDict[str, str]" = OrderedDict()
QUOTE_CACHE_MAX = 300
# 引用里如果是图/动图，正文只有 "[图片]" 三个字，她等于没看见。
# 图片段单独存一份，真的被叫到时再去取字节（不预先下载，省流量）。
QUOTE_IMG_SEGS: "OrderedDict[str, list]" = OrderedDict()
QUOTE_IMG_MAX = 200


def quote_ids(evt: dict) -> list[str]:
    return [str((s.get("data") or {}).get("id") or "")
            for s in segments(evt) if s.get("type") == "reply"]


def _brief_segments(segs: list[dict], skip: tuple = ()) -> str:
    """消息段 -> 一行摘要。引用会就地展开成「原文」。

    skip 用来摘掉不要的段类型（取引用时 [表情] 是纯噪音）。
    """
    parts = []
    for s in segs:
        if not isinstance(s, dict):
            continue
        kind = s.get("type")
        data = s.get("data") or {}
        if kind == "text":
            parts.append(str(data.get("text") or ""))
        elif kind == "image":
            parts.append("[动图]" if str(data.get("sub_type")) == "1" else "[图片]")
        elif kind == "face":
            if "face" not in skip:
                parts.append("[表情]")
        elif kind == "at":
            qq = data.get("qq")
            parts.append(f"@{qq}" if qq else "@")
        elif kind == "reply":
            quoted = QUOTE_CACHE.get(str(data.get("id") or ""))
            if quoted and len(quoted) > 40:
                quoted = quoted[:40] + "…"
            parts.append(f"[回复「{quoted}」]" if quoted else "[回复]")
        elif kind in ("json", "xml", "share", "video"):
            # 分享卡片以前整段被丢掉，等于她连"谁发了条视频"都不知道
            parts.append(video.brief_of(s))
    return "".join(parts).strip()


async def resolve_quotes(ws, evt: dict) -> None:
    """把 reply 段指向的原文取回来，塞进 QUOTE_CACHE。"""
    if ws is None:
        return
    for mid in quote_ids(evt):
        if not mid or mid in QUOTE_CACHE:
            continue
        try:
            resp = await call_api(
                ws, "get_msg",
                {"message_id": int(mid) if mid.isdigit() else mid}, timeout=6)
        except Exception as exc:
            log.info("取引用原文失败（id=%s）：%s", mid, exc)
            continue
        data = resp.get("data") if isinstance(resp, dict) else None
        if not isinstance(data, dict):
            log.info("get_msg 返回异常：%r", str(resp)[:200])
            continue
        segs = data.get("message")
        text = (_brief_segments(segs, skip=("face",))
                if isinstance(segs, list) else "") or str(data.get("raw_message") or "")
        text = " ".join(text.split()).strip()
        if not text:
            continue
        if len(text) > 80:
            text = text[:80] + "…"
        sender = data.get("sender") or {}
        who = str(sender.get("card") or sender.get("nickname") or "").strip()
        if str(data.get("user_id")) == str(evt.get("self_id")):
            who = "你自己"
        QUOTE_CACHE[mid] = f"{who}：{text}" if who else text
        log.info("引用原文：%s", QUOTE_CACHE[mid])
        while len(QUOTE_CACHE) > QUOTE_CACHE_MAX:
            QUOTE_CACHE.popitem(last=False)
        if isinstance(segs, list):
            imgs = [s for s in segs
                    if isinstance(s, dict) and s.get("type") == "image"]
            if imgs:
                QUOTE_IMG_SEGS[mid] = imgs
                log.info("引用的是一条图（%d 张），被问到时再取", len(imgs))
                while len(QUOTE_IMG_SEGS) > QUOTE_IMG_MAX:
                    QUOTE_IMG_SEGS.popitem(last=False)


async def images_from_quote(ws, evt: dict) -> list[bytes]:
    """引用的那条本身就是图/动图 -> 取出来给她看。"""
    c = cfg().get("vision") or {}
    if not c.get("enable", True):
        return []
    limit = max(1, int(c.get("max_images", 2)))
    for mid in quote_ids(evt):
        segs = QUOTE_IMG_SEGS.get(mid)
        if not segs:
            continue
        out: list[bytes] = []
        for seg in segs[:limit]:
            try:
                data = await image_to_bytes(ws, seg)
            except Exception as exc:
                log.debug("取引用图异常：%s", exc)
                continue
            if data and len(data) <= IMG_MAX_BYTES:
                out.append(data)
        if out:
            log.info("引用里的图，取到 %d 张", len(out))
            return out
    return []


def text_of(evt: dict) -> str:
    return "".join(
        s.get("data", {}).get("text", "")
        for s in segments(evt)
        if s.get("type") == "text"
    )


def at_me(evt: dict) -> bool:
    self_id = str(evt.get("self_id", ""))
    return any(
        s.get("type") == "at" and str(s.get("data", {}).get("qq")) == self_id
        for s in segments(evt)
    )


def name_hit(text: str) -> bool:
    """没 @、但直接喊了名字，也算在叫她。"""
    names = trigger_cfg().get("names") or []
    return any(isinstance(n, str) and n.strip() and n.strip() in text
               for n in names)


def time_hint() -> str:
    """把当前时段塞进 system，让她知道几点——不用再让模型调 get_time。"""
    now = datetime.now()
    h = now.hour
    if h < 1:
        mood = "已经过零点了，你困到脑子发钝，回一两句就收，别展开"
    elif h < 6:
        mood = "凌晨还没睡，半梦半醒，能少说就少说，最多一句"
    elif h < 9:
        mood = "清早刚被吵醒，有起床气，比平时更敷衍"
    elif h < 12:
        mood = "上午，勉强醒着，还想趴回去"
    elif h < 14:
        mood = "中午饭点，正犯困"
    elif h < 18:
        mood = "下午，正常状态，但心已经飘到床上了"
    elif h < 23:
        mood = "晚上，精神稍微好一点点"
    else:
        mood = "深夜，困得不行，句子更短，省略号更多"
    wd = "一二三四五六日"[now.weekday()]
    return (f"【现在是 {now:%Y-%m-%d %H:%M} 周{wd}】{mood}。"
            "时间是真的，别自己编；没人问就别主动报时间。")


def session_key(evt: dict) -> str:
    if evt.get("message_type") == "group":
        return f"g{evt.get('group_id')}u{evt.get('user_id')}"
    return f"p{evt.get('user_id')}"


def strip_prefix(text: str) -> str | None:
    """命中前缀则返回去掉前缀的正文，否则 None。"""
    for p in trigger_cfg().get("prefixes") or ["/ds"]:
        if text.startswith(p):
            return text[len(p):].strip()
    return None


# ---------- DeepSeek ----------

async def _chat_loop(msgs: list[dict], params: dict, ctx: dict,
                     rounds: int = 4) -> tuple[str, set[str]]:
    """跑工具调用循环，返回 (最终回答, 这次用过哪些工具)。"""
    used: set[str] = set()
    last_text = ""
    for _ in range(rounds):
        resp = await asyncio.wait_for(
            client.chat.completions.create(messages=msgs, **params), timeout=90
        )
        msg = resp.choices[0].message
        if msg.content:
            last_text = msg.content.strip()
        if not msg.tool_calls:
            return (msg.content or "").strip(), used
        used.update(t.function.name for t in msg.tool_calls)
        log.info("工具调用：%s", [t.function.name for t in msg.tool_calls])
        msgs.append({
            "role": "assistant",
            "content": msg.content or "",
            "tool_calls": [t.model_dump() for t in msg.tool_calls],
        })
        for tc in msg.tool_calls:
            try:
                targs = json.loads(tc.function.arguments or "{}")
            except json.JSONDecodeError:
                targs = {}
            result = await run_tool(tc.function.name, targs, ctx)
            msgs.append({"role": "tool", "tool_call_id": tc.id, "content": result})
    # 轮次用完：把中途写出来的那部分给她，总比一句「绕不出来」强
    if last_text:
        log.warning("工具轮次用完了（%d 轮），用最后一段文字收尾", rounds)
        return last_text, used
    return "……绕不出来了，你换个说法再问一遍。", used


# 回复里露了这些，说明其实没看懂。
# 除了直说「不知道」，反问式（「XX 是什么新型饮料吗」）也算——模型经常用反问
# 掩饰不懂，光匹配「不知道」会漏掉一大半。
CONFUSED_RE = re.compile(
    r"(听不懂|没听懂|看不懂|不知道|没听过|没印象|不认识|什么梗|啥梗|不太懂"
    r"|是什么.{0,8}[吗呢啊]|什么.{0,6}[啊呀]|哪来的词|第一次听说|哪学的"
    # 实测：她最爱用「查不到」当免死金牌，其实压根没查。
    # 这几个词也算"露怯"，触发事后补一轮搜索。
    r"|查不到|没查到|查不出来|查不着|查了一圈|搜不到|没搜到|搜了半天|搜了一圈)")

FORCE_SEARCH_HINT = (
    "【系统提示】你刚才没查就说不知道了。现在先调用 web_search 查一下再回答。"
    "查不到就直说「查了，网上也没有」，不要装作知道。"
)

# 实测 23:36 那次：「Tibo……我查一下，别急。」说完就没了下文，工具一次没调。
# 空头支票比直接说不知道更糟——用户以为马上有答案，结果永远等不到。
PROMISE_RE = re.compile(
    r"(查一下|查查|查下|搜一下|搜搜|搜下|翻一下|翻翻|等我查|等我搜"
    r"|我去查|我去搜|我来查|稍等|马上查)")

FORCE_NOW_HINT = (
    "【系统提示】你刚才说要查，但其实一次工具都没调——这是空头支票，比不查更糟，"
    "对方会以为马上有答案，然后永远等不到。现在立刻调用 web_search 查，"
    "查完直接把结果说出来；不要再回「我查一下」「等我看看」这种话。"
    "实在查不到就说「查了，网上没有」。"
)

# 真查到了，却只丢一句话回来——等于白查。让她把有效信息补全。
EXPAND_HINT = (
    "【系统提示】你刚才已经查到东西了，但回得太少，等于白查。"
    "把查到的有效信息说全：时间、价格、数字、版本号、名字、结论，"
    "能落几个就落几个；按对方问的那个点组织，别整段照念搜索结果。"
    "语气还是你那套，不用变正式。"
)


async def ask(key: str, prompt: str, ctx: dict | None = None,
              extra: str = "", images: list[bytes] | None = None,
              rounds: int = 4, model: str | None = None,
              system: str | None = None, temperature: float | None = None,
              max_tokens: int | None = None) -> str:
    c = cfg()
    max_turns = int(c.get("max_history_turns", 10))
    hist = history.get(key)
    if hist is None:
        # 进程重启后把库里的对话捞回来，接着上次说。
        # 原来只有群聊缓冲落库，所以「你们刚聊到哪」一重启就断。
        try:
            hist = store.recent_turns(key, max_turns * 2)
        except Exception as exc:
            log.warning("读对话历史失败：%s", exc)
            hist = []
        history[key] = hist

    # 历史里只留文字版：多模态 content 带着 base64 滚进后续每一轮，token 会炸
    stored = prompt if not images else f"{prompt}\n（还发了 {len(images)} 张图）"
    hist.append({"role": "user", "content": stored})
    evt = (ctx or {}).get("evt") or {}
    try:
        store.save_turn(key, "user", stored,
                        evt.get("group_id") or 0, evt.get("user_id") or 0,
                        max_turns * 2)
    except Exception as exc:
        log.debug("存对话历史失败：%s", exc)

    system = system or c.get("system_prompt", "")
    # 串子层按档位渲染（config.persona.spicy → spicy.json）。解题那套 system
    # 不带占位符，render() 原样返回。
    system = persona.render(system, (c.get("persona") or {}).get("spicy", 45))
    if (c.get("schedule") or {}).get("enable", True):
        system = f"{system}\n\n{time_hint()}"

    msgs = ([{"role": "system", "content": system}]
            + hist[-max_turns * 2:])

    # 当前问题放最前面。原来是背景在前，模型经常抓着背景里某个话题答，
    # 实测问「123」它答上一轮的歌词梗。
    body = (f"{prompt}\n\n【下面是背景资料，别逐条回应，只回答上面那句话】\n{extra}"
            if extra else prompt)
    if images:
        parts: list[dict] = [{"type": "text", "text": body}]
        for b in images:
            mime = _sniff_mime(b) or "image/jpeg"
            parts.append({"type": "image_url", "image_url": {
                "url": f"data:{mime};base64,{base64.b64encode(b).decode()}"
            }})
        msgs[-1] = {"role": "user", "content": parts}
    elif extra:
        # 群聊背景只作用于这一次请求，不写进历史，否则越滚越长
        msgs[-1] = {"role": "user", "content": body}

    params = {
        "model": model or c.get("model", "deepseek-flash"),
        "max_tokens": int(max_tokens or c.get("max_output_tokens", 1024)),
    }
    if bool(c.get("thinking", False)):
        params["extra_body"] = {"thinking": {"type": "enabled"}}
    else:
        # V4 默认开思考，机器人场景必须显式关闭，否则慢且贵
        params["extra_body"] = {"thinking": {"type": "disabled"}}
        params["temperature"] = float(temperature if temperature is not None
                                      else c.get("temperature", 0.7))

    if images:
        # 视觉模型不一定支持 function calling，带图那次干脆不给工具
        params["model"] = ((c.get("vision") or {}).get("model")
                           or VISION_FALLBACK)
        # 解题那次要写步骤，1024 token 不够 400 字
        params["max_tokens"] = max(int(params["max_tokens"]), 1400)
    elif (c.get("tools") or {}).get("enable", True):
        specs = TOOLS_SPEC
        if (c.get("schedule") or {}).get("enable", True):
            # 时间已经写进 system 了，把 get_time 撤掉，省一次工具往返
            specs = [t for t in specs if t["function"]["name"] != "get_time"]
        params["tools"] = specs

    answer, used = await _chat_loop(msgs, params, ctx or {}, rounds)

    # 她说「不知道」但其实一次都没查——逼她补一轮搜索再重新回答。
    # 这是针对「群友说个听不懂的词，她直接敷衍过去」最直接的修法：
    # 靠 prompt 求她主动查没用，改成事后发现再补救。
    # 另一类同样要救：嘴上说「我查一下」却根本没调工具（空头支票）。
    # 但看视频那一轮例外：转写里专有名词本来就糊，她说「没看懂」是实话，
    # 逼她补搜只会搜出一堆无关东西。
    video_turn = "【群友分享的视频】" in extra
    if answer and "web_search" not in used and not images and not video_turn \
            and (c.get("search") or {}).get("enable", True):
        if CONFUSED_RE.search(answer):
            hint = FORCE_SEARCH_HINT
            log.info("回复露了「不知道」但没查过，补一轮搜索")
        elif PROMISE_RE.search(answer):
            hint = FORCE_NOW_HINT
            log.info("回复说了「查一下」却没调工具，逼她现在查")
        else:
            hint = ""
        if hint:
            msgs.append({"role": "assistant", "content": answer})
            msgs.append({"role": "user", "content": hint})
            try:
                retry, used2 = await _chat_loop(msgs, params, ctx or {}, 3)
            except Exception as exc:
                log.warning("补搜失败，沿用原回答：%s", exc)
                retry, used2 = "", set()
            if retry and "web_search" in used2:
                answer = retry
                used = used2      # 补搜这一轮也可能又被下面那层捡起来用

    # 真查到了，却只丢一句「五星，热熔」回来——等于白查一次搜索。
    # 让她把查到的有效信息补全再发，只在很短、且确实查过的时候触发。
    thin = int((c.get("search") or {}).get("expand_below", 45))
    if (answer and "web_search" in used and not images
            and (c.get("search") or {}).get("enable", True)
            and len(answer) < thin):
        log.info("查到了但只说了 %d 字，让她补全", len(answer))
        msgs.append({"role": "assistant", "content": answer})
        msgs.append({"role": "user", "content": EXPAND_HINT})
        try:
            retry, _used3 = await _chat_loop(msgs, params, ctx or {}, 2)
        except Exception as exc:
            log.warning("补全失败，沿用原回答：%s", exc)
            retry = ""
        if retry and len(retry) > len(answer):
            answer = retry

    hist.append({"role": "assistant", "content": answer})
    del hist[:-max_turns * 2]
    try:
        store.save_turn(key, "assistant", answer,
                        evt.get("group_id") or 0, evt.get("user_id") or 0,
                        max_turns * 2)
    except Exception as exc:
        log.debug("存对话历史失败：%s", exc)
    return answer


# ---------- OneBot 发送 ----------

async def send(ws, evt: dict, text: str, quote: bool = False) -> None:
    """quote=True 时带上 reply 段，让消息挂在原消息下面。"""
    # 最后一道闸：文本出口只在这里和 send_group_text，任何调用方忘了清理
    # 都会被这里兜住（[[拆]] / [[em:xxx]] 漏到群里是最难看的 bug）
    text = strip_marks(text)
    if evt.get("message_type") == "group":
        action = "send_group_msg"
        params = {"group_id": evt["group_id"]}
    else:
        action = "send_private_msg"
        params = {"user_id": evt["user_id"]}

    mid = evt.get("message_id")
    if quote and mid not in (None, ""):
        params["message"] = [
            {"type": "reply", "data": {"id": str(mid)}},
            {"type": "text", "data": {"text": text}},
        ]
    else:
        params["message"] = text
    await ws.send(json.dumps({"action": action, "params": params, "echo": "reply"}))


async def reply(ws, evt: dict, text: str, quote: bool | None = None) -> None:
    if quote is None:
        quote = bool(trigger_cfg().get("quote_reply", True))
    text = strip_marks(text)
    size = int(cfg().get("reply_chunk", 800))
    first = True
    for i in range(0, len(text), size):
        chunk = text[i:i + size].strip()
        if chunk:
            # 只有第一块引用，分块时不会每块都重复引用同一条
            await send(ws, evt, chunk, quote=quote and first)
            first = False


# ---------- OneBot 调用与工具 ----------

pending: dict[str, asyncio.Future] = {}


async def call_api(ws, action: str, params: dict | None = None,
                   timeout: float = 10.0) -> dict:
    """向 NapCat 发一个 action 并等它的响应，靠唯一 echo 匹配。"""
    eid = uuid.uuid4().hex[:12]
    fut = asyncio.get_running_loop().create_future()
    pending[eid] = fut
    try:
        await ws.send(json.dumps(
            {"action": action, "params": params or {}, "echo": eid},
            ensure_ascii=False))
        return await asyncio.wait_for(fut, timeout=timeout)
    finally:
        pending.pop(eid, None)


TOOLS_SPEC = [
    {
        "type": "function",
        "function": {
            "name": "get_time",
            "description": "获取当前日期、星期和精确时间。系统提示里没给时间时才用；给了就直接答。",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "roll",
            "description": "掷骰子或随机抽取。用于随机数、抽人、抛硬币、骰子游戏。",
            "parameters": {
                "type": "object",
                "properties": {
                    "sides": {"type": "integer",
                              "description": "骰子面数，掷出 1~N。默认 100"},
                    "count": {"type": "integer",
                              "description": "掷几次，默认 1，最多 10"},
                    "choices": {
                        "type": "array", "items": {"type": "string"},
                        "description": "给定候选名单时从中随机选一个（比如从群成员里抽人），此时忽略 sides",
                    },
                },
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "calc",
            "description": (
                "精确计算，别自己心算。两种用法：① 纯算式求值，如 (1200-350)*3/7；"
                "② 一元等式求未知数，如 (1-x)/(1+x)=2/11 或 3*x+2=11，"
                "会返回解并把解代回验算。乘号写 *，乘方写 **，别写 × 或 3x。"),
            "parameters": {
                "type": "object",
                "properties": {
                    "expression": {"type": "string",
                                   "description": "算式或一元等式。如 (1200-350)*3/7、"
                                                  "2**10 % 7、(1-x)/(1+x)=2/11"},
                },
                "required": ["expression"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "group_info",
            "description": "查询当前 QQ 群的名称、人数和群主。只能在群聊里用。",
            "parameters": {
                "type": "object",
                "properties": {
                    "group_id": {"type": "integer",
                                 "description": "群号，不填就用当前群"},
                },
                "required": [],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "web_search",
            "description": ("联网查某个词、梗、缩写、事件或时效信息的准确含义和出处。"
                            "拿不准的词义、或者问题涉及时效信息（最新/最近/今年/价格/版本）时调用。"
                            "群里的内部梗和外号不要搜——网上根本没有，搜了只会得到无关内容把你带偏。"),
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string",
                              "description": "搜索词，尽量具体，如「典中典 梗 意思」"},
                },
                "required": ["query"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "video_info",
            "description": ("查一个视频链接的标题、UP主、时长、播放量和网友热评。"
                            "群里有人发了视频、你想接话或想确认是什么片子时用它。"
                            "只给标题和热评，不解说内容（要看内容得让对方单独发一次链接）。"
                            "不是视频链接、或你已经有标题时别调。"),
            "parameters": {
                "type": "object",
                "properties": {
                    "url": {"type": "string",
                            "description": "视频链接，B站、b23.tv 短链都行"},
                },
                "required": ["url"],
            },
        },
    },
]

# calc 里允许调用的函数。实测解题时模型会写 min(12-3x, (10-x)/2)、floor(...)，
# 只放行 + - * / 的话它会被怼回去、然后连着重试十几次，最后干脆心算。
_CALC_FUNCS = {
    "min": min, "max": max, "abs": abs, "round": round,
    "floor": math.floor, "ceil": math.ceil, "sqrt": math.sqrt, "int": int,
}

_BINOPS = {
    ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
    ast.Div: operator.truediv, ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod, ast.Pow: operator.pow,
}
_UNARY = {ast.UAdd: operator.pos, ast.USub: operator.neg}


class CalcError(ValueError):
    """calc 的报错必须能照着改。

    之前直接把 Python 原文抛回去（"invalid decimal literal"），模型看不懂，
    于是换个写法再试、试到轮次用完，最后放弃 calc 改心算——2026-10-27 那次
    解错题就是这么来的。现在报错一律带「下一步怎么写」。
    """


# 模型手写式子时最爱用的排版字符。实测 U+2212 减号、×、÷ 都出现过。
_CALC_SUBS = {
    "−": "-", "–": "-", "—": "-", "－": "-",
    "×": "*", "·": "*", "⋅": "*", "＊": "*", "✕": "*", "✖": "*",
    "÷": "/", "／": "/", "＋": "+", "＝": "=",
    "（": "(", "）": ")", "，": ",", "、": ",", "；": ";",
    "％": "%", "　": " ",
}
_LATEX_SUBS = [
    (re.compile(r"\\frac\s*\{([^{}]*)\}\s*\{([^{}]*)\}"), r"((\1)/(\2))"),
    (re.compile(r"\\sqrt\s*\{([^{}]*)\}"), r"sqrt(\1)"),
    (re.compile(r"\\(?:times|cdot)\b"), "*"),
    (re.compile(r"\\div\b"), "/"),
    (re.compile(r"\\(?:left|right|,|;|!)"), ""),
]


def _norm_expr(text: str) -> str:
    """把模型那套写法掰成 Python 算术：× → *，^ → **，3x → 3*x。"""
    expr = text
    for name, sub in _LATEX_SUBS:
        expr = name.sub(sub, expr)
    expr = "".join(_CALC_SUBS.get(ch, ch) for ch in expr)
    expr = expr.replace("^", "**").replace("==", "=")
    # 数字后面紧跟函数名（2sqrt(3)）先补一个乘号，别让下面那条规则把它拆坏
    funcs = "|".join(sorted(_CALC_FUNCS, key=len, reverse=True))
    expr = re.sub(rf"(?<=[\d)])(?=(?:{funcs})\s*\()", "*", expr)
    # 隐式乘法：3x → 3*x，2(3+1) → 2*(3+1)
    expr = re.sub(r"(?<=[\d)])(?=[a-zA-Z(])", "*", expr)
    return expr.replace(" ", "")


def _letters(expr: str) -> set[str]:
    """式子里出现的自由未知数（函数名不算）。"""
    try:
        tree = ast.parse(expr, mode="eval")
    except SyntaxError:
        return set(re.findall(r"[a-zA-Z]", expr)) - set(_CALC_FUNCS)
    # 先把被调用的函数名摘掉，再收剩下的 Name。
    # 不能边 walk 边减：walk 是 BFS，Call 先于它的 func 子节点出现，
    # 减完又被子节点加回去了（min(1,9) 会认成含未知数 min）。
    funcs = {n.func.id for n in ast.walk(tree)
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)}
    names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    return names - funcs - set(_CALC_FUNCS)


def _parse_expr(expr: str):
    try:
        return ast.parse(expr, mode="eval")
    except SyntaxError as exc:
        raise CalcError(
            f"看不懂「{expr}」。calc 只吃纯数字的算式：乘号写 *（不要写 ×，"
            f"3x 要写 3*x），减号写 -（不要写 −），乘方写 **。"
            f"带未知数的可以直接写成等式，比如 (1-x)/(1+x)=2/11，我来解。") from exc


def _eval_node(node, env=None):
    """只放行数字和算术运算，绝不 eval。env 给未知数赋值。"""
    if isinstance(node, ast.Expression):
        return _eval_node(node.body, env)
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
        return node.value
    if isinstance(node, ast.Name):
        if env and node.id in env:
            return env[node.id]
        raise CalcError(f"不认识字母 {node.id}：要么把它的数值代进来，"
                        f"要么把它写成等式（如 3*x+2=11）让我解")
    if isinstance(node, ast.BinOp):
        fn = _BINOPS.get(type(node.op))
        if fn is None:
            raise CalcError("不支持这个运算符")
        left, right = _eval_node(node.left, env), _eval_node(node.right, env)
        if isinstance(node.op, ast.Pow) and abs(right) > 64:
            raise CalcError("指数太大了")
        return fn(left, right)
    if isinstance(node, ast.List) or isinstance(node, ast.Tuple):
        return [_eval_node(e, env) for e in node.elts]
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
        fn = _CALC_FUNCS.get(node.func.id)
        if fn is None:
            raise CalcError(f"calc 里没有 {node.func.id}()，只有 "
                            "min/max/abs/round/floor/ceil/sqrt/int")
        if node.keywords:
            raise CalcError("不支持关键字参数")
        args = [_eval_node(a, env) for a in node.args]
        if len(args) > 8:
            raise CalcError("参数太多了")
        return fn(*args)
    if isinstance(node, ast.UnaryOp):
        fn = _UNARY.get(type(node.op))
        if fn is None:
            raise CalcError("不支持这个运算符")
        return fn(_eval_node(node.operand, env))
    raise CalcError("表达式里只能有数字、+ - * / // % **，"
                    "以及 min/max/abs/round/floor/ceil/sqrt")


def _num(v: float) -> str:
    if isinstance(v, int) or (isinstance(v, float) and v.is_integer()):
        return str(int(v))
    return f"{round(v, 10):g}"


def _bisect(fn, lo: float, hi: float, flo: float) -> float | None:
    for _ in range(200):
        mid = (lo + hi) / 2
        fmid = fn(mid)
        if fmid is None:
            return None          # 中点落在分母零点上，不追了
        if fmid == 0:
            return mid
        if (flo < 0) != (fmid < 0):
            hi = mid
        else:
            lo, flo = mid, fmid
        if hi - lo < 1e-13:
            break
    return (lo + hi) / 2


def _solve_text(expr: str) -> str:
    """一元等式：数值找根，然后把解代回两边各算一次给验算。

    模型解方程最容易错在变形那一步（2026-10-27：把 (1-x)/(1+x)=… 化成了
    1-x=2，解出 x=-1）。它把整个等式丢进来就不会有变形这一步。
    """
    if expr.count("=") != 1:
        raise CalcError("一次只能解一个等式。两个等号的话分两次算。")
    lhs_s, rhs_s = expr.split("=")
    if not lhs_s or not rhs_s:
        raise CalcError(f"等式不完整：「{expr}」，两边都要有式子")
    names = _letters(lhs_s) | _letters(rhs_s)
    lhs_tree, rhs_tree = _parse_expr(lhs_s), _parse_expr(rhs_s)
    if not names:
        left = _eval_node(lhs_tree)
        right = _eval_node(rhs_tree)
        same = abs(left - right) < 1e-9
        return (f"{lhs_s} = {_num(left)}，{rhs_s} = {_num(right)}，"
                f"{'相等' if same else '不相等'}")
    if len(names) > 1:
        raise CalcError(
            f"式子里有 {len(names)} 个未知数（{'、'.join(sorted(names))}），"
            f"calc 一次只解一个。先把已知的数值代进去，只留一个未知数")
    var = names.pop()

    errs: list[Exception] = []

    def f(x):
        env = {var: x}
        try:
            return _eval_node(lhs_tree, env) - _eval_node(rhs_tree, env)
        except CalcError as exc:
            # 用了不认识的函数（log、exp…）之类：记下来，别装作「无解」
            errs.append(exc)
            return None
        except (ZeroDivisionError, ValueError):
            # 分母零点、sqrt 负数：这一段没定义，跳过
            return None

    lo, hi, steps = -200.0, 200.0, 40000
    # 先看看是不是恒等式（x=x、2*(x+1)=2x+2）。不然下面会把整条区间都当成根，
    # 一次吐四万个解出来。
    probes = [lo + (hi - lo) * k / 8 for k in range(9)]
    vals = [f(x) for x in probes]
    if all(v is not None and abs(v) < 1e-9 for v in vals):
        return (f"{expr}：两边恒等，任何 {var} 都成立。"
                f"要算具体数值就把它换成数字再算。")

    step = (hi - lo) / steps
    roots: list[float] = []
    prev_x, prev_y = lo, f(lo)
    if prev_y is not None and abs(prev_y) < 1e-12:
        roots.append(lo)
    for i in range(1, steps + 1):
        x = lo + i * step
        y = f(x)
        if y is None or prev_y is None:
            prev_x, prev_y = x, y
            continue
        if y == 0:
            roots.append(x)
        elif (prev_y < 0) != (y < 0):
            r = _bisect(f, prev_x, x, prev_y)
            if r is not None:
                roots.append(r)
        prev_x, prev_y = x, y

    # 变号也可能是跨过分母零点（1/x 那种），代回去残差大的不是根
    roots = [r for r in roots if (fv := f(r)) is not None and abs(fv) < 1e-6]
    roots.sort()
    merged: list[float] = []
    for r in roots:
        if not merged or abs(r - merged[-1]) > 1e-6:
            merged.append(r)

    if not merged:
        if errs:
            raise errs[0]
        return (f"{expr}：在 -200~200 里没找到解。可能解在区间外，"
                f"或者式子抄错了（看看符号和分母）。")

    parts = []
    for r in merged[:6]:
        try:
            frac = Fraction(r).limit_denominator(1000)
        except (ValueError, OverflowError):
            frac = None
        if frac is not None and frac.denominator != 1 and abs(float(frac) - r) < 1e-9:
            parts.append(f"{var} = {frac.numerator}/{frac.denominator} ≈ {_num(r)}")
        else:
            parts.append(f"{var} = {_num(r)}")
    head = f"{lhs_s} = {rhs_s} → " + "；".join(parts)
    if len(merged) > 6:
        head += f"（一共 {len(merged)} 个解，只列前 6 个）"

    checks = []
    for r in merged[:2]:
        env = {var: r}
        try:
            left = _eval_node(_parse_expr(lhs_s), env)
            right = _eval_node(_parse_expr(rhs_s), env)
            diff = abs(left - right)
            checks.append(f"代回 {var}={_num(r)}：左 {_num(left)}，右 {_num(right)}，"
                          f"差 {diff:.1e}")
        except (ZeroDivisionError, CalcError):
            checks.append(f"代回 {var}={_num(r)} 时分母为 0，这个根要单独说明")
    return head + "\n验算：" + "；".join(checks)


def tool_get_time() -> str:
    now = datetime.now()
    week = "一二三四五六日"[now.weekday()]
    return f"{now:%Y-%m-%d} 星期{week} {now:%H:%M:%S}"


def tool_roll(args: dict) -> str:
    choices = args.get("choices") or []
    if isinstance(choices, list) and choices:
        pick = random.choice([str(c) for c in choices])
        return f"从 {len(choices)} 个候选里抽中了：{pick}"

    try:
        sides = int(args.get("sides") or 100)
        count = int(args.get("count") or 1)
    except (TypeError, ValueError):
        sides, count = 100, 1
    sides = max(2, min(sides, 10 ** 6))
    count = max(1, min(count, 10))

    rolls = [random.randint(1, sides) for _ in range(count)]
    if count == 1:
        return f"1~{sides} 掷出：{rolls[0]}"
    return f"1~{sides} 掷 {count} 次：{', '.join(map(str, rolls))}｜合计 {sum(rolls)}"


def tool_calc(args: dict) -> str:
    raw = str(args.get("expression") or "").strip()
    if not raw:
        raise CalcError("算式是空的")
    if len(raw) > 200:
        raise CalcError("算式太长了，拆成几步算")
    expr = _norm_expr(raw)
    if "=" in expr:
        return _solve_text(expr)
    try:
        value = _eval_node(_parse_expr(expr))
    except ZeroDivisionError as exc:
        raise CalcError(f"{raw} 除以 0 了，检查分母") from exc
    if isinstance(value, list):
        return f"{raw} = {value}"
    if isinstance(value, float) and value.is_integer():
        return f"{expr} = {int(value)}"
    if isinstance(value, float):
        return f"{expr} = {round(value, 10):g}"
    return f"{expr} = {value}"


async def tool_group_info(args: dict, ctx: dict) -> str:
    ws = ctx.get("ws")
    gid = args.get("group_id") or ctx.get("group_id")
    if not gid:
        return "这里是私聊，没有群信息可查。"
    if ws is None:
        return "当前拿不到 QQ 接口。"
    resp = await call_api(ws, "get_group_info", {"group_id": gid})
    if resp.get("status") != "ok":
        return f"查不到：{resp.get('message') or resp.get('retcode')}"
    d = resp.get("data") or {}
    return (f"群名：{d.get('group_name')}｜人数：{d.get('member_count')}"
            f"｜群主：{d.get('owner_id')}")


# ---------- 联网搜索 ----------

AUTO_GLOSSARY = BASE / "glossary_auto.json"
AUTO_MAX = 200
SEARCH_URL = "https://api.deepseek.com/v1/tools/search"


def _post_json(url: str, payload: dict, timeout: float = 20.0) -> dict:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {API_KEY}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read())


async def deepseek_search(query: str, limit: int = 3) -> list[dict]:
    """调 DeepSeek 自研搜索接口。urllib 是同步的，丢线程池跑。"""
    loop = asyncio.get_running_loop()
    try:
        data = await asyncio.wait_for(
            loop.run_in_executor(None, _post_json, SEARCH_URL, {"query": query}),
            timeout=25)
    except Exception as exc:
        log.warning("搜索失败：%s", exc)
        return []
    results = [r for r in (data.get("results") or []) if isinstance(r, dict)]
    # 有 rerank_score 就按它排，没有就保持接口原序
    results.sort(key=lambda r: float(r.get("rerank_score") or 0), reverse=True)
    return results[:limit]


def _extract_term(query: str) -> str:
    """从「鸣潮 卡提希娅 是谁」这类 query 里抠出词条本身。"""
    stop = {"梗", "意思", "是什么", "什么", "出处", "来源", "的", "吗", "啊", "呢",
            "鸣潮", "游戏", "角色", "人物", "介绍", "背景", "设定", "资料"}
    s = re.sub(
        r"(是什么意思|什么意思|是什么梗|什么梗|的出处|出自哪里|出处|来源|梗|意思|是谁|是什么)$",
        "", query)
    parts = [p for p in re.split(r"[\s,，、。？！?！的]+", s) if p and p not in stop]
    if not parts:
        return ""
    # 取最长的一段：'鸣潮 卡提希娅' 该取后者而不是前者
    term = max(parts, key=len)
    # 模型爱给 query 加引号，别把引号也收进词条名
    return re.sub(r"[\"'“”「」『』]|这词|这个词", "", term).strip()


def remember_search(query: str, top: dict) -> None:
    """把搜到的定义沉淀进 auto 词典，下次直接命中，不再花搜索费。"""
    snippet = (top.get("snippet") or top.get("summary") or "").strip()
    score = float(top.get("rerank_score") or 0)
    if not snippet or score < 1.6:
        return          # 实测噪音多在 1.5 以下，宁可漏收也别污染词典
    term = _extract_term(query)
    if not (2 <= len(term) <= 12):
        return
    # 去掉数字和年月日后太短的（"2026年"这种）不是词条
    if len(re.sub(r"[0-9\s年月日]", "", term)) < 2:
        return
    try:
        data = json.loads(AUTO_GLOSSARY.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            data = {}
    except (OSError, json.JSONDecodeError):
        data = {}
    data.pop(term, None)          # 重新插到末尾，裁剪时优先丢旧的
    data[term] = "（网上搜的，未必准）" + snippet[:110]
    if len(data) > AUTO_MAX:
        data = dict(list(data.items())[-AUTO_MAX:])
    try:
        AUTO_GLOSSARY.write_text(
            json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        log.info("自动收录词条：%s", term)
    except OSError as exc:
        log.warning("写入 auto 词典失败：%s", exc)


async def tool_video_info(args: dict, ctx: dict) -> str:
    """只看标题/热评/已缓存的转写。不现场跑 ASR——那是分钟级的，会把工具拖死。"""
    if not (cfg().get("video") or {}).get("enable", True):
        return "看视频这个功能被关掉了。"
    url = str(args.get("url") or "").strip()
    if not url.startswith("http"):
        return "这不是一个链接。"

    try:
        info = await asyncio.wait_for(video.fetch_async(url), timeout=20)
    except Exception as exc:
        return f"抓不到这个链接：{exc}"
    if not info.get("title"):
        return "这个链接抓不到内容，可能不是视频，或者平台要登录。"

    return video.describe(info, video.cached(info))


async def tool_web_search(args: dict, ctx: dict) -> str:
    if not (cfg().get("search") or {}).get("enable", True):
        return "搜索功能被关掉了。"
    query = str(args.get("query") or "").strip()[:60]
    if not query:
        return "搜索词是空的。"

    results = await deepseek_search(query, limit=3)
    if not results:
        return "网上没搜到相关的东西，可能太冷门了。"

    lines = []
    for r in results:
        title = str(r.get("title") or "").strip()
        snip = str(r.get("snippet") or r.get("summary") or "").strip()
        if not (title or snip):
            continue
        score = float(r.get("rerank_score") or 0)
        body = f"{title}：{snip[:170]}" if title else snip[:170]
        lines.append(f"- [{score:.1f}] {body}")
    if not lines:
        return "搜到了但内容都是空的。"

    remember_search(query, results[0])
    return ("（来自网络搜索。方括号是相关度 0~3，低于 1.6 多半只是字面撞词、"
            "不可信；都不靠谱就直接说没查到，别硬编）\n" + "\n".join(lines))


async def run_tool(name: str, args: dict, ctx: dict) -> str:
    try:
        if name == "get_time":
            return tool_get_time()
        if name == "roll":
            return tool_roll(args)
        if name == "calc":
            return tool_calc(args)
        if name == "group_info":
            return await tool_group_info(args, ctx)
        if name == "web_search":
            return await tool_web_search(args, ctx)
        if name == "video_info":
            return await tool_video_info(args, ctx)
        return f"没有叫 {name} 的工具"
    except Exception as exc:
        # 带上入参：只有错误类型时根本没法查是哪一步算错的
        log.warning("工具 %s 出错：%s ｜ 入参=%r", name, exc, args)
        return f"工具出错了：{exc}"


# ---------- 表情包 ----------

STICKER_DIR = BASE / "stickers"
STICKER_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp"}
STICKER_RE = re.compile(r"\[\[em:([^\[\]]{1,20})\]\]")

# 拆句标记：模型想连着说两句时用它分隔（最多两条）
SPLIT_RE = re.compile(r"\[\[\s*(?:拆|分)\s*\]\]")
_split_hist: dict[str, deque] = {}

# 兜底：任何直接发出去的文本都要过一遍。实测「总结」走的是 reply()，
# 不经过 reply_with_media，模型写的 [[拆]] 和 [[em:困]] 会原样漏到群里。
ANY_MARK_RE = re.compile(r"\[\[\s*(?:em:[^\[\]]{1,20}|拆|分)\s*\]\]")


def strip_marks(text: str) -> str:
    """去掉 [[拆]] 和 [[em:xxx]]，顺带收掉留下的多余空格。"""
    out = ANY_MARK_RE.sub("", text or "")
    # 中文之间不需要空格：标记删掉后「。 反正」这种要合回去
    out = re.sub(r"(?<=[^\x00-\x7f])[ \t]+(?=[^\x00-\x7f])", "", out)
    out = re.sub(r"[ \t]{2,}", " ", out)
    return out.strip()

# 模型忘了加标记时的兜底：按回复内容猜情绪。
# 顺序有意义——越具体的排前面，命中就停。
STICKER_HINTS: list[tuple[str, tuple[str, ...]]] = [
    ("困", ("困", "累", "睡", "哈欠", "眯", "趴", "没精神", "撑不住", "犯困", "熬夜")),
    # 「嫌弃」已经并进「无语」——两者边界太模糊，分开发只是让素材分散
    ("无语", ("无语", "离谱", "服了", "什么鬼", "莫名其妙", "说不过去", "随便吧",
              "嫌弃", "烦死", "讨厌", "走开", "啧", "懒得", "蠢", "傻", "别闹")),
    ("开心", ("开心", "好耶", "笑死", "不错", "可爱", "喜欢", "谢谢", "挺好", "顺利")),
]

# 这些内容不适合配表情包，模型硬加也拦掉
TECH_MARKERS = (
    "def ", "import ", "return ", "class ", "error", "exception", "traceback",
    "报错", "代码", "函数", "参数", "变量", "接口", "编译", "配置", "部署",
    "none", "dict", "list", "tuple", "str(", "int(", "null", "true", "false",
)


def looks_technical(text: str) -> bool:
    """技术性回复不配表情包——问报错还甩个困脸很奇怪。"""
    low = text.lower()
    if any(m in low for m in TECH_MARKERS):
        return True
    letters = sum(1 for c in text if c.isascii() and c.isalpha())
    return bool(text) and letters / len(text) > 0.35


def _tag_has_image(tag: str) -> bool:
    folder = STICKER_DIR / tag
    return folder.is_dir() and any(
        p.is_file() and p.suffix.lower() in STICKER_EXTS
        for p in folder.iterdir()
    )


def auto_tag(text: str) -> str | None:
    """回复里没标记时，按内容兜一个情绪标签。

    只在回复够长、概率命中、且该标签真有图时才返回，
    避免把每条回复都变成图 + 短句。
    """
    st = cfg().get("sticker") or {}
    if not st.get("auto_fill", True):
        return None
    if len(text) < 5:
        return None
    if random.random() > float(st.get("auto_chance", 0.45)):
        return None
    for tag, words in STICKER_HINTS:
        if any(w in text for w in words) and _tag_has_image(tag):
            return tag
    return None


def pick_sticker(tag: str) -> bytes | None:
    """按标签从 stickers/<标签>/ 里随机挑一张图。"""
    folder = STICKER_DIR / tag.strip()
    if not folder.is_dir():
        return None
    files = [p for p in folder.iterdir()
             if p.is_file() and p.suffix.lower() in STICKER_EXTS]
    if not files:
        return None
    try:
        return random.choice(files).read_bytes()
    except OSError:
        return None


async def send_image(ws, evt: dict, data: bytes) -> None:
    """NapCat 的 enableLocalFile2Url 默认 false，本地路径发不出去，只能 base64。"""
    seg = [{"type": "image",
            "data": {"file": "base64://" + base64.b64encode(data).decode()}}]
    if evt.get("message_type") == "group":
        action, params = "send_group_msg", {"group_id": evt["group_id"], "message": seg}
    else:
        action, params = "send_private_msg", {"user_id": evt["user_id"], "message": seg}
    await ws.send(json.dumps({"action": action, "params": params, "echo": "sticker"}))


_sticker_hist: dict[str, deque] = {}


def split_reply(text: str, key: str) -> list[str]:
    """按 [[拆]] 把一条回复拆成两条。

    拆句是为了像真人那样"补一句"，所以：最多两条、每段都得像样、
    而且连拆三条就强制合回一条（否则会刷屏，QQ 那边也容易盯上）。

    任何走不通的情况都返回去掉标记的整条——错也好、格式也好，
    标记本身绝不能漏到聊天里。
    """
    c = cfg().get("split") or {}
    # 去掉标记时顺手把留下的连续空格收掉，否则合回一条会变成「嗯  就这样吧」
    flat = re.sub(r"[ \t]{2,}", " ", SPLIT_RE.sub(" ", text)).strip()
    if not c.get("enable", True):
        return [flat]
    if not SPLIT_RE.search(text):
        return [flat]

    parts = [p.strip() for p in SPLIT_RE.split(text) if p.strip()]
    if len(parts) < 2:
        return [flat]

    max_parts = max(2, int(c.get("max_parts", 2)))
    if len(parts) > max_parts:
        parts = parts[:max_parts - 1] + ["".join(parts[max_parts - 1:])]

    # 碎成「嗯」「算了」这种就并回去，别单独发一条只有一个字的消息
    merged: list[str] = []
    for p in parts:
        if merged and len(p) < 2:
            merged[-1] = merged[-1] + p
        else:
            merged.append(p)
    # 第一条太短也一样（「嗯 [[拆]] 就这样吧」不该拆成两条）
    if len(merged) >= 2 and len(merged[0]) < 2:
        merged[1] = merged[0] + merged[1]
        merged.pop(0)
    merged = [p for p in merged if p]
    if len(merged) < 2:
        return [flat]

    hist = _split_hist.setdefault(key, deque(maxlen=3))
    if len(hist) == 3 and all(hist):
        log.info("连着 3 条都在拆句，这条合回一条")
        return [flat]

    return merged


async def reply_with_media(ws, evt: dict, text: str,
                           quote: bool | None = None) -> None:
    """剥掉 [[em:xxx]] 标记：先发文字，再按预算补表情包。

    quote=None 时按 config 的 quote_reply；主动插话传 False，不引用任何消息。
    """
    st = cfg().get("sticker") or {}
    tags = STICKER_RE.findall(text)
    clean = STICKER_RE.sub("", text).strip()
    if not st.get("enable", True):
        # 关掉发图时：[[em:xxx]] 标记照样剥掉，但不兜底猜、也不进 streak 统计，
        # 省得日志里一直刷「兜底补了一个表情包」然后什么都没发
        tags = []
    elif not tags and clean:
        # 模型这次忘了加标记，按内容兜一个
        guess = auto_tag(clean)
        if guess:
            tags = [guess]
            log.info("兜底补了一个表情包：%s", guess)

    # 技术性回复直接不给图
    if tags and clean and looks_technical(clean):
        tags = []
        log.info("技术性回复，不带表情包")

    # 模型对"频率"没有概念，prompt 说一半它也能做到每条都贴。
    # 所以这里硬性限流：最近 N 条都带图了，这条就省掉。
    key = session_key(evt)
    streak = max(1, int(st.get("max_streak", 2)))
    hist = _sticker_hist.setdefault(key, deque(maxlen=streak))
    over = len(hist) == streak and all(hist)
    if tags and over:
        tags = []
        log.info("连续 %d 条都带图了，这条省掉", streak)

    if clean:
        parts = split_reply(clean, key)
        await reply(ws, evt, parts[0], quote=quote)
        if len(parts) > 1:
            sp = cfg().get("split") or {}
            lo = float(sp.get("delay_min", 0.8))
            hi = max(lo, float(sp.get("delay_max", 2.0)))
            # 停一下再发第二条，像真人打完一句又想起什么
            await asyncio.sleep(random.uniform(lo, hi))
            for p in parts[1:]:
                await reply(ws, evt, p, quote=False)
            log.info("拆成 %d 条发出去", len(parts))
        _split_hist.setdefault(key, deque(maxlen=3)).append(len(parts) > 1)

    sent = 0
    if st.get("enable", True) and tags:
        budget = max(1, int(st.get("max_per_reply", 1)))
        for tag in tags:
            if sent >= budget:
                break
            data = pick_sticker(tag)
            if data:
                await send_image(ws, evt, data)
                sent += 1
            else:
                log.debug("表情包缺失：%s", tag)
    hist.append(bool(sent))


# ---------- 看图 ----------

IMG_MAX_BYTES = 6 * 1024 * 1024
VISION_FALLBACK = "deepseek-v4-flash-vision-exp"

# 看图分两种：随手拍（随口吐槽）和「要解决的东西」（读题、分步、给答案）。
# 实测差别很大：同一张线性规划题，闲聊版答 x=2,y=4 利润 2000（错），
# 解题版会去枚举整数点、发现 (3,3) 才是 2100（对）。
# 「这是谁」是另一类活：不能靠一次视觉调用拍脑袋。实测她把西格莉卡认成
# 爱弥斯，就是因为带图那次连 web_search 都没有（ask() 里 images 分支不挂
# 工具），视觉模型只能凭内部印象硬给一个名字。改成两段：先描述取舍，再查证。
IDENT_RE = re.compile(
    r"(这是谁|是谁|谁啊|这人|这角色|哪个角色|什么角色|出自哪|哪部|哪款游戏"
    r"|认得吗|认识吗|认不认识|猜猜这是|看着像谁)")

IDENT_VISION_SYSTEM = (
    "你只做识别描述，不下结论。按顺序说：\n"
    "① 这是真人照片、二次元立绘、动画截图还是表情包；\n"
    "② 头发颜色和发型、瞳色、服装、配饰、姿势、表情；\n"
    "③ 画面里有没有文字、logo、水印、角色名牌——有就逐字抄下来；\n"
    "④ 最后给 0~2 个候选角色名，按像的程度排，每个后面标「不确定」。\n"
    "你并不认识所有角色：不认识就写「不认识」，宁可空着也别填个名字凑数。")

IDENT_RULES = (
    "【图已经看过了，视觉那边看到的是下面这些】\n{desc}\n\n"
    "【你认得的人，先对一下外形】\n{roster}\n\n"
    "【怎么回答】\n"
    "1. 拿描述跟上面这些人逐一核对：发色、发型、配饰只要**明显不符**就排除。"
    "图里闭着眼、被挡住、糊掉的项算「看不到」，**不算不符**——别因为看不到瞳色就把人对掉。\n"
    "2. 有候选名就先 web_search 查「名字 + 作品 + 外貌」；一个候选都没有、"
    "或者全被排除掉，就用外形去搜：作品 + 发色 + 发型 + 最显眼的配饰，"
    "比如「鸣潮 橙发 双麻花辫 白色头饰 角色 是谁」。搜出来的名字同样要再核对一遍。\n"
    "3. 至少查一次再决定说认不出——除非一眼就是真人照片、聊天截图，"
    "或者糊得什么都看不清。\n"
    "4. 只有出现**互相矛盾**的证据才说认不出（比如发色就跟人对不上）。"
    "只是没看全，就按最像的那个说，把没看到的项讲清楚——"
    "「橙发双麻花辫白尖角头饰，瞳色看不到但别的都对得上」这样，"
    "比干巴巴一句「认不出」有用。真拿不准再加半句留余地。\n"
    "5. 同款造型的角色一大把，光凭「橙发双辫、比个耶」下不了结论。\n"
    "6. 答完别解释这套流程，也别提「视觉模型」「工具」这些词。")

VISION_CASUAL = (
    "【图就在这条消息里】直接说你看到了什么、什么反应，"
    "别用「这张图片显示」「图中是一位」这种识图腔，像个真人瞄了一眼随口吐个槽。"
    "图太糊或看不出重点就直说看不清，别硬编细节。")
# 「这两张图讲了什么」要的是内容，不是吐槽。她原来走 VISION_CASUAL，
# 只回一句评价，等于没读。
VISION_DESC = (
    "【对方想知道图里是什么内容，不是要你评价】\n"
    "① 有几张就一张一张说，每张先用一句话说清它是什么：聊天记录、文章截图、"
    "商品页、成绩单、表情包还是照片。\n"
    "② 再说图上真正写了什么：标题、结论、关键数字、谁说了什么话。"
    "捡要紧的抄，别逐字念一遍。\n"
    "③ 有字看不清就直说哪一块看不清，别猜着补。\n"
    "这条不用管平时那个 100 字限制，可以写到 250 字。别用「这张图片显示」这种腔调。")
# 图来自上面几条消息（群友先甩图、再 @ 她问），提醒她别当成现在这条带的
VISION_BACKFILL = (
    "【注意】图是对方刚在上面几条消息里发的，不在他现在这句话里——"
    "所以只看得到图、看不到他配的文字。直接按图回答，别说「没收到图」「显示不出来」。")
# 引用那条本身就是图/动图：图已经给了，别再顺杆编
VISION_QUOTED_IMG = (
    "【注意】他引用的是他自己发过的一张图，图已经送到你手里了（动图只给了第一帧）。"
    "直接按图回答，别说「看不到图」。图里是什么就说什么，认不出就直说认不出，"
    "别顺着他的话猜——他多半就在试你会不会硬编。")
VISION_SOLVE = (
    "【图里是题目/试卷/代码报错这类要被解决的东西，按这个来】\n"
    "① 先把题目条件读出来：数字、公式、区间、选项，一个都别漏；"
    "公式用普通符号打（a² 写成 a^2，根号写 sqrt）。\n"
    "② 一步一步算，关键的中间结果写出来。涉及最值、取整、边界的，"
    "算完回头验一遍再下结论——别拿一个看起来顺眼的点就当答案。\n"
    "③ 最后单独一行给答案，选择题写清选哪个。\n"
    "这条不用管平时那个 100 字限制，可以写到 400 字。别用「这张图片显示」这种腔调。"
    "看不清的字直接说「这个字看不清」，别猜着编数。")
# 这些说法基本就是在让帮忙做题/看报错，而不是让你评价一张照片
VISION_TASK_RE = re.compile(
    r"(怎么做|怎么解|求解|解答|答案|算一下|算算|求一下|求出|证明|化简|推导"
    r"|选哪个|选什么|哪一项|哪个对|错在哪|为什么错|怎么修|报错|什么错"
    r"|翻译一下|翻译下|解释一下这|帮我做|帮我看看这|这题|这道题|这几题|试试这)")

# 解题走两段：先让视觉模型只做 OCR，再让文本模型带 calc 分步解。
# 一段做为什么不够：视觉模型抄得对，但算数会飘（同一道线性规划题，三次给出
# 2000 / 1840 / 2100 三个答案）。文本模型有 calc，算术是准的。
VISION_OCR_SYSTEM = (
    "你是 OCR 工具。只把图里的文字逐字抄下来：保留换行、题号、选项、公式。"
    "所有公式用一行普通符号写，不许用 LaTeX（不要出现 $ \\frac \\times \\sqrt{}）。"
    "上下结构的分数也写成 分子/分母：竖排的 3 在上、5 在下就写 3/5，"
    "系数和字母之间空一格，写成 3/5 m。这种分数最容易读错，看清楚再写。"
    "图里的示意图用一句话概括（谁在哪个位置、谁和谁怎么连），"
    "点阵、×、边框这些装饰符号不用逐个抄。"
    "看不清的字用 □ 代替，别猜。不解答、不总结、不评论。")
SOLVE_RULES = (
    "【图已经抄成文字了，按下面的题面回答，别再说「图里」「这张图」】\n"
    "{ocr}\n\n"
    "【规矩】\n"
    "1. 先把过程分段再算。物理题每段开头写一句「这段谁参与」——"
    "碰撞、爆炸、绳子突然绷紧这种时间极短的过程，只有直接相撞的两个物体交换动量和能量，"
    "弹簧、绳子另一头的物体来不及动，不算进来；碰完之后连接体再单独算一段。"
    "（上次就是碰撞那一步把弹簧两头的球一起算进动量，第一问就错了。）\n"
    "2. 算术必须用 calc，别心算：算上界、算利润、比大小都调它。"
    "带未知数的等式直接交给它解，比如 (1-x)/(1+x)=2/11 或 3*x+2=11，"
    "它会把解算出来、再把解代回两边验一遍。别自己移项——上次就是在移项那步把 "
    "(1-x)/(1+x)=… 写成了 1-x=2，整道题都错了。式子里只能留一个未知数，"
    "别的字母先用题里给的数代掉。写法用 ASCII：乘号 *，减号 -，乘方 **。\n"
    "3. 求整数最优（件数、人数、个数）时，先算每个变量的上界，再按一个变量从 0 扫到上界："
    "每个 x 都用 calc 算出满足所有约束的最大整数 y，算这组的结果，一行一行列出来，取最大那行。"
    "只代顶点、跳着挑点、或者凭感觉估，都会漏掉真正的最优。\n"
    "4. 答案本来就是字母的题（求比值、求表达式）也要给完：写成 v_A = 2M*v0/(M+m) 这种，"
    "别因为算不出数就只写一半或干脆不答。比值题最后化简成最简分数。"
    "纯字母的比值题算完必须代成数验一遍：比如算出 m/M=1/11，就设 m=1、M=11，"
    "用 calc 把两边的量各算一遍，相等才算过；代不对就是前面错了。\n"
    "5. 追及、会不会再撞，看的是**位置**，不是速度。弹簧这类系统里，形变归零的那一刻"
    "各物体都回到相对质心的初始位置——三球对称的情形下就是三者重新重合在质心处。"
    "所以「什么时候再撞」要比同一时刻的位移是否相等；"
    "拿「两个速度相等」当临界条件会算出完全不同的答案（上次就错在这儿）。\n"
    "6. 算完回头验一遍：把答案代回每一条约束看有没有超，再确认没有第二组同样好。"
    "再做两个极端检查——M 远大于 m 时结果该退化成什么、两球质量相等时对不对；"
    "数看着不顺手（负数、大得离谱、跟选项对不上）就是前面弄错了，回头重算，别硬发。\n"
    "7. 有几问就答几问，一问都不能漏；三问的题可以写长一点，别为了省字跳步。"
    "别在回答里提「calc」「工具」「算不了」「丢进去」这些，也别提图——直接给解法。"
    "也别写「用 calc 验一下」这种话然后不验，要么真算，要么别说。\n"
    "8. 最后单独一行写「答案：……」，把每问的结论列清楚。看不清的字就说看不清。")

# 解题专用 system：人设还在，但那 4000 字聊天规矩会把答题带偏
# （实测：带着人设答第16题，第一问就把弹簧两头的球算进动量守恒；
# 换成「你是理科生，按段分析」这种短提示，同一题前两问直接对）。
VISION_SOLVE_SYSTEM = (
    "你是达妮娅，群里理科好的那个。现在有人在问作业，收起平时那套损话，"
    "像个认真的学生把过程写清楚：先分段分析，再列式，最后算。"
    "不用 Markdown 标题、不用 ** 加粗，公式用普通符号，能直接贴到群里看。")

# 下载图片必须显式禁用代理。urllib 默认会读 HTTP_PROXY / 系统代理，
# 把访问 127.0.0.1 的 NapCat 图片请求塞进 Clash，直接连不上。
_NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def _sniff_mime(data: bytes) -> str | None:
    if data[:3] == b"GIF":
        return "image/gif"
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if data[:2] == b"\xff\xd8":
        return "image/jpeg"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    if data[:2] == b"BM":
        return "image/bmp"
    return None


def _download(url: str, timeout: float = 15.0) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with _NO_PROXY.open(req, timeout=timeout) as resp:
        return resp.read(IMG_MAX_BYTES + 1)


def _still_frame(data: bytes) -> bytes:
    """动图只取第一帧。

    视觉模型吃的是静态图，群里的 GIF / 动画表情直接丢过去要么被拒、
    要么只看个残缺。PIL 读首帧转 JPEG，动图也能看出是什么。
    """
    mime = _sniff_mime(data) or ""
    if mime not in ("image/gif", "image/webp"):
        return data
    try:
        from PIL import Image
    except ImportError:
        return data
    import io
    try:
        im = Image.open(io.BytesIO(data))
        im.seek(0)
        buf = io.BytesIO()
        im.convert("RGB").save(buf, "JPEG", quality=90)
        return buf.getvalue()
    except Exception as exc:
        log.debug("动图取首帧失败：%s", exc)
        return data


async def image_to_bytes(ws, seg: dict) -> bytes | None:
    """一个 image 段 -> 可以直接喂模型的字节。三级兜底，哪级通就用哪级。"""
    data = await _image_to_bytes_raw(ws, seg)
    return _still_frame(data) if data else None


async def _image_to_bytes_raw(ws, seg: dict) -> bytes | None:
    """一个 image 段 -> 原始字节。三级兜底，哪级通就用哪级。"""
    d = seg.get("data") or {}

    raw = d.get("base64")
    if isinstance(raw, str) and raw:
        try:
            data = base64.b64decode(raw)
            if _sniff_mime(data):
                return data
        except (ValueError, TypeError):
            pass

    url = d.get("url")
    if isinstance(url, str) and url.startswith("http"):
        try:
            data = await asyncio.to_thread(_download, url)
            if _sniff_mime(data):
                return data
        except Exception as exc:
            log.debug("图片 URL 下载失败：%s", exc)

    f = d.get("file")
    if isinstance(f, str) and f:
        try:
            resp = await call_api(ws, "get_image", {"file": f})
            info = resp.get("data") if isinstance(resp, dict) else None
            info = info if isinstance(info, dict) else {}
            path = info.get("file")
            if isinstance(path, str) and path:
                p = Path(path)
                if p.is_file():
                    data = p.read_bytes()
                    if _sniff_mime(data):
                        return data
            u = info.get("url")
            if isinstance(u, str) and u.startswith("http"):
                data = await asyncio.to_thread(_download, u)
                if _sniff_mime(data):
                    return data
        except Exception as exc:
            log.debug("get_image 失败：%s", exc)
    return None


def _prep_ocr_image(data: bytes) -> bytes:
    """OCR 前把图规整到视觉模型最认得的尺寸。

    实测（2026-10-27 那张第16题手机截图）：1256×2760 时 `3/5` 被读成 `3/2`，
    连跑 4 次错 4 次；缩到 900 宽和 760 宽各跑 2 次，全是 `3/5`。
    同一个模型、同一张图，只差尺寸——细分数被读错一次，整道题就废了。

    只压「手机截图」这一类（高宽比大），普通照片不动：照片普遍 3000px 起，
    压到 900 会把小字压没。
    """
    try:
        from PIL import Image
    except ImportError:
        return data
    import io
    try:
        im = Image.open(io.BytesIO(data))
        w, h = im.size
        if w <= 1000 or h / max(w, 1) < 1.8:
            return data
        im = im.convert("RGB").resize((900, int(h * 900 / w)), Image.LANCZOS)
        buf = io.BytesIO()
        im.save(buf, "JPEG", quality=92)
        return buf.getvalue()
    except Exception as exc:      # 坏图、缺插件：原图照发，别让 OCR 整条挂掉
        log.debug("OCR 预处理失败：%s", exc)
        return data


async def ocr_image(images: list[bytes]) -> str:
    """只做 OCR：把图里的文字抄成文本，不做任何解答。"""
    if not images:
        return ""
    c = cfg()
    model = ((c.get("vision") or {}).get("model")) or VISION_FALLBACK
    parts: list[dict] = [{"type": "text", "text": "把图里的文字抄下来"}]
    for b in images:
        b = _prep_ocr_image(b)
        mime = _sniff_mime(b) or "image/jpeg"
        parts.append({"type": "image_url", "image_url": {
            "url": f"data:{mime};base64,{base64.b64encode(b).decode()}"}})
    try:
        resp = await asyncio.wait_for(
            client.chat.completions.create(
                model=model,
                messages=[{"role": "system", "content": VISION_OCR_SYSTEM},
                          {"role": "user", "content": parts}],
                max_tokens=1200, temperature=0,
                extra_body={"thinking": {"type": "disabled"}}),
            timeout=60)
        return (resp.choices[0].message.content or "").strip()
    except Exception as exc:
        log.warning("OCR 失败：%s", exc)
        return ""


async def identify_image(images: list[bytes]) -> str:
    """识人第一段：只要外形描述和候选，不让它下结论。

    尺寸不做处理——认人要细节，压缩只会更认不出。
    """
    if not images:
        return ""
    c = cfg()
    model = ((c.get("vision") or {}).get("model")) or VISION_FALLBACK
    parts: list[dict] = [{"type": "text", "text": "描述图里这个人/角色，给候选"}]
    for b in images:
        mime = _sniff_mime(b) or "image/jpeg"
        parts.append({"type": "image_url", "image_url": {
            "url": f"data:{mime};base64,{base64.b64encode(b).decode()}"}})
    try:
        resp = await asyncio.wait_for(
            client.chat.completions.create(
                model=model,
                messages=[{"role": "system", "content": IDENT_VISION_SYSTEM},
                          {"role": "user", "content": parts}],
                max_tokens=600, temperature=0,
                extra_body={"thinking": {"type": "disabled"}}),
            timeout=45)
        return (resp.choices[0].message.content or "").strip()
    except Exception as exc:
        log.warning("识图描述失败：%s", exc)
        return ""


SOLVE_LOG = LOG_DIR / "solve.jsonl"
SOLVE_DIR = LOG_DIR / "solve"
SOLVE_KEEP = 60


def _note_solve(q: str, ocr: str, answer: str, images: list[bytes]) -> None:
    """留档：题目图 + OCR 文本 + 最终回答。

    原来日志只截前 40 字，复盘「她答错了」时连题目都还原不出来。
    现在图和全文都落在 logs/solve/，可以直接把同一张图再跑一遍。
    """
    try:
        SOLVE_DIR.mkdir(exist_ok=True)
        ts = int(time.time())
        ext = {b"image/png": ".png", b"image/gif": ".gif",
               b"image/webp": ".webp", b"image/bmp": ".bmp"}
        names = []
        for i, b in enumerate(images):
            name = f"{ts}_{i}{ext.get(_sniff_mime(b) or '', '.jpg')}"
            (SOLVE_DIR / name).write_bytes(b)
            names.append(name)
        with SOLVE_LOG.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": ts, "q": q, "ocr": ocr, "a": answer,
                                "img": names}, ensure_ascii=False) + "\n")
        old = sorted(SOLVE_DIR.glob("*"))[:-SOLVE_KEEP]
        for p in old:
            p.unlink(missing_ok=True)
    except OSError as exc:
        log.debug("解题存档失败：%s", exc)


async def collect_images(ws, evt: dict) -> list[bytes]:
    c = cfg().get("vision") or {}
    if not c.get("enable", True):
        return []
    segs = [s for s in segments(evt) if s.get("type") == "image"]
    limit = max(1, int(c.get("max_images", 2)))
    out: list[bytes] = []
    for seg in segs[:limit]:
        try:
            data = await image_to_bytes(ws, seg)
        except Exception as exc:
            log.debug("取图异常：%s", exc)
            continue
        if not data:
            continue
        if len(data) > IMG_MAX_BYTES:
            log.info("图片太大，跳过：%d 字节", len(data))
            continue
        out.append(data)
    if segs:
        log.info("收到 %d 张图，取到 %d 张", len(segs), len(out))
    return out


# 群友常先甩图、再 @ 她说「这两张图讲了什么」。图片在**上一条**消息里，
# 当前这条只有文字，collect_images() 什么也拿不到，她只能看见背景里的
# [图片] 占位符，然后回一句「我这儿没显示出来」——2026-10-29 就是这样。
# 所以每条群消息的图片段都记一份，被问到时往回捞。
RECENT_IMAGES: dict[int, deque] = {}
IMG_GAP = 300.0        # 5 分钟内的图才算「刚才发的」
IMG_KEEP = 8           # 每个群记最近 8 条带图消息
# 「在说上面那些图」的说法。只认这些，避免「图书馆」这种撞词。
IMG_REF_RE = re.compile(
    r"(以上|上面|刚才|刚刚|前面|这两|这几|这张|那张|这些图|两张|三张|几张"
    r"|看图|读图|识图|图里|图上|图片|截图)")

# 要她「说图里是什么内容」而不是随口吐槽
IMG_DESC_RE = re.compile(
    r"(讲了什么|讲什么|说的什么|写了什么|什么内容|读一下|念一下|翻译一下"
    r"|总结一下|什么意思|啥意思|什么梗)")


def note_images(evt: dict) -> None:
    """把带图消息的图片段记进群缓存，供后面「上面那两张图」回捞。"""
    segs = [s for s in segments(evt) if s.get("type") == "image"]
    if not segs:
        return
    gid = evt.get("group_id")
    dq = RECENT_IMAGES.get(gid)
    if dq is None:
        dq = RECENT_IMAGES[gid] = deque(maxlen=IMG_KEEP)
    dq.append((time.monotonic(), int(evt.get("user_id") or 0), segs))


def refers_to_images(text: str) -> bool:
    return "图" in text and bool(IMG_REF_RE.search(text))


async def collect_recent_images(ws, evt: dict) -> list[bytes]:
    """当前消息没图、但对方在说「上面那些图」时，把刚才的图捞回来。"""
    c = cfg().get("vision") or {}
    if not c.get("enable", True):
        return []
    dq = RECENT_IMAGES.get(evt.get("group_id"))
    if not dq:
        return []
    limit = max(1, int(c.get("max_images", 2)))
    now = time.monotonic()
    out: list[bytes] = []
    for ts, _uid, segs in reversed(dq):
        if now - ts > IMG_GAP:
            continue
        for seg in reversed(segs):        # 同一条里也从后往前，取到就跳
            if len(out) >= limit:
                break
            try:
                data = await image_to_bytes(ws, seg)
            except Exception as exc:
                log.debug("回捞图片失败：%s", exc)
                continue
            if data and len(data) <= IMG_MAX_BYTES:
                out.append(data)
        if len(out) >= limit:
            break
    out.reverse()                          # 恢复成发送顺序
    if out:
        log.info("当前消息没带图，从上面几条捞回 %d 张", len(out))
    return out


# ---------- 群聊上下文与黑话 ----------

GROUP_RECENT: dict[int, deque] = {}
MINE_PENDING: dict[int, int] = {}   # 各群攒了多少条还没提炼
RECENT_MAX = 30        # 每个群记最近多少条
# 这些是给 bot 的指令，不是聊天内容。留在背景里会误导——
# 实测「@她 日报」留在缓冲里，后来问她一个陌生名字，她编了一段日报来应付
CMD_WORDS = {"日报", "/日报", "早报", "/早报", "重置", "/reset",
             "状态", "/status", "帮助", "/help", "菜单", "/菜单",
             "总结", "/总结", "捋一下", "捋一捋"}


def _is_cmd_text(t: str) -> bool:
    """去掉 @ 段之后是不是一条指令。"""
    s = re.sub(r"@\d+", "", t or "").strip()
    if s in CMD_WORDS:
        return True
    # 「查 某人」「说 一句话」要带分隔，不然「查到问题了」会被当成查人
    parts = s.replace("：", " ").split(maxsplit=1)
    return len(parts) == 2 and parts[0] in (
        "查", "查一下", "你记得", "说", "语音", "念")
RECENT_INJECT = 15     # 每次注入多少条给模型
GLOSSARY_PATH = BASE / "glossary.json"
LORE_PATH = BASE / "lore.json"

# 明显在问具体事实的句式；本地知识没命中时用来强制走搜索
# 明显在问具体事实的句式；本地知识没命中时用来强制走搜索
_ASK_RE = re.compile(
    r"(是谁|是什么|是啥|是不是|什么颜色|什么意思|啥意思|什么梗|啥梗|出自"
    r"|哪一年|哪来的|多少钱|怎么读|哪位|长什么样|什么来头|啥玩意|什么玩意"
    r"|干嘛的|谁的|真的假的|靠不靠谱"
    # 实测漏的：时间、比较、量化类问法。她遇到这些张口就编，
    # 得先在提示层把它标成"要查"，不能只靠模型自觉。
    r"|什么时候|啥时候|多久|怎么样|咋样|如何|多少|几个"
    r"|哪个好|哪个强|哪个更|哪个厉害|对比|比较|差异|区别"
    r"|流水|销量|排名|价格|热度|口碑)")


def looks_like_name(text: str) -> bool:
    """整条消息就是一个名字/ID，多半是在问「这是谁」。

    实测「南怀北瑾丨林川」这种没有任何疑问词，_ASK_RE 不命中，
    她就不查、随口编一段别的内容应付。
    """
    t = (text or "").strip()
    if not 2 <= len(t) <= 16:
        return False
    if t.isdigit() or " " in t:
        return False
    if re.search(r"[？?。！!，,、：:~～…]", t):
        return False
    # 带疑问词的交给 _ASK_RE，「这是什么意思」不该当成人名
    if re.search(r"(什么|怎么|为什么|哪|谁|多少|如何)", t):
        return False
    return bool(re.search(r"[\u4e00-\u9fa5A-Za-z]", t))


def _brief(evt: dict) -> str:
    """把一条消息压成一行摘要，供上下文用。"""
    return _brief_segments(segments(evt))


def _nick_of_evt(evt: dict) -> str:
    """群名片优先，其次昵称。"""
    s = evt.get("sender") or {}
    return str(s.get("card") or s.get("nickname") or "").strip()[:40]


def _group_tracked(gid) -> bool:
    """只给白名单里的群写库。白名单为空 = 所有群都记。"""
    if not gid:
        return False
    wl = {int(g) for g in (trigger_cfg().get("groups") or []) if str(g).isdigit()}
    return not wl or gid in wl


def remember(evt: dict) -> bool:
    """所有群消息都记，不只 @ 它的。接梗靠的就是这些前因。

    返回 True 表示攒够了条数，该提炼一次记忆。
    """
    if evt.get("message_type") != "group":
        return False
    # 指令不当聊天记
    if _is_cmd_text(_brief(evt)) or text_of(evt).strip() in CMD_WORDS:
        return False
    line = _brief(evt)
    if not line:
        return False
    gid = evt.get("group_id")
    uid = int(evt.get("user_id") or 0)
    GROUP_RECENT.setdefault(gid, deque(maxlen=RECENT_MAX)).append(
        (str(uid), line))

    # 群里有人发视频就记一笔：等插话时可以捡来吐槽，不需要 @ 她
    if (cfg().get("video") or {}).get("enable", True):
        for link in video.links(evt):
            video.note_share(gid, link, uid, _nick_of_evt(evt))

    if not _group_tracked(gid):
        return False
    try:
        nick = _nick_of_evt(evt)
        store.touch_person(uid, nick)
        store.save_msg(gid, uid, nick, line)
    except Exception as exc:
        log.warning("写记忆库失败：%s", exc)
        return False

    every = max(5, int((cfg().get("memory") or {}).get("mine_every", 20)))
    n = MINE_PENDING.get(gid, 0) + 1
    if n < every:
        MINE_PENDING[gid] = n
        return False
    MINE_PENDING[gid] = 0
    return True


def recent_context(gid, limit: int = RECENT_INJECT) -> str:
    buf = GROUP_RECENT.get(gid)
    if not buf:
        return ""
    out = []
    for uid, txt in list(buf)[-limit:]:
        name = ""
        try:
            name = store.nick_of(int(uid))
        except (TypeError, ValueError):
            pass
        who = f"{name}({uid})" if name and name != str(uid) else uid
        out.append(f"{who}: {txt}")
    return "\n".join(out)


def restore_recent() -> None:
    """启动时把库里的缓冲灌回内存，重启后能接着聊。"""
    try:
        gids = [r["gid"] for r in store.connect().execute(
            "SELECT DISTINCT gid FROM msg").fetchall()]
    except Exception as exc:
        log.warning("读取记忆库失败：%s", exc)
        return
    for gid in gids:
        buf = GROUP_RECENT.setdefault(gid, deque(maxlen=RECENT_MAX))
        buf.clear()
        for m in store.recent_msgs(gid, RECENT_MAX):
            if _is_cmd_text(m["text"]):
                continue      # 老数据里可能存过指令，别再灌回背景
            buf.append((str(m["uid"]), m["text"]))
    if gids:
        log.info("已从记忆库恢复 %d 个群的聊天缓冲：%s", len(gids), store.ping())


# ---------- 记忆提炼与注入 ----------

MINE_PROMPT = """你在整理一个 QQ 群最近的聊天记录。

今天日期：{today}

说话人对照（昵称 -> QQ 号）：
{people}

聊天记录：
{lines}

从中提炼值得长期记住的信息，输出 JSON 数组，最多 4 条：
[{{"uid": 123456, "kind": "event", "content": "...", "weight": 0.7}}]

规则：
- uid 用上面对照表里的 QQ 号；属于整个群的填 0
- kind 只能是 person / event / meme
  person：某人的稳定特征、身份、习惯，不是他今天说了什么
  event：某人遇到的、以后可能还会提起的事
  meme：群里自造的词、内部梗、黑话
- content 一句陈述，不超过 40 字
- 用具体日期，别写「今天」「刚才」
- 只记有长期价值的。寒暄、单纯情绪、重复内容不记
- 没有值得记的就输出 []
- 只输出 JSON，不要解释，不要代码块
"""


def _parse_json_array(raw: str) -> list:
    """模型偶尔会套 ```json 围栏，抠出数组本体。"""
    if not raw:
        return []
    s = re.sub(r"^```(?:json)?\s*", "", raw.strip())
    s = re.sub(r"\s*```$", "", s)
    i, j = s.find("["), s.rfind("]")
    if i < 0 or j < i:
        return []
    try:
        data = json.loads(s[i:j + 1])
    except json.JSONDecodeError:
        return []
    return data if isinstance(data, list) else []


async def mine_memories(gid: int) -> None:
    """把最近 20 条聊天压成几条长期记忆。失败不影响聊天。"""
    c = cfg().get("memory") or {}
    if not c.get("enable", True):
        return
    try:
        msgs = store.recent_msgs(gid, 20)
    except Exception as exc:
        log.warning("读聊天缓冲失败：%s", exc)
        return
    if len(msgs) < 5:
        return

    uids = sorted({m["uid"] for m in msgs if m["uid"]})
    info = store.person_info(uids)
    people = "\n".join(
        f"- {info[u]['nick'] or u} -> {u}" for u in uids if u in info) or "（无）"
    lines = "\n".join(f"[{m['nick'] or m['uid']}] {m['text']}" for m in msgs)
    prompt = MINE_PROMPT.format(
        today=datetime.now().strftime("%Y-%m-%d"), people=people, lines=lines)

    try:
        resp = await asyncio.wait_for(
            client.chat.completions.create(
                model=cfg().get("model", "deepseek-flash"),
                messages=[{"role": "user", "content": prompt}],
                max_tokens=700,
                temperature=0.3,
                extra_body={"thinking": {"type": "disabled"}}), timeout=60)
        raw = (resp.choices[0].message.content or "").strip()
    except Exception as exc:
        log.warning("提炼记忆失败：%s", exc)
        return

    items = _parse_json_array(raw)
    if not items:
        log.info("[mine %s] 这批没什么值得记的", gid)
        return

    idx = store.nick_index()
    kept = 0
    for it in items:
        if not isinstance(it, dict):
            continue
        try:
            uid = int(it.get("uid") or 0)
        except (TypeError, ValueError):
            uid = 0
        if uid not in uids:
            uid = 0                     # 模型编了个号，当群整体处理
        kind = str(it.get("kind") or "event").lower()
        if kind not in ("person", "event", "meme"):
            kind = "event"
        content = store.link_names(str(it.get("content") or ""), idx)
        if not content:
            continue
        try:
            weight = min(1.0, max(0.1, float(it.get("weight") or 0.5)))
        except (TypeError, ValueError):
            weight = 0.5
        try:
            store.add_memory(gid, uid, kind, content, weight)
            kept += 1
        except Exception as exc:
            log.warning("写记忆失败：%s", exc)
    log.info("[mine %s] %d 条聊天提炼出 %d 条记忆", gid, len(msgs), kept)


def memory_block(evt: dict, text: str, bg: str = "") -> str:
    """挑出跟这次对话相关的长期记忆，塞进上下文。"""
    c = cfg().get("memory") or {}
    if not c.get("enable", True):
        return ""
    gid = evt.get("group_id")
    if not gid:
        return ""

    uids: list[int] = []
    for s in segments(evt):
        if s.get("type") == "at":
            qq = str(s.get("data", {}).get("qq") or "")
            if qq.isdigit():
                uids.append(int(qq))
    try:
        for name, uid in store.nick_index().items():
            if name in text or name in bg:
                uids.append(uid)
    except Exception:
        pass

    try:
        rows = store.memories_for(gid, uids, limit=int(c.get("inject", 6)),
                                  hint=text)
    except Exception as exc:
        log.warning("查记忆失败：%s", exc)
        return ""
    if not rows:
        return ""
    lines = [f"- {store.render_names(r['content'])}" for r in rows]
    return ("【你记得的事，都是真发生过的】\n" + "\n".join(lines)
            + "\n【这些你已经知道，别反问，也别一次全倒出来】")


def _load_glossaries() -> dict:
    """auto 词典先加载、手写词典后覆盖，所以手写的优先。"""
    merged: dict = {}
    for path in (AUTO_GLOSSARY, GLOSSARY_PATH):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if isinstance(data, dict):
            merged.update(data)
    return merged


def slang_hits(*texts: str, limit: int = 5) -> str:
    """只挑命中的词条注入，不整本塞进 prompt。"""
    gl = _load_glossaries()
    if not gl:
        return ""
    blob = "\n".join(t for t in texts if t)
    # 单字键误命中太凶（"急"会命中"着急"），只认两个字符以上
    hits = [f"- {k}：{v}" for k, v in gl.items()
            if isinstance(k, str) and len(k) >= 2 and k in blob]
    return "\n".join(hits[:limit])


# ---------- 梗百科（本地词库，数据来自 cnmeme.wiki）----------
# 词库文件 qqbot/memes.db（6792 条，17MB，不入库），由 tools/fetch_memes.py 拉取。
# 思路来自 thawline/dsh-memewiki：只在这句「像在问梗」时才查，查到只注一条。
# 朴素地「见到标题就注」实测会误伤——30 条真实群消息里有 3 条命中，
# 其中「325」是纯数字标题撞的，所以这里加了闸门和长度/数字过滤。
MEME_PATH = BASE / "memes.db"
MEME_ASK_RE = re.compile(
    r"(是什么梗|什么梗|啥梗|什么意思|啥意思|出自哪|哪来的|怎么来的|谁的梗"
    r"|什么来头|什么出处|这梗|这个梗|梗是啥|这也能|什么典故)")
# 反问句尾，做反向匹配前先摘掉
MEME_TAIL_RE = re.compile(
    r"(是什么梗|什么梗|啥梗|是什么意思|什么意思|啥意思|出自哪|哪来的|怎么来的"
    r"|是谁的梗|什么来头|什么出处|什么典故|啊|呀|呢|吗|[?？!！。\s])+$")

# 明确在问来历：这时候才把 origin（谁说的、哪来的）一起注入。
# 不注入 origin 的后果实测过：问「哦对了是什么梗」，她只拿到用法，
# 回一句「哦对了，你刚才那句我还没想好怎么回」——词库里明明写着张顺飞。
MEME_ORIGIN_RE = re.compile(
    r"(出自哪|哪来的|哪来的梗|谁的梗|谁说的|来历|出处|什么梗|啥梗|什么意思|啥意思)")
MEME_ORIGIN_CHARS = 100

_MEME_INDEX: list[tuple[str, str]] | None = None
_meme_db: sqlite3.Connection | None = None


def _meme_index() -> list[tuple[str, str]]:
    """一次读进内存：[(匹配键, 正式标题)]，长的在前。文件不在就空表。"""
    global _MEME_INDEX, _meme_db
    if _MEME_INDEX is not None:
        return _MEME_INDEX
    _MEME_INDEX = []
    if not MEME_PATH.is_file():
        log.info("没有梗库文件 %s，梗百科不启用（tools/fetch_memes.py 可以拉一份）",
                 MEME_PATH.name)
        return _MEME_INDEX
    try:
        _meme_db = sqlite3.connect(f"file:{MEME_PATH}?mode=ro", uri=True)
        for title, aliases in _meme_db.execute("SELECT title, aliases FROM memes"):
            for k in [title or ""] + (aliases or "").split(","):
                k = k.strip()
                # 纯数字和单字会乱撞（「325」「急」都当过标题）
                if len(k) >= 2 and not k.isdigit():
                    _MEME_INDEX.append((k, title))
        _MEME_INDEX.sort(key=lambda x: -len(x[0]))
        log.info("梗库就绪：%d 个匹配键 / %d 条词条",
                 len(_MEME_INDEX),
                 _meme_db.execute("SELECT COUNT(*) FROM memes").fetchone()[0])
    except sqlite3.Error as exc:
        log.warning("读梗库失败：%s", exc)
        _MEME_INDEX = []
    return _MEME_INDEX


def meme_block(text: str) -> str:
    """像在问梗时，从本地词库取一条塞进上下文；不像就不查。"""
    c = cfg().get("meme") or {}
    if not c.get("enable", True):
        return ""
    t = (text or "").strip()
    if len(t) < 2 or "[图片]" in t or "[表情]" in t:
        return ""
    bare = len(t) <= 8 and not re.search(r"[，。！？,.!?\s]", t)
    if not (MEME_ASK_RE.search(t) or bare):
        return ""
    idx = _meme_index()
    if not idx:
        return ""

    title = ""
    for k, name in idx:          # 已按长度倒序，第一个命中就是最具体的
        if k in t:
            title = name
            break
    if not title:
        # 反向匹配：「码头」→「去码头整点薯条」。只对 3~6 字的短查询做，
        # 太长了到处都能撞上；纯数字/纯符号不做——「325」会撞到「梨诺325大学习」。
        q = MEME_TAIL_RE.sub("", t).strip()
        if 3 <= len(q) <= 6 and re.search(r"[A-Za-z\u4e00-\u9fff]", q):
            cands = [name for k, name in idx if q in k and len(name) <= 12]
            if cands:
                title = min(cands, key=len)
    if not title:
        return ""

    try:
        row = _meme_db.execute(
            "SELECT usage, origin, tags FROM memes WHERE title=?", (title,)).fetchone()
    except sqlite3.Error:
        return ""
    if not row:
        return ""
    usage, origin, tags = (row[0] or "", row[1] or "", row[2] or "")
    body = " ".join((usage or origin).split())[: int(c.get("max_chars", 130))]
    if not body:
        return ""
    head = f"【这个词本地梗库里有：{title}】"
    if tags:
        head += f"（{'、'.join(t for t in tags.split('、')[:3])}）"
    asked_origin = bool(MEME_ORIGIN_RE.search(t))
    tail = ("\n（他在问来历，用你自己的话讲一两句，别整段念；讲完就收）"
            if asked_origin else
            "\n（照这个词的用法接，别把这段解释念出来；用户没问出处就别讲来历）")
    out = head + "\n" + body
    if asked_origin:
        origin = " ".join(origin.split())[:MEME_ORIGIN_CHARS]
        if origin:
            out += f"\n出处：{origin}"
    return out + tail


def _lore_entries(data: dict):
    """兼容两种写法：值是字符串（无别名），或 {aka, desc}。"""
    for name, val in data.items():
        if isinstance(val, dict):
            aka = [str(a) for a in (val.get("aka") or []) if a]
            yield name, aka, str(val.get("desc") or "")
        else:
            yield name, [], str(val)


def lore_lookup(*texts: str, limit: int = 4) -> tuple[str, list[str]]:
    """返回 (要注入的描述文本, 命中的条目名列表)。"""
    blob = "\n".join(t for t in texts if t)
    if not blob:
        return "", []
    try:
        data = json.loads(LORE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return "", []
    if not isinstance(data, dict) or not data:
        return "", []
    lines, names = [], []
    for name, aka, desc in _lore_entries(data):
        if len(name) < 2 or not desc:
            continue
        if not any(n and n in blob for n in [name, *aka]):
            continue
        names.append(name)
        label = f"{name}（群里也叫{'、'.join(aka)}）" if aka else name
        lines.append(f"- {label}：{desc}")
    return "\n".join(lines[:limit]), names


def lore_hits(*texts: str, limit: int = 4) -> str:
    return lore_lookup(*texts, limit=limit)[0]


def look_roster() -> str:
    """lore.json 里带 look 的角色外形，拼成一行一条，给识图对照用。

    群友问「这是谁」时正文里往往没有名字，lore_lookup() 命不中；
    但外形她本来就该认得——西格莉卡是她同学。
    """
    try:
        data = json.loads(LORE_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return ""
    if not isinstance(data, dict):
        return ""
    rows = []
    for name, val in data.items():
        look = val.get("look") if isinstance(val, dict) else None
        if isinstance(look, str) and look.strip():
            rows.append(f"- {name}：{look.strip()}")
    return "\n".join(rows)


# ---------- 角色关系网 ----------

REL_PATH = BASE / "relations.json"

# 组织/地点不算"人"，别拿它们去算"两人怎么连上的"
ORG_NODES = {"残星会", "星炬学院", "虚质科学部", "拉海洛", "虚质"}


def _load_edges() -> list[dict]:
    try:
        data = json.loads(REL_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    edges = data.get("edges") if isinstance(data, dict) else data
    if not isinstance(edges, list):
        return []
    return [e for e in edges
            if isinstance(e, dict) and e.get("src") and e.get("dst")]


def _edge_text(e: dict) -> str:
    note = str(e.get("note") or "").strip()
    line = f"{e['src']} —{e.get('rel') or '相关'}→ {e['dst']}"
    return f"{line}：{note}" if note else line


def relations_of(names: list[str], limit: int = 6) -> str:
    """这些名字直接参与的关系（一跳）。"""
    if not names:
        return ""
    want = set(names)
    seen, out = set(), []
    for e in _load_edges():
        if e["src"] not in want and e["dst"] not in want:
            continue
        line = _edge_text(e)
        if line not in seen:
            seen.add(line)
            out.append(line)
    return "\n".join(f"- {x}" for x in out[:limit])


def path_between(a: str, b: str, max_depth: int = 3) -> str:
    """A 和 B 之间靠什么连起来（BFS 最短链）。"""
    if not (a and b and a != b):
        return ""
    adj: dict[str, list[str]] = {}
    for e in _load_edges():
        adj.setdefault(e["src"], []).append(e["dst"])
        adj.setdefault(e["dst"], []).append(e["src"])

    queue = deque([(a, [a])])
    seen = {a}
    while queue:
        cur, chain = queue.popleft()
        if len(chain) > max_depth:
            continue
        for nxt in adj.get(cur, []):
            if nxt == b:
                return " → ".join(chain + [b])
            if nxt not in seen:
                seen.add(nxt)
                queue.append((nxt, chain + [nxt]))
    return ""


# ---------- 主动插话 ----------

IDLE_COUNT: dict[int, int] = {}      # 每个群攒了多少条没叫她的消息
CHIME_LAST: dict[int, float] = {}


def reset_chime(gid) -> None:
    """她刚说过话，重新开始数。"""
    if gid:
        IDLE_COUNT[gid] = 0


# ---------- 视频链接 ----------

VIDEO_ACK = (
    "……我看看。",
    "等等，我点开瞅一眼。",
    "嗯，我看看这是什么。",
    "……行，我瞄一眼。",
)
# 有人只是甩链接、不问什么，也当成"让我看"
VIDEO_WANT_RE = re.compile(
    r"(看看|看一下|瞅瞅|讲讲|说说|这视频|这链接|值不值得|好看吗|讲了啥|讲什么)")
# 手机 QQ 是「先发一条链接、再单独 @ 一句」两步，所以被问到时当前这条
# 往往没有链接，得回头去找刚才那条。这几类话就是在指前面那条视频。
VIDEO_REF_RE = re.compile(
    r"(这个视频|那条视频|这条视频|刚才那个|刚发的|上一条|上面的链接|这链接"
    r"|讲了啥|讲了什么|讲的啥|讲了点啥|值不值得看|视频呢|链接呢|哪个视频|什么视频)")
_VIDEO_BARE_RE = re.compile(
    r"((?:这|那|这个|那个)(?:个)?(?:视频|链接|片)|看看|看下|看一下|瞅瞅|说说|讲讲|讲一下)"
    r"[吧啊呀哦。！!？?~]*")
VIDEO_BUSY: set[str] = set()      # 同一个视频别并发跑两遍
VIDEO_PICK_LAST: dict[int, float] = {}


def looks_about_video(text: str) -> bool:
    """这句话是不是在指某个视频/链接（而不是在聊别的）。

    「视频」两个字本身太泛，得配短句或明确的指代才算——不然有人
    @ 她说「这视频网站好卡」也会被当成要她去看片。
    """
    t = (text or "").strip()
    if not t:
        return False
    if VIDEO_REF_RE.search(t):
        return True
    return bool(_VIDEO_BARE_RE.fullmatch(t))


async def video_answer(ws, evt: dict, link: dict, question: str) -> None:
    """先应一声，再去读；读完补一条评论。

    被 @ 或被点名要看时才走这里。ASR 是分钟级的，所以不能堵在消息处理
    里——调用方 create_task 之后立刻 return。
    """
    vc = cfg().get("video") or {}
    url = link.get("url") or ""
    tag = video.video_id(url) or url
    if tag in VIDEO_BUSY:
        return
    VIDEO_BUSY.add(tag)
    key = session_key(evt)
    try:
        try:
            info = await asyncio.wait_for(
                video.fetch_async(url, link.get("title") or "",
                                  bool(link.get("direct"))), timeout=25)
        except Exception as exc:
            log.warning("抓视频信息失败：%s", exc)
            info = {}
        if not info.get("title"):
            await reply(ws, evt, "……这链接我打不开，你自己看吧。")
            return

        transcript = ""
        asr = vc.get("asr") or {}
        if info.get("audio") and asr.get("enable", True):
            try:
                transcript = await asyncio.wait_for(
                    video.transcript_async(info, asr,
                                           int(vc.get("max_seconds", 600))),
                    timeout=float(vc.get("timeout", 300)))
            except asyncio.TimeoutError:
                log.warning("视频转写超时：%s", info.get("id"))
            except Exception as exc:
                log.warning("视频转写失败：%s", exc)
        # 画面：B站自带的视频快照（一张雪碧图），裁几帧给视觉模型，不下载视频
        shots: list[bytes] = []
        want_shots = int(vc.get("frames", 4) or 0)
        if want_shots > 0:
            try:
                shots = await asyncio.wait_for(
                    asyncio.to_thread(video.frames, info, want_shots,
                                      int(vc.get("frame_width", 640))),
                    timeout=25)
            except Exception as exc:
                log.warning("取视频画面失败：%s", exc)
        log.info("[video %s] 《%s》转写 %d 字，画面 %d 帧",
                 info.get("id"), (info.get("title") or "")[:28],
                 len(transcript), len(shots))

        body = video.describe(info, transcript)
        extra = (
            f"{body}\n\n"
            "【这是群友刚发到群里的视频，你刚看完。用你自己的口气说两句，顺序是：\n"
            "① 先用一句话说清这视频到底讲了什么——带上具体信息（模型名、价格、功能、"
            "型号、数字这类），让人一听就知道你真看了；\n"
            "② 再说你的判断：值不值得看、哪里在吹、有没有标题党。\n"
            "标题里出现的名字是准确的，可以照用；转写里的同音错字别跟着抄，"
            "拿不准就用「这模型」「这玩意儿」带过去。\n"
            "可以吐槽 UP 主、标题和热评。别复述、别逐条总结、别说「视频中提到」。"
            "这条可以稍长一点，两到三句、最多 200 字。】")
        if shots:
            extra += (f"\n\n【后面 {len(shots)} 张图是这个视频的画面截图（按时间顺序）。"
                      "能看出在拍什么就用它说事，比如画面和标题对不上的地方；"
                      "看不清就只当没看过这几张，别硬描述。】")
        ask_q = (question or "").strip() or "（他什么都没说，就甩了个链接过来）"
        answer = await ask(key, ask_q,
                           {"ws": ws, "evt": evt, "group_id": evt.get("group_id")},
                           extra=extra, images=shots or None)
        log.info("[video %s] Q=%r A=%r", info.get("id"), ask_q[:30], answer[:40])
        video.mark_done(evt.get("group_id"), info.get("id") or tag)
        await reply_with_media(ws, evt, answer, quote=True)
    finally:
        VIDEO_BUSY.discard(tag)


async def maybe_pick_video(gid) -> str:
    """挑一条没人接话的视频，返回要塞给她的背景；没有就返回空串。"""
    vc = cfg().get("video") or {}
    if not vc.get("enable", True) or not vc.get("proactive", True):
        return ""
    now = time.monotonic()
    gap = float(vc.get("proactive_gap", 2700))
    if now - VIDEO_PICK_LAST.get(gid, 0) < gap:
        return ""
    pick = video.pick_fresh(gid, float(vc.get("proactive_within", 1800)))
    if not pick:
        return ""
    try:
        info = await asyncio.wait_for(
            video.fetch_async(pick["url"], pick.get("title") or "",
                              bool(pick.get("direct"))), timeout=20)
    except Exception:
        return ""
    if not info.get("title"):
        return ""
    cached_text = video.cached(info)
    VIDEO_PICK_LAST[gid] = now
    video.mark_done(gid, info.get("id") or pick.get("vid") or "")
    log.info("[chime %s] 捡到一个没人理的视频：%s", gid, (info.get("title") or "")[:30])
    return video.describe(info, cached_text)


async def maybe_chime_in(ws, evt: dict) -> None:
    """群聊里没人叫她时计数，攒够 N 条就主动插一句。"""
    c = cfg().get("chime") or {}
    if not c.get("enable", True):
        return
    gid = evt.get("group_id")
    if not gid:
        return

    every = max(2, int(c.get("every", 10)))
    n = IDLE_COUNT.get(gid, 0) + 1
    if n < every:
        IDLE_COUNT[gid] = n
        return

    # 攒够了，但先过冷却。被挡住时把计数停在 every（而不是清零）——
    # 清零的话这 10 条就白攒了，还得再等一轮；停住的话冷却一过，
    # 下一条群消息就能开口。
    now = time.monotonic()
    gap = float(c.get("cooldown", 180))
    waited = now - CHIME_LAST.get(gid, 0)
    if waited < gap:
        IDLE_COUNT[gid] = every
        log.info("群里攒够 %d 条了，但上次插话才过 %d 秒（冷却 %d 秒）",
                 every, int(waited), int(gap))
        return

    bg = recent_context(gid, limit=12)
    if not bg:
        # 没有群聊缓冲可看（刚启动），这次别浪费掉额度
        IDLE_COUNT[gid] = every
        return

    IDLE_COUNT[gid] = 0
    CHIME_LAST[gid] = now

    log.info("群 %s 攒够 %d 条闲聊，主动插一句", gid, every)
    picked = await maybe_pick_video(gid)
    if picked:
        extra = (
            f"【群里刚才有人发了这个视频，发完就没人接话，冷在那儿了】\n"
            f"{picked}\n"
            "【现在没人叫你。你要突然冒个泡，就这个视频说一句："
            "可以吐槽标题党、UP 主、热评，或者接一个内容里的具体细节。"
            "要求：不点名、不 @ 任何人、一两句话，像群里随口接一嘴；"
            "别复述、别总结、别说「视频中提到」。】")
    else:
        extra = (
            "【群里刚才在聊，这些都是别人说的，不是你自己的经历】\n"
            f"{bg}\n"
            "【现在没人叫你。你要突然冒个泡，顺着话题插一句。"
            "要求：不点名、不 @ 任何人、一两句话就行，"
            "像群里随口接一嘴；别总结、别复述别人说过的，"
            "也别问「你们在聊什么」这种废话。】")
    try:
        answer = await ask(f"g{gid}", "（没人叫你，但你一直在看着群聊，忍不住插一句）",
                           {"ws": ws, "evt": evt, "group_id": gid}, extra=extra)
    except Exception as exc:
        log.warning("主动插话失败：%s", exc)
        return
    log.info("[chime %s] A=%r", gid, answer[:40])
    # 不引用任何一条消息——她不是回复谁，是自己开口
    await reply_with_media(ws, evt, answer, quote=False)


# ---------- 日报 ----------

ACTIVE_WS = None          # NapCat 当前连接，定时任务靠它发消息
# 所有还活着的客户端。心跳必须看这个而不是 ACTIVE_WS：调试时会同时连
# tools/selftest.py 和真的协议端，任一客户端断开就把 ACTIVE_WS 置空的话，
# 心跳会误报离线（10-24 17:47 就这么误报过一次）。
WS_CLIENTS: set = set()
LAST_REPORT: dict = {}    # {"date": "2026-10-22", "text": "..."}，当天只生成一次

REPORT_PROMPT = """你在给一个 QQ 群写今天的早报。

今天是 {today}，下面是从网上搜到的昨天（{yesterday}）的新闻标题和摘要。

【AI 相关】
{ai}

【其他要闻】
{news}

整理成一份简短早报，输出格式：

{md} 早报

AI 圈
· 谁做了什么，一句话一条，最多 3 条
· ...

其他
· 最多 2 条
· ...

要求：
- 每条不超过 45 字，说清楚「谁做了什么、有什么影响」
- 只用上面材料里的事实。材料里没有的不要补，宁可少写一条
- 同一件事在多份材料里出现就合并成一条
- 不要写「以下是」「据 XX 报道」这类套话
- 不用 Markdown 的 # 和 **，纯文本
- 如果某一栏的材料全是没营养的，就把那一栏整个省略
"""


async def send_group_text(ws, gid: int, text: str) -> bool:
    """定时任务没有原始消息可依附，直接往群里甩。"""
    if ws is None:
        log.warning("没有活动连接，发不了群消息")
        return False
    text = strip_marks(text)
    try:
        await ws.send(json.dumps({
            "action": "send_group_msg",
            "params": {"group_id": gid, "message": text},
            "echo": "daily"}, ensure_ascii=False))
        return True
    except Exception as exc:
        log.warning("发日报失败：%s", exc)
        return False


async def _search_many(queries: list[str], per: int = 4) -> list[dict]:
    out: list[dict] = []
    for q in queries:
        try:
            out += await deepseek_search(q, limit=per)
        except Exception as exc:
            log.debug("搜「%s」失败：%s", q, exc)
    return out


def _fmt_results(rows: list[dict], limit: int = 8) -> str:
    lines, seen = [], set()
    for r in rows:
        title = str(r.get("title") or "").strip()
        snip = str(r.get("snippet") or r.get("summary") or "").strip()
        if not title or title in seen:
            continue
        seen.add(title)
        lines.append(f"- {title}：{snip[:160]}" if snip else f"- {title}")
        if len(lines) >= limit:
            break
    return "\n".join(lines) or "（没搜到）"


async def build_daily_report() -> str:
    """搜昨天的新闻，交给模型整理成日报。"""
    now = datetime.now()
    y = now - timedelta(days=1)
    ymd, md = y.strftime("%Y年%m月%d日"), f"{y.month}月{y.day}日"

    ai_rows, news_rows = await asyncio.gather(
        _search_many([f"{ymd} AI 大模型 重要新闻", f"{ymd} 人工智能 行业 发布"]),
        _search_many([f"{ymd} 国内 国际 重要新闻", f"{ymd} 科技 财经 要闻"]),
    )
    log.info("日报素材：AI %d 条，要闻 %d 条", len(ai_rows), len(news_rows))

    prompt = REPORT_PROMPT.format(
        today=now.strftime("%Y年%m月%d日"), yesterday=ymd, md=md,
        ai=_fmt_results(ai_rows), news=_fmt_results(news_rows))
    try:
        resp = await asyncio.wait_for(
            client.chat.completions.create(
                model=cfg().get("model", "deepseek-flash"),
                messages=[{"role": "user", "content": prompt}],
                max_tokens=900,
                temperature=0.4,
                extra_body={"thinking": {"type": "disabled"}}), timeout=90)
        return (resp.choices[0].message.content or "").strip()
    except Exception as exc:
        log.warning("整理日报失败：%s", exc)
        return ""


async def daily_report(gid: int | None = None, ws=None,
                       force: bool = False) -> str:
    """生成并发日报。同一天重复请求走缓存，不重新搜。"""
    c = cfg().get("daily") or {}
    if not c.get("enable", True):
        return "日报功能关掉了。"
    gid = int(gid or c.get("group") or 0)
    if not gid:
        return "没配置日报发到哪个群，在 config.json 的 daily.group 填一下。"

    today = datetime.now().strftime("%Y-%m-%d")
    if not force and LAST_REPORT.get("date") == today and LAST_REPORT.get("text"):
        text = LAST_REPORT["text"]
        log.info("日报用今天的缓存")
    else:
        text = await build_daily_report()
        if not text:
            return "今天的素材没搜到，日报没生成出来。"
        LAST_REPORT.update(date=today, text=text)

    ok = await send_group_text(ws or ACTIVE_WS, gid, text)
    log.info("[daily %s] %s", gid, "已发送" if ok else "发送失败")
    return "" if ok else "发送失败，NapCat 可能没连上。"


async def daily_scheduler() -> None:
    """每天到点发一次。"""
    c = cfg().get("daily") or {}
    if not c.get("enable", True):
        return
    at = str(c.get("time") or "08:30")
    try:
        hh, mm = (int(x) for x in at.split(":")[:2])
    except (TypeError, ValueError):
        hh, mm = 8, 30
    while True:
        now = datetime.now()
        target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        wait = (target - now).total_seconds()
        log.info("下次日报：%s（%.1f 小时后）",
                 target.strftime("%m-%d %H:%M"), wait / 3600)
        await asyncio.sleep(wait)
        try:
            await daily_report()
        except Exception as exc:
            log.warning("定时日报失败：%s", exc)
        await asyncio.sleep(60)   # 跨过这一分钟，避免重复触发


# ---------- 群里的命令 ----------

COMMANDS = [
    ("日报", "昨天的 AI 和科技新闻"),
    ("总结", "把刚才群里的聊天捋一遍"),
    ("查 某人", "我记得的关于他"),
    ("说 一句话", "用语音念出来"),
    ("帮助", "就是这张表"),
]


def menu_text() -> str:
    lines = ["……叫我干嘛？现在会这些："]
    lines += [f"· {c} —— {d}" for c, d in COMMANDS]
    lines.append("不用记命令也行，直接跟我说人话。")
    return "\n".join(lines)


async def summarize_group(gid: int, ws, evt: dict) -> str:
    """把最近的群聊捋一遍。"""
    try:
        msgs = store.recent_msgs(gid, 30)
    except Exception as exc:
        log.warning("读缓冲失败：%s", exc)
        return "……脑子有点乱，等会儿再说。"
    if len(msgs) < 4:
        return "群里就这么几句话，捋什么？"
    lines = "\n".join(f"[{m['nick'] or m['uid']}] {m['text']}" for m in msgs)
    extra = (
        "【群里刚才聊的，都是别人说的，不是你自己的经历】\n"
        f"{lines}\n"
        "【用你自己的口气，三句话以内说清刚才在聊什么。"
        "别列清单、别复述原话、别说「以下是总结」】")
    try:
        return await ask(f"sum{gid}", "（有人让你说说刚才群里在聊什么）",
                         {"ws": ws, "evt": evt, "group_id": gid}, extra=extra)
    except Exception as exc:
        log.warning("总结失败：%s", exc)
        return "……捋不出来了，等下再说。"


async def who_is(name: str, gid: int) -> str:
    """我记得的关于某人的事。数据全来自 person / memory 两张表。"""
    name = (name or "").strip()
    if not name:
        return "查谁？你倒是说个名字啊。"
    try:
        idx = store.nick_index()
        info_all = store.person_info(list(idx.values()))
    except Exception as exc:
        log.warning("查档案失败：%s", exc)
        return "……档案翻不出来了。"

    uid = None
    for n, u in idx.items():
        if n == name or name in n or n in name:
            uid = u
            break
    if uid is None:
        return f"「{name}」……没印象，这人在群里说过话吗？"

    info = info_all.get(uid) or {}
    head = f"{info.get('nick') or uid}（{uid}）｜说过 {info.get('msg_count') or 0} 句"
    last = info.get("last_seen")
    if last:
        try:
            d = datetime.fromtimestamp(int(last))
            day = "今天" if d.date() == datetime.now().date() else f"{d.month}月{d.day}日"
            head += f"，最近 {day} {d:%H:%M}"
        except (ValueError, OSError):
            pass

    lines = [head]
    try:
        # memories_for 会连带返回群整体的梗，查个人时只要他自己的
        mems = [m for m in store.memories_for(gid, [uid], limit=12)
                if m["uid"] == uid][:6]
    except Exception:
        mems = []
    if mems:
        lines += [f"· {store.render_names(m['content'])}" for m in mems]
    else:
        lines.append("· 还没记住什么具体的事")
    return "\n".join(lines)


# ---------- 语音 ----------

async def tts_local(text: str, c: dict) -> bytes | None:
    """调本地 GPT-SoVITS 服务（达妮娅本人的音色）。

    服务是同步阻塞的 HTTP，单句大约要十几秒，所以扔到线程里跑，
    别堵住 asyncio 事件循环——否则这段时间整群消息都处理不了。
    """
    url = str(c.get("local_url") or "http://127.0.0.1:9880/tts")
    # 参考音频支持相对路径（相对 qqbot/），这样换机器不用改绝对路径
    ref = str(c.get("ref_audio") or "")
    if ref and not os.path.isabs(ref):
        ref = str((BASE / ref).resolve())
    payload = {
        "text": text,
        # all_zh 而不是 zh：zh 会走多语言分段，纯中文也可能落到 en 分支，
        # 那样会去拉 g2p_en，多一层不确定因素。
        "text_lang": "all_zh",
        "ref_audio_path": ref,
        "prompt_lang": "all_zh",
        "prompt_text": str(c.get("ref_text") or ""),
        "text_split_method": "cut5",
        "media_type": "wav",
        "streaming_mode": False,
        "speed_factor": float(c.get("speed", 1.0)),
    }
    if not payload["ref_audio_path"]:
        log.warning("voice.ref_audio 没配，跳过本地 TTS")
        return None
    body = json.dumps(payload).encode("utf-8")
    timeout = float(c.get("timeout", 120))

    def _post() -> bytes:
        req = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}, method="POST")
        # 显式禁代理：urllib 默认读系统代理，会把 127.0.0.1 的请求塞进 Clash
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(req, timeout=timeout) as r:
            return r.read()

    try:
        audio = await asyncio.to_thread(_post)
    except Exception as exc:
        log.warning("本地 TTS 失败（回退 edge-tts）：%s: %s",
                    type(exc).__name__, str(exc)[:120])
        return None
    return audio or None


async def tts_edge(text: str, c: dict) -> bytes | None:
    try:
        import edge_tts
    except ImportError:
        log.warning("没装 edge-tts，兜底语音不可用")
        return None
    voice = str(c.get("name") or "zh-CN-XiaoyiNeural")
    buf = bytearray()
    try:
        comm = edge_tts.Communicate(text, voice)
        async for chunk in comm.stream():
            if chunk.get("type") == "audio" and chunk.get("data"):
                buf += chunk["data"]
    except Exception as exc:
        log.warning("edge-tts 失败：%s", exc)
        return None
    return bytes(buf) if buf else None


async def tts(text: str) -> bytes | None:
    """文字转音频。NapCat 收到后会用自己的 ffmpeg addon 转成 SILK，
    所以这里只管给出标准音频流——native/ffmpeg 里带了 SILK 编码器。"""
    c = cfg().get("voice") or {}
    if not c.get("enable", True):
        return None
    text = (text or "").strip()[: int(c.get("max_chars", 60))]
    if not text:
        return None

    engine = str(c.get("engine") or "auto")
    if engine in ("auto", "local"):
        audio = await tts_local(text, c)
        if audio:
            return audio
        if engine == "local":
            return None
    return await tts_edge(text, c)


async def send_voice(ws, evt: dict, text: str) -> bool:
    audio = await tts(text)
    if not audio:
        return False
    seg = [{"type": "record", "data": {
        "file": "base64://" + base64.b64encode(audio).decode()}}]
    if evt.get("message_type") == "group":
        action, params = "send_group_msg", {"group_id": evt["group_id"], "message": seg}
    else:
        action, params = "send_private_msg", {"user_id": evt["user_id"], "message": seg}
    try:
        await ws.send(json.dumps({"action": action, "params": params, "echo": "voice"}))
        log.info("语音已发送，%d 字节（格式交给 NapCat 转 SILK）", len(audio))
        return True
    except Exception as exc:
        log.warning("发语音失败：%s", exc)
        return False


# ---------- 事件处理 ----------

async def handle(ws, evt: dict) -> None:
    if evt.get("post_type") != "message":
        return
    mid = evt.get("message_id")
    if mid in seen_ids:
        return
    seen_ids.append(mid)
    if evt.get("user_id") == evt.get("self_id"):
        return

    is_group = evt.get("message_type") == "group"

    # 引用原文要先去取，否则 remember() 写进缓冲的也只有一个 "[回复]"
    await resolve_quotes(ws, evt)
    if is_group:
        # 图片先记一笔：等他下一条 @ 她说「这两张图讲了什么」时才有得捞
        note_images(evt)

    # 先取背景（不含当前这条），再把当前这条记进缓冲
    bg = recent_context(evt.get("group_id")) if is_group else ""
    if is_group:
        if remember(evt):
            # 攒够条数了，后台提炼一次，不阻塞这条消息
            asyncio.create_task(mine_memories(evt.get("group_id")))

    trig = trigger_cfg()
    mode = trig.get("mode", "at")
    whitelist = {int(g) for g in (trig.get("groups") or []) if str(g).isdigit()}

    if is_group:
        if whitelist and evt.get("group_id") not in whitelist:
            return
    else:
        # 私聊白名单：留空 = 所有人都能撩；填了就只认名单里的号
        dm = {int(u) for u in (trig.get("private_whitelist") or [])
              if str(u).isdigit()}
        if dm and evt.get("user_id") not in dm:
            log.info("忽略陌生私聊：%s", evt.get("user_id"))
            return

    text = text_of(evt).strip()

    # 触发判定
    if not is_group:
        if mode == "prefix":
            stripped = strip_prefix(text)
            if stripped is None:
                return
            text = stripped
    else:
        if mode == "at":
            # @ 或者直接喊名字都算叫她
            if not at_me(evt) and not name_hit(text):
                await maybe_chime_in(ws, evt)
                return
        elif mode == "prefix":
            stripped = strip_prefix(text)
            if stripped is None:
                await maybe_chime_in(ws, evt)
                return
            text = stripped
        # mode == "all" 全部回复

    has_image = any(s.get("type") == "image" for s in segments(evt))
    # 只 @ 她、一个字都不写 —— 她在等你开口，先摆张菜单
    if not text and not has_image:
        if is_group and at_me(evt):
            await reply(ws, evt, menu_text())
        return

    key = session_key(evt)

    # 内置指令
    if text in ("/reset", "重置"):
        history.pop(key, None)
        n = store.clear_turns(key)
        log.info("重置上下文：%s，清掉 %d 条落库对话", key, n)
        await reply(ws, evt, "上下文已清空。")
        return
    if text in ("/status", "状态"):
        if is_group:
            return  # 配置细节不往群里发
        c, t = cfg(), trigger_cfg()
        await reply(ws, evt, "\n".join([
            f"模型 {c.get('model')}｜thinking {c.get('thinking')}",
            f"群 {t.get('groups') or '全部'}｜触发 {t.get('mode')}",
            f"私聊白名单 {t.get('private_whitelist') or '不限'}",
            f"本会话 {len(history.get(key, [])) // 2} 轮上下文",
        ]))
        return
    if text in ("/help", "帮助", "菜单", "/菜单"):
        await reply(ws, evt, menu_text())
        return
    if text.strip() in ("总结", "/总结", "捋一下", "捋一捋"):
        await reply(ws, evt, "……等会儿，我翻翻刚才的。")
        await reply(ws, evt, await summarize_group(evt.get("group_id") or 0, ws, evt))
        return
    cp = text.strip().replace("：", " ").split(maxsplit=1)
    if len(cp) == 2 and cp[0] in ("查", "查一下", "你记得"):
        await reply(ws, evt, await who_is(cp[1].strip(), evt.get("group_id") or 0))
        return
    if len(cp) == 2 and cp[0] in ("说", "语音", "念"):
        if not await send_voice(ws, evt, cp[1].strip()):
            await reply(ws, evt, "……嗓子哑了，念不出来。")
        return
    if text.strip() in ("日报", "/日报", "早报", "/早报"):
        await reply(ws, evt, "……等着，我翻一下，别催。")
        err = await daily_report(gid=evt.get("group_id") or None, ws=ws)
        if err:
            await reply(ws, evt, err)
        return

    # 群友甩来一个视频/链接：先应一声，后台读完再补一条。
    # 放在指令之后、限流之前——ASR 是分钟级的，绝不能堵在这条消息的处理里。
    vc = cfg().get("video") or {}
    if vc.get("enable", True):
        found = video.links(evt)
        reused = False
        if not found and looks_about_video(text):
            # 手机 QQ 的两步操作：链接发在群里、@ 是另一条。
            # 这时回头找刚才那条分享，否则她只能干巴巴说一句「我又没点开看」。
            recent = video.pick_recent(evt.get("group_id"),
                                       float(vc.get("link_ttl", 600)))
            if recent:
                found = [recent]
                reused = True
                log.info("这条消息没链接，沿用刚才分享的视频：%s",
                         recent.get("title") or recent.get("vid"))
        if found:
            link = found[0]
            if not reused:
                video.note_share(evt.get("group_id"), link, evt.get("user_id"),
                                 _nick_of_evt(evt))
            addressed = (at_me(evt) or name_hit(text)
                         or bool(VIDEO_WANT_RE.search(text)))
            # all 模式下每条群消息都会进来，没人叫她时别自动去跑 ASR
            if mode != "all" or addressed:
                await reply(ws, evt, random.choice(VIDEO_ACK))
                asyncio.create_task(video_answer(ws, evt, link, text))
                return

    now = time.monotonic()
    if now - last_seen.get(key, 0) < float(cfg().get("rate_limit_seconds", 2)):
        return
    last_seen[key] = now
    if is_group:
        reset_chime(evt.get("group_id"))   # 她刚说过话，插话计时重新开始

    images = await collect_images(ws, evt) if has_image else []
    img_src = ""            # "" = 就在这条消息里，quote = 引用那条是图，recent = 上面几条
    if not images:
        images = await images_from_quote(ws, evt)
        if images:
            img_src = "quote"
    if not images and is_group and refers_to_images(text):
        images = await collect_recent_images(ws, evt)
        if images:
            img_src = "recent"
    picked_images = images   # 解题存档要用原图，下面 images 会被清空

    extra_parts = []
    if bg:
        extra_parts.append(
            "【群里刚才的聊天记录，都是别人说的，不是你自己的经历】\n"
            f"{bg}\n"
            "【以上只是背景，不用逐条回应】")
    lore, hit_names = lore_lookup(text, bg)
    if lore:
        extra_parts.append(f"【你认识的人】\n{lore}")
    if hit_names:
        rel = relations_of(hit_names)
        if rel:
            extra_parts.append(f"【这些人之间和跟你的关系】\n{rel}")
        if len(hit_names) >= 2:
            a, b = hit_names[0], hit_names[1]
            if a not in ORG_NODES and b not in ORG_NODES:
                chain = path_between(a, b)
                if chain:
                    extra_parts.append(
                        f"【这两个人怎么连上的】{chain}\n"
                        "（这只是连通路径，不代表两人真认识。中间隔了人就直接说"
                        "「他俩没直接关系，都是通过我这边串起来的」，别编造他们之间的来往）")
    mem = memory_block(evt, text, bg)
    if mem:
        extra_parts.append(mem)
    hits = slang_hits(text, bg)
    if hits:
        extra_parts.append(f"【群里的黑话】\n{hits}")
    else:
        # 手写/自动收录的都没命中，再看本地梗库（6792 条，只在像问梗时查）
        meme = meme_block(text)
        if meme:
            extra_parts.append(meme)
            log.info("梗库命中：%r", (text or "")[:24])
    # 本地词典都没命中、但句子明显在问具体事实时，硬性要求去查
    # 带图那次不给工具，塞这句只会让她说「我去查」然后查不了
    if (not lore and not hits and not images
            and (_ASK_RE.search(text) or looks_like_name(text))):
        extra_parts.append(
            "【注意】对方在问一个具体的东西（人或事），而你手头没有资料。"
            "如果不是在问你自己（你的外貌、口味、日常作息），就必须先调 web_search 查。"
            "只发一个名字或 ID 也一样要查。不许凭印象编，"
            "更不许回一段不相干的内容（比如聊吃的、报天气）来敷衍。")
    extra = "\n\n".join(extra_parts)

    prompt = text or "（对方只发了一张图，一个字都没写）"
    quotes = [QUOTE_CACHE[m] for m in quote_ids(evt) if QUOTE_CACHE.get(m)]
    if quotes:
        # 放进 prompt 而不是 extra：extra 里那一堆是「背景资料，别逐条回应」，
        # 引用是这句话的宾语，必须当成正文的一部分。
        prompt = ("【对方引用了下面这条消息，他要说的就是它】\n"
                  + "\n".join(f"「{q}」" for q in quotes)
                  + f"\n\n【他写的是】\n{text or '（只引用，没写字）'}"
                  + "\n（回应要接着被引用的那句说，别只回他后面那几个字）")
    rounds = 4
    solve_model = None
    solve_ocr = ""
    solve_kw: dict = {}
    if images:
        if img_src == "quote":
            extra = (extra + "\n\n" if extra else "") + VISION_QUOTED_IMG
        elif img_src == "recent":
            extra = (extra + "\n\n" if extra else "") + VISION_BACKFILL
        if VISION_TASK_RE.search(text):
            ocr = await ocr_image(images)
            if ocr:
                # 图已经变成文字了，就别再把它发给文本模型
                extra = (extra + "\n\n" if extra else "") + SOLVE_RULES.replace("{ocr}", ocr)
                log.info("看图当解题：%r，OCR %d 字，转文本模型分步解",
                         (text or "")[:24], len(ocr))
                solve_ocr = ocr
                images = []
                rounds = 10         # 分步解题要来回调 calc，4 轮不够
                vc = cfg().get("vision") or {}
                solve_model = vc.get("solve_model") or "deepseek-v4-pro"
                # 解题单独一套参数：人设换短的、温度归零、字数给够
                solve_kw = {
                    "system": vc.get("solve_system") or VISION_SOLVE_SYSTEM,
                    "temperature": float(vc.get("solve_temperature", 0)),
                    "max_tokens": int(vc.get("solve_max_tokens", 2600)),
                }
            else:
                extra = (extra + "\n\n" if extra else "") + VISION_SOLVE
                log.info("OCR 没抄出东西，退回单次看图解题")
        elif IDENT_RE.search(text):
            desc = await identify_image(images)
            if desc:
                # 描述拿到就把图撤掉：这一段不带图，才能挂上 web_search 查证
                # 用 replace 不用 format：视觉描述里可能带 { }，format 会直接抛
                extra = (extra + "\n\n" if extra else "") + (
                    IDENT_RULES.replace("{desc}", desc)
                    .replace("{roster}", look_roster() or "（暂时没有）"))
                log.info("识图认人：%r，视觉描述 %d 字：%r",
                         (text or "")[:24], len(desc), desc[:120])
                images = []
                rounds = 6
                solve_kw = {"temperature": 0.3}   # 认人要稳，别每次给个不同的名字
            else:
                extra = (extra + "\n\n" if extra else "") + VISION_CASUAL
                log.info("识图描述没出来，退回单次看图")
        elif IMG_DESC_RE.search(text):
            extra = (extra + "\n\n" if extra else "") + VISION_DESC
            log.info("看图当说内容：%r，%d 张", (text or "")[:24], len(images))
        else:
            extra = (extra + "\n\n" if extra else "") + VISION_CASUAL

    lock = locks.setdefault(key, asyncio.Lock())
    async with lock:
        try:
            answer = await ask(key, prompt, {
                "ws": ws, "evt": evt, "group_id": evt.get("group_id"),
            }, extra=extra, images=images, rounds=rounds, model=solve_model,
                **solve_kw)
            if solve_ocr:
                log.info("[%s] 解题：Q=%r A=%r", key, prompt[:40], answer[:120])
                _note_solve(prompt, solve_ocr, answer, picked_images)
            else:
                log.info("[%s] Q=%r A=%r", key, prompt[:40], answer[:40])
        except asyncio.TimeoutError:
            answer = "模型响应超时，稍后再试。"
        except Exception as exc:
            log.exception("调用失败")
            answer = f"出错了：{type(exc).__name__}"
        await reply_with_media(ws, evt, answer)


# ---------- 拍一拍 ----------

POKE_LINES = [
    "……别拍，困。",
    "拍什么拍，我又不会醒得快点 😑",
    "（翻了个身，把被子拉过头顶）",
    "嗯？……哦，是你啊。有事说事。",
    "再拍我要生气了……算了，懒得生气。",
    "……你手不累吗。",
    "撤回你的手，谢谢。",
]

_poke_cool: dict[str, float] = {}
POKE_GAP = 60.0


async def handle_notice(ws, evt: dict) -> None:
    """拍一拍：只在拍到机器人自己时才回一句。"""
    if not (trigger_cfg().get("poke_reply", True)):
        return
    ntype, sub = evt.get("notice_type"), evt.get("sub_type")
    if not (sub == "poke" or ntype == "poke"):
        return
    if str(evt.get("target_id", "")) != str(evt.get("self_id", "")):
        return            # 拍的是别人，不插嘴

    key = f"poke{evt.get('group_id') or evt.get('user_id')}"
    now = time.monotonic()
    if now - _poke_cool.get(key, 0) < POKE_GAP:
        return            # 被狂拍时别刷屏
    _poke_cool[key] = now

    target = dict(evt)
    target["message_type"] = "group" if evt.get("group_id") else "private"
    target["message_id"] = None       # notice 没有 message_id，不能引用
    log.info("被 %s 拍了一下", evt.get("user_id"))
    await send(ws, target, random.choice(POKE_LINES))


async def probe_login(ws) -> None:
    """连上后确认 NapCat 当前登录的是哪个号。"""
    await asyncio.sleep(0.5)
    try:
        await ws.send(json.dumps(
            {"action": "get_login_info", "params": {}, "echo": "probe"}
        ))
    except Exception:
        pass


async def handler(ws, *_args):
    global ACTIVE_WS
    ACTIVE_WS = ws
    WS_CLIENTS.add(ws)
    log.info("NapCat 已连接 %s", getattr(ws, "remote_address", ""))
    heartbeat(True)
    asyncio.create_task(probe_login(ws))
    try:
        async for raw in ws:
            try:
                evt = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                continue
            eid = evt.get("echo")
            if eid and eid in pending:
                fut = pending[eid]
                if not fut.done():
                    fut.set_result(evt)
                continue
            if eid == "probe":
                if evt.get("status") == "ok":
                    d = evt.get("data") or {}
                    log.info("已登录账号：%s (%s)", d.get("nickname"), d.get("user_id"))
                else:
                    log.warning("探测登录信息失败：%s", evt.get("message") or evt)
                continue
            if evt.get("post_type") == "message":
                asyncio.create_task(handle(ws, evt))
            elif evt.get("post_type") == "notice":
                asyncio.create_task(handle_notice(ws, evt))
    except Exception as exc:
        log.warning("连接异常结束：%s", exc)
    finally:
        WS_CLIENTS.discard(ws)
        if ACTIVE_WS is ws:
            ACTIVE_WS = next(iter(WS_CLIENTS), None)   # 还有别的客户端就不断
        log.info("NapCat 断开 %s（剩余客户端 %d）",
                 getattr(ws, "remote_address", ""), len(WS_CLIENTS))
        heartbeat(bool(WS_CLIENTS))


async def main() -> None:
    if not API_KEY:
        log.error("缺少 DEEPSEEK_API_KEY，请在 qqbot/.env 里填写后重启。")
        raise SystemExit(1)
    log.info("模型=%s thinking=%s 触发=%s 群白名单=%s",
             cfg().get("model"), cfg().get("thinking"),
             trigger_cfg().get("mode"), trigger_cfg().get("groups") or "全部")
    if (cfg().get("memory") or {}).get("enable", True):
        try:
            store.connect()
            restore_recent()
        except Exception as exc:
            log.warning("记忆库初始化失败，这次不记：%s", exc)
    try:
        video.cleanup(int((cfg().get("video") or {}).get("cache_days", 7)))
    except Exception as exc:
        log.warning("清视频缓存失败（不影响聊天）：%s", exc)
    async with ws_serve(handler, HOST, PORT, ping_interval=30, ping_timeout=60):
        log.info("监听 ws://%s:%s  等待 NapCat 反连…", HOST, PORT)
        heartbeat(False)
        asyncio.create_task(heartbeat_loop())
        asyncio.create_task(offline_alert_loop())
        if (cfg().get("daily") or {}).get("enable", True):
            asyncio.create_task(daily_scheduler())
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("已停止")
