"""人设 A/B 对比：当前 config.json 的人设 vs 一份候选人设文件。

改人设前先这么跑一遍，比"改完扔群里看反应"靠谱。

    python tools/persona_ab.py                        # 默认比 .workbuddy/persona_new.txt
    python tools/persona_ab.py my_persona.txt         # 比指定文件
"""

import asyncio
import json
import os
import sys
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent      # qqbot/
sys.path.insert(0, str(BASE))

from openai import AsyncOpenAI  # noqa: E402

import persona  # noqa: E402


def load_env(path: Path) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ[k.strip()] = v.strip().strip('"').strip("'")


load_env(BASE / ".env")
client = AsyncOpenAI(api_key=os.environ.get("DEEPSEEK_API_KEY", ""),
                     base_url="https://api.deepseek.com")

CASES = [
    ("日常约局", "走，喝酒去"),
    ("闲聊", "今天中午吃啥"),
    ("吃瓜", "卧槽听说那个主播昨晚又爆大瓜了"),
    ("身份调侃", "大肥鱼你是蓝鲸还是肥鱼啊，能炖吗"),
    ("比较", "原神和鸣潮哪个好，别骑墙"),
    ("被怼", "你是不是觉得自己很幽默"),
    ("直球骂人", "啥必"),
    ("炫耀", "我十连出了两个六星，羡慕吗"),
    ("踩作品", "这游戏真的很垃圾，玩的人脑子都有问题"),
    ("长段吃瓜", "虚假的舟味：机能风，多层的服饰，莫名其妙的飘带\n真正的舟味：对内滑坡，对外下跪，认主播当爹，厨子疯狂辱骂自推，剧情云了棍木，强度看不懂数值\n看得懂吗？"),
]

BG = ("【群里刚才的聊天记录（仅供理解上下文与指代，不用逐条回应）】\n"
      "群友A: 今天排位连跪五把心态崩了\n"
      "群友B: 菜就多练\n")


async def ask(system: str, user: str) -> str:
    r = await client.chat.completions.create(
        model="deepseek-flash",
        messages=[{"role": "system", "content": system},
                  {"role": "user", "content": f"{user}\n\n{BG}"}],
        max_tokens=400, temperature=0.7,
        extra_body={"thinking": {"type": "disabled"}},
    )
    return (r.choices[0].message.content or "").strip()


async def main() -> None:
    cfg = json.loads((BASE / "config.json").read_text(encoding="utf-8"))
    spicy = (cfg.get("persona") or {}).get("spicy", 45)
    live = persona.render(cfg["system_prompt"], spicy)
    cand_path = Path(sys.argv[1]) if len(sys.argv) > 1 else (
        BASE.parent / ".workbuddy" / "persona_new.txt")
    cand = persona.render(cand_path.read_text(encoding="utf-8").strip(), spicy)
    print(f"[*] 线上 {len(live)} 字（串子 {spicy}/100 {persona.tier_name(spicy)}）"
          f"  vs  候选 {cand_path}（{len(cand)} 字）")
    for tag, q in CASES:
        a, b = await asyncio.gather(ask(live, q), ask(cand, q))
        print("=" * 70)
        print(f"【{tag}】{q}")
        print(f"--- 线上 ---\n{a}")
        print(f"--- 候选 ---\n{b}")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(main())
