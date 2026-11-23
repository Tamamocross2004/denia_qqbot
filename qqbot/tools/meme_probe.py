"""离线整理群梗和检查模型理解。调用模型，结果留在本地数据库。"""

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import group_memes
import store
from openai import AsyncOpenAI


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--env", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--learn", action="store_true")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--audit", action="store_true")
    parser.add_argument("--limit", type=int, default=6)
    parser.add_argument("--term", nargs="+")
    args = parser.parse_args()
    store.DB_PATH = args.db.resolve()
    env = {}
    for line in args.env.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.strip().startswith("#"):
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip().strip('"').strip("'")
    cfg = json.loads(args.config.read_bytes())
    client = AsyncOpenAI(api_key=env.get("DEEPSEEK_API_KEY") or os.environ.get("DEEPSEEK_API_KEY"),
                         base_url="https://api.deepseek.com")
    db = store.connect()
    gids = [r[0] for r in db.execute("SELECT DISTINCT gid FROM style_message")]
    model = cfg.get("model", "deepseek-flash")
    try:
        for gid in gids:
            if args.learn:
                await group_memes.learn(client, model, gid, flush=True)
            rows = group_memes.cards(gid)
            if args.term:
                rows = [r for r in rows if r["term"] in args.term]
            if args.audit:
                for card in rows:
                    supported = await group_memes.audit(client, model, gid, card)
                    print(json.dumps({"term":card["term"],"evidence_supported":supported},ensure_ascii=False))
                rows = group_memes.cards(gid)
            print(json.dumps({"cards":len(rows),"pending":sum(r["status"]=="pending" for r in rows)},ensure_ascii=False))
            if args.check:
                active = [r for r in rows if r["status"]=="active"]
                # 先复查失败项，之后检查最近更新的词条。
                def priority(card):
                    last = db.execute(
                        "SELECT passed FROM group_meme_check WHERE gid=? AND term=? ORDER BY id DESC LIMIT 1",
                        (gid,card["term"])).fetchone()
                    return (0 if last and not last["passed"] else 1, -card["last_id"])
                active.sort(key=priority)
                for card in active[:args.limit]:
                    passed = await group_memes.check(client, model, gid, card)
                    print(json.dumps({"term":card["term"],"passed":passed},ensure_ascii=False))
    finally:
        await client.close()
        store.close()


if __name__ == "__main__":
    asyncio.run(main())
