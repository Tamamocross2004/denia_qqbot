"""在本地查询和恢复已整理的长期记忆。"""

import argparse
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import store


STATUSES = {
    "active": "保留",
    "archived": "归档",
    "pending": "待确认",
    "merged": "已合并",
}


def print_memories(db: sqlite3.Connection, status: str) -> None:
    rows = db.execute(
        "SELECT m.id, m.content, COALESCE(r.status,'active'), r.reason "
        "FROM memory m LEFT JOIN memory_review r ON r.memory_id=m.id "
        "WHERE ?='all' OR COALESCE(r.status,'active')=? ORDER BY m.id",
        (status, status),
    ).fetchall()
    names = dict(db.execute("SELECT uid,nick FROM person"))
    print(f"共 {len(rows)} 条长期记忆")
    for memory_id, content, state, reason in rows:
        content = store.PLACEHOLDER.sub(
            lambda match: names.get(int(match[1])) or match[0], content)
        print(f"ID {memory_id} 〔{STATUSES[state]}〕 {content}")
        if reason:
            print(f"  {reason}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=store.DB_PATH, help="记忆数据库路径")
    commands = parser.add_subparsers(dest="command", required=True)
    listing = commands.add_parser("list", help="按状态查看记忆及固定 ID")
    listing.add_argument("status", choices=(*STATUSES, "all"), nargs="?", default="archived",
                         help="默认查看归档（archived），待确认用 pending，保留用 active")
    restore = commands.add_parser("restore", help="按固定 ID 恢复一条归档或待确认记忆")
    restore.add_argument("memory_id", type=int, help="条目前显示的记忆 ID")
    args = parser.parse_args()
    db_path = args.db.resolve()
    if not db_path.is_file():
        parser.error(f"找不到数据库 {db_path}")
    if args.command == "restore" and not 0 < args.memory_id < 2**63:
        parser.error("请填写列表里的记忆 ID")

    try:
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True)) as db:
            if args.command == "list":
                print_memories(db, args.status)
                return 0
            row = db.execute("SELECT gid FROM memory WHERE id=?", (args.memory_id,)).fetchone()
        if row:
            store.DB_PATH = db_path
            try:
                kind = store.restore_group_memory(row[0], args.memory_id)
            finally:
                store.close()
            if kind is not None:
                print(f"已把 ID {args.memory_id} 放回生效记忆。")
                if kind == "meme":
                    print("这条群梗也已加入本群词库。")
                return 0
        print(f"ID {args.memory_id} 没有可恢复的归档或待确认记忆。", file=sys.stderr)
    except sqlite3.Error as exc:
        print(f"读取或更新数据库失败：{exc}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
