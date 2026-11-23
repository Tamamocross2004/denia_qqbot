"""本地记忆管理窗口的数据接口。"""

import base64
import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import store

STATUSES = {"active": "保留", "archived": "归档", "pending": "待确认", "merged": "已合并"}
KINDS = {"person": "人物", "event": "事件", "meme": "群梗"}


def load_items(path: Path) -> list[dict]:
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(
            "SELECT m.id,m.gid,m.kind,m.content,m.ts,COALESCE(r.status,'active') AS status,"
            "COALESCE(r.reason,'') AS reason, COALESCE(r.target,'') AS target, "
            "CASE WHEN m.uid=0 THEN '全群' ELSE COALESCE(NULLIF(p.nick,''),'群友') END AS subject, "
            "COALESCE((SELECT e.excerpt FROM memory_evidence e WHERE e.memory_id=m.id "
            "ORDER BY e.ts DESC, ABS(e.message_id) DESC LIMIT 1),'') AS evidence "
            "FROM memory m LEFT JOIN memory_review r ON r.memory_id=m.id "
            "LEFT JOIN person p ON p.uid=m.uid ORDER BY m.id"
        ).fetchall()
        names = dict(db.execute("SELECT uid,nick FROM person"))
    items = []
    for row in rows:
        item = dict(row)
        item["preview"] = store.PLACEHOLDER.sub(
            lambda match: names.get(int(match[1])) or match[0], row["content"])
        item["state_label"] = STATUSES[row["status"]]
        item["kind_label"] = KINDS.get(row["kind"], "其他")
        items.append(item)
    return items


def change(path: Path, request: dict) -> None:
    action = request["action"]
    status = request["status"]
    gid, memory_id, previous = request["gid"], request["id"], request["previous"]
    store.DB_PATH = path
    try:
        if action == "save" and status in ("active", "archived", "pending"):
            content = request["content"]
            if not content.strip():
                raise ValueError("请填写记忆内容。")
            changed = store.edit_group_memory(gid, memory_id, previous, content,
                                              review_status=status)
        elif action == "archive" and status in ("active", "pending"):
            changed = store.archive_group_memory(gid, memory_id, previous, status=status)
        elif action == "restore" and status in ("archived", "pending"):
            changed = store.restore_group_memory(gid, memory_id, previous=previous,
                                                 status=status) is not None
        elif action == "delete" and status == "active":
            changed = store.edit_group_memory(gid, memory_id, previous, None)
        else:
            raise ValueError("该条目的状态不支持这项操作。")
        if not changed:
            raise ValueError("条目已在别处修改，请复制尚未保存的内容，再刷新列表。")
    finally:
        store.close()


def main() -> None:
    try:
        request = json.loads(base64.b64decode(sys.stdin.readline()))
        path = Path(request["database"]).resolve(strict=True)
        if not path.is_file():
            raise ValueError("请选择有效的记忆数据库。")
        if request["action"] == "list":
            response = {"items": load_items(path)}
        else:
            change(path, request)
            response = {"ok": True}
    except (OSError, ValueError, KeyError, sqlite3.Error) as exc:
        response = {"error": str(exc)}
    print(json.dumps(response, ensure_ascii=False))


if __name__ == "__main__":
    main()
