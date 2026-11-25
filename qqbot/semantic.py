"""轻量本地语义检索（ONNX bge-small-zh-v1.5 / 可选 Ollama，SQLite 存向量 + NumPy 点积）。

设计原则：
- 零额外重型依赖：直接复用已安装的 numpy + onnxruntime + tokenizers。
- 仅补充字面检索的盲区（同义改写、隐式情境接梗、泛问聚合），绝不替代精确词/模板匹配。
- 懒加载 + 容错降级：模型缺失或加载异常时静默退回纯字面检索，不影响机器人启动与回复。
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import threading
import time
import urllib.request
from collections import OrderedDict
from pathlib import Path

import numpy as np

import store

log = logging.getLogger("qqbot")
BASE = Path(__file__).resolve().parent

DEFAULT_CONFIG = {
    "enable": True,
    "backend": "onnx",
    "model": "bge-small-zh-v1.5",
    "model_dir": "models/bge-small-zh-v1.5",
    "ollama_url": "http://127.0.0.1:11434/api/embed",
    "memory_min_score": 0.58,
    "meme_min_score": 0.60,
    "ask_meme_min_score": 0.58,
    "query_prefix": "",
}

_cfg: dict = dict(DEFAULT_CONFIG)
_lock = threading.Lock()
_encoder = None
_encoder_key: tuple | None = None
_encoder_failed_key: tuple | None = None
_query_cache: OrderedDict[tuple, np.ndarray] = OrderedDict()
_group_cache: dict[tuple[int, str, str], dict] = {}

_QQ_PAREN_RE = re.compile(r"\(\d{5,15}\)")
_DATE_PREFIX_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\s+")


def configure(raw: dict | None) -> None:
    """从 config.json 的 memory.semantic 更新运行参数。"""
    global _cfg, _encoder, _encoder_key, _encoder_failed_key
    merged = dict(DEFAULT_CONFIG)
    if isinstance(raw, dict):
        merged.update({k: v for k, v in raw.items() if v is not None})
    with _lock:
        old_key = _backend_key(_cfg)
        _cfg = merged
        new_key = _backend_key(_cfg)
        if new_key != old_key:
            _encoder = None
            _encoder_key = None
            _encoder_failed_key = None
            _query_cache.clear()
            _group_cache.clear()


def config() -> dict:
    return dict(_cfg)


def is_enabled() -> bool:
    return bool(_cfg.get("enable", True))


def _backend_key(c: dict) -> tuple:
    return (
        str(c.get("backend") or "onnx").lower(),
        str(c.get("model") or "bge-small-zh-v1.5"),
        str(c.get("model_dir") or "models/bge-small-zh-v1.5"),
        str(c.get("ollama_url") or ""),
    )


def _model_tag(c: dict) -> str:
    return f"{str(c.get('backend') or 'onnx').lower()}:{c.get('model') or 'bge-small-zh-v1.5'}"


class _OnnxEncoder:
    def __init__(self, model_dir: Path):
        import onnxruntime as ort
        from tokenizers import Tokenizer

        tok_path = model_dir / "tokenizer.json"
        onnx_path = next(
            (p for p in (
                model_dir / "onnx" / "model_quantized.onnx",
                model_dir / "onnx" / "model.onnx",
                model_dir / "model_quantized.onnx",
                model_dir / "model.onnx",
            ) if p.is_file()),
            None,
        )
        if not tok_path.is_file() or onnx_path is None:
            raise FileNotFoundError(f"未找到 ONNX 模型或分词器：{model_dir}")

        self.tokenizer = Tokenizer.from_file(str(tok_path))
        self.tokenizer.enable_truncation(max_length=256)
        self.tokenizer.enable_padding(pad_id=0, pad_token="[PAD]")

        opts = ort.SessionOptions()
        opts.intra_op_num_threads = 4
        opts.inter_op_num_threads = 1
        opts.log_severity_level = 3
        self.session = ort.InferenceSession(
            str(onnx_path), sess_options=opts, providers=["CPUExecutionProvider"]
        )
        self.input_names = {inp.name for inp in self.session.get_inputs()}
        self.model_file = onnx_path.name
        log.info("本地语义模型已就绪：%s/%s", model_dir.name, onnx_path.name)

    def encode(self, texts: list[str], batch_size: int = 32) -> np.ndarray:
        if not texts:
            return np.zeros((0, 0), dtype=np.float32)
        chunks = []
        for i in range(0, len(texts), batch_size):
            batch = [t.strip() or " " for t in texts[i:i + batch_size]]
            encoded = self.tokenizer.encode_batch(batch)
            ids = np.asarray([e.ids for e in encoded], dtype=np.int64)
            mask = np.asarray([e.attention_mask for e in encoded], dtype=np.int64)
            feeds = {"input_ids": ids, "attention_mask": mask}
            if "token_type_ids" in self.input_names:
                feeds["token_type_ids"] = np.asarray([e.type_ids for e in encoded], dtype=np.int64)
            outputs = self.session.run(None, feeds)
            # BGE-v1.5 使用 CLS token 向量 + L2 归一化
            hidden = outputs[0]
            cls_vec = hidden[:, 0, :].astype(np.float32) if hidden.ndim == 3 else hidden.astype(np.float32)
            norms = np.linalg.norm(cls_vec, axis=1, keepdims=True)
            chunks.append(cls_vec / np.maximum(norms, 1e-12))
        return np.vstack(chunks)


class _OllamaEncoder:
    def __init__(self, model: str, url: str):
        self.model = model
        self.url = url
        log.info("Ollama 语义模型已配置：%s (%s)", model, url)

    def encode(self, texts: list[str], batch_size: int = 32) -> np.ndarray:
        if not texts:
            return np.zeros((0, 0), dtype=np.float32)
        chunks = []
        for i in range(0, len(texts), batch_size):
            batch = [t.strip() or " " for t in texts[i:i + batch_size]]
            payload = json.dumps({"model": self.model, "input": batch}, ensure_ascii=False).encode("utf-8")
            req = urllib.request.Request(
                self.url, data=payload, headers={"Content-Type": "application/json"}, method="POST"
            )
            with urllib.request.urlopen(req, timeout=20) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            arr = np.asarray(data["embeddings"], dtype=np.float32)
            norms = np.linalg.norm(arr, axis=1, keepdims=True)
            chunks.append(arr / np.maximum(norms, 1e-12))
        return np.vstack(chunks)


def _get_encoder():
    global _encoder, _encoder_key, _encoder_failed_key
    if not is_enabled():
        return None
    c = _cfg
    key = _backend_key(c)
    with _lock:
        if _encoder is not None and _encoder_key == key:
            return _encoder
        if _encoder_failed_key == key:
            return None
        try:
            backend = key[0]
            if backend == "ollama":
                _encoder = _OllamaEncoder(key[1], key[3])
            else:
                mdir = Path(key[2])
                if not mdir.is_absolute():
                    mdir = BASE / mdir
                _encoder = _OnnxEncoder(mdir)
            _encoder_key = key
            return _encoder
        except Exception as exc:
            _encoder_failed_key = key
            log.warning("语义检索初始化失败，已降级为字面检索：%s", exc)
            return None


def _hash_text(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()[:16]


def clean_memory_text(content: str, *, render_names: bool = True) -> str:
    text = store.render_names(content) if render_names else (content or "")
    text = _QQ_PAREN_RE.sub("", text)
    text = _DATE_PREFIX_RE.sub("", text).strip()
    return text


def encode_query(text: str) -> np.ndarray | None:
    text = (text or "").strip()
    if not text:
        return None
    enc = _get_encoder()
    if enc is None:
        return None
    prefix = str(_cfg.get("query_prefix") or "")
    full = f"{prefix}{text}" if prefix else text
    key = (_backend_key(_cfg), full)
    with _lock:
        cached = _query_cache.get(key)
        if cached is not None:
            _query_cache.move_to_end(key)
            return cached
    try:
        vec = enc.encode([full])[0]
    except Exception as exc:
        log.warning("语义查询编码失败：%s", exc)
        return None
    with _lock:
        _query_cache[key] = vec
        if len(_query_cache) > 64:
            _query_cache.popitem(last=False)
    return vec


def _ensure_vectors(items: list[tuple[int, str]], cache_key: tuple[int, str, str]) -> tuple[list[int], np.ndarray] | None:
    """增量同步 SQLite memory_vec 与内存矩阵，返回 (ids, normalized_matrix)。"""
    if not items:
        return None
    enc = _get_encoder()
    if enc is None:
        return None

    mtag = _model_tag(_cfg)
    hashed = [(item_id, text, _hash_text(text)) for item_id, text in items if text.strip()]
    if not hashed:
        return None
    sig = tuple((item_id, h) for item_id, _, h in hashed)

    with _lock:
        cached = _group_cache.get(cache_key)
        if cached and cached["sig"] == sig:
            return cached["ids"], cached["vecs"]

    db = store.connect()
    ids_wanted = [item_id for item_id, _, _ in hashed]
    marks = ",".join("?" * len(ids_wanted))
    existing = {}
    for row in db.execute(
        f"SELECT memory_id, content_hash, dim, vec FROM memory_vec WHERE model=? AND memory_id IN ({marks})",
        [mtag, *ids_wanted],
    ):
        existing[row["memory_id"]] = (row["content_hash"], row["dim"], row["vec"])

    to_encode = [(item_id, text, h) for item_id, text, h in hashed
                 if item_id not in existing or existing[item_id][0] != h]

    if to_encode:
        try:
            new_vecs = enc.encode([text for _, text, _ in to_encode])
        except Exception as exc:
            log.warning("批量写入记忆向量失败：%s", exc)
            return None
        now = int(time.time())
        with db:
            for (item_id, _, h), vec in zip(to_encode, new_vecs):
                blob = vec.astype(np.float32).tobytes()
                dim = int(vec.shape[0])
                db.execute(
                    "INSERT INTO memory_vec(memory_id, model, content_hash, dim, vec, updated_at) "
                    "VALUES(?,?,?,?,?,?) ON CONFLICT(memory_id) DO UPDATE SET "
                    "model=excluded.model, content_hash=excluded.content_hash, "
                    "dim=excluded.dim, vec=excluded.vec, updated_at=excluded.updated_at",
                    (item_id, mtag, h, dim, blob, now),
                )
                existing[item_id] = (h, dim, blob)

    final_ids = []
    vec_list = []
    for item_id, _, _ in hashed:
        entry = existing.get(item_id)
        if not entry:
            continue
        _, dim, blob = entry
        arr = np.frombuffer(blob, dtype=np.float32)
        if arr.size != dim or dim == 0:
            continue
        final_ids.append(item_id)
        vec_list.append(arr)
    if not vec_list:
        return None

    mat = np.vstack(vec_list)
    with _lock:
        _group_cache[cache_key] = {"sig": sig, "ids": final_ids, "vecs": mat}
    return final_ids, mat


def score_memories(gid: int, hint: str, rows: list, *, quoted: str = "",
                   min_score: float | None = None) -> dict[int, float]:
    """给候选 person/event 记忆打语义相似度分，只返回达到阈值的条目。"""
    if not is_enabled() or not rows or not (hint or quoted):
        return {}
    threshold = float(_cfg.get("memory_min_score", 0.58) if min_score is None else min_score)
    items = [(int(r["id"]), clean_memory_text(r["content"], render_names=True)) for r in rows]
    synced = _ensure_vectors(items, (gid, "mem", _model_tag(_cfg)))
    if not synced:
        return {}
    ids, mat = synced
    best: dict[int, float] = {}
    for query in (hint, quoted):
        qvec = encode_query(query)
        if qvec is None or qvec.shape[0] != mat.shape[1]:
            continue
        sims = mat @ qvec
        for mid, score in zip(ids, sims.tolist()):
            if score >= threshold and score > best.get(mid, 0.0):
                best[mid] = float(score)
    return best


def score_memes(gid: int, query: str, cards: list[dict], *,
                min_score: float | None = None,
                allow_single_char: bool = False) -> dict[tuple[str, int], float]:
    """给群梗词库（含 group_meme 与人工保留 memory）打语义相似度分。

    返回键为 ('manual', memory_id) 或 ('card', card_id)。
    allow_single_char=False 时跳过单字黑话（防日常闲聊如「福字贴歪了」误撞「福」）；
    显式元提问（如「群里平时怎么骂人」）可传 allow_single_char=True。
    """
    if not is_enabled() or not cards or not (query or "").strip():
        return {}
    threshold = float(_cfg.get("meme_min_score", 0.60) if min_score is None else min_score)
    items: list[tuple[int, str]] = []
    key_map: dict[int, tuple[str, int]] = {}
    seen_ids: set[int] = set()
    for card in cards:
        if not allow_single_char and len((card.get("term") or "").strip()) <= 1:
            continue
        if card.get("manual"):
            for row in card["manual"]:
                mid = int(row["memory_id"])
                if mid not in seen_ids:
                    seen_ids.add(mid)
                    items.append((mid, clean_memory_text(row["content"], render_names=True)))
                    key_map[mid] = ("manual", mid)
        if card.get("id") and card.get("status") != "pending" and (card.get("meaning") or card.get("usage")):
            neg_id = -int(card["id"])
            if neg_id not in seen_ids:
                seen_ids.add(neg_id)
                desc = f"「{card['term']}」：{card.get('meaning', '')}"
                if card.get("usage"):
                    desc += f"。用法：{card['usage']}"
                items.append((neg_id, desc))
                key_map[neg_id] = ("card", int(card["id"]))

    cache_ns = "meme_all" if allow_single_char else "meme"
    synced = _ensure_vectors(items, (gid, cache_ns, _model_tag(_cfg)))
    if not synced:
        return {}
    ids, mat = synced
    qvec = encode_query(query)
    if qvec is None or qvec.shape[0] != mat.shape[1]:
        return {}
    sims = mat @ qvec
    result: dict[tuple[str, int], float] = {}
    for item_id, score in zip(ids, sims.tolist()):
        if score >= threshold and item_id in key_map:
            result[key_map[item_id]] = float(score)
    return result
