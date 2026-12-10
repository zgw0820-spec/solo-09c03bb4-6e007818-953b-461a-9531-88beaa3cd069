"""冷备归并的持久化与归并规则。

存储布局（``DATA_ROOT``，默认 ./data）::

    data/
      bench.db                 SQLite 元数据
      batches/000001.bson      每个已接受批次的原始字节（撤回时删除）
      tmp/                     上传中的临时文件（失败即删）

归并规则
========
* 同 ``_id`` 仅保留更高 ``rev`` 的文档；``rev`` 相等时保留既有文档，
  新文档计入陈旧。
* ``deleted=true`` 写入墓碑并隐藏记录；更低 ``rev`` 的复活文档被拦截
  （计入 revived_blocked），墓碑保持有效。
* 撤回仅允许作用于“最近一个未撤回批次”（LIFO），逐记录还原为该批次
  写入前的原记录 / 原墓碑 / 从未出现三种状态，保证可回退。

内存
====
摄取为单遍流式：分帧器边读边把原始字节写入临时文件，每帧解析后只保留
轻量元数据（偏移/长度/_id/rev/deleted），帧字节与解析树立即释放，
内存占用不随文档数增长。
"""

from __future__ import annotations

import os
import sqlite3
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import BinaryIO

from . import bson_codec as bson

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    id INTEGER PRIMARY KEY,
    filename TEXT NOT NULL,
    byte_size INTEGER NOT NULL,
    doc_count INTEGER NOT NULL,
    accepted_count INTEGER NOT NULL DEFAULT 0,
    stale_count INTEGER NOT NULL DEFAULT 0,
    revived_blocked_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',          -- active | withdrawn
    created_at TEXT NOT NULL,
    withdrawn_at TEXT
);

CREATE TABLE IF NOT EXISTS documents (
    id INTEGER PRIMARY KEY,
    batch_id INTEGER NOT NULL REFERENCES batches(id),
    doc_index INTEGER NOT NULL,
    doc_id TEXT NOT NULL,
    rev INTEGER NOT NULL,
    deleted INTEGER,
    byte_offset INTEGER NOT NULL,
    byte_length INTEGER NOT NULL,
    UNIQUE(batch_id, doc_index)
);
CREATE INDEX IF NOT EXISTS idx_documents_batch ON documents(batch_id);
CREATE INDEX IF NOT EXISTS idx_documents_id ON documents(doc_id);

-- 当前有效视图：每个 _id 一行（墓碑也占行，hidden=1）
CREATE TABLE IF NOT EXISTS current (
    doc_id TEXT PRIMARY KEY,
    rev INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    hidden INTEGER NOT NULL DEFAULT 0,
    document_id INTEGER NOT NULL REFERENCES documents(id),
    batch_id INTEGER NOT NULL REFERENCES batches(id),
    updated_at TEXT NOT NULL
);

-- 撤回快照：批次应用时，对每个受影响 _id 记录应用前状态
CREATE TABLE IF NOT EXISTS undo_log (
    id INTEGER PRIMARY KEY,
    batch_id INTEGER NOT NULL REFERENCES batches(id),
    doc_id TEXT NOT NULL,
    -- 应用前状态：old_status = absent | visible | tombstone
    old_status TEXT NOT NULL,
    old_document_id INTEGER,
    old_rev INTEGER,
    UNIQUE(batch_id, doc_id)
);
CREATE INDEX IF NOT EXISTS idx_undo_batch ON undo_log(batch_id);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class IngestStats:
    total: int = 0
    accepted: int = 0          # 实际改变当前视图的文档数（含写墓碑）
    stale: int = 0             # rev 不高于当前 rev
    revived_blocked: int = 0   # 被墓碑拦截的复活尝试


@dataclass
class BatchInfo:
    id: int
    filename: str
    byte_size: int
    doc_count: int
    accepted_count: int
    stale_count: int
    revived_blocked_count: int
    status: str
    created_at: str
    withdrawn_at: str | None


class IngestRejected(Exception):
    """整批拒收：携带结构化错误列表。"""

    def __init__(self, errors: list[dict]):
        self.errors = errors
        super().__init__(f"整批拒收，共 {len(errors)} 个错误")


class Store:
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        self.batches_dir = os.path.join(self.root, "batches")
        self.tmp_dir = os.path.join(self.root, "tmp")
        os.makedirs(self.batches_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)
        self.db_path = os.path.join(self.root, "bench.db")
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(SCHEMA)
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ------------------------------------------------------------------
    # 批次摄取（边上传边落盘；错误整批拒收、现库不变、进程存活）
    # ------------------------------------------------------------------
    def ingest_stream(self, stream: BinaryIO, filename: str) -> tuple[BatchInfo, IngestStats]:
        """从字节流摄取一个批次（单遍流式，内存不随文档数增长）。

        流先经 :class:`bson.FrameReader` 分帧并同步写入临时文件，
        逐帧严格校验 + 顶层语义校验 + 同批 _id 唯一性检查；每帧解析后
        仅保留轻量元组（偏移/长度/_id/rev/deleted），帧字节立即释放。
        任何错误都删除临时文件并抛 :class:`IngestRejected`，
        数据库不发生任何写入。
        """
        with self._lock:
            tmp_path = os.path.join(self.tmp_dir, f"upload-{os.getpid()}-{id(stream)}.bson")
            errors: list[dict] = []
            seen_ids: set[str] = set()
            #: (doc_index, doc_id, rev, deleted|None, stream_offset, byte_length)
            meta_rows: list[tuple] = []
            total = 0

            try:
                with open(tmp_path, "wb") as sink:
                    reader = bson.FrameReader(stream, sink=sink)
                    try:
                        for frame in reader.frames():
                            total += 1
                            try:
                                doc = bson.parse_document(
                                    frame.data,
                                    doc_index=frame.index,
                                    stream_offset=frame.stream_offset,
                                )
                                doc_id, rev, deleted = bson.validate_top_level(doc)
                                if doc_id in seen_ids:
                                    raise bson.BSONValidationError(
                                        f"同批 _id 重复: {doc_id!r}",
                                        frame.index,
                                        frame.stream_offset,
                                    )
                                seen_ids.add(doc_id)
                                meta_rows.append(
                                    (
                                        frame.index,
                                        doc_id,
                                        rev,
                                        None if deleted is None else int(deleted),
                                        frame.stream_offset,
                                        len(frame.data),
                                    )
                                )
                                del doc  # 立即释放解析树与帧引用
                            except bson.BSONValidationError as exc:
                                errors.append(
                                    {
                                        "doc_index": exc.doc_index,
                                        "offset": exc.offset,
                                        "reason": exc.reason,
                                    }
                                )
                    except bson.BSONValidationError as exc:
                        # 分帧级错误（超限/截断/非法长度）
                        errors.append(
                            {
                                "doc_index": exc.doc_index,
                                "offset": exc.offset,
                                "reason": exc.reason,
                            }
                        )

                if errors:
                    raise IngestRejected(self._sort_errors(errors))
                if total == 0:
                    raise IngestRejected(
                        [{"doc_index": -1, "offset": 0,
                          "reason": "批次为空，未包含任何 BSON 文档"}]
                    )

                return self._commit_batch(tmp_path, filename, meta_rows)
            except Exception:
                if os.path.exists(tmp_path):
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass
                raise

    @staticmethod
    def _sort_errors(errors: list[dict]) -> list[dict]:
        return sorted(errors, key=lambda e: (e["doc_index"], e["offset"]))

    def _commit_batch(
        self, tmp_path: str, filename: str, meta_rows: list[tuple]
    ) -> tuple[BatchInfo, IngestStats]:
        stats = IngestStats(total=len(meta_rows))
        conn = self._conn
        try:
            with conn:  # 事务：任何异常整体回滚，现库不变
                cur = conn.execute(
                    "INSERT INTO batches(filename, byte_size, doc_count, created_at, status)"
                    " VALUES (?, ?, ?, ?, 'active')",
                    (filename, os.path.getsize(tmp_path), len(meta_rows), _now()),
                )
                batch_id = cur.lastrowid

                for doc_index, doc_id, rev, deleted, offset, length in meta_rows:
                    # 1) 文档元数据入库（原始帧在批次文件中按偏移定位）
                    cur = conn.execute(
                        "INSERT INTO documents(batch_id, doc_index, doc_id, rev, deleted,"
                        " byte_offset, byte_length) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (batch_id, doc_index, doc_id, rev, deleted, offset, length),
                    )
                    document_id = cur.lastrowid

                    row = conn.execute(
                        "SELECT rev, hidden, deleted, document_id FROM current WHERE doc_id=?",
                        (doc_id,),
                    ).fetchone()

                    # 2) 撤回快照（仅该批次第一次触达此 _id 时）
                    if row is None:
                        old_status, old_doc, old_rev = "absent", None, None
                    else:
                        old_status = "tombstone" if row["hidden"] else "visible"
                        old_doc = row["document_id"]
                        old_rev = row["rev"]
                    conn.execute(
                        "INSERT OR IGNORE INTO undo_log(batch_id, doc_id, old_status,"
                        " old_document_id, old_rev) VALUES (?, ?, ?, ?, ?)",
                        (batch_id, doc_id, old_status, old_doc, old_rev),
                    )

                    incoming_deleted = bool(deleted)

                    if row is None:
                        stats.accepted += 1
                        self._upsert_current(
                            doc_id, rev, incoming_deleted, document_id, batch_id
                        )
                    elif row["hidden"]:
                        # 已有墓碑：rev 不高于墓碑的写入一律拦截（防复活）
                        if rev > row["rev"]:
                            stats.accepted += 1
                            self._upsert_current(
                                doc_id, rev, incoming_deleted, document_id, batch_id
                            )
                        else:
                            stats.revived_blocked += 1
                    else:
                        # 既有可见记录：rev 更高才替换，否则陈旧
                        if rev > row["rev"]:
                            stats.accepted += 1
                            self._upsert_current(
                                doc_id, rev, incoming_deleted, document_id, batch_id
                            )
                        else:
                            stats.stale += 1

                conn.execute(
                    "UPDATE batches SET accepted_count=?, stale_count=?,"
                    " revived_blocked_count=? WHERE id=?",
                    (stats.accepted, stats.stale, stats.revived_blocked, batch_id),
                )

            # 事务提交成功后再移动原始文件
            final_path = self._batch_path(batch_id)
            os.replace(tmp_path, final_path)
            return self.get_batch(batch_id), stats
        except Exception:
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
            raise

    def _upsert_current(
        self, doc_id: str, rev: int, deleted: bool, document_id: int, batch_id: int
    ) -> None:
        self._conn.execute(
            "INSERT INTO current(doc_id, rev, deleted, hidden, document_id, batch_id, updated_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT(doc_id) DO UPDATE SET rev=excluded.rev, deleted=excluded.deleted,"
            " hidden=excluded.hidden, document_id=excluded.document_id,"
            " batch_id=excluded.batch_id, updated_at=excluded.updated_at",
            (
                doc_id,
                rev,
                int(deleted),
                1 if deleted else 0,
                document_id,
                batch_id,
                _now(),
            ),
        )

    # ------------------------------------------------------------------
    # 撤回最近批次（LIFO，精确还原三态）
    # ------------------------------------------------------------------
    def withdraw_latest(self) -> BatchInfo:
        with self._lock:
            row = self._conn.execute(
                "SELECT id FROM batches WHERE status='active' ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise LookupError("没有可撤回的批次")
            return self.withdraw_batch(row["id"])

    def withdraw_batch(self, batch_id: int) -> BatchInfo:
        with self._lock:
            batch = self.get_batch(batch_id)
            if batch is None:
                raise LookupError(f"批次 {batch_id} 不存在")
            if batch.status != "active":
                raise ValueError(f"批次 {batch_id} 已撤回，不能重复撤回")
            newest = self._conn.execute(
                "SELECT MAX(id) AS m FROM batches WHERE status='active'"
            ).fetchone()["m"]
            if newest != batch_id:
                raise ValueError("仅允许撤回最近一个未撤回批次（LIFO）")

            conn = self._conn
            with conn:
                undo_rows = conn.execute(
                    "SELECT * FROM undo_log WHERE batch_id=? ORDER BY id", (batch_id,)
                ).fetchall()
                for u in undo_rows:
                    doc_id = u["doc_id"]
                    if u["old_status"] == "absent":
                        conn.execute("DELETE FROM current WHERE doc_id=?", (doc_id,))
                    else:
                        old = conn.execute(
                            "SELECT d.rev, d.deleted FROM documents d WHERE d.id=?",
                            (u["old_document_id"],),
                        ).fetchone()
                        hidden = 1 if u["old_status"] == "tombstone" else 0
                        deleted = (
                            old["deleted"] if old and old["deleted"] is not None else 0
                        )
                        conn.execute(
                            "UPDATE current SET rev=?, deleted=?, hidden=?, document_id=?,"
                            " batch_id=(SELECT batch_id FROM documents WHERE id=?),"
                            " updated_at=? WHERE doc_id=?",
                            (
                                u["old_rev"],
                                deleted,
                                hidden,
                                u["old_document_id"],
                                u["old_document_id"],
                                _now(),
                                doc_id,
                            ),
                        )
                conn.execute(
                    "UPDATE batches SET status='withdrawn', withdrawn_at=? WHERE id=?",
                    (_now(), batch_id),
                )

            path = self._batch_path(batch_id)
            if os.path.exists(path):
                os.remove(path)
            return self.get_batch(batch_id)

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------
    def _batch_path(self, batch_id: int) -> str:
        return os.path.join(self.batches_dir, f"{batch_id:09d}.bson")

    def get_batch(self, batch_id: int) -> BatchInfo | None:
        r = self._conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
        return self._row_to_batch(r) if r else None

    def list_batches(self, limit: int = 100) -> list[BatchInfo]:
        rows = self._conn.execute(
            "SELECT * FROM batches ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
        return [self._row_to_batch(r) for r in rows]

    @staticmethod
    def _row_to_batch(r: sqlite3.Row) -> BatchInfo:
        return BatchInfo(
            id=r["id"],
            filename=r["filename"],
            byte_size=r["byte_size"],
            doc_count=r["doc_count"],
            accepted_count=r["accepted_count"],
            stale_count=r["stale_count"],
            revived_blocked_count=r["revived_blocked_count"],
            status=r["status"],
            created_at=r["created_at"],
            withdrawn_at=r["withdrawn_at"],
        )

    def stats(self) -> dict:
        c = self._conn
        totals = c.execute(
            "SELECT COUNT(*) AS n, COALESCE(SUM(hidden),0) AS hidden,"
            " COALESCE(SUM(1-hidden),0) AS visible FROM current"
        ).fetchone()
        batch_totals = c.execute(
            "SELECT COALESCE(SUM(doc_count),0) AS docs,"
            " COALESCE(SUM(stale_count),0) AS stale,"
            " COALESCE(SUM(revived_blocked_count),0) AS blocked,"
            " COALESCE(SUM(CASE status WHEN 'active' THEN 1 ELSE 0 END),0) AS active_batches,"
            " COALESCE(SUM(CASE status WHEN 'withdrawn' THEN 1 ELSE 0 END),0) AS withdrawn_batches"
            " FROM batches"
        ).fetchone()
        return {
            "current_total": totals["n"],
            "visible": totals["visible"],
            "hidden_tombstones": totals["hidden"],
            "documents_seen": batch_totals["docs"],
            "stale_total": batch_totals["stale"],
            "revived_blocked_total": batch_totals["blocked"],
            "active_batches": batch_totals["active_batches"],
            "withdrawn_batches": batch_totals["withdrawn_batches"],
            "max_doc_bytes": bson.MAX_DOC_BYTES,
        }

    def list_records(
        self, limit: int = 50, offset: int = 0, include_hidden: bool = True
    ) -> dict:
        where = "" if include_hidden else "WHERE hidden=0"
        rows = self._conn.execute(
            f"SELECT * FROM current {where} ORDER BY doc_id LIMIT ? OFFSET ?",
            (limit, offset),
        ).fetchall()
        total = self._conn.execute(
            f"SELECT COUNT(*) AS n FROM current {where}"
        ).fetchone()["n"]
        return {
            "total": total,
            "limit": limit,
            "offset": offset,
            "items": [
                {
                    "doc_id": r["doc_id"],
                    "rev": r["rev"],
                    "deleted": bool(r["deleted"]),
                    "hidden": bool(r["hidden"]),
                    "batch_id": r["batch_id"],
                    "updated_at": r["updated_at"],
                }
                for r in rows
            ],
        }

    def get_record_frame(self, doc_id: str) -> tuple[bytes, dict]:
        """取某 _id 当前文档的原始 BSON 帧及其定位信息。"""
        row = self._conn.execute(
            "SELECT c.*, d.byte_offset, d.byte_length FROM current c"
            " JOIN documents d ON d.id = c.document_id WHERE c.doc_id=?",
            (doc_id,),
        ).fetchone()
        if row is None:
            raise KeyError(doc_id)
        path = self._batch_path(row["batch_id"])
        with open(path, "rb") as f:
            f.seek(row["byte_offset"])
            frame = f.read(row["byte_length"])
        if len(frame) != row["byte_length"]:
            raise IOError("批次文件不完整或已损坏")
        meta = {
            "doc_id": row["doc_id"],
            "rev": row["rev"],
            "deleted": bool(row["deleted"]),
            "hidden": bool(row["hidden"]),
            "batch_id": row["batch_id"],
            "byte_offset": row["byte_offset"],
            "byte_length": row["byte_length"],
        }
        return frame, meta

    # ------------------------------------------------------------------
    # 流式导出：逐条产出（可选剪枝），内存不随记录数增长
    # ------------------------------------------------------------------
    def export_frames(
        self,
        exclude_paths: set[str] | None = None,
        include_hidden: bool = False,
    ):
        """生成器：逐条产出当前视图文档的（可能已剪枝的）BSON 帧字节。"""
        where = "" if include_hidden else "WHERE hidden=0"
        rows = self._conn.execute(
            f"SELECT c.doc_id, d.byte_offset, d.byte_length, c.batch_id"
            f" FROM current c JOIN documents d ON d.id=c.document_id"
            f" {where} ORDER BY c.doc_id"
        ).fetchall()
        handles: dict[int, BinaryIO] = {}
        try:
            for r in rows:
                bid = r["batch_id"]
                f = handles.get(bid)
                if f is None:
                    f = open(self._batch_path(bid), "rb")
                    handles[bid] = f
                f.seek(r["byte_offset"])
                frame = f.read(r["byte_length"])
                if exclude_paths:
                    frame = bson.prune_document(frame, exclude_paths)
                yield frame
        finally:
            for f in handles.values():
                f.close()

    def batch_file_path(self, batch_id: int) -> str | None:
        p = self._batch_path(batch_id)
        return p if os.path.exists(p) else None
