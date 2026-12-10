"""冷备归并的持久化与归并规则。

存储布局（``DATA_ROOT``，默认 ./data）::

    data/
      bench.db                 SQLite 元数据（WAL 模式）
      batches/000000001.bson   每个已接受批次的原始字节（撤回时删除）
      tmp/                     上传中的临时文件（失败即删）

归并规则
========
* 同 ``_id`` 仅保留更高 ``rev`` 的文档；``rev`` 相等时保留既有文档，
  新文档计入陈旧（stale）。
* ``deleted=true`` 写入墓碑并隐藏记录；更低 ``rev`` 的复活文档被拦截
  （计入 revived_blocked），墓碑保持有效。
* 撤回仅允许作用于“最近一个未撤回批次”（LIFO），逐记录还原为该批次
  写入前的原记录 / 原墓碑 / 从未出现三种状态，保证可回退。

并发与内存
==========
* 上传的“读流 + 严格校验”阶段不持有任何全局锁，也不占用数据库写事务，
  因此慢上传 / 大文档校验不会阻塞其他上传、撤回与查询；
* 只有“元数据事务 + 文件就位”的提交段持有进程内写锁，批次号在提交时
  分配，批次栈严格按完成提交的先后入栈（MAX(id) 即栈顶）；
* 读操作使用独立的短连接（WAL 允许并发读），提交事务原子可见；
  批次文件在数据库事务提交*之前* rename 到最终路径，读者一旦看到已提交
  批次，文件必然已就位，不会读到缺文件或半提交状态；
* 摄取为单遍流式：分帧器边读边把原始字节写入临时文件，逐帧用
  :func:`bson_codec.scan_frame` 做无树严格扫描，仅保留紧凑并行数组元数据
  （``BatchMeta``），内存不随文档数或元素总数增长。
"""

from __future__ import annotations

import os
import sqlite3
import tempfile
import threading
from array import array
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import BinaryIO, Iterator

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

#: IN (...) 分块大小，兼顾 SQLite 变量上限与往返次数
_IN_CHUNK = 500


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _silent_remove(path: str | None) -> None:
    if path:
        try:
            os.remove(path)
        except OSError:
            pass


@dataclass
class IngestStats:
    total: int = 0
    accepted: int = 0          # 实际改变当前视图的文档数（含写墓碑）
    stale: int = 0             # rev 不高于当前 rev
    revived_blocked: int = 0  # 被墓碑拦截的复活尝试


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


class BatchMeta:
    """一批文档校验通过后的紧凑元数据（并行数组，内存不随 10 万篇膨胀）。

    位置下标即批次内文档号（成功路径上每帧恰好一行、顺序一致）。
    ``deleted_codes``：0=False，1=True，2=字段缺省（SQL NULL）。
    """

    __slots__ = ("ids", "revs", "deleted_codes", "offsets", "lengths")

    def __init__(self) -> None:
        self.ids: list[str] = []
        self.revs: array = array("q")          # int64 rev
        self.deleted_codes: bytearray = bytearray()
        self.offsets: array = array("Q")       # 源流字节偏移
        self.lengths: array = array("I")       # 帧长（≤16 MiB）

    def __len__(self) -> int:
        return len(self.ids)

    def add(
        self, doc_id: str, rev: int, deleted: bool | None, offset: int, length: int
    ) -> None:
        self.ids.append(doc_id)
        self.revs.append(rev)
        self.deleted_codes.append(2 if deleted is None else (1 if deleted else 0))
        self.offsets.append(offset)
        self.lengths.append(length)


class Store:
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        self.batches_dir = os.path.join(self.root, "batches")
        self.tmp_dir = os.path.join(self.root, "tmp")
        os.makedirs(self.batches_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)
        self.db_path = os.path.join(self.root, "bench.db")

        # 提交/撤回串行化：只保护“短提交段”，不覆盖上传与校验。
        self._write_lock = threading.RLock()

        # 管理连接：设置 WAL 并建表（WAL 是数据库级持久属性）。
        self._admin = self._connect()
        self._admin.execute("PRAGMA journal_mode=WAL")
        self._admin.execute("PRAGMA synchronous=NORMAL")
        self._admin.executescript(SCHEMA)
        self._admin.commit()

        # 写连接：仅在持有 _write_lock 时使用。
        self._writer = self._connect()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextmanager
    def _read_conn(self) -> Iterator[sqlite3.Connection]:
        """每次读操作使用独立连接：多线程并发读互不干扰。"""
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def close(self) -> None:
        with self._write_lock:
            try:
                self._writer.close()
            except Exception:
                pass
        try:
            self._admin.close()
        except Exception:
            pass

    # ------------------------------------------------------------------
    # 批次摄取（边上传边落盘；错误整批拒收、现库不变、进程存活）
    # ------------------------------------------------------------------
    def ingest_stream(self, stream: BinaryIO, filename: str) -> tuple[BatchInfo, IngestStats]:
        """从字节流摄取一个批次（单遍流式，内存不随文档数增长）。

        流先经 :class:`bson.FrameReader` 分帧并同步写入唯一临时文件，
        逐帧用无树扫描器做严格结构 + 顶层契约 + 同批 _id 唯一性检查；
        校验阶段不持锁、不开写事务，慢流与大文档不会阻塞其他请求。
        任何错误都删除临时文件并抛 :class:`IngestRejected`，数据库不发生
        任何写入；全部合法后进入短提交段（见 :meth:`_commit_batch`）。
        """
        fd, tmp_path = tempfile.mkstemp(prefix="upload-", suffix=".bson", dir=self.tmp_dir)
        os.close(fd)
        errors: list[dict] = []
        seen_ids: set[str] = set()
        meta = BatchMeta()
        total = 0

        try:
            with open(tmp_path, "wb") as sink:
                reader = bson.FrameReader(stream, sink=sink)
                try:
                    for frame in reader.frames():
                        total += 1
                        try:
                            scan = bson.scan_frame(
                                frame.data,
                                doc_index=frame.index,
                                stream_offset=frame.stream_offset,
                            )
                            doc_id = scan.doc_id
                            rev = scan.rev
                            deleted = scan.deleted
                            assert doc_id is not None and rev is not None
                            if doc_id in seen_ids:
                                raise bson.BSONValidationError(
                                    f"同批 _id 重复: {doc_id!r}",
                                    frame.index,
                                    frame.stream_offset,
                                )
                            seen_ids.add(doc_id)
                            meta.add(
                                doc_id,
                                rev,
                                deleted,
                                frame.stream_offset,
                                len(frame.data),
                            )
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

            # 校验阶段结束：重名集合不再需要，及时释放
            seen_ids.clear()

            if errors:
                raise IngestRejected(self._sort_errors(errors))
            if total == 0:
                raise IngestRejected(
                    [{"doc_index": -1, "offset": 0,
                      "reason": "批次为空，未包含任何 BSON 文档"}]
                )

            return self._commit_batch(tmp_path, filename, meta)
        except BaseException:
            # 拒收 / 提交失败 / 客户端断流等：确保临时文件不残留。
            # _commit_batch 成功 rename 后 tmp_path 已不存在，删除为空操作；
            # 提交段若已把文件改名为最终路径但事务失败，由其自身清理最终文件。
            _silent_remove(tmp_path)
            raise

    @staticmethod
    def _sort_errors(errors: list[dict]) -> list[dict]:
        return sorted(errors, key=lambda e: (e["doc_index"], e["offset"]))

    def _commit_batch(
        self, tmp_path: str, filename: str, meta: BatchMeta
    ) -> tuple[BatchInfo, IngestStats]:
        """短提交段：串行化、单事务完成元数据与归并，文件先就位再提交。"""
        n = len(meta)
        stats = IngestStats(total=n)
        final_path: str | None = None

        def deleted_sql(code: int) -> int | None:
            return None if code == 2 else code

        with self._write_lock:
            conn = self._writer
            batch_id: int | None = None
            try:
                with conn:  # 事务：任何异常整体回滚，现库不变
                    cur = conn.execute(
                        "INSERT INTO batches(filename, byte_size, doc_count, created_at, status)"
                        " VALUES (?, ?, ?, ?, 'active')",
                        (filename, os.path.getsize(tmp_path), n, _now()),
                    )
                    batch_id = cur.lastrowid

                    # 用生成器逐行绑定参数，避免为 10 万行再物化整份元组列表
                    conn.executemany(
                        "INSERT INTO documents(batch_id, doc_index, doc_id, rev, deleted,"
                        " byte_offset, byte_length) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (
                            (
                                batch_id,
                                i,
                                meta.ids[i],
                                meta.revs[i],
                                deleted_sql(meta.deleted_codes[i]),
                                meta.offsets[i],
                                meta.lengths[i],
                            )
                            for i in range(n)
                        ),
                    )

                    # documents 行按 meta 顺序逐行插入，rowid 连续；
                    # 用 last_insert_rowid 反推本批首行 id，免去回查 10 万行。
                    last_doc_id = conn.execute(
                        "SELECT last_insert_rowid()"
                    ).fetchone()[0]
                    first_doc_id = last_doc_id - n + 1

                    # 分块取出所有受影响 _id 的提交前状态（快照在本事务内）
                    states: dict[str, sqlite3.Row] = {}
                    for start in range(0, n, _IN_CHUNK):
                        chunk_ids = meta.ids[start : start + _IN_CHUNK]
                        placeholders = ",".join("?" * len(chunk_ids))
                        for r in conn.execute(
                            f"SELECT doc_id, rev, hidden, deleted, document_id"
                            f" FROM current WHERE doc_id IN ({placeholders})",
                            chunk_ids,
                        ):
                            states[r["doc_id"]] = r

                    now = _now()

                    def _undo_params() -> Iterator[tuple]:
                        for i in range(n):
                            doc_id = meta.ids[i]
                            row = states.get(doc_id)
                            if row is None:
                                old_status, old_doc, old_rev = "absent", None, None
                            else:
                                old_status = (
                                    "tombstone" if row["hidden"] else "visible"
                                )
                                old_doc = row["document_id"]
                                old_rev = row["rev"]
                            yield (batch_id, doc_id, old_status, old_doc, old_rev)

                    def _upsert_params() -> Iterator[tuple]:
                        # 归并判定与原逐行逻辑完全一致；直接更新统计计数器，
                        # 由 executemany 耗尽生成器后统计即定稿。
                        for i in range(n):
                            doc_id = meta.ids[i]
                            rev = meta.revs[i]
                            deleted_code = meta.deleted_codes[i]
                            row = states.get(doc_id)
                            document_id = first_doc_id + i
                            incoming_deleted = deleted_code == 1
                            deleted_value = 1 if deleted_code == 1 else 0
                            hidden_flag = 1 if incoming_deleted else 0

                            if row is None:
                                stats.accepted += 1
                                yield (
                                    doc_id, rev, deleted_value,
                                    hidden_flag, document_id, batch_id, now,
                                )
                            elif row["hidden"]:
                                # 已有墓碑：rev 不高于墓碑的写入一律拦截（防复活）
                                if rev > row["rev"]:
                                    stats.accepted += 1
                                    yield (
                                        doc_id, rev, deleted_value,
                                        hidden_flag, document_id, batch_id, now,
                                    )
                                else:
                                    stats.revived_blocked += 1
                            else:
                                # 既有可见记录：rev 更高才替换，否则陈旧
                                if rev > row["rev"]:
                                    stats.accepted += 1
                                    yield (
                                        doc_id, rev, deleted_value,
                                        hidden_flag, document_id, batch_id, now,
                                    )
                                else:
                                    stats.stale += 1

                    conn.executemany(
                        "INSERT OR IGNORE INTO undo_log(batch_id, doc_id, old_status,"
                        " old_document_id, old_rev) VALUES (?, ?, ?, ?, ?)",
                        _undo_params(),
                    )
                    conn.executemany(
                        "INSERT INTO current(doc_id, rev, deleted, hidden, document_id,"
                        " batch_id, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
                        " ON CONFLICT(doc_id) DO UPDATE SET rev=excluded.rev,"
                        " deleted=excluded.deleted, hidden=excluded.hidden,"
                        " document_id=excluded.document_id,"
                        " batch_id=excluded.batch_id, updated_at=excluded.updated_at",
                        _upsert_params(),
                    )

                    conn.execute(
                        "UPDATE batches SET accepted_count=?, stale_count=?,"
                        " revived_blocked_count=? WHERE id=?",
                        (stats.accepted, stats.stale, stats.revived_blocked, batch_id),
                    )

                    # 关键顺序：文件先 rename 到最终路径，事务随后提交。
                    # 其他连接在提交前看不到本批元数据；提交后读到的任何
                    # 已提交行都对应已存在的批次文件，杜绝缺文件/半提交读。
                    final_path = self._batch_path(batch_id)
                    os.replace(tmp_path, final_path)

                # 事务已提交：批次按完成提交顺序获得递增 id，即入栈顺序
                return self.get_batch(batch_id), stats
            except Exception:
                # with conn 已回滚；清理可能已改名的文件与临时文件
                _silent_remove(final_path)
                _silent_remove(tmp_path)
                raise

    # ------------------------------------------------------------------
    # 撤回最近批次（LIFO，精确还原三态）
    # ------------------------------------------------------------------
    def withdraw_latest(self) -> BatchInfo:
        with self._write_lock:
            with self._read_conn() as conn:
                row = conn.execute(
                    "SELECT id FROM batches WHERE status='active' ORDER BY id DESC LIMIT 1"
                ).fetchone()
            if row is None:
                raise LookupError("没有可撤回的批次")
            return self.withdraw_batch(row["id"])

    def withdraw_batch(self, batch_id: int) -> BatchInfo:
        with self._write_lock:
            with self._read_conn() as conn:
                batch = self._row_to_batch(
                    conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
                )
            if batch is None:
                raise LookupError(f"批次 {batch_id} 不存在")
            if batch.status != "active":
                raise ValueError(f"批次 {batch_id} 已撤回，不能重复撤回")
            with self._read_conn() as conn:
                newest = conn.execute(
                    "SELECT MAX(id) AS m FROM batches WHERE status='active'"
                ).fetchone()["m"]
            if newest != batch_id:
                raise ValueError("仅允许撤回最近一个未撤回批次（LIFO）")

            conn = self._writer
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

            # 事务提交后删除批次原件（与既有“撤回即删文件”契约一致）
            path = self._batch_path(batch_id)
            _silent_remove(path)
            return self.get_batch(batch_id)

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------
    def _batch_path(self, batch_id: int) -> str:
        return os.path.join(self.batches_dir, f"{batch_id:09d}.bson")

    def get_batch(self, batch_id: int) -> BatchInfo | None:
        with self._read_conn() as conn:
            r = conn.execute("SELECT * FROM batches WHERE id=?", (batch_id,)).fetchone()
            return self._row_to_batch(r) if r else None

    def list_batches(self, limit: int = 100) -> list[BatchInfo]:
        with self._read_conn() as conn:
            rows = conn.execute(
                "SELECT * FROM batches ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._row_to_batch(r) for r in rows]

    @staticmethod
    def _row_to_batch(r: sqlite3.Row | None) -> BatchInfo | None:
        if r is None:
            return None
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
        with self._read_conn() as c:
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
        with self._read_conn() as conn:
            rows = conn.execute(
                f"SELECT * FROM current {where} ORDER BY doc_id LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
            total = conn.execute(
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

    def _current_frame_row(self, conn: sqlite3.Connection, doc_id: str) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT c.*, d.byte_offset, d.byte_length FROM current c"
            " JOIN documents d ON d.id = c.document_id WHERE c.doc_id=?",
            (doc_id,),
        ).fetchone()

    def _read_row_frame(self, row: sqlite3.Row) -> tuple[bytes, dict] | None:
        path = self._batch_path(row["batch_id"])
        try:
            with open(path, "rb") as f:
                f.seek(row["byte_offset"])
                frame = f.read(row["byte_length"])
        except FileNotFoundError:
            # 极端竞争：该行指向的批次恰被撤回并删除文件。
            return None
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

    def get_record_frame(self, doc_id: str) -> tuple[bytes, dict]:
        """取某 _id 当前文档的原始 BSON 帧及其定位信息。

        若读取瞬间命中“批次撤回删文件”的竞争，则按最新视图重查一次，
        改读撤回后还原到的原记录/墓碑文件，绝不向调用方抛缺文件错误。
        """
        with self._read_conn() as conn:
            row = self._current_frame_row(conn, doc_id)
            if row is None:
                raise KeyError(doc_id)
            result = self._read_row_frame(row)
            if result is not None:
                return result
            # 竞争兜底：在同一新连接上重查当前视图
            row = self._current_frame_row(conn, doc_id)
            if row is None:
                raise KeyError(doc_id)
            result = self._read_row_frame(row)
            if result is None:
                raise IOError("批次文件缺失且视图已切换，请重试")
            return result

    # ------------------------------------------------------------------
    # 流式导出：逐条产出（可选剪枝），内存不随记录数增长
    # ------------------------------------------------------------------
    def export_frames(
        self,
        exclude_paths: set[str] | None = None,
        include_hidden: bool = False,
    ) -> Iterator[bytes]:
        """生成器：逐条产出当前视图文档的（可能已剪枝的）BSON 帧字节。"""
        where = "" if include_hidden else "WHERE hidden=0"
        conn = self._connect()
        handles: dict[int, BinaryIO] = {}
        try:
            cursor = conn.execute(
                f"SELECT c.doc_id, d.byte_offset, d.byte_length, c.batch_id"
                f" FROM current c JOIN documents d ON d.id=c.document_id"
                f" {where} ORDER BY c.doc_id"
            )
            for r in cursor:
                bid = r["batch_id"]
                f = handles.get(bid)
                if f is None:
                    f = open(self._batch_path(bid), "rb")
                    handles[bid] = f
                f.seek(r["byte_offset"])
                frame = f.read(r["byte_length"])
                if len(frame) != r["byte_length"]:
                    raise IOError("批次文件不完整或已损坏")
                if exclude_paths:
                    frame = bson.prune_document(frame, exclude_paths)
                yield frame
        finally:
            for f in handles.values():
                f.close()
            conn.close()

    def batch_file_path(self, batch_id: int) -> str | None:
        p = self._batch_path(batch_id)
        return p if os.path.exists(p) else None
