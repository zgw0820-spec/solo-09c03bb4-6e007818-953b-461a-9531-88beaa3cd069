"""归并规则、墓碑、陈旧、撤回三态还原与整批拒收测试。"""

import io
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402
from app.store import IngestRejected, Store  # noqa: E402


def doc(doc_id: str, rev: int, deleted=None, **extra) -> bytes:
    items = [("_id", doc_id), ("rev", bson.Int64(rev))]
    if deleted is not None:
        items.append(("deleted", deleted))
    for k, v in extra.items():
        items.append((k, v))
    return bson.encode_document(items)


class StoreTestBase(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="bench-test-")
        self.store = Store(self.root)

    def tearDown(self):
        self.store.close()
        shutil.rmtree(self.root, ignore_errors=True)

    def ingest(self, *frames: bytes, name: str = "batch.bson"):
        return self.store.ingest_stream(io.BytesIO(b"".join(frames)), name)


class MergeTests(StoreTestBase):
    def test_first_batch_accepted(self):
        info, stats = self.ingest(doc("a", 1), doc("b", 2))
        self.assertEqual(info.doc_count, 2)
        self.assertEqual(stats.accepted, 2)
        s = self.store.stats()
        self.assertEqual(s["current_total"], 2)
        self.assertEqual(s["visible"], 2)

    def test_higher_rev_replaces_lower_is_stale(self):
        self.ingest(doc("a", 10, v="old"))
        _, stats_low = self.ingest(doc("a", 5, v="stale"))
        self.assertEqual(stats_low.stale, 1)
        self.assertEqual(stats_low.accepted, 0)
        _, stats_high = self.ingest(doc("a", 20, v="new"))
        self.assertEqual(stats_high.accepted, 1)
        frame, meta = self.store.get_record_frame("a")
        self.assertEqual(meta["rev"], 20)

    def test_equal_rev_keeps_existing(self):
        self.ingest(doc("a", 10, v="first"))
        _, stats = self.ingest(doc("a", 10, v="second"))
        self.assertEqual(stats.stale, 1)
        _, meta = self.store.get_record_frame("a")
        self.assertEqual(meta["batch_id"], 1)

    def test_tombstone_hides_and_blocks_revival(self):
        self.ingest(doc("a", 10, v="alive"))
        _, stats_tomb = self.ingest(doc("a", 15, deleted=True))
        self.assertEqual(stats_tomb.accepted, 1)
        s = self.store.stats()
        self.assertEqual(s["hidden_tombstones"], 1)
        self.assertEqual(s["visible"], 0)

        # 更低 rev 复活被拦截
        _, stats_revive = self.ingest(doc("a", 12, v="revive"))
        self.assertEqual(stats_revive.revived_blocked, 1)
        self.assertEqual(stats_revive.accepted, 0)
        _, meta = self.store.get_record_frame("a")
        self.assertTrue(meta["hidden"])

        # 更高 rev 的新墓碑/文档可覆盖
        _, stats_higher = self.ingest(doc("a", 20, v="back"))
        self.assertEqual(stats_higher.accepted, 1)
        _, meta2 = self.store.get_record_frame("a")
        self.assertFalse(meta2["hidden"])
        self.assertEqual(meta2["rev"], 20)

    def test_duplicate_id_in_same_batch_rejected(self):
        data = doc("dup", 1) + doc("dup", 2)
        with self.assertRaises(IngestRejected) as ctx:
            self.store.ingest_stream(io.BytesIO(data), "dup.bson")
        self.assertTrue(any("重复" in e["reason"] for e in ctx.exception.errors))
        self.assertEqual(self.store.stats()["current_total"], 0)
        # 临时文件已清理
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])

    def test_malformed_batch_rejected_and_db_unchanged(self):
        self.ingest(doc("keep", 1))
        good = doc("ok", 2)
        bad = bytearray(doc("bad", 3))
        bad[5] = 0x11  # 破坏一个类型字节（大概率触发解析错误）
        # 更稳妥：直接构造截断
        cut = doc("cut", 4)[:-4]
        with self.assertRaises(IngestRejected):
            self.store.ingest_stream(io.BytesIO(good + cut), "bad.bson")
        s = self.store.stats()
        self.assertEqual(s["current_total"], 1)  # 只有 keep
        self.assertEqual(s["active_batches"], 1)

    def test_error_payload_contains_doc_index_offset_reason(self):
        cut = doc("a", 1) + doc("b", 2)[:-6]
        with self.assertRaises(IngestRejected) as ctx:
            self.store.ingest_stream(io.BytesIO(cut), "x.bson")
        err = ctx.exception.errors[0]
        self.assertIn("doc_index", err)
        self.assertIn("offset", err)
        self.assertIn("reason", err)

    def test_empty_batch_rejected(self):
        with self.assertRaises(IngestRejected):
            self.store.ingest_stream(io.BytesIO(b""), "empty.bson")

    def test_stale_count_accumulates_across_batches(self):
        self.ingest(doc("a", 10))
        self.ingest(doc("a", 9), doc("b", 100))
        self.ingest(doc("a", 8), doc("b", 50))
        s = self.store.stats()
        self.assertEqual(s["stale_total"], 3)
        self.assertEqual(s["current_total"], 2)


class WithdrawTests(StoreTestBase):
    def test_withdraw_restores_absent_state(self):
        self.ingest(doc("a", 1), name="b1.bson")
        self.store.withdraw_latest()
        self.assertEqual(self.store.stats()["current_total"], 0)
        self.assertEqual(os.listdir(os.path.join(self.root, "batches")), [])

    def test_withdraw_restores_previous_record(self):
        self.ingest(doc("a", 10, v="old"))
        self.ingest(doc("a", 20, v="new"), doc("b", 1))
        self.store.withdraw_latest()
        _, meta = self.store.get_record_frame("a")
        self.assertEqual(meta["rev"], 10)
        with self.assertRaises(KeyError):
            self.store.get_record_frame("b")

    def test_withdraw_restores_tombstone(self):
        self.ingest(doc("a", 10))
        self.ingest(doc("a", 20, deleted=True))
        # 再用一个更高 rev 可见文档覆盖墓碑
        self.ingest(doc("a", 30, v="visible"))
        self.store.withdraw_latest()
        _, meta = self.store.get_record_frame("a")
        self.assertTrue(meta["hidden"])
        self.assertEqual(meta["rev"], 20)
        # 再撤回，恢复到最初可见记录
        self.store.withdraw_latest()
        _, meta2 = self.store.get_record_frame("a")
        self.assertFalse(meta2["hidden"])
        self.assertEqual(meta2["rev"], 10)

    def test_withdraw_lifo_enforced(self):
        self.ingest(doc("a", 1), name="b1")
        self.ingest(doc("a", 2), name="b2")
        with self.assertRaises(ValueError):
            self.store.withdraw_batch(1)  # 非最近批次
        self.store.withdraw_batch(2)
        # b2 撤回后 b1 成为最近，可撤回
        self.store.withdraw_batch(1)
        self.assertEqual(self.store.stats()["active_batches"], 0)

    def test_double_withdraw_rejected(self):
        self.ingest(doc("a", 1))
        self.store.withdraw_latest()
        with self.assertRaises(LookupError):
            self.store.withdraw_latest()

    def test_ingest_after_withdraw_reuses_counters_correctly(self):
        self.ingest(doc("a", 1))
        self.store.withdraw_latest()
        info, _ = self.ingest(doc("a", 5))
        self.assertEqual(info.id, 2)
        _, meta = self.store.get_record_frame("a")
        self.assertEqual(meta["rev"], 5)


class ExportTests(StoreTestBase):
    def _roundtrip_into_empty_store(self, frames: bytes):
        root2 = tempfile.mkdtemp(prefix="bench-export-")
        try:
            s2 = Store(root2)
            info, _ = s2.ingest_stream(io.BytesIO(frames), "reimport.bson")
            s2.close()
            return info
        finally:
            shutil.rmtree(root2, ignore_errors=True)

    def test_export_reimport_equivalence(self):
        self.ingest(
            doc("a", 10, profile={"city": "BJ", "secret": "x"}, tags=[1, 2, 3]),
            doc("b", 5, deleted=True),
            doc("c", 7, blob=bson.Binary(b"\x00" * 200)),
        )
        out = b"".join(self.store.export_frames())
        info = self._roundtrip_into_empty_store(out)
        self.assertEqual(info.doc_count, 2)  # 墓碑默认不导出
        # 可见集合一致
        s = self.store.stats()
        root2_records = info.doc_count
        self.assertEqual(root2_records, s["visible"])

    def test_export_with_prune_preserves_other_bytes(self):
        original = doc("a", 10, profile={"city": "BJ", "keep": 1}, arr=[9, 8])
        self.ingest(original)
        out = b"".join(self.store.export_frames({"profile.city", "arr.1"}))
        p = bson.parse_document(out)
        self.assertEqual([e.name for e in p.get("profile").value], ["keep"])
        self.assertEqual([e.value for e in p.get("arr").value], [9])
        # 再导入空库仍合法
        self._roundtrip_into_empty_store(out)

    def test_export_include_hidden(self):
        self.ingest(doc("a", 10), doc("b", 5, deleted=True))
        visible = b"".join(self.store.export_frames())
        both = b"".join(self.store.export_frames(include_hidden=True))
        self.assertEqual(len(visible), len(doc("a", 10)))
        self.assertGreater(len(both), len(visible))

    def test_batch_file_offset_frames(self):
        # 多文档批次，按 offset/length 取回的帧必须能独立解析
        self.ingest(doc("a", 1), doc("b", 2), doc("c", 3))
        for doc_id in ("a", "b", "c"):
            frame, meta = self.store.get_record_frame(doc_id)
            bson.parse_document(frame)
            self.assertEqual(meta["byte_length"], len(frame))


if __name__ == "__main__":
    unittest.main(verbosity=2)
