"""对抗性补充测试：路径注入、请求体限制、并发摄取。"""

import io
import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402
from app.store import Store  # noqa: E402


def doc(i):
    return bson.encode_document([("_id", f"id-{i}"), ("rev", bson.Int64(i))])


class AdversarialTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="bench-adv-")
        self.store = Store(self.root)

    def tearDown(self):
        self.store.close()
        shutil.rmtree(self.root, ignore_errors=True)

    def test_tmp_files_cleaned_after_reject(self):
        cut = doc(1)[:-4]
        from app.store import IngestRejected
        with self.assertRaises(IngestRejected):
            self.store.ingest_stream(io.BytesIO(cut), "x.bson")
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
        # batches 目录不应产生孤儿文件
        self.assertEqual(os.listdir(os.path.join(self.root, "batches")), [])

    def test_concurrent_ingests_remain_consistent(self):
        errors = []

        def worker(base):
            try:
                for i in range(20):
                    self.store.ingest_stream(
                        io.BytesIO(doc(base + i)), f"t-{base}.bson"
                    )
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(b * 1000,)) for b in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        s = self.store.stats()
        self.assertEqual(s["current_total"], 80)
        self.assertEqual(s["visible"], 80)
        # 批次文件数量与活跃批次数一致
        files = os.listdir(os.path.join(self.root, "batches"))
        self.assertEqual(len(files), s["active_batches"])

    def test_garbage_bytes_before_any_doc(self):
        from app.store import IngestRejected
        garbage = b"\xff\xff\xff\xff" + b"\x00" * 32
        with self.assertRaises(IngestRejected):
            self.store.ingest_stream(io.BytesIO(garbage), "g.bson")
        self.assertEqual(self.store.stats()["current_total"], 0)

    def test_all_allowed_types_roundtrip_in_store(self):
        d = bson.encode_document(
            [
                ("_id", "typed"),
                ("rev", bson.Int64(1)),
                ("s", "文字"),
                ("i32", -12345),
                ("i64", bson.Int64(12345678901234)),
                ("bool", True),
                ("null", None),
                ("bin", bson.Binary(b"\x01\x02\x03", 0x04)),
                ("arr", ["x", 1, True, None, bson.Int64(2)]),
                ("doc", {"a": bson.Binary(b"z"), "b": [False]}),
            ]
        )
        info, stats = self.store.ingest_stream(io.BytesIO(d), "typed.bson")
        self.assertEqual(stats.accepted, 1)
        frame, _ = self.store.get_record_frame("typed")
        self.assertEqual(frame, d)  # 原件字节不变
        p = bson.parse_document(frame)
        self.assertEqual(p.get("i64").type_code, bson.TYPE_INT64)
        self.assertEqual(p.get("i32").type_code, bson.TYPE_INT32)

    def test_withdraw_removes_batch_file_but_keeps_others(self):
        self.store.ingest_stream(io.BytesIO(doc(1)), "a.bson")
        self.store.ingest_stream(io.BytesIO(doc(2)), "b.bson")
        before = set(os.listdir(os.path.join(self.root, "batches")))
        self.assertEqual(len(before), 2)
        self.store.withdraw_latest()
        after = set(os.listdir(os.path.join(self.root, "batches")))
        self.assertEqual(len(after), 1)
        self.assertTrue(after.issubset(before))

    def test_zero_length_binary_and_empty_containers(self):
        d = bson.encode_document(
            [
                ("_id", "edge"),
                ("rev", bson.Int64(0)),
                ("empty_bin", bson.Binary(b"", 0)),
                ("empty_arr", []),
                ("empty_doc", {}),
                ("empty_str", ""),
            ]
        )
        info, _ = self.store.ingest_stream(io.BytesIO(d), "edge.bson")
        self.assertEqual(info.doc_count, 1)
        frame, _ = self.store.get_record_frame("edge")
        p = bson.parse_document(frame)
        self.assertEqual(p.get("empty_arr").value, [])
        self.assertEqual(p.get("empty_doc").value, [])
        self.assertEqual(p.get("empty_bin").value["data"], b"")


if __name__ == "__main__":
    unittest.main(verbosity=2)
