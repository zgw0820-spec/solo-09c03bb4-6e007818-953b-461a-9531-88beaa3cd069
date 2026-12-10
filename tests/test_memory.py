"""内存边界测试：内存不随文档数量或虚报长度增长。"""

import io
import os
import shutil
import sys
import tempfile
import tracemalloc
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402
from app.store import Store  # noqa: E402


def make_doc(i: int) -> bytes:
    return bson.encode_document(
        [
            ("_id", f"id-{i:08d}"),
            ("rev", bson.Int64(i)),
            ("payload", bson.Binary(b"x" * 512, 0)),
            ("meta", {"seq": i, "ok": True, "tags": ["a", "b", None]}),
        ]
    )


class ManyDocsStream:
    """伪装成慢流：每次只吐小块，验证分帧器内部缓冲有界。"""

    def __init__(self, data: bytes, chunk: int = 4096):
        self._buf = data
        self._chunk = chunk

    def read(self, n=-1):
        n = min(n, self._chunk)
        out, self._buf = self._buf[:n], self._buf[n:]
        return out


class MemoryTests(unittest.TestCase):
    def test_frame_memory_independent_of_doc_count(self):
        small = make_doc(0)
        big_stream = ManyDocsStream(small * 400)  # 400 篇，约 400+ KiB
        tracemalloc.start()
        baseline = tracemalloc.take_snapshot()
        count = 0
        for frame in bson.FrameReader(big_stream).frames():
            bson.parse_document(frame.data, frame.index, frame.stream_offset)
            count += 1
        peak = tracemalloc.take_snapshot().compare_to(baseline, "lineno")
        tracemalloc.stop()
        self.assertEqual(count, 400)
        growth = sum(stat.size_diff for stat in peak if stat.size_diff > 0)
        # 单文档约 700 字节；400 篇若全部驻留将远超 200 KiB
        self.assertLess(
            growth,
            200 * 1024,
            f"分帧/解析内存随文档数增长: {growth} 字节",
        )

    def test_huge_spoofed_length_does_not_allocate(self):
        # length 头虚报 1 GiB，实际流里只有少量字节
        spoof = (1 << 30).to_bytes(4, "little") + b"\x00" * 1024
        tracemalloc.start()
        baseline = tracemalloc.take_snapshot()
        with self.assertRaises(bson.BSONValidationError):
            list(bson.FrameReader(io.BytesIO(spoof)).frames())
        peak = tracemalloc.take_snapshot().compare_to(baseline, "lineno")
        tracemalloc.stop()
        growth = sum(stat.size_diff for stat in peak if stat.size_diff > 0)
        self.assertLess(growth, 2 * 1024 * 1024, "虚报长度导致大块内存分配")

    def test_store_ingest_memory_bounded(self):
        root = tempfile.mkdtemp(prefix="bench-mem-")
        try:
            store = Store(root)
            data = b"".join(make_doc(i) for i in range(300))
            tracemalloc.start()
            baseline = tracemalloc.take_snapshot()
            info, _ = store.ingest_stream(ManyDocsStream(data, 8192), "big.bson")
            peak = tracemalloc.take_snapshot().compare_to(baseline, "lineno")
            tracemalloc.stop()
            self.assertEqual(info.doc_count, 300)
            growth = sum(stat.size_diff for stat in peak if stat.size_diff > 0)
            # 300 篇约 300 KiB 原始数据；有界实现的增量应远小于全量
            self.assertLess(growth, len(data), "摄取内存不应随文档数线性增长")
            # 导出同样有界
            tracemalloc.start()
            baseline = tracemalloc.take_snapshot()
            total = 0
            for frame in store.export_frames():
                total += len(frame)
            peak = tracemalloc.take_snapshot().compare_to(baseline, "lineno")
            tracemalloc.stop()
            growth = sum(stat.size_diff for stat in peak if stat.size_diff > 0)
            self.assertEqual(total, len(data))
            self.assertLess(growth, 200 * 1024)
            store.close()
        finally:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
