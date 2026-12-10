"""规模样本与边界指标测试：

* 样本栏新增 10 万篇小文档批次、30 万元素/100 层合法大文档，
  以及尾部内层越界 / 截断 / 非法类型三个大畸形样本；
* 大文档无关点分路径单篇剪枝 < 0.5s，未改项保原字节/顺序，
  剪枝结果合入空库与视图一致；
* 规模流处理的 tracemalloc 峰值额外内存 < 32 MiB；
* 大畸形流整批拒收：文档号 + 字节偏移 + 原因，现库不变、无临时文件。
"""

import io
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import tracemalloc
import unittest
import urllib.error
import urllib.request
from functools import lru_cache
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402
from app import samples  # noqa: E402
from app.server import make_handler  # noqa: E402
from app.store import IngestRejected, Store  # noqa: E402

SCALE_MEM_LIMIT = 32 * 1024 * 1024
PRUNE_TIME_LIMIT = 0.5

NEW_KEYS = [
    "batch_100k",
    "big_300k",
    "big_300k_tail_oob",
    "big_300k_truncated",
    "big_300k_bad_type",
]
MALFORMED_BIG_KEYS = [
    "big_300k_tail_oob",
    "big_300k_truncated",
    "big_300k_bad_type",
]


@lru_cache(maxsize=None)
def sample(key: str) -> bytes:
    """测试内缓存不可变样本字节，避免每个用例重复构造规模样本。"""
    return samples.generate_sample(key)


class ChunkedSlowStream:
    """按小块吐出已有字节，模拟慢上传/慢读取。"""

    def __init__(self, data: bytes, chunk: int = 8192):
        self._buf = data
        self._chunk = chunk

    def read(self, n: int = -1) -> bytes:
        size = self._chunk if n is None or n < 0 else min(n, self._chunk)
        out, self._buf = self._buf[:size], self._buf[size:]
        return out


def top_level_element_span(frame: bytes, name: str) -> tuple[int, int] | None:
    """轻量定位顶层某元素的原始字节区间 [start, end)（不建树）。"""
    pos = 4
    cend = len(frame)
    while pos < cend:
        t = frame[pos]
        if t == 0x00:
            return None
        start = pos
        pos += 1
        nul = frame.find(b"\x00", pos, cend)
        seg = frame[pos:nul].decode("utf-8")
        vpos = nul + 1
        vend = bson._value_span_end(frame, t, vpos, cend)
        if seg == name:
            return start, vend
        pos = vend
    return None


class ScaleSampleCatalogTests(unittest.TestCase):
    def test_new_samples_listed(self):
        listing = samples.list_samples()
        keys = {s["key"] for s in listing}
        for key in NEW_KEYS:
            self.assertIn(key, keys, f"样本栏缺少 {key}")
        by_key = {s["key"]: s for s in listing}
        self.assertEqual(by_key["batch_100k"]["kind"], "valid")
        self.assertEqual(by_key["big_300k"]["kind"], "valid")
        for key in MALFORMED_BIG_KEYS:
            self.assertEqual(by_key[key]["kind"], "malformed")
        # 别名可解析（兼容不同命名习惯），但不污染样本栏
        self.assertEqual(samples.resolve_key("scale_100k"), "batch_100k")
        self.assertEqual(samples.resolve_key("big_bad_type"), "big_300k_bad_type")

    def test_batch_100k_shape(self):
        data = sample("batch_100k")
        self.assertGreater(len(data), 5 * 1024 * 1024)
        # 分帧计数（廉价）；逐篇严格扫描由摄取/内存用例覆盖
        frames = list(bson.FrameReader(io.BytesIO(data)).frames())
        self.assertEqual(len(frames), samples.BATCH_100K_COUNT)
        self.assertEqual(frames[0].index, 0)
        self.assertEqual(frames[-1].index, samples.BATCH_100K_COUNT - 1)
        # 分块迭代与整体生成内容一致
        streamed = b"".join(samples.iter_sample("batch_100k"))
        self.assertEqual(streamed, data)

    def test_big_300k_shape_within_16mib(self):
        frame = sample("big_300k")
        self.assertLessEqual(len(frame), bson.MAX_DOC_BYTES)
        self.assertGreater(len(frame), 1024 * 1024)
        scan = bson.scan_frame(frame)
        self.assertEqual(scan.element_count, samples.BIG_ELEMENT_COUNT)
        self.assertEqual(scan.max_depth, samples.BIG_DEPTH)
        self.assertEqual(scan.doc_id, "big-300k-0001")
        self.assertEqual(scan.rev, 1)

    def test_big_malformed_variants_corrupt_tail(self):
        good = sample("big_300k")
        oob = sample("big_300k_tail_oob")
        cut = sample("big_300k_truncated")
        bad_type = sample("big_300k_bad_type")
        self.assertEqual(len(oob), len(good))
        self.assertLess(len(cut), len(good))
        self.assertEqual(len(bad_type), len(good))
        # 三类畸形都必须在文档 0、非负偏移处给出原因
        for blob, fragment in (
            (oob, "越出父边界"),
            (cut, "截断"),
            (bad_type, "非法的元素类型"),
        ):
            try:
                list(bson.FrameReader(io.BytesIO(blob)).frames())
                bson.scan_frame(blob)
                self.fail(f"畸形样本未被拒绝: {fragment}")
            except bson.BSONValidationError as exc:
                self.assertEqual(exc.doc_index, 0)
                self.assertGreaterEqual(exc.offset, 0)
                self.assertIn(fragment, exc.reason)
                # 错误偏移应落在文档尾部 4 KiB 内（截断样本的帧级偏移在 EOF）
                self.assertGreater(exc.offset, len(good) - 4096)


class ScaleStoreTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="bench-scale-")
        self.store = Store(self.root)
        self.big = sample("big_300k")

    def tearDown(self):
        self.store.close()
        shutil.rmtree(self.root, ignore_errors=True)

    def _assert_clean(self, active_batches: int):
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
        files = os.listdir(os.path.join(self.root, "batches"))
        self.assertEqual(len(files), active_batches)

    def test_big_legal_ingest_raw_byte_identical(self):
        info, stats = self.store.ingest_stream(
            ChunkedSlowStream(self.big, 65536), "big_300k.bson"
        )
        self.assertEqual(info.doc_count, 1)
        self.assertEqual(stats.accepted, 1)
        frame, meta = self.store.get_record_frame("big-300k-0001")
        self.assertEqual(frame, self.big)  # 原件字节不变
        self.assertEqual(meta["byte_length"], len(self.big))
        self._assert_clean(1)

    def test_unrelated_path_prune_under_half_second_and_preserves_bytes(self):
        self.store.ingest_stream(io.BytesIO(self.big), "big.bson")
        # 目标路径不命中 30 万元素数组 items 与百层容器 deep
        for path in ({"marker"}, {"meta.code"}, {"marker", "meta.code"}):
            t0 = time.perf_counter()
            out = bson.prune_document(self.big, path)
            elapsed = time.perf_counter() - t0
            self.assertLess(
                elapsed, PRUNE_TIME_LIMIT,
                f"剪枝 {path} 耗时 {elapsed:.3f}s 超过 0.5s",
            )
            scan = bson.scan_frame(out)
            expected_removed = sum(1 for p in path for seg in p.split("."))
            # 每个路径精确剔除一个元素（marker 1 个 / meta.code 1 个）
            self.assertEqual(
                scan.element_count,
                samples.BIG_ELEMENT_COUNT - len(path),
            )

        # 未命中的巨型数组与百层链原始字节必须逐字节保留在导出帧中
        out = bson.prune_document(self.big, {"marker"})
        items_span = top_level_element_span(self.big, "items")
        deep_span = top_level_element_span(self.big, "deep")
        self.assertIsNotNone(items_span)
        self.assertIsNotNone(deep_span)
        self.assertIn(self.big[items_span[0] : items_span[1]], out)
        self.assertIn(self.big[deep_span[0] : deep_span[1]], out)
        # marker 元素整段消失
        self.assertNotIn(b"scale-marker-300k", out)

        # 经 Store 流式导出（含剪枝）同样快且合法
        t0 = time.perf_counter()
        exported = b"".join(self.store.export_frames({"meta.code"}))
        self.assertLess(time.perf_counter() - t0, PRUNE_TIME_LIMIT)
        bson.scan_frame(exported)

        # 剪枝导出合入空库：视图一致、可再次导出且幂等
        root2 = tempfile.mkdtemp(prefix="bench-scale-reimport-")
        try:
            store2 = Store(root2)
            info2, _ = store2.ingest_stream(io.BytesIO(exported), "reimport.bson")
            self.assertEqual(info2.doc_count, 1)
            self.assertEqual(store2.stats()["visible"], 1)
            again = b"".join(store2.export_frames({"meta.code"}))
            self.assertEqual(again, exported)
            store2.close()
        finally:
            shutil.rmtree(root2, ignore_errors=True)

    def test_prune_path_into_giant_array_still_correct(self):
        out = bson.prune_document(self.big, {"items.12345"})
        scan = bson.scan_frame(out)  # 重算长度后整体严格合法
        self.assertEqual(scan.element_count, samples.BIG_ELEMENT_COUNT - 1)
        # 数组被删一个下标后重新连续编号：再删 items.0 应仍合法
        out2 = bson.prune_document(out, {"items.0"})
        bson.scan_frame(out2)

    def test_bounded_tree_view_for_huge_doc(self):
        t0 = time.perf_counter()
        tree = bson.view_document_bounded(self.big)
        self.assertLess(time.perf_counter() - t0, 2.0)
        by_name = {n["name"]: n for n in tree}
        self.assertEqual(by_name["_id"]["value"], "big-300k-0001")
        items = by_name["items"]
        self.assertEqual(items["type"], "array")
        self.assertTrue(items["truncated"])
        self.assertEqual(items["child_total"], 299_892)
        self.assertEqual(len(items["value"]), bson.TREE_VIEW_CAP)
        self.assertEqual(items["value"][0], {"name": "0", "type": "int32", "value": 0})
        # 百层链完整展开到叶子
        node = by_name["deep"]
        depth = 1
        while node["value"] and node["value"][0]["type"] == "document":
            node = node["value"][0]
            depth += 1
        self.assertEqual(depth, samples.BIG_DEPTH)
        self.assertEqual(node["value"][0]["name"], "l100")
        self.assertEqual(node["value"][0]["value"], "7")
        # 视图可 JSON 序列化且体积有界
        self.assertLess(len(json.dumps(tree, ensure_ascii=False)), 200_000)

    def test_big_malformed_streams_rejected_atomically(self):
        # 先合法合入一篇，验证拒收后现库不变
        self.store.ingest_stream(io.BytesIO(self.big), "legal.bson")
        for key in MALFORMED_BIG_KEYS:
            blob = sample(key)
            with self.subTest(key=key):
                with self.assertRaises(IngestRejected) as ctx:
                    self.store.ingest_stream(
                        ChunkedSlowStream(blob, 4096), key + ".bson"
                    )
                errors = ctx.exception.errors
                self.assertTrue(errors)
                err = errors[0]
                self.assertEqual(err["doc_index"], 0)
                self.assertGreaterEqual(err["offset"], 0)
                self.assertTrue(err["reason"])
                # 现库仍是只有合法那一篇
                stats = self.store.stats()
                self.assertEqual(stats["current_total"], 1)
                self.assertEqual(stats["active_batches"], 1)
                # 不留临时文件、不产生孤儿批次文件
                self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
                self.assertEqual(
                    sorted(os.listdir(os.path.join(self.root, "batches"))),
                    ["000000001.bson"],
                )

    def test_scale_streams_extra_memory_under_32mib(self):
        # 样本字节在开始计时/追踪前生成（与仓库既有内存测试同一口径）
        streams = {
            "batch_100k": sample("batch_100k"),
            "big_300k": self.big,
            **{k: sample(k) for k in MALFORMED_BIG_KEYS},
        }
        for key, blob in streams.items():
            root = tempfile.mkdtemp(prefix="bench-mem-scale-")
            try:
                store = Store(root)
                tracemalloc.start()
                try:
                    baseline = tracemalloc.take_snapshot()
                    try:
                        if key == "batch_100k":
                            store.ingest_stream(
                                ChunkedSlowStream(blob, 8192), key + ".bson"
                            )
                        elif key == "big_300k":
                            store.ingest_stream(io.BytesIO(blob), key + ".bson")
                        else:
                            with self.assertRaises(IngestRejected):
                                store.ingest_stream(
                                    io.BytesIO(blob), key + ".bson"
                                )
                    finally:
                        snapshot = tracemalloc.take_snapshot()
                        _cur, peak = tracemalloc.get_traced_memory()
                    diff = snapshot.compare_to(baseline, "lineno")
                    growth = sum(s.size_diff for s in diff if s.size_diff > 0)
                finally:
                    tracemalloc.stop()
                self.assertLess(
                    peak,
                    SCALE_MEM_LIMIT,
                    f"{key} tracemalloc 峰值额外内存 {peak/1048576:.1f} MiB ≥ 32 MiB",
                )
                # 处理结束后保留的净增量同样有界
                self.assertLess(growth, SCALE_MEM_LIMIT)
                self.assertEqual(os.listdir(os.path.join(root, "tmp")), [])
                store.close()
            finally:
                shutil.rmtree(root, ignore_errors=True)

    def test_batch_100k_ingest_functional(self):
        data = sample("batch_100k")
        t0 = time.perf_counter()
        info, stats = self.store.ingest_stream(
            ChunkedSlowStream(data, 4096), "batch_100k.bson"
        )
        elapsed = time.perf_counter() - t0
        self.assertEqual(info.doc_count, 100_000)
        self.assertEqual(stats.accepted, 100_000)
        self.assertLess(elapsed, 60, f"10 万篇摄取耗时 {elapsed:.1f}s")
        stats = self.store.stats()
        self.assertEqual(stats["current_total"], 100_000)
        self.assertEqual(stats["visible"], 100_000)
        # 分页与尾篇原件查询
        page = self.store.list_records(limit=50, offset=99_950)
        self.assertEqual(page["total"], 100_000)
        self.assertEqual(len(page["items"]), 50)
        last_id = f"b100k-{99_999:07d}"
        frame, meta = self.store.get_record_frame(last_id)
        scan = bson.scan_frame(frame)
        self.assertEqual(scan.doc_id, last_id)
        self.assertEqual(scan.rev, 100_000)
        self.assertEqual(meta["byte_length"], len(frame))
        # 全量导出帧数一致
        count = sum(1 for _ in self.store.export_frames())
        self.assertEqual(count, 100_000)
        self._assert_clean(1)


class ScaleHttpTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="bench-scale-http-")
        self.store = Store(self.root)
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.store))
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base = f"http://127.0.0.1:{self.port}"

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.store.close()
        self.thread.join(timeout=5)
        shutil.rmtree(self.root, ignore_errors=True)

    def _get(self, path, timeout=30):
        with urllib.request.urlopen(self.base + path, timeout=timeout) as r:
            return r.status, r.read()

    def _post(self, path, body, ctype="application/octet-stream", timeout=60):
        req = urllib.request.Request(
            self.base + path, data=body, method="POST",
            headers={"Content-Type": ctype},
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:  # noqa: F821
            return e.code, e.read()

    def test_scale_samples_via_http_list_download_upload(self):
        status, body = self._get("/api/samples")
        listing = json.loads(body)
        keys = {s["key"] for s in listing}
        for key in NEW_KEYS:
            self.assertIn(key, keys)

        # 大样本走 chunked 下载，内容与生成器一致
        status, blob = self._get("/api/samples/download?key=big_300k")
        self.assertEqual(status, 200)
        self.assertEqual(blob, sample("big_300k"))

        # 10 万批次通过 HTTP 上传（body 约 7 MiB）
        data = sample("batch_100k")
        status, body = self._post(
            "/api/batches?filename=batch_100k.bson", data, timeout=120
        )
        self.assertEqual(status, 201, body[:300])
        d = json.loads(body)
        self.assertEqual(d["stats"]["total"], 100_000)

        # 三个大畸形样本经 HTTP 均 422 且带结构化错误
        for key in MALFORMED_BIG_KEYS:
            blob = sample(key)
            status, body = self._post(
                f"/api/batches?filename={key}.bson", blob, timeout=60
            )
            self.assertEqual(status, 422, f"{key}: {body[:300]}")
            d = json.loads(body)
            self.assertTrue(d["rejected"])
            err = d["errors"][0]
            self.assertEqual(err["doc_index"], 0)
            self.assertGreaterEqual(err["offset"], 0)
            self.assertTrue(err["reason"])

        status, raw = self._get("/api/stats")
        stats = json.loads(raw)
        self.assertEqual(stats["current_total"], 100_000)
        self.assertEqual(stats["active_batches"], 1)
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])

    def test_huge_doc_tree_endpoint_is_bounded_and_fast(self):
        blob = sample("big_300k")
        status, body = self._post("/api/batches?filename=big.bson", blob, timeout=60)
        self.assertEqual(status, 201, body[:300])
        t0 = time.perf_counter()
        status, raw = self._get(
            "/api/records/raw?view=tree&doc_id=big-300k-0001", timeout=30
        )
        elapsed = time.perf_counter() - t0
        self.assertEqual(status, 200)
        self.assertLess(elapsed, 5.0, f"大树视图耗时 {elapsed:.2f}s")
        d = json.loads(raw)
        self.assertTrue(d["tree_capped"])
        items = next(n for n in d["tree"] if n["name"] == "items")
        self.assertTrue(items["truncated"])
        self.assertEqual(items["child_total"], 299_892)
        self.assertEqual(len(items["value"]), bson.TREE_VIEW_CAP)
        # 原始 BSON 下载路径不受树视图影响
        status, frame = self._get("/api/records/raw?doc_id=big-300k-0001")
        self.assertEqual(status, 200)
        self.assertEqual(frame, blob)


if __name__ == "__main__":
    unittest.main(verbosity=2)
