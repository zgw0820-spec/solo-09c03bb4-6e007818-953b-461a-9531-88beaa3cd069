"""并发与提交栈顺序测试。

覆盖任务中的并发约束：

* 慢上传（读流被闸门卡住）与校验在途时，不阻塞并发上传、撤回、
  统计、记录分页与原件查询；
* 并发上传按“完成提交先后”入栈（批次 id 在提交段分配），
  撤回最近批次按 LIFO 把每个受影响 _id 还原为提交前的
  原记录 / 原墓碑 / 未出现三态；
* 真实 HTTP 慢请求（只发半个 body）期间，其他连接的 API 秒回；
* 提交与并发读交叠时不出现缺文件 / 半提交错误。
"""

import io
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402
from app.server import make_handler  # noqa: E402
from app.store import Store  # noqa: E402


def doc(doc_id: str, rev: int, payload: str = "x") -> bytes:
    return bson.encode_document(
        [
            ("_id", doc_id),
            ("rev", bson.Int64(rev)),
            ("payload", payload * 8),
        ]
    )


class GateStream:
    """首次 read 时置位 started 并阻塞在 gate 上，之后按小块吐数据。"""

    def __init__(self, payload: bytes, gate: threading.Event, started: threading.Event):
        self._buf = payload
        self._gate = gate
        self._started = started
        self._first = True

    def read(self, n: int = -1) -> bytes:
        if self._first:
            self._first = False
            self._started.set()
            if not self._gate.wait(timeout=20):
                raise RuntimeError("闸门等待超时")
        size = 4096 if n is None or n < 0 else min(n, 4096)
        out, self._buf = self._buf[:size], self._buf[size:]
        return out


class ConcurrencyStoreTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="bench-conc-")
        self.store = Store(self.root)
        # 一个早已提交的前置批次（含 pre 记录）
        self.store.ingest_stream(io.BytesIO(doc("pre", 10, "old")), "pre.bson")

    def tearDown(self):
        self.store.close()
        shutil.rmtree(self.root, ignore_errors=True)

    def test_slow_upload_does_not_block_and_stack_follows_commit_order(self):
        gate = threading.Event()
        started = threading.Event()
        slow_payload = doc("slow-a", 1) + doc("slow-b", 2)
        slow_result: dict = {}

        def slow_worker():
            try:
                info, _stats = self.store.ingest_stream(
                    GateStream(slow_payload, gate, started), "slow.bson"
                )
                slow_result["id"] = info.id
            except Exception as exc:  # noqa: BLE001
                slow_result["error"] = exc

        slow_thread = threading.Thread(target=slow_worker, daemon=True)
        slow_thread.start()
        self.assertTrue(started.wait(5), "慢上传未进入读取阶段")
        time.sleep(0.2)  # 确保线程已阻塞在闸门上

        # 慢传在途：撤回当前最近批次（pre #1）必须立即完成，不被慢传堵住
        t0 = time.perf_counter()
        withdrawn_pre = self.store.withdraw_latest()
        self.assertLess(time.perf_counter() - t0, 5)
        self.assertEqual(withdrawn_pre.id, 1)
        with self.assertRaises(KeyError):
            self.store.get_record_frame("pre")

        # 慢传仍在途：统计 / 分页 / 原件查询全部即时可用
        t0 = time.perf_counter()
        stats = self.store.stats()
        self.assertLess(time.perf_counter() - t0, 5)
        self.assertEqual(stats["current_total"], 0)  # pre 已撤回，慢批未提交
        t0 = time.perf_counter()
        page = self.store.list_records(limit=10)
        self.assertLess(time.perf_counter() - t0, 5)
        self.assertEqual(page["total"], 0)

        # 快速批次 B 先完成提交 -> 得到 id 2（提交先后决定栈序）
        t0 = time.perf_counter()
        fast_info, fast_stats = self.store.ingest_stream(
            io.BytesIO(doc("fast-b", 1)), "fast.bson"
        )
        self.assertLess(time.perf_counter() - t0, 5)
        self.assertEqual(fast_info.id, 2)
        self.assertEqual(fast_stats.accepted, 1)

        # 此时批次栈顶是 B（完成提交在先）
        batches = self.store.list_batches()
        self.assertEqual(batches[0].id, 2)
        self.assertEqual(batches[0].filename, "fast.bson")

        # 放行慢批次 A，它后完成提交 -> id 3，成为新栈顶
        gate.set()
        slow_thread.join(timeout=10)
        self.assertFalse(slow_thread.is_alive())
        self.assertNotIn("error", slow_result, slow_result.get("error"))
        self.assertEqual(slow_result["id"], 3)

        batches = self.store.list_batches()
        self.assertEqual([b.id for b in batches], [3, 2, 1])
        self.assertEqual(batches[0].filename, "slow.bson")

        # 撤回最近批次 #3（慢 A）：slow-a/slow-b 均为全新 _id -> 还原 absent
        w3 = self.store.withdraw_latest()
        self.assertEqual(w3.id, 3)
        ids = {
            item["doc_id"]
            for item in self.store.list_records(limit=100, include_hidden=True)["items"]
        }
        self.assertNotIn("slow-a", ids)
        self.assertNotIn("slow-b", ids)
        self.assertIn("fast-b", ids)  # B 仍在

        # 再撤回 #2（快 B）：fast-b 还原 absent；#1 pre 此前已撤回
        w2 = self.store.withdraw_latest()
        self.assertEqual(w2.id, 2)
        ids = {
            item["doc_id"]
            for item in self.store.list_records(limit=100, include_hidden=True)["items"]
        }
        self.assertEqual(ids, set())

        # 全部批次文件随撤回删除，tmp 无残留
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])
        self.assertEqual(os.listdir(os.path.join(self.root, "batches")), [])

    def test_reads_during_concurrent_commits_never_missing_file(self):
        # 预置 20 篇稳定记录（单批次文件，不撤回）
        for i in range(20):
            self.store.ingest_stream(
                io.BytesIO(doc(f"stable-{i:02d}", i + 1)), f"stable-{i}.bson"
            )
        errors: list[Exception] = []
        stop = threading.Event()

        def reader():
            try:
                while not stop.is_set():
                    self.store.stats()
                    page = self.store.list_records(limit=500)
                    for item in page["items"][:60]:
                        frame, _meta = self.store.get_record_frame(item["doc_id"])
                        bson.scan_frame(frame)  # 读出的帧必须完整合法
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        def writer(worker: int):
            try:
                for i in range(25):
                    self.store.ingest_stream(
                        io.BytesIO(doc(f"w{worker}-{i:03d}", i + 1)),
                        f"w{worker}-{i}.bson",
                    )
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        readers = [threading.Thread(target=reader, daemon=True) for _ in range(4)]
        writers = [threading.Thread(target=writer, args=(w,), daemon=True) for w in range(4)]
        for t in readers:
            t.start()
        for t in writers:
            t.start()
        for t in writers:
            t.join(timeout=60)
        time.sleep(0.5)  # 让读者再扫几轮交叠窗口
        stop.set()
        for t in readers:
            t.join(timeout=10)

        self.assertEqual(errors, [])
        stats = self.store.stats()
        # setUp 的 pre 1 篇 + 20 稳定 + 4*25=100 并发，全部 _id 唯一
        self.assertEqual(stats["current_total"], 121)
        self.assertEqual(stats["active_batches"], 121)
        files = os.listdir(os.path.join(self.root, "batches"))
        self.assertEqual(len(files), 121)
        self.assertEqual(os.listdir(os.path.join(self.root, "tmp")), [])


class HttpSlowUploadTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="bench-conc-http-")
        self.store = Store(self.root)
        self.store.ingest_stream(io.BytesIO(doc("existing", 1, "pre-existing")), "pre.bson")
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

    def _get(self, path: str, timeout: int = 8):
        t0 = time.perf_counter()
        with urllib.request.urlopen(self.base + path, timeout=timeout) as r:
            body = r.read()
        return r.status, body, time.perf_counter() - t0

    def test_half_sent_slow_upload_keeps_api_responsive(self):
        payload = doc("slow-http", 1, "A" * 4096) + doc("slow-http-2", 2, "B" * 4096)
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=10)
        headers = (
            "POST /api/batches?filename=slow-http.bson HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{self.port}\r\n"
            "Content-Type: application/octet-stream\r\n"
            f"Content-Length: {len(payload)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("ascii")
        half = len(payload) // 2
        sock.sendall(headers + payload[:half])
        time.sleep(0.6)  # 服务端线程应阻塞在读取剩余 body

        # 并发请求必须秒回（慢传不占住服务）
        for path in (
            "/api/health",
            "/api/stats",
            "/api/batches",
            "/api/records?limit=10",
            "/api/records/raw?doc_id=existing",
            "/api/samples",
        ):
            status, body, elapsed = self._get(path)
            self.assertEqual(status, 200, path)
            self.assertLess(elapsed, 5, f"{path} 被慢传阻塞 {elapsed:.2f}s")
            self.assertTrue(body)

        # 慢传在途时撤回最近批次（pre #1）也应成功
        req = urllib.request.Request(
            self.base + "/api/batches/withdraw",
            data=b"{}",
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=8) as r:
            withdrawn = json.loads(r.read())
        self.assertEqual(withdrawn["batch"]["id"], 1)

        # 补发剩余 body，读取上传响应
        sock.sendall(payload[half:])
        sock.settimeout(15)
        response = b""
        try:
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                response += chunk
        except socket.timeout:
            pass
        sock.close()

        status_line = response.split(b"\r\n", 1)[0]
        self.assertIn(b"201", status_line, response[:200])
        body = response.partition(b"\r\n\r\n")[2]
        result = json.loads(body)
        self.assertTrue(result["accepted"])
        self.assertEqual(result["stats"]["total"], 2)
        # 后完成的慢批拿到 id 2（pre #1 已撤回但行保留）
        self.assertEqual(result["batch"]["id"], 2)

        # 提交完成后原件查询立即可读、不报缺文件
        status, raw, elapsed = self._get("/api/records/raw?doc_id=slow-http")
        self.assertEqual(status, 200)
        self.assertLess(elapsed, 5)
        parsed = bson.scan_frame(raw)
        self.assertEqual(parsed.doc_id, "slow-http")
        status, exported, _ = self._get("/api/export?include_hidden=0")
        self.assertEqual(status, 200)
        frames = list(bson.FrameReader(io.BytesIO(exported)).frames())
        self.assertEqual({bson.scan_frame(f.data).doc_id for f in frames},
                         {"slow-http", "slow-http-2"})


if __name__ == "__main__":
    unittest.main(verbosity=2)
