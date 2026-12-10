"""冷备归并工作台 HTTP 服务（仅依赖 Python 标准库）。"""

from __future__ import annotations

import json
import os
import re
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from . import bson_codec as bson
from . import samples
from .store import IngestRejected, Store

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

_CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
}


class _LimitedStream:
    """把请求体限制在 Content-Length 范围内的可读流。"""

    def __init__(self, rfile, remaining: int):
        self._rfile = rfile
        self._remaining = remaining

    def read(self, n: int = -1) -> bytes:
        if self._remaining <= 0:
            return b""
        if n is None or n < 0:
            n = self._remaining
        n = min(n, self._remaining)
        chunk = self._rfile.read(n)
        self._remaining -= len(chunk)
        return chunk


def make_handler(store: Store) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "BsonMergeBench/1.0"

        def log_message(self, fmt: str, *args) -> None:  # 安静一点
            pass

        # ---- 工具 ----------------------------------------------------
        def _json(self, obj, status: int = 200) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _error(self, status: int, message: str, **extra) -> None:
            payload = {"error": message}
            payload.update(extra)
            self._json(payload, status)

        def _qs(self) -> dict:
            return parse_qs(urlsplit(self.path).query)

        def _query(self, name: str, default: str = "") -> str:
            return self._qs().get(name, [default])[0]

        # ---- 路由 ----------------------------------------------------
        def do_GET(self) -> None:
            try:
                route = urlsplit(self.path).path
                if route in ("/", "/index.html"):
                    return self._static("index.html")
                if route.startswith("/static/"):
                    return self._static(route[len("/static/") :])
                if route == "/api/health":
                    return self._json({"ok": True})
                if route == "/api/stats":
                    return self._json(store.stats())
                if route == "/api/batches":
                    return self._json(
                        [b.__dict__ for b in store.list_batches(int(self._query("limit", "100")))]
                    )
                if route == "/api/records":
                    limit = min(int(self._query("limit", "50")), 500)
                    offset = max(int(self._query("offset", "0")), 0)
                    include_hidden = self._query("include_hidden", "1") not in ("0", "false")
                    return self._json(store.list_records(limit, offset, include_hidden))
                if route == "/api/records/raw":
                    return self._record_raw()
                if route == "/api/samples":
                    return self._json(samples.list_samples())
                if route == "/api/samples/download":
                    return self._sample_download()
                if route == "/api/samples/oversize":
                    return self._oversize_stream()
                if route == "/api/export":
                    return self._export()
                self._error(HTTPStatus.NOT_FOUND, "路由不存在")
            except (ValueError, KeyError) as exc:
                self._error(HTTPStatus.BAD_REQUEST, f"请求参数错误: {exc}")
            except Exception as exc:  # 服务端兜底：进程不退出
                self._error(HTTPStatus.INTERNAL_SERVER_ERROR, f"内部错误: {exc}")

        def do_POST(self) -> None:
            try:
                route = urlsplit(self.path).path
                if route == "/api/batches":
                    return self._upload()
                if route == "/api/batches/withdraw":
                    return self._withdraw()
                self._error(HTTPStatus.NOT_FOUND, "路由不存在")
            except IngestRejected as exc:
                self._json(
                    {"error": "整批拒收，现库未发生变化", "rejected": True, "errors": exc.errors},
                    HTTPStatus.UNPROCESSABLE_ENTITY,
                )
            except (ValueError, LookupError) as exc:
                self._error(HTTPStatus.BAD_REQUEST, str(exc))
            except Exception as exc:
                self._error(HTTPStatus.INTERNAL_SERVER_ERROR, f"内部错误: {exc}")

        # ---- 静态资源 ------------------------------------------------
        def _static(self, rel: str) -> None:
            rel = rel.lstrip("/")
            if not re.fullmatch(r"[A-Za-z0-9_./-]+", rel) or ".." in rel.split("/"):
                return self._error(HTTPStatus.FORBIDDEN, "非法路径")
            path = os.path.join(STATIC_DIR, rel)
            if not os.path.isfile(path):
                return self._error(HTTPStatus.NOT_FOUND, "资源不存在")
            with open(path, "rb") as f:
                body = f.read()
            ext = os.path.splitext(path)[1]
            self.send_response(200)
            self.send_header("Content-Type", _CONTENT_TYPES.get(ext, "application/octet-stream"))
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        # ---- 上传 ----------------------------------------------------
        def _upload(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0:
                return self._error(HTTPStatus.BAD_REQUEST, "请求体为空")
            filename = self._query("filename", "upload.bson")
            filename = os.path.basename(filename) or "upload.bson"
            stream = _LimitedStream(self.rfile, length)
            info, stats = store.ingest_stream(stream, filename)
            self._json(
                {
                    "accepted": True,
                    "batch": info.__dict__,
                    "stats": stats.__dict__,
                },
                201,
            )

        # ---- 撤回 ----------------------------------------------------
        def _withdraw(self) -> None:
            body = self._read_json()
            batch_id = body.get("batch_id")
            if batch_id is None:
                info = store.withdraw_latest()
            else:
                info = store.withdraw_batch(int(batch_id))
            self._json({"withdrawn": True, "batch": info.__dict__})

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length <= 0 or length > 1_000_000:
                raise ValueError("JSON 请求体缺失或过大")
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        # ---- 记录 ----------------------------------------------------
        def _record_raw(self) -> None:
            doc_id = self._query("doc_id")
            if not doc_id:
                return self._error(HTTPStatus.BAD_REQUEST, "缺少 doc_id")
            try:
                frame, meta = store.get_record_frame(doc_id)
            except KeyError:
                return self._error(HTTPStatus.NOT_FOUND, "记录不存在")
            parsed = bson.parse_document(frame) if len(frame) <= 256 * 1024 else None
            if self._query("view", "") == "tree":
                if parsed is not None:
                    tree = bson.to_viewable(parsed.elements)
                else:
                    # 超大文档：有界树视图，避免全量建树与浏览器渲染 30 万节点
                    tree = bson.view_document_bounded(frame)
                return self._json(
                    {
                        "meta": meta,
                        "tree": tree,
                        "tree_capped": parsed is None,
                    }
                )
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header(
                "Content-Disposition",
                f'attachment; filename="{doc_id}.bson"',
            )
            self.send_header("Content-Length", str(len(frame)))
            self.end_headers()
            self.wfile.write(frame)

        # ---- 样本 ----------------------------------------------------
        def _sample_download(self) -> None:
            key = self._query("key")
            sample = samples.get_sample(key)
            if sample is None:
                return self._error(HTTPStatus.NOT_FOUND, "样本不存在")
            if sample.large:
                # 规模样本按需分块生成 + chunked 输出，服务端不整份缓冲
                self.send_response(200)
                self.send_header("Content-Type", "application/octet-stream")
                self.send_header(
                    "Content-Disposition", f'attachment; filename="{sample.filename}"'
                )
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                try:
                    for chunk in samples.iter_sample(key):
                        self.wfile.write(("%x\r\n" % len(chunk)).encode("ascii"))
                        self.wfile.write(chunk)
                        self.wfile.write(b"\r\n")
                    self.wfile.write(b"0\r\n\r\n")
                except (BrokenPipeError, ConnectionResetError):
                    return
                return
            body = samples.generate_sample(key)
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Disposition", f'attachment; filename="{sample.filename}"')
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _oversize_stream(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for chunk in samples.generate_oversize_chunks():
                self.wfile.write(("%x\r\n" % len(chunk)).encode("ascii"))
                self.wfile.write(chunk)
                self.wfile.write(b"\r\n")
            self.wfile.write(b"0\r\n\r\n")

        # ---- 导出 ----------------------------------------------------
        def _export(self) -> None:
            raw_paths = self._query("exclude", "")
            exclude = {p.strip() for p in raw_paths.split(",") if p.strip()}
            include_hidden = self._query("include_hidden", "0") in ("1", "true")
            try:
                # 提前校验路径，避免写到一半才报错；保留字段规则同 prune_document
                reserved = {"_id", "rev", "deleted"}
                for p in exclude:
                    if not p or p.split(".")[0] in reserved:
                        raise ValueError(
                            f"路径 {p!r} 非法或命中保留字段 (_id/rev/deleted)"
                        )
            except ValueError as exc:
                return self._error(HTTPStatus.BAD_REQUEST, str(exc))

            name = self._query("name", "export.bson")
            name = os.path.basename(name) or "export.bson"
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Disposition", f'attachment; filename="{name}"')
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            try:
                for frame in store.export_frames(exclude or None, include_hidden):
                    self.wfile.write(("%x\r\n" % len(frame)).encode("ascii"))
                    self.wfile.write(frame)
                    self.wfile.write(b"\r\n")
                self.wfile.write(b"0\r\n\r\n")
            except (BrokenPipeError, ConnectionResetError):
                return

    return Handler


def serve(host: str, port: int, data_root: str) -> ThreadingHTTPServer:
    store = Store(data_root)
    httpd = ThreadingHTTPServer((host, port), make_handler(store))
    httpd.daemon_threads = True
    httpd.store = store  # type: ignore[attr-defined]
    return httpd


def main() -> None:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    data_root = os.environ.get("DATA_ROOT", "/data")
    httpd = serve(host, port, data_root)
    print(f"BSON 冷备归并工作台 listening on http://{host}:{port} (data={data_root})")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.store.close()
        httpd.server_close()


if __name__ == "__main__":
    main()
