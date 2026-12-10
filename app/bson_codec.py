"""BSON v1.1 严格校验、流式分帧与保字节剪枝导出。

仅支持规范允许的元素类型：
    0x02 String / 0x03 Document / 0x04 Array / 0x05 Binary
    0x08 Boolean / 0x0A Null / 0x10 Int32 / 0x12 Int64

设计要点
========
* :class:`FrameReader` 按 64 KiB 分块从任意 ``read(n)`` 流上分帧，
  单帧硬上限 :data:`MAX_DOC_BYTES` (16 MiB)，缓冲区不随文档数或
  虚报的 length 字段增长（见 ``tests/test_memory.py``）。
* :func:`parse_document` 在帧内做独立边界检查：任何内层 length 越出
  父边界、截断、类型非法、同层重名键、UTF-8 非法均以
  :class:`BSONValidationError` 拒绝，错误携带文档号与字节偏移。
* 导出剪枝（:func:`prune_document`）保留未触及元素的原始字节、
  类型与文档内顺序，仅重算被改动的外层（文档/数组）长度。
"""

from __future__ import annotations

import base64 as _base64
from dataclasses import dataclass
from typing import BinaryIO, Iterator

# ---- BSON 元素类型 --------------------------------------------------------
TYPE_STRING = 0x02
TYPE_DOCUMENT = 0x03
TYPE_ARRAY = 0x04
TYPE_BINARY = 0x05
TYPE_BOOLEAN = 0x08
TYPE_NULL = 0x0A
TYPE_INT32 = 0x10
TYPE_INT64 = 0x12

ALLOWED_TYPES = frozenset(
    {
        TYPE_STRING,
        TYPE_DOCUMENT,
        TYPE_ARRAY,
        TYPE_BINARY,
        TYPE_BOOLEAN,
        TYPE_NULL,
        TYPE_INT32,
        TYPE_INT64,
    }
)

TYPE_NAMES = {
    TYPE_STRING: "string",
    TYPE_DOCUMENT: "document",
    TYPE_ARRAY: "array",
    TYPE_BINARY: "binary",
    TYPE_BOOLEAN: "boolean",
    TYPE_NULL: "null",
    TYPE_INT32: "int32",
    TYPE_INT64: "int64",
}

#: 单篇文档 16 MiB 硬上限
MAX_DOC_BYTES = 16 * 1024 * 1024

#: 嵌套深度上限，防止恶意深嵌套耗尽解释器栈
MAX_DEPTH = 100

#: 分帧读取块大小
CHUNK_SIZE = 64 * 1024


class BSONValidationError(Exception):
    """BSON 结构非法。

    :param doc_index: 文档号（批次内从 0 起）；流级错误为 -1
    :param offset: 字节偏移（相对源流的绝对偏移）
    """

    def __init__(self, reason: str, doc_index: int = -1, offset: int = -1):
        self.reason = reason
        self.doc_index = doc_index
        self.offset = offset
        if doc_index >= 0:
            message = f"文档 {doc_index} 字节偏移 {offset}: {reason}"
        else:
            message = reason
        super().__init__(message)


# ---------------------------------------------------------------------------
# 解析后的内存表示（供语义校验 / 前端查看；原始字节始终另行保留）
# ---------------------------------------------------------------------------
@dataclass
class Element:
    type_code: int
    name: str
    #: 标量为 Python 值；文档/数组为 list[Element]；binary 为 dict
    value: object
    #: 在所属文档帧中的绝对字节范围 [start, end)
    start: int
    end: int


@dataclass
class ParsedDocument:
    elements: list[Element]
    frame: bytes
    #: 帧在源流中的绝对偏移
    stream_offset: int
    #: 批次内文档号
    doc_index: int

    def get(self, name: str) -> Element | None:
        for el in self.elements:
            if el.name == name:
                return el
        return None


# ---------------------------------------------------------------------------
# 帧内严格解析：所有位置均为相对帧的绝对偏移，子容器共享同一缓冲
# ---------------------------------------------------------------------------
class _Cursor:
    """带边界检查的帧内读取游标，位置始终是相对 ``buf`` 的绝对偏移。"""

    __slots__ = ("buf", "pos", "end", "doc_index", "base_offset")

    def __init__(self, buf: bytes, doc_index: int, base_offset: int, start: int, end: int):
        self.buf = buf
        self.pos = start
        self.end = end
        self.doc_index = doc_index
        self.base_offset = base_offset  # 帧在源流中的偏移

    def _err(self, reason: str, at: int | None = None) -> BSONValidationError:
        return BSONValidationError(
            reason, self.doc_index, self.base_offset + (self.pos if at is None else at)
        )

    def need(self, n: int, what: str) -> None:
        if self.pos + n > self.end:
            raise self._err(
                f"{what}时截断，需要 {n} 字节，容器内仅剩 {self.end - self.pos} 字节"
            )

    def read_byte(self, what: str = "读取字节") -> int:
        self.need(1, what)
        b = self.buf[self.pos]
        self.pos += 1
        return b

    def read_int32(self, what: str = "读取 int32") -> int:
        self.need(4, what)
        v = int.from_bytes(self.buf[self.pos : self.pos + 4], "little", signed=True)
        self.pos += 4
        return v

    def read_int64(self) -> int:
        self.need(8, "读取 int64")
        v = int.from_bytes(self.buf[self.pos : self.pos + 8], "little", signed=True)
        self.pos += 8
        return v

    def read_cstring(self) -> str:
        at = self.pos
        end = self.buf.find(b"\x00", self.pos, self.end)
        if end == -1:
            raise self._err("键名缺少 NUL 终止符（截断）", at)
        raw = self.buf[self.pos : end]
        self.pos = end + 1
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise self._err(f"键名不是合法 UTF-8: {exc.reason}", at) from None

    def sub_cursor(self, sub_start: int, sub_len: int) -> "_Cursor":
        if sub_len < 5:
            raise self._err(f"内层容器长度非法: {sub_len}（最小为 5）", sub_start)
        if sub_start < self.pos or sub_start + sub_len > self.end:
            raise self._err(
                f"内层容器声明长度 {sub_len} 越出父边界"
                f"（父容器结束于偏移 {self.end}）",
                sub_start,
            )
        return _Cursor(self.buf, self.doc_index, self.base_offset, sub_start, sub_start + sub_len)


def _parse_container(cur: _Cursor, depth: int, is_array: bool) -> list[Element]:
    if depth > MAX_DEPTH:
        raise cur._err(f"嵌套深度超过上限 {MAX_DEPTH}")

    len_pos = cur.pos
    declared_len = cur.read_int32("读取容器长度")
    if declared_len < 5:
        raise cur._err(f"容器长度非法: {declared_len}（最小为 5）", len_pos)

    container_start = len_pos
    body_end = container_start + declared_len
    if body_end > cur.end:
        raise cur._err(
            f"容器声明长度 {declared_len} 越出父边界"
            f"（父容器结束于偏移 {cur.end}）",
            len_pos,
        )

    seen_names: set[str] = set()
    elements: list[Element] = []
    array_index = 0

    while True:
        if cur.pos >= body_end:
            raise cur._err("容器缺少 NUL 终止符（截断）")
        type_byte = cur.buf[cur.pos]
        if type_byte == 0x00:
            term_pos = cur.pos
            cur.pos += 1
            if cur.pos != body_end:
                raise cur._err("容器终止符后仍有多余字节，长度与实际内容不一致", term_pos)
            return elements

        elem_start = cur.pos
        cur.pos += 1  # 类型字节
        if type_byte not in ALLOWED_TYPES:
            raise cur._err(
                f"不支持或非法的元素类型 0x{type_byte:02x}（仅允许 BSON v1.1 "
                "string/document/array/binary/boolean/null/int32/int64）",
                elem_start,
            )

        name = cur.read_cstring()
        if is_array:
            expected = str(array_index)
            if name != expected:
                raise cur._err(
                    f"数组键名必须为从 0 起的连续十进制字符串，"
                    f"期望 {expected!r}，实际 {name!r}",
                    elem_start,
                )
            array_index += 1
        if name in seen_names:
            raise cur._err(f"同层重名键 {name!r}", elem_start)
        seen_names.add(name)

        value = _parse_value(cur, type_byte, depth)
        elements.append(
            Element(
                type_code=type_byte,
                name=name,
                value=value,
                start=elem_start,
                end=cur.pos,
            )
        )


def _parse_value(cur: _Cursor, type_byte: int, depth: int) -> object:
    if type_byte == TYPE_STRING:
        length_pos = cur.pos
        byte_len = cur.read_int32("读取字符串长度")
        if byte_len < 1:
            raise cur._err(f"字符串长度非法: {byte_len}（至少含 1 个终止字节）", length_pos)
        cur.need(byte_len, "读取字符串内容")
        start = cur.pos
        raw = cur.buf[start : start + byte_len]
        cur.pos = start + byte_len
        if raw[-1] != 0x00:
            raise cur._err("字符串缺少 NUL 终止符（截断）", start)
        try:
            return raw[:-1].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise cur._err(f"字符串不是合法 UTF-8: {exc.reason}", start) from None

    if type_byte == TYPE_BINARY:
        length_pos = cur.pos
        byte_len = cur.read_int32("读取二进制长度")
        if byte_len < 0:
            raise cur._err(f"二进制长度为负: {byte_len}", length_pos)
        subtype = cur.read_byte("读取二进制子类型")
        cur.need(byte_len, "读取二进制内容")
        data = cur.buf[cur.pos : cur.pos + byte_len]
        cur.pos += byte_len
        return {"subtype": subtype, "data": data}

    if type_byte == TYPE_BOOLEAN:
        at = cur.pos
        b = cur.read_byte("读取布尔值")
        if b not in (0x00, 0x01):
            raise cur._err(f"布尔值必须为 0x00 或 0x01，实际 0x{b:02x}", at)
        return b == 0x01

    if type_byte == TYPE_NULL:
        return None

    if type_byte == TYPE_INT32:
        return cur.read_int32()

    if type_byte == TYPE_INT64:
        return cur.read_int64()

    # document / array：建立同缓冲的子游标
    sub_start = cur.pos
    cur.need(4, "读取内层容器长度")
    sub_len = int.from_bytes(cur.buf[sub_start : sub_start + 4], "little", signed=True)
    sub = cur.sub_cursor(sub_start, sub_len)
    children = _parse_container(sub, depth + 1, type_byte == TYPE_ARRAY)
    cur.pos = sub_start + sub_len
    return children


def parse_document(frame: bytes, doc_index: int = 0, stream_offset: int = 0) -> ParsedDocument:
    """严格解析一帧 BSON 文档，失败抛 :class:`BSONValidationError`。"""
    if len(frame) < 4:
        raise BSONValidationError(
            "帧长度不足 4 字节，无法读取文档长度（截断）", doc_index, stream_offset
        )
    declared = int.from_bytes(frame[:4], "little", signed=True)
    if declared < 5:
        raise BSONValidationError(
            f"顶层文档长度非法: {declared}（最小为 5）", doc_index, stream_offset
        )
    if declared != len(frame):
        raise BSONValidationError(
            f"顶层文档声明长度 {declared} 与实际帧长 {len(frame)} 不一致"
            "（截断或尾随多余字节）",
            doc_index,
            stream_offset,
        )
    cur = _Cursor(frame, doc_index, stream_offset, 0, len(frame))
    elements = _parse_container(cur, depth=0, is_array=False)
    return ParsedDocument(
        elements=elements, frame=frame, stream_offset=stream_offset, doc_index=doc_index
    )


def validate_top_level(
    doc: ParsedDocument, doc_index: int | None = None
) -> tuple[str, int, bool | None]:
    """校验冷备文档语义：非空串 ``_id``、非负 int64 ``rev``、可选 bool ``deleted``。"""
    idx = doc.doc_index if doc_index is None else doc_index

    id_el = doc.get("_id")
    if id_el is None:
        raise BSONValidationError("顶层缺少必填字段 _id", idx, doc.stream_offset)
    if id_el.type_code != TYPE_STRING or id_el.value == "":
        raise BSONValidationError(
            "顶层 _id 必须为非空字符串", idx, doc.stream_offset + id_el.start
        )

    rev_el = doc.get("rev")
    if rev_el is None:
        raise BSONValidationError("顶层缺少必填字段 rev", idx, doc.stream_offset)
    if rev_el.type_code != TYPE_INT64:
        raise BSONValidationError(
            "顶层 rev 必须为 64 位有符号整数 (int64)",
            idx,
            doc.stream_offset + rev_el.start,
        )
    if rev_el.value < 0:
        raise BSONValidationError(
            f"顶层 rev 必须为非负整数，实际 {rev_el.value}",
            idx,
            doc.stream_offset + rev_el.start,
        )

    deleted_el = doc.get("deleted")
    if deleted_el is not None and deleted_el.type_code != TYPE_BOOLEAN:
        raise BSONValidationError(
            "顶层 deleted 若存在必须为布尔值",
            idx,
            doc.stream_offset + deleted_el.start,
        )
    deleted = None if deleted_el is None else bool(deleted_el.value)
    return id_el.value, int(rev_el.value), deleted


# ---------------------------------------------------------------------------
# 低内存流式严格扫描：不构建 Element 树，供大批量 / 超高密度文档摄取使用
#
# 与 :func:`parse_document` 执行完全相同的结构规则与错误定位，
# 但每个容器只保留“同层键名集合”（数组靠连续下标校验，不需要集合），
# 30 万元素的数组也只做 O(n) 顺序前进，内存与元素总数无关。
# ---------------------------------------------------------------------------
@dataclass
class ScanResult:
    """单帧流式扫描结果：只保留顶层契约字段与规模计数。"""

    doc_id: str | None = None
    rev: int | None = None
    deleted: bool | None = None
    element_count: int = 0
    max_depth: int = 0
    #: 顶层保留字段的线类型与起始偏移（供语义校验给出精确位置）
    top_fields: dict[str, tuple[int, int, object]] | None = None


def _scan_value(
    cur: "_Cursor",
    type_byte: int,
    depth: int,
    name: str,
    elem_start: int,
    scan: ScanResult,
    capture: dict[str, tuple[int, int, object]] | None,
) -> None:
    if type_byte == TYPE_STRING:
        length_pos = cur.pos
        byte_len = cur.read_int32("读取字符串长度")
        if byte_len < 1:
            raise cur._err(f"字符串长度非法: {byte_len}（至少含 1 个终止字节）", length_pos)
        cur.need(byte_len, "读取字符串内容")
        start = cur.pos
        raw = cur.buf[start : start + byte_len]
        cur.pos = start + byte_len
        if raw[-1] != 0x00:
            raise cur._err("字符串缺少 NUL 终止符（截断）", start)
        try:
            value = raw[:-1].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise cur._err(f"字符串不是合法 UTF-8: {exc.reason}", start) from None
        if capture is not None and name in ("_id",):
            capture[name] = (type_byte, elem_start, value)
        return

    if type_byte == TYPE_BINARY:
        length_pos = cur.pos
        byte_len = cur.read_int32("读取二进制长度")
        if byte_len < 0:
            raise cur._err(f"二进制长度为负: {byte_len}", length_pos)
        subtype = cur.read_byte("读取二进制子类型")
        cur.need(byte_len, "读取二进制内容")
        cur.pos += byte_len
        return

    if type_byte == TYPE_BOOLEAN:
        at = cur.pos
        b = cur.read_byte("读取布尔值")
        if b not in (0x00, 0x01):
            raise cur._err(f"布尔值必须为 0x00 或 0x01，实际 0x{b:02x}", at)
        if capture is not None and name == "deleted":
            capture[name] = (type_byte, elem_start, b == 0x01)
        return

    if type_byte == TYPE_NULL:
        return

    if type_byte == TYPE_INT32:
        value = cur.read_int32()
        return

    if type_byte == TYPE_INT64:
        value = cur.read_int64()
        if capture is not None and name == "rev":
            capture[name] = (type_byte, elem_start, value)
        return

    # document / array：同缓冲子游标，长度边界检查与树解析路径一致
    sub_start = cur.pos
    cur.need(4, "读取内层容器长度")
    sub_len = int.from_bytes(cur.buf[sub_start : sub_start + 4], "little", signed=True)
    sub = cur.sub_cursor(sub_start, sub_len)
    _scan_container(sub, depth + 1, type_byte == TYPE_ARRAY, scan)
    cur.pos = sub_start + sub_len


def _scan_container(
    cur: "_Cursor", depth: int, is_array: bool, scan: ScanResult
) -> None:
    if depth > MAX_DEPTH:
        raise cur._err(f"嵌套深度超过上限 {MAX_DEPTH}")
    if depth > scan.max_depth:
        scan.max_depth = depth

    len_pos = cur.pos
    declared_len = cur.read_int32("读取容器长度")
    if declared_len < 5:
        raise cur._err(f"容器长度非法: {declared_len}（最小为 5）", len_pos)

    container_start = len_pos
    body_end = container_start + declared_len
    if body_end > cur.end:
        raise cur._err(
            f"容器声明长度 {declared_len} 越出父边界"
            f"（父容器结束于偏移 {cur.end}）",
            len_pos,
        )

    # 数组键名按连续下标强校验，无需键名集合；文档才需要同层重名检测。
    seen_names: set[str] | None = None if is_array else set()
    array_index = 0

    while True:
        if cur.pos >= body_end:
            raise cur._err("容器缺少 NUL 终止符（截断）")
        type_byte = cur.buf[cur.pos]
        if type_byte == 0x00:
            term_pos = cur.pos
            cur.pos += 1
            if cur.pos != body_end:
                raise cur._err("容器终止符后仍有多余字节，长度与实际内容不一致", term_pos)
            return

        elem_start = cur.pos
        cur.pos += 1  # 类型字节
        if type_byte not in ALLOWED_TYPES:
            raise cur._err(
                f"不支持或非法的元素类型 0x{type_byte:02x}（仅允许 BSON v1.1 "
                "string/document/array/binary/boolean/null/int32/int64）",
                elem_start,
            )

        name = cur.read_cstring()
        if is_array:
            expected = str(array_index)
            if name != expected:
                raise cur._err(
                    f"数组键名必须为从 0 起的连续十进制字符串，"
                    f"期望 {expected!r}，实际 {name!r}",
                    elem_start,
                )
            array_index += 1
        elif name in seen_names:
            raise cur._err(f"同层重名键 {name!r}", elem_start)
        if seen_names is not None:
            seen_names.add(name)

        scan.element_count += 1
        # 仅顶层容器收集契约字段；嵌套容器传 None
        capture = scan.top_fields if depth == 0 else None
        _scan_value(cur, type_byte, depth, name, elem_start, scan, capture)


def scan_frame(
    frame: bytes, doc_index: int = 0, stream_offset: int = 0
) -> ScanResult:
    """严格流式扫描一帧并完成顶层契约校验，返回轻量 :class:`ScanResult`。

    失败抛 :class:`BSONValidationError`（携带文档号与源流绝对字节偏移）。
    """
    if len(frame) < 4:
        raise BSONValidationError(
            "帧长度不足 4 字节，无法读取文档长度（截断）", doc_index, stream_offset
        )
    declared = int.from_bytes(frame[:4], "little", signed=True)
    if declared < 5:
        raise BSONValidationError(
            f"顶层文档长度非法: {declared}（最小为 5）", doc_index, stream_offset
        )
    if declared != len(frame):
        raise BSONValidationError(
            f"顶层文档声明长度 {declared} 与实际帧长 {len(frame)} 不一致"
            "（截断或尾随多余字节）",
            doc_index,
            stream_offset,
        )

    scan = ScanResult(top_fields={})
    cur = _Cursor(frame, doc_index, stream_offset, 0, len(frame))
    _scan_container(cur, depth=0, is_array=False, scan=scan)

    fields = scan.top_fields or {}
    id_field = fields.get("_id")
    if id_field is None:
        raise BSONValidationError(
            "顶层缺少必填字段 _id", doc_index, stream_offset
        )
    id_type, id_start, id_value = id_field
    if id_type != TYPE_STRING or id_value == "":
        raise BSONValidationError(
            "顶层 _id 必须为非空字符串",
            doc_index,
            stream_offset + id_start,
        )

    rev_field = fields.get("rev")
    if rev_field is None:
        raise BSONValidationError(
            "顶层缺少必填字段 rev", doc_index, stream_offset
        )
    rev_type, rev_start, rev_value = rev_field
    if rev_type != TYPE_INT64:
        raise BSONValidationError(
            "顶层 rev 必须为 64 位有符号整数 (int64)",
            doc_index,
            stream_offset + rev_start,
        )
    if rev_value < 0:
        raise BSONValidationError(
            f"顶层 rev 必须为非负整数，实际 {rev_value}",
            doc_index,
            stream_offset + rev_start,
        )

    deleted_field = fields.get("deleted")
    deleted: bool | None = None
    if deleted_field is not None:
        d_type, d_start, d_value = deleted_field
        if d_type != TYPE_BOOLEAN:
            raise BSONValidationError(
                "顶层 deleted 若存在必须为布尔值",
                doc_index,
                stream_offset + d_start,
            )
        deleted = bool(d_value)

    scan.doc_id = id_value
    scan.rev = int(rev_value)
    scan.deleted = deleted
    return scan


def count_elements(frame: bytes) -> int:
    """不建树统计一帧内全部元素（含嵌套容器内元素），仅供规模校验。"""
    return scan_frame(frame).element_count


# ---------------------------------------------------------------------------
# 流式分帧：内存只与“单篇大小”有关，与文档数量、虚报长度无关
# ---------------------------------------------------------------------------
@dataclass
class Frame:
    data: bytes
    stream_offset: int
    index: int


class FrameReader:
    """从二进制流逐帧产出 BSON 文档。

    构造时可传入 ``sink``（具备 ``write(bytes)`` 的对象），分帧过程中
    顺带把原始字节落盘——服务端用它实现“边上传边落盘，不缓存整批”。

    上限策略：声明 length 超过 :data:`MAX_DOC_BYTES` 立即拒绝，绝不按
    虚报长度预分配内存；缓冲区采用 ``bytearray`` 增量增长且每帧后清空。
    """

    def __init__(self, stream: BinaryIO, sink: BinaryIO | None = None):
        self.stream = stream
        self.sink = sink
        self._buf = bytearray()
        self._abs = 0  # 缓冲区首字节在源流中的偏移

    def _fill_until(self, target: int) -> bool:
        """读到缓冲至少含 target 字节，EOF 返回 False。"""
        while len(self._buf) < target:
            chunk = self.stream.read(CHUNK_SIZE)
            if not chunk:
                return False
            if self.sink is not None:
                self.sink.write(chunk)
            self._buf.extend(chunk)
        return True

    def frames(self) -> Iterator[Frame]:
        index = 0
        while True:
            if not self._fill_until(4):
                if self._buf:
                    raise BSONValidationError(
                        f"流尾部残留 {len(self._buf)} 字节，不足一帧（截断）",
                        index,
                        self._abs,
                    )
                return
            declared = int.from_bytes(self._buf[:4], "little", signed=True)
            if declared < 5:
                raise BSONValidationError(
                    f"文档长度字段非法: {declared}（最小为 5）", index, self._abs
                )
            if declared > MAX_DOC_BYTES:
                raise BSONValidationError(
                    f"文档声明长度 {declared} 字节超过单篇上限 "
                    f"{MAX_DOC_BYTES} 字节 (16 MiB)",
                    index,
                    self._abs,
                )
            if not self._fill_until(declared):
                raise BSONValidationError(
                    f"文档声明长度 {declared} 字节，流在 {len(self._buf)} 字节处结束"
                    "（截断）",
                    index,
                    self._abs + len(self._buf),
                )
            frame_bytes = bytes(self._buf[:declared])
            frame_offset = self._abs
            del self._buf[:declared]
            self._abs += declared
            yield Frame(data=frame_bytes, stream_offset=frame_offset, index=index)
            index += 1


# ---------------------------------------------------------------------------
# 保字节剪枝导出（字节级流式变换）
# ---------------------------------------------------------------------------
_TERM = None  # 路径 Trie 的终结标记（段名均为 str，不会与 None 冲突）


def _build_path_trie(paths: set[str]) -> dict:
    root: dict = {}
    for path in paths:
        node = root
        for segment in path.split("."):
            node = node.setdefault(segment, {})
        node[_TERM] = True
    return root


def _value_span_end(buf: bytes, type_byte: int, vpos: int, limit: int) -> int:
    """按线格式长度字段计算一个元素值的结束位置（不深入容器内部）。"""
    if type_byte == TYPE_STRING:
        if vpos + 4 > limit:
            raise BSONValidationError("读取字符串长度时截断（截断）")
        length = int.from_bytes(buf[vpos : vpos + 4], "little", signed=True)
        if length < 1:
            raise BSONValidationError(
                f"字符串长度非法: {length}（至少含 1 个终止字节）", -1, vpos
            )
        end = vpos + 4 + length
        if end > limit:
            raise BSONValidationError("读取字符串内容时截断（截断）", -1, vpos)
        return end
    if type_byte == TYPE_BINARY:
        if vpos + 5 > limit:
            raise BSONValidationError("读取二进制长度/子类型时截断（截断）", -1, vpos)
        length = int.from_bytes(buf[vpos : vpos + 4], "little", signed=True)
        if length < 0:
            raise BSONValidationError(f"二进制长度为负: {length}", -1, vpos)
        end = vpos + 5 + length
        if end > limit:
            raise BSONValidationError("读取二进制内容时截断（截断）", -1, vpos)
        return end
    if type_byte == TYPE_BOOLEAN:
        return vpos + 1
    if type_byte == TYPE_NULL:
        return vpos
    if type_byte == TYPE_INT32:
        return vpos + 4
    if type_byte == TYPE_INT64:
        return vpos + 8
    if type_byte in (TYPE_DOCUMENT, TYPE_ARRAY):
        if vpos + 4 > limit:
            raise BSONValidationError("读取内层容器长度时截断（截断）", -1, vpos)
        length = int.from_bytes(buf[vpos : vpos + 4], "little", signed=True)
        if length < 5:
            raise BSONValidationError(f"内层容器长度非法: {length}（最小为 5）", -1, vpos)
        end = vpos + length
        if end > limit:
            raise BSONValidationError(
                f"内层容器声明长度 {length} 越出父边界", -1, vpos
            )
        return end
    raise BSONValidationError(
        f"不支持或非法的元素类型 0x{type_byte:02x}", -1, vpos - 1
    )


def _prune_container(
    buf: bytes, start: int, node: dict, is_array: bool
) -> tuple[bytes, bool]:
    """变换一个容器（``start`` 指向其 4 字节长度前缀）。

    返回 ``(容器完整线字节（含长度前缀）, 是否发生改动)``。
    未触及的元素整段 ``buf[elem_start:vend]`` 原样拷贝——类型、键名、
    值字节与顺序均不变；只有被删除/后代被剪/数组需要重新编号的容器
    才重建并重新计算长度前缀。巨型但未命中的数组按声明长度整体跳过、
    整体拷贝，绝不逐元素建树或遍历。
    """
    declared = int.from_bytes(buf[start : start + 4], "little", signed=True)
    cend = start + declared
    body = bytearray()
    pos = start + 4
    out_index = 0
    dirty = False

    while pos < cend:
        type_byte = buf[pos]
        if type_byte == 0x00:
            pos += 1
            if pos != cend:
                raise BSONValidationError(
                    "容器终止符后仍有多余字节，长度与实际内容不一致", -1, pos
                )
            break

        elem_start = pos
        pos += 1  # 类型字节
        nul = buf.find(b"\x00", pos, cend)
        if nul == -1:
            raise BSONValidationError("键名缺少 NUL 终止符（截断）", -1, pos)
        seg_bytes = buf[pos:nul]
        try:
            segment = seg_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise BSONValidationError(
                f"键名不是合法 UTF-8: {exc.reason}", -1, pos
            ) from None
        key_wire = buf[pos : nul + 1]  # 原始 cstring（含 NUL）
        value_start = nul + 1
        value_end = _value_span_end(buf, type_byte, value_start, cend)

        child_node = node.get(segment) if node else None
        exact_hit = bool(child_node is not None and child_node.get(_TERM) is True)
        has_descendant = bool(
            child_node is not None and any(k is not _TERM for k in child_node)
        )

        # 1) 路径精确命中：整元素剔除
        if exact_hit:
            dirty = True
            pos = value_end
            continue

        # 2) 剔除路径位于某个容器后代中：递归变换该子容器
        rebuilt: bytes | None = None
        if type_byte in (TYPE_DOCUMENT, TYPE_ARRAY) and has_descendant:
            child_out, child_dirty = _prune_container(
                buf, value_start, child_node, type_byte == TYPE_ARRAY
            )
            if child_dirty:
                rebuilt = child_out

        if rebuilt is not None:
            dirty = True
            body.append(type_byte)
            if is_array:
                body.extend(str(out_index).encode("ascii"))
                body.append(0)
            else:
                body.extend(key_wire)
            body.extend(rebuilt)
        elif is_array:
            # 数组：存活元素按新位置重新连续编号；键名未变时直接整段拷贝
            new_key = str(out_index)
            if segment != new_key:
                dirty = True
                body.append(type_byte)
                body.extend(new_key.encode("ascii"))
                body.append(0)
                body.extend(buf[value_start:value_end])
            else:
                body.extend(buf[elem_start:value_end])
        else:
            # 文档：未触及元素逐字节保留
            body.extend(buf[elem_start:value_end])

        out_index += 1
        pos = value_end

    body.append(0)  # 容器终止 NUL
    container = (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)
    return container, dirty


def prune_document(frame: bytes, exclude_paths: set[str]) -> bytes:
    """按点分对象路径剔除字段后导出，保留其余字段的原始类型/字节/顺序。

    路径规则：
      * ``_id``、``rev``、``deleted`` 为保留字段，剔除请求会被拒绝；
      * 路径各段在文档中按键名、在数组中按十进制下标匹配；
      * 路径不存在时静默跳过（幂等，方便重复导出）；
      * 未触及元素逐字节保留原始线格式（类型与字节不变），
        仅被改动的外层容器重新计算长度前缀，数组删除元素后键名重新
        连续编号，元素顺序保持原样。

    实现为字节级单遍变换：未命中的巨型数组/深层容器按长度整体复制，
    不构建元素树，30 万元素文档上剔除无关小字段也可在毫秒级完成。
    """
    if isinstance(exclude_paths, str):  # 宽容直接调用
        exclude_paths = {exclude_paths}

    reserved = {"_id", "rev", "deleted"}
    for path in exclude_paths:
        if not path or path.split(".")[0] in reserved:
            raise ValueError(f"路径 {path!r} 非法或命中保留字段 (_id/rev/deleted)")

    trie = _build_path_trie(exclude_paths)
    out, dirty = _prune_container(frame, 0, trie, is_array=False)
    # 没有任何命中/改动时逐字节返回原帧（含同一对象，便于幂等快路径）
    return out if dirty else frame


# ---------------------------------------------------------------------------
# 测试/样本辅助：最小 BSON 编码器
# ---------------------------------------------------------------------------
class Int64(int):
    """强制以 int64 线类型编码的整数标记类。"""


class Binary:
    def __init__(self, data: bytes, subtype: int = 0):
        self.data = bytes(data)
        self.subtype = subtype


def _encode_value(v: object) -> bytes:
    """返回“类型字节 + 值负载”。"""
    if isinstance(v, Int64):
        return TYPE_INT64.to_bytes(1, "little") + int(v).to_bytes(8, "little", signed=True)
    if isinstance(v, bool):
        return TYPE_BOOLEAN.to_bytes(1, "little") + (b"\x01" if v else b"\x00")
    if v is None:
        return TYPE_NULL.to_bytes(1, "little")
    if isinstance(v, str):
        payload = v.encode("utf-8") + b"\x00"
        return (
            TYPE_STRING.to_bytes(1, "little")
            + len(payload).to_bytes(4, "little", signed=True)
            + payload
        )
    if isinstance(v, Binary):
        return (
            TYPE_BINARY.to_bytes(1, "little")
            + len(v.data).to_bytes(4, "little", signed=True)
            + bytes([v.subtype & 0xFF])
            + v.data
        )
    if isinstance(v, bytes):
        return _encode_value(Binary(v))
    if isinstance(v, int):
        if -(2**31) <= v <= 2**31 - 1:
            return TYPE_INT32.to_bytes(1, "little") + v.to_bytes(4, "little", signed=True)
        return TYPE_INT64.to_bytes(1, "little") + v.to_bytes(8, "little", signed=True)
    if isinstance(v, dict):
        return TYPE_DOCUMENT.to_bytes(1, "little") + encode_document(list(v.items()))
    if isinstance(v, (list, tuple)):
        return TYPE_ARRAY.to_bytes(1, "little") + encode_document(
            [(str(i), item) for i, item in enumerate(v)]
        )
    raise TypeError(f"不支持编码的值类型: {type(v)!r}")


def encode_document(items: list[tuple[str, object]]) -> bytes:
    """把 ``[(键, 值), ...]`` 编码为 BSON，供测试与样本生成使用。"""
    body = bytearray()
    for key, value in items:
        encoded = _encode_value(value)
        body.append(encoded[0])
        body.extend(key.encode("utf-8"))
        body.append(0)
        body.extend(encoded[1:])
    body.append(0)
    return (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)


# ---------------------------------------------------------------------------
# 前端视图
# ---------------------------------------------------------------------------
def to_viewable(value: object) -> object:
    """把解析出的元素列表转成前端可 JSON 化的带类型视图。"""
    if isinstance(value, list):
        return [
            {
                "name": el.name,
                "type": TYPE_NAMES[el.type_code],
                "value": _view_scalar(el),
            }
            for el in value
        ]
    return value


def _view_scalar(el: Element) -> object:
    if el.type_code in (TYPE_DOCUMENT, TYPE_ARRAY):
        return to_viewable(el.value)
    if el.type_code == TYPE_BINARY:
        info = el.value
        preview = info["data"][:64]
        return {
            "subtype": info["subtype"],
            "size": len(info["data"]),
            "base64": _base64.b64encode(preview).decode("ascii"),
            "truncated": len(info["data"]) > 64,
        }
    if el.type_code == TYPE_INT64:
        return str(el.value)  # 避免 JS Number 精度丢失
    return el.value


#: 树视图每个容器最多展开的子元素数（超大数组/对象只展示开头）
TREE_VIEW_CAP = 100


def _bounded_scalar_view(cur: "_Cursor", type_byte: int) -> object:
    """从游标位置读取一个标量值并转成前端视图（游标前进到值末）。"""
    if type_byte == TYPE_STRING:
        length = cur.read_int32("读取字符串长度")
        cur.need(length, "读取字符串内容")
        raw = cur.buf[cur.pos : cur.pos + length]
        cur.pos += length
        return raw[:-1].decode("utf-8")
    if type_byte == TYPE_BINARY:
        length = cur.read_int32("读取二进制长度")
        subtype = cur.read_byte("读取二进制子类型")
        cur.need(length, "读取二进制内容")
        data = cur.buf[cur.pos : cur.pos + length]
        cur.pos += length
        return {
            "subtype": subtype,
            "size": length,
            "base64": _base64.b64encode(data[:64]).decode("ascii"),
            "truncated": length > 64,
        }
    if type_byte == TYPE_BOOLEAN:
        return cur.read_byte("读取布尔值") == 0x01
    if type_byte == TYPE_NULL:
        return None
    if type_byte == TYPE_INT32:
        return cur.read_int32()
    if type_byte == TYPE_INT64:
        return str(cur.read_int64())  # 避免 JS Number 精度丢失
    raise BSONValidationError(f"非法元素类型 0x{type_byte:02x}")


def _bounded_container_view(
    cur: "_Cursor", depth: int, is_array: bool, cap: int
) -> tuple[list[dict], int, bool]:
    """有界构建一个容器的树视图，返回 ``(展示节点, 子元素总数, 是否截断)``。

    超出 ``cap`` 的子元素只按长度字段 O(1) 跳过（不解码、不建对象），
    因此 30 万元素数组的树视图也是线性轻量的。
    """
    if depth > MAX_DEPTH:
        raise cur._err(f"嵌套深度超过上限 {MAX_DEPTH}")
    len_pos = cur.pos
    declared_len = cur.read_int32("读取容器长度")
    if declared_len < 5:
        raise cur._err(f"容器长度非法: {declared_len}（最小为 5）", len_pos)
    body_end = len_pos + declared_len
    if body_end > cur.end:
        raise cur._err(
            f"容器声明长度 {declared_len} 越出父边界（父容器结束于偏移 {cur.end}）",
            len_pos,
        )

    nodes: list[dict] = []
    total = 0
    while cur.pos < body_end:
        type_byte = cur.buf[cur.pos]
        if type_byte == 0x00:
            cur.pos += 1
            if cur.pos != body_end:
                raise cur._err("容器终止符后仍有多余字节，长度与实际内容不一致")
            break

        elem_start = cur.pos
        cur.pos += 1  # 类型字节
        name_nul = cur.buf.find(b"\x00", cur.pos, body_end)
        if name_nul == -1:
            raise cur._err("键名缺少 NUL 终止符（截断）", cur.pos)
        if total < cap:
            name = cur.buf[cur.pos:name_nul].decode("utf-8")
        cur.pos = name_nul + 1  # 跳过键名 cstring
        value_start = cur.pos

        total += 1
        if total <= cap:
            if type_byte in (TYPE_DOCUMENT, TYPE_ARRAY):
                sub_len = int.from_bytes(
                    cur.buf[value_start : value_start + 4], "little", signed=True
                )
                sub = cur.sub_cursor(value_start, sub_len)
                child_nodes, child_total, child_trunc = _bounded_container_view(
                    sub, depth + 1, type_byte == TYPE_ARRAY, cap
                )
                cur.pos = value_start + sub_len
                node: dict = {
                    "name": name,
                    "type": TYPE_NAMES[type_byte],
                    "value": child_nodes,
                }
                if child_trunc:
                    node["child_total"] = child_total
                    node["truncated"] = True
            else:
                node = {
                    "name": name,
                    "type": TYPE_NAMES[type_byte],
                    "value": _bounded_scalar_view(cur, type_byte),
                }
            nodes.append(node)
        else:
            # 未展示的兄弟元素：按线格式长度直接跳到值末
            cur.pos = _value_span_end(cur.buf, type_byte, value_start, body_end)
            _ = elem_start  # 位置仅用于潜在错误定位

    return nodes, total, total > cap


def view_document_bounded(frame: bytes, cap: int = TREE_VIEW_CAP) -> list[dict]:
    """超大文档的有界类型树视图（供前端“结构”弹窗，避免全量建树/渲染）。"""
    if len(frame) < 4:
        raise BSONValidationError("帧长度不足 4 字节（截断）")
    declared = int.from_bytes(frame[:4], "little", signed=True)
    if declared != len(frame) or declared < 5:
        raise BSONValidationError("顶层文档长度非法或与帧长不一致")
    cur = _Cursor(frame, -1, 0, 0, len(frame))
    nodes, _total, _trunc = _bounded_container_view(cur, 0, False, cap)
    return nodes
