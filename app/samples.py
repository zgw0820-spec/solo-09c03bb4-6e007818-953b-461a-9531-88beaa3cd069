"""合法与畸形 BSON 冷备样本生成。

样本全部按需生成（不预置大文件）：

* 基础小样本与超限流生成器保持原有行为；
* 新增五类规模样本：
  - ``batch_100k``：单批 100,000 篇小文档（分块增量生成，不全量拼接驻留）；
  - ``big_300k``：单篇 ≤16 MiB、恰好 300,000 个元素、100 层嵌套的合法大文档，
    并带一个不命中巨型数组/百层链的小字段 ``marker`` 与小对象 ``meta``，
    供“无关路径快速剪枝”验证；
  - ``big_300k_tail_oob``：在大文档尾部把最内层容器长度改到越出父边界；
  - ``big_300k_truncated``：裁掉大文档尾部字节（长度头仍声明全长）；
  - ``big_300k_bad_type``：把尾部最内层叶子的类型字节改成未收录的 0x11。

大畸形样本均由合法大文档定点派生，错误定位落在文档 0 的尾部偏移。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterator

from . import bson_codec as bson

#: 单批小文档数量
BATCH_100K_COUNT = 100_000

#: 大文档目标元素总数（递归计数）与嵌套层数
BIG_ELEMENT_COUNT = 300_000
BIG_DEPTH = 100

#: 规模样本下载时按多大的块产出
_CHUNK = 64 * 1024


@dataclass(frozen=True)
class Sample:
    key: str
    filename: str
    kind: str  # valid | malformed
    description: str
    expect: str
    large: bool = False  # 走 chunked 流式下载，避免整份缓冲


SAMPLES = [
    Sample(
        "valid_basic",
        "valid_basic.bson",
        "valid",
        "合法样本：两篇文档，覆盖字符串/文档/数组/二进制/布尔/空值/int32/int64",
        "整批接受，2 篇有效文档",
    ),
    Sample(
        "valid_conflict",
        "valid_conflict.bson",
        "valid",
        "合法样本：两篇不同 _id 的配置文档；把该文件上传两次即可观察跨批 rev 归并与陈旧计数",
        "整批接受；重复上传后低 rev 文档计陈旧",
    ),
    Sample(
        "valid_tombstone",
        "valid_tombstone.bson",
        "valid",
        "合法样本：deleted=true 墓碑文档与普通文档混合",
        "墓碑文档隐藏，低 rev 复活被拦截",
    ),
    Sample(
        "batch_100k",
        "batch_100k_small_docs.bson",
        "valid",
        "规模样本：单批 100000 篇（10 万）小文档（约 7 MiB），每篇含 _id/rev/seq/tag/ok",
        "整批接受 100000 篇；流式校验内存有界、并发请求不被阻塞",
        large=True,
    ),
    Sample(
        "big_300k",
        "big_300k_elements_100depth.bson",
        "valid",
        "规模样本：单篇约 3.5 MiB（≤16 MiB）内恰好 300000 个元素、数组 299892 个 int32、"
        "deep 链 100 层嵌套；另含 marker/meta 小字段",
        "整批接受 1 篇；剔除 marker 等无关路径单篇导出 <0.5 秒且字节保序",
        large=True,
    ),
    Sample(
        "big_300k_tail_oob",
        "big_300k_tail_inner_oob.bson",
        "malformed",
        "规模畸形：300000 元素 / 百层大文档的尾部最内层容器声明长度越出父边界",
        "整批拒收：文档 0 + 尾部字节偏移 + 越出父边界原因，库不变、无临时文件",
        large=True,
    ),
    Sample(
        "big_300k_truncated",
        "big_300k_truncated_tail.bson",
        "malformed",
        "规模畸形：300000 元素大文档被裁掉尾部 256 字节，长度头仍声明全长",
        "整批拒收：文档 0 + EOF 附近字节偏移 + 截断原因",
        large=True,
    ),
    Sample(
        "big_300k_bad_type",
        "big_300k_tail_bad_type.bson",
        "malformed",
        "规模畸形：300000 元素大文档尾部百层链最内层叶子类型被改为未收录的 0x11 (Timestamp)",
        "整批拒收：文档 0 + 尾部类型字节偏移 + 非法元素类型原因",
        large=True,
    ),
    Sample(
        "bad_type",
        "bad_type_0x11.bson",
        "malformed",
        "畸形：使用未收录的 0x11 (Timestamp) 类型",
        "整批拒收，报文档号/字节偏移/原因",
    ),
    Sample(
        "bad_inner_bounds",
        "bad_inner_overflow.bson",
        "malformed",
        "畸形：内层文档声明长度越出父边界",
        "整批拒收：内层越出父边界",
    ),
    Sample(
        "bad_dup_key",
        "bad_duplicate_key.bson",
        "malformed",
        "畸形：同层重名键",
        "整批拒收：同层重名键",
    ),
    Sample(
        "bad_truncated",
        "bad_truncated.bson",
        "malformed",
        "畸形：流在文档中途被截断",
        "整批拒收：截断",
    ),
    Sample(
        "bad_top_level",
        "bad_missing_rev.bson",
        "malformed",
        "畸形：缺少必填 rev / rev 为负 / _id 为空串等语义错误",
        "整批拒收：必填不符",
    ),
    Sample(
        "bad_dup_id",
        "bad_duplicate_id.bson",
        "malformed",
        "畸形：同一批次内 _id 重复",
        "整批拒收：同批 _id 唯一",
    ),
    Sample(
        "bad_utf8",
        "bad_utf8.bson",
        "malformed",
        "畸形：字符串含非法 UTF-8 字节",
        "整批拒收：编码非法",
    ),
]

SAMPLE_BY_KEY: dict[str, Sample] = {s.key: s for s in SAMPLES}

#: 兼容常见命名习惯的别名（可按 key 下载/生成，但不在样本栏重复列出）
ALIASES: dict[str, str] = {
    "scale_100k": "batch_100k",
    "valid_100k": "batch_100k",
    "batch_100000": "batch_100k",
    "batch_100k_docs": "batch_100k",
    "scale_batch_100k": "batch_100k",
    "batch_100000_docs": "batch_100k",
    "big_300k_valid": "big_300k",
    "big_300k_elements": "big_300k",
    "big_300k_nested": "big_300k",
    "big_300000": "big_300k",
    "big_doc_300k": "big_300k",
    "nested_100_300k": "big_300k",
    "big_nested_300k": "big_300k",
    "scale_big": "big_300k",
    "big_scale": "big_300k",
    "big_300k_tail_bounds": "big_300k_tail_oob",
    "big_300k_tail_inner_oob": "big_300k_tail_oob",
    "big_tail_inner_oob": "big_300k_tail_oob",
    "big_300k_oob": "big_300k_tail_oob",
    "big_tail_oob": "big_300k_tail_oob",
    "tail_inner_oob": "big_300k_tail_oob",
    "bad_big_inner_bounds": "big_300k_tail_oob",
    "big_300k_cut": "big_300k_truncated",
    "big_300k_tail_truncated": "big_300k_truncated",
    "big_tail_truncated": "big_300k_truncated",
    "big_truncated": "big_300k_truncated",
    "tail_truncated": "big_300k_truncated",
    "bad_big_truncated": "big_300k_truncated",
    "big_300k_cut_tail": "big_300k_truncated",
    "big_300k_badtype": "big_300k_bad_type",
    "big_300k_tail_bad_type": "big_300k_bad_type",
    "big_tail_bad_type": "big_300k_bad_type",
    "big_bad_type": "big_300k_bad_type",
    "tail_bad_type": "big_300k_bad_type",
    "bad_big_type": "big_300k_bad_type",
}


def resolve_key(key: str) -> str:
    return ALIASES.get(key, key)


def get_sample(key: str) -> Sample | None:
    return SAMPLE_BY_KEY.get(resolve_key(key))


def list_samples() -> list[dict]:
    return [
        {
            "key": s.key,
            "filename": s.filename,
            "kind": s.kind,
            "description": s.description,
            "expect": s.expect,
            "large": s.large,
        }
        for s in SAMPLES
    ]


# ---------------------------------------------------------------------------
# 基础小样本
# ---------------------------------------------------------------------------
def _valid_basic() -> bytes:
    doc1 = bson.encode_document(
        [
            ("_id", "user-1001"),
            ("rev", bson.Int64(7)),
            ("name", "张三"),
            ("profile", {"city": "北京", "score": bson.Int64(9_000_000_000), "vip": True}),
            ("tags", ["backup", "cold", None]),
            ("avatar", bson.Binary(b"\x89PNG\r\n\x1a\n-binary-", subtype=0)),
            ("age", 32),  # int32
            ("deleted", False),
        ]
    )
    doc2 = bson.encode_document(
        [
            ("_id", "user-1002"),
            ("rev", bson.Int64(1)),
            ("name", "李四"),
            ("profile", {"city": "上海", "score": bson.Int64(42), "vip": False}),
            ("tags", []),
            ("avatar", bson.Binary(b"", subtype=0)),
            ("age", 28),
        ]
    )
    return doc1 + doc2


def _valid_conflict() -> bytes:
    # 两篇不同 _id；上传两次即可在跨批场景看到陈旧计数
    a = bson.encode_document(
        [("_id", "cfg-A"), ("rev", bson.Int64(100)), ("value", "v100"), ("n", 100)]
    )
    b = bson.encode_document(
        [("_id", "cfg-B"), ("rev", bson.Int64(50)), ("value", "v50"), ("n", 50)]
    )
    return a + b


def _valid_tombstone() -> bytes:
    alive = bson.encode_document(
        [("_id", "rec-1"), ("rev", bson.Int64(3)), ("payload", "visible")]
    )
    tomb = bson.encode_document(
        [("_id", "rec-2"), ("rev", bson.Int64(9)), ("deleted", True), ("payload", "gone")]
    )
    low_rev_revive = bson.encode_document(
        [("_id", "rec-2"), ("rev", bson.Int64(2)), ("payload", "revive-attempt")]
    )
    return alive + tomb + low_rev_revive


def _bad_type() -> bytes:
    good = bson.encode_document([("_id", "ok-1"), ("rev", bson.Int64(1))])
    # 手工构造：类型 0x11 (Timestamp) + 键 "x" + 8 字节负载，外层长度正确
    body = bytearray()
    body.append(0x11)
    body.extend(b"x\x00")
    body.extend(b"\x00" * 8)
    # 必填字段也带上，确保错误首先来自类型而非语义
    body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
    body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little", signed=True))
    body.append(0)
    bad = (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)
    return good + bad


def _bad_inner_bounds() -> bytes:
    # 合法外壳，内层文档 length 被改成远超父边界
    good_inner = bson.encode_document([("a", 1)])
    inflated = (len(good_inner) + 200).to_bytes(4, "little", signed=True) + good_inner[4:]
    body = bytearray()
    body.append(0x03)
    body.extend(b"inner\x00")
    body.extend(inflated)
    body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
    body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little", signed=True))
    body.append(0)
    return (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)


def _bad_dup_key() -> bytes:
    # 手工构造同层两个 "k"
    body = bytearray()
    for v in (1, 2):
        body.append(0x10)
        body.extend(b"k\x00")
        body.extend(v.to_bytes(4, "little", signed=True))
    body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
    body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little", signed=True))
    body.append(0)
    return (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)


def _bad_truncated() -> bytes:
    good = bson.encode_document(
        [("_id", "ok-9"), ("rev", bson.Int64(2)), ("note", "完整")]
    )
    cut = bson.encode_document(
        [("_id", "cut-9"), ("rev", bson.Int64(2)), ("note", "被截断")]
    )
    return good + cut[: len(cut) - 7]  # 去掉尾巴，保留其 length 头


def _bad_top_level() -> bytes:
    # 文档1：rev 用 int32（类型不符）；文档2：_id 为空串
    d1 = bson.encode_document([("_id", "sem-1"), ("rev", 5)])
    d2 = bson.encode_document([("_id", ""), ("rev", bson.Int64(5))])
    return d1 + d2


def _bad_dup_id() -> bytes:
    d1 = bson.encode_document([("_id", "dup-x"), ("rev", bson.Int64(1)), ("v", "a")])
    d2 = bson.encode_document([("_id", "dup-x"), ("rev", bson.Int64(2)), ("v", "b")])
    return d1 + d2


def _bad_utf8() -> bytes:
    # 手工构造含 0xFF 非法字节的字符串
    payload = b"\xff\xfe\x00"  # 长度 3 含 NUL
    body = bytearray()
    body.append(0x02)
    body.extend(b"name\x00")
    body.extend(len(payload).to_bytes(4, "little", signed=True))
    body.extend(payload)
    body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
    body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little", signed=True))
    body.append(0)
    return (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)


# ---------------------------------------------------------------------------
# 规模样本：10 万篇小文档
# ---------------------------------------------------------------------------
def _small_scale_doc(i: int) -> bytes:
    """第 i 篇小文档：约 90~110 字节，类型覆盖字符串/int32/int64/布尔。"""
    return bson.encode_document(
        [
            ("_id", f"b100k-{i:07d}"),
            ("rev", bson.Int64(i + 1)),
            ("seq", i if i <= 0x7FFFFFFF else bson.Int64(i)),
            ("tag", f"tag-{i % 97:02d}"),
            ("ok", (i & 1) == 0),
        ]
    )


def iter_batch_100k_chunks(chunk_bytes: int = _CHUNK) -> Iterator[bytes]:
    """增量产出 10 万篇小文档字节，按约 64 KiB 分块，内存有界。"""
    buf = bytearray()
    for i in range(BATCH_100K_COUNT):
        buf.extend(_small_scale_doc(i))
        if len(buf) >= chunk_bytes:
            yield bytes(buf)
            buf.clear()
    if buf:
        yield bytes(buf)


def _batch_100k() -> bytes:
    return b"".join(iter_batch_100k_chunks())


# ---------------------------------------------------------------------------
# 规模样本：单篇 30 万元素 + 100 层嵌套
# ---------------------------------------------------------------------------
def _build_big_300k() -> bytes:
    """构造合法大文档。

    元素计数（递归，含容器内每个键值元素）恰好 ``BIG_ELEMENT_COUNT``：
      * 顶层 6 个元素：_id / rev / marker / meta / items / deep；
      * meta 小对象 2 个元素：code / note；
      * items 数组 N 个 int32；
      * deep 链 l1..l100 共 100 个元素（100 层嵌套容器，叶子为 int64）。
    总大小约 3.5 MiB，远小于 16 MiB 单篇上限。
    """
    n_array = BIG_ELEMENT_COUNT - (6 + 2 + BIG_DEPTH)

    body = bytearray()

    # _id（非空字符串，满足顶层契约）
    id_payload = b"big-300k-0001\x00"
    body.append(bson.TYPE_STRING)
    body.extend(b"_id\x00")
    body.extend(len(id_payload).to_bytes(4, "little", signed=True))
    body.extend(id_payload)

    # rev：强制 int64 非负
    body.append(bson.TYPE_INT64)
    body.extend(b"rev\x00")
    body.extend((1).to_bytes(8, "little", signed=True))

    # marker：不命中巨型数组/百层链的小字符串字段（导出快速剪枝目标）
    marker_payload = b"scale-marker-300k\x00"
    body.append(bson.TYPE_STRING)
    body.extend(b"marker\x00")
    body.extend(len(marker_payload).to_bytes(4, "little", signed=True))
    body.extend(marker_payload)

    # meta：小对象，提供另一个无关点分路径 meta.code
    meta_body = bytearray()
    code_payload = b"M-300K\x00"
    meta_body.append(bson.TYPE_STRING)
    meta_body.extend(b"code\x00")
    meta_body.extend(len(code_payload).to_bytes(4, "little", signed=True))
    meta_body.extend(code_payload)
    note_payload = b"small-meta\x00"
    meta_body.append(bson.TYPE_STRING)
    meta_body.extend(b"note\x00")
    meta_body.extend(len(note_payload).to_bytes(4, "little", signed=True))
    meta_body.extend(note_payload)
    meta_body.append(0)
    meta_container = (len(meta_body) + 4).to_bytes(4, "little", signed=True) + bytes(meta_body)
    body.append(bson.TYPE_DOCUMENT)
    body.extend(b"meta\x00")
    body.extend(meta_container)

    # items：n_array 个连续下标 int32（30 万元素的主体）
    arr_body = bytearray()
    for i in range(n_array):
        arr_body.append(bson.TYPE_INT32)
        arr_body.extend(str(i).encode("ascii"))
        arr_body.append(0)
        arr_body.extend((i & 0xFFFFFFFF).to_bytes(4, "little", signed=True))
    arr_body.append(0)
    arr_container = (len(arr_body) + 4).to_bytes(4, "little", signed=True) + bytes(arr_body)
    body.append(bson.TYPE_ARRAY)
    body.extend(b"items\x00")
    body.extend(arr_container)

    # deep：100 层文档链，最内层叶子为 int64(l100=7)
    leaf_element = (
        bytes([bson.TYPE_INT64])
        + b"l100\x00"
        + (7).to_bytes(8, "little", signed=True)
    )
    cur_value: bytes = leaf_element  # 最内层元素（类型+键+值）
    for level in range(BIG_DEPTH, 0, -1):
        key = f"l{level}".encode("ascii") + b"\x00"
        if level == BIG_DEPTH:
            element = cur_value  # l100 叶子元素
        else:
            # cur_value 是下一层容器的完整线字节（长度前缀+体）
            element = bytes([bson.TYPE_DOCUMENT]) + key + cur_value
        container_body = element + b"\x00"
        cur_value = (len(container_body) + 4).to_bytes(4, "little", signed=True) + bytes(
            container_body
        )
    # cur_value 现在是 C1（deep 指向的第 1 层容器）完整字节
    body.append(bson.TYPE_DOCUMENT)
    body.extend(b"deep\x00")
    body.extend(cur_value)

    body.append(0)  # 顶层文档终止符
    return (len(body) + 4).to_bytes(4, "little", signed=True) + bytes(body)


def _locate_tail_leaf(frame: bytes) -> tuple[int, int, int]:
    """定位尾部百层链最内层叶子。

    返回 ``(leaf_type_pos, deepest_len_pos, deepest_declared_len)``：
    叶子元素以 ``0x12 l100\\0`` 开头，其前 4 字节即最内层容器长度前缀。
    """
    marker = bytes([bson.TYPE_INT64]) + b"l100\x00"
    leaf_type_pos = frame.rfind(marker)
    if leaf_type_pos < 4:
        raise RuntimeError("大文档尾部链结构定位失败")
    deepest_len_pos = leaf_type_pos - 4
    declared = int.from_bytes(
        frame[deepest_len_pos : deepest_len_pos + 4], "little", signed=True
    )
    return leaf_type_pos, deepest_len_pos, declared


def _big_300k_tail_oob() -> bytes:
    frame = bytearray(_build_big_300k())
    _leaf_pos, len_pos, declared = _locate_tail_leaf(bytes(frame))
    # 把最内层容器长度改大 1 KiB：其声明区间必然越出父（C99）边界
    inflated = declared + 1024
    frame[len_pos : len_pos + 4] = inflated.to_bytes(4, "little", signed=True)
    return bytes(frame)


def _big_300k_truncated() -> bytes:
    frame = _build_big_300k()
    # 裁掉尾部 256 字节；顶层长度头保持原全长 -> 分帧/扫描报尾部截断
    return frame[: len(frame) - 256]


def _big_300k_bad_type() -> bytes:
    frame = bytearray(_build_big_300k())
    leaf_type_pos, _len_pos, _declared = _locate_tail_leaf(bytes(frame))
    frame[leaf_type_pos] = 0x11  # 未收录的 Timestamp 类型
    return bytes(frame)


_BUILDERS = {
    "valid_basic": _valid_basic,
    "valid_conflict": _valid_conflict,
    "valid_tombstone": _valid_tombstone,
    "batch_100k": _batch_100k,
    "big_300k": _build_big_300k,
    "big_300k_tail_oob": _big_300k_tail_oob,
    "big_300k_truncated": _big_300k_truncated,
    "big_300k_bad_type": _big_300k_bad_type,
    "bad_type": _bad_type,
    "bad_inner_bounds": _bad_inner_bounds,
    "bad_dup_key": _bad_dup_key,
    "bad_truncated": _bad_truncated,
    "bad_top_level": _bad_top_level,
    "bad_dup_id": _bad_dup_id,
    "bad_utf8": _bad_utf8,
}


def generate_sample(key: str) -> bytes:
    canonical = resolve_key(key)
    builder = _BUILDERS.get(canonical)
    if builder is None:
        raise KeyError(key)
    return builder()


def iter_sample(key: str) -> Iterator[bytes]:
    """按需分块产出样本字节（供 HTTP chunked 下载，避免整份缓冲）。"""
    canonical = resolve_key(key)
    if canonical == "batch_100k":
        yield from iter_batch_100k_chunks()
        return
    if canonical in (
        "big_300k",
        "big_300k_tail_oob",
        "big_300k_truncated",
        "big_300k_bad_type",
    ):
        data = _BUILDERS[canonical]()
        for i in range(0, len(data), _CHUNK):
            yield data[i : i + _CHUNK]
        return
    yield generate_sample(key)


def generate_oversize_chunks():
    """流式生成超过 16 MiB 的单篇文档（字符串元素撑大），分块产出。

    用于验证：面对真实超限文档，分帧器在读到长度头后立即拒绝，
    且不会按虚报/真实长度预分配内存。
    """
    # 先给一个声明超过 MAX_DOC_BYTES 的长度头
    fake_len = bson.MAX_DOC_BYTES + 1024
    header = fake_len.to_bytes(4, "little", signed=True)
    yield header
    # 再继续产出任意填充字节（服务端在读完 4 字节头时即已拒绝）
    block = b"\x00" * 65536
    for _ in range(300):
        yield block
