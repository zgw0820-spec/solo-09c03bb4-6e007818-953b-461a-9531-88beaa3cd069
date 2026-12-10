"""BSON 编解码器：合法往返与全部畸形类别的拒绝测试。"""

import io
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402


def enc(items):
    return bson.encode_document(items)


class RoundTripTests(unittest.TestCase):
    def setUp(self):
        self.doc = enc(
            [
                ("_id", "x-1"),
                ("rev", bson.Int64(1234567890123)),
                ("s", "中文 \t\U0001F600"),
                ("i32", -7),
                ("i64", bson.Int64(-(2**40))),
                ("b", True),
                ("n", None),
                ("bin", bson.Binary(b"\x00\x01\xff" * 10, subtype=0x80)),
                ("arr", [1, "two", False, None, bson.Int64(99)]),
                ("doc", {"k1": "v1", "k2": bson.Binary(b"abc"), "k3": [True, None]}),
            ]
        )

    def test_roundtrip_types(self):
        p = bson.parse_document(self.doc)
        names = [e.name for e in p.elements]
        self.assertEqual(
            names, ["_id", "rev", "s", "i32", "i64", "b", "n", "bin", "arr", "doc"]
        )
        self.assertEqual(bson.validate_top_level(p), ("x-1", 1234567890123, None))
        arr = p.get("arr").value
        self.assertEqual([e.type_code for e in arr],
                         [bson.TYPE_INT32, bson.TYPE_STRING, bson.TYPE_BOOLEAN,
                          bson.TYPE_NULL, bson.TYPE_INT64])
        self.assertEqual(arr[0].value, 1)
        self.assertEqual(arr[4].value, 99)
        self.assertEqual(p.get("bin").value["subtype"], 0x80)

    def test_frame_reader_multi_doc_offsets(self):
        stream = io.BytesIO(self.doc + self.doc)
        frames = list(bson.FrameReader(stream).frames())
        self.assertEqual(len(frames), 2)
        self.assertEqual(frames[0].index, 0)
        self.assertEqual(frames[1].index, 1)
        self.assertEqual(frames[1].stream_offset, len(self.doc))
        self.assertEqual(frames[0].data, self.doc)

    def test_frame_reader_with_sink(self):
        sink = io.BytesIO()
        list(bson.FrameReader(io.BytesIO(self.doc + self.doc), sink=sink).frames())
        self.assertEqual(sink.getvalue(), self.doc + self.doc)

    def test_top_level_deleted_optional(self):
        d1 = enc([("_id", "a"), ("rev", bson.Int64(0)), ("deleted", True)])
        d2 = enc([("_id", "b"), ("rev", bson.Int64(0)), ("deleted", False)])
        self.assertEqual(bson.validate_top_level(bson.parse_document(d1))[2], True)
        self.assertEqual(bson.validate_top_level(bson.parse_document(d2))[2], False)

    def test_int64_boundary_values(self):
        for v in (0, 2**63 - 1, -(2**63)):
            d = enc([("_id", "z"), ("rev", bson.Int64(v))])
            p = bson.parse_document(d)
            self.assertEqual(p.get("rev").value, v)


class MalformedTests(unittest.TestCase):
    def _expect(self, frame, fragment):
        with self.assertRaises(bson.BSONValidationError) as ctx:
            bson.parse_document(frame)
        self.assertIn(fragment, ctx.exception.reason)
        self.assertGreaterEqual(ctx.exception.offset, 0)

    def test_unknown_type(self):
        body = bytearray()
        body.append(0x11)  # Timestamp，不在白名单
        body.extend(b"x\x00" + b"\x00" * 8)
        body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
        body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little"))
        body.append(0)
        frame = (len(body) + 4).to_bytes(4, "little") + bytes(body)
        self._expect(frame, "非法的元素类型")

    def test_inner_container_overflows_parent(self):
        good = enc([("a", 1)])
        inflated = (len(good) + 100).to_bytes(4, "little") + good[4:]
        body = bytearray(b"\x03inner\x00") + inflated
        body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
        body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little"))
        body.append(0)
        frame = (len(body) + 4).to_bytes(4, "little") + bytes(body)
        self._expect(frame, "越出父边界")

    def test_duplicate_key(self):
        body = bytearray()
        for v in (1, 2):
            body.append(0x10)
            body.extend(b"k\x00")
            body.extend(v.to_bytes(4, "little"))
        body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
        body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little"))
        body.append(0)
        frame = (len(body) + 4).to_bytes(4, "little") + bytes(body)
        self._expect(frame, "同层重名键")

    def test_truncated_frame(self):
        d = enc([("_id", "cut"), ("rev", bson.Int64(1)), ("note", "abcdef")])
        with self.assertRaises(bson.BSONValidationError) as ctx:
            bson.parse_document(d[:-5])
        self.assertIn("截断", ctx.exception.reason)

    def test_truncated_stream(self):
        d = enc([("_id", "cut"), ("rev", bson.Int64(1))])
        with self.assertRaises(bson.BSONValidationError):
            list(bson.FrameReader(io.BytesIO(d[: len(d) - 3])).frames())

    def test_bad_utf8(self):
        payload = b"\xff\xfe\x00"
        body = bytearray(b"\x02name\x00")
        body.extend(len(payload).to_bytes(4, "little"))
        body.extend(payload)
        body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
        body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little"))
        body.append(0)
        frame = (len(body) + 4).to_bytes(4, "little") + bytes(body)
        self._expect(frame, "UTF-8")

    def test_bad_boolean_byte(self):
        # 手工把布尔字节改成 0x02
        d = bytearray(enc([("_id", "z"), ("rev", bson.Int64(1)), ("flag", True)]))
        idx = d.find(b"\x08flag\x00")
        d[idx + len(b"\x08flag\x00")] = 0x02
        self._expect(bytes(d), "布尔值必须")

    def test_array_bad_index(self):
        good = enc([("_id", "z"), ("rev", bson.Int64(1)), ("a", [10, 20])])
        bad = bytearray(good)
        # 把数组第二个键 "1" 改成 "2"
        marker = b"\x101\x00"
        pos = bad.find(marker)
        bad[pos + 1] = ord("2")
        self._expect(bytes(bad), "数组键名")

    def test_negative_string_length(self):
        body = bytearray(b"\x02s\x00")
        body.extend((-1).to_bytes(4, "little", signed=True))
        body.extend(b"\x02_id\x00" + b"\x04\x00\x00\x00z\x00\x00")
        body.extend(b"\x12rev\x00" + (1).to_bytes(8, "little"))
        body.append(0)
        frame = (len(body) + 4).to_bytes(4, "little") + bytes(body)
        self._expect(frame, "字符串长度非法")

    def test_oversize_declared_length(self):
        huge = (bson.MAX_DOC_BYTES + 1).to_bytes(4, "little") + b"\x00" * 64
        with self.assertRaises(bson.BSONValidationError) as ctx:
            list(bson.FrameReader(io.BytesIO(huge)).frames())
        self.assertIn("超过单篇上限", ctx.exception.reason)

    def test_length_field_too_small(self):
        d = enc([("_id", "z"), ("rev", bson.Int64(1))])
        bad = (3).to_bytes(4, "little") + d[4:]
        with self.assertRaises(bson.BSONValidationError):
            bson.parse_document(bad)

    def test_trailing_bytes(self):
        d = enc([("_id", "z"), ("rev", bson.Int64(1))])
        # 改大顶层长度但不补字节 -> 截断；追加字节但不改长度 -> 长度不一致
        with self.assertRaises(bson.BSONValidationError):
            bson.parse_document(d + b"\x00")

    def test_exactly_16mib_accepted_over_by_one_rejected(self):
        # 用大字符串把单篇撑到恰好 16 MiB
        base = enc([("_id", "z"), ("rev", bson.Int64(1)), ("pad", "")])
        gap = bson.MAX_DOC_BYTES - len(base)  # 还需补的字节数（字符串内容的字符数）
        exact = enc(
            [("_id", "z"), ("rev", bson.Int64(1)), ("pad", "a" * gap)]
        )
        self.assertEqual(len(exact), bson.MAX_DOC_BYTES)
        bson.parse_document(exact)  # 不抛异常即通过
        frames = list(bson.FrameReader(io.BytesIO(exact)).frames())
        self.assertEqual(len(frames), 1)

        # 再加一个字节即超限（改长度头声明）
        over = bytearray(exact)
        new_len = bson.MAX_DOC_BYTES + 1
        over[:4] = new_len.to_bytes(4, "little")
        with self.assertRaises(bson.BSONValidationError) as ctx:
            list(bson.FrameReader(io.BytesIO(bytes(over))).frames())
        self.assertIn("超过单篇上限", ctx.exception.reason)

    def test_depth_limit(self):
        # 手工嵌套超过 MAX_DEPTH 层文档
        inner = enc([("leaf", 1)])
        depth = bson.MAX_DEPTH + 5
        frame = inner
        for i in range(depth):
            body = bytearray([bson.TYPE_DOCUMENT]) + f"d{i}".encode() + b"\x00" + frame
            body.append(0)
            frame = (len(body) + 4).to_bytes(4, "little") + bytes(body)
        with self.assertRaises(bson.BSONValidationError) as ctx:
            bson.parse_document(frame)
        self.assertIn("嵌套深度", ctx.exception.reason)


class TopLevelSemanticTests(unittest.TestCase):
    def test_missing_rev(self):
        d = enc([("_id", "z")])
        with self.assertRaises(bson.BSONValidationError) as ctx:
            bson.validate_top_level(bson.parse_document(d))
        self.assertIn("rev", ctx.exception.reason)

    def test_rev_wrong_type(self):
        d = enc([("_id", "z"), ("rev", 5)])  # int32 而非 int64
        with self.assertRaises(bson.BSONValidationError) as ctx:
            bson.validate_top_level(bson.parse_document(d))
        self.assertIn("int64", ctx.exception.reason)

    def test_negative_rev(self):
        d = enc([("_id", "z"), ("rev", bson.Int64(-1))])
        with self.assertRaises(bson.BSONValidationError) as ctx:
            bson.validate_top_level(bson.parse_document(d))
        self.assertIn("非负", ctx.exception.reason)

    def test_empty_id(self):
        d = enc([("_id", ""), ("rev", bson.Int64(1))])
        with self.assertRaises(bson.BSONValidationError) as ctx:
            bson.validate_top_level(bson.parse_document(d))
        self.assertIn("_id", ctx.exception.reason)

    def test_missing_id(self):
        d = enc([("rev", bson.Int64(1))])
        with self.assertRaises(bson.BSONValidationError):
            bson.validate_top_level(bson.parse_document(d))

    def test_deleted_wrong_type(self):
        d = enc([("_id", "z"), ("rev", bson.Int64(1)), ("deleted", 1)])
        with self.assertRaises(bson.BSONValidationError) as ctx:
            bson.validate_top_level(bson.parse_document(d))
        self.assertIn("deleted", ctx.exception.reason)


if __name__ == "__main__":
    unittest.main(verbosity=2)
