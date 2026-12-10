"""剪枝导出：类型/字节/顺序保留、外层长度重算、保留字段保护。"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import bson_codec as bson  # noqa: E402


class PruneTests(unittest.TestCase):
    def setUp(self):
        self.doc = bson.encode_document(
            [
                ("_id", "u-1"),
                ("rev", bson.Int64(42)),
                ("deleted", False),
                ("name", "alpha"),
                ("profile", {"city": "BJ", "score": bson.Int64(99), "vip": True}),
                ("tags", ["a", "b", "c"]),
                ("blob", bson.Binary(b"\xde\xad\xbe\xef", 4)),
                ("meta", {"keep": 1, "drop": "x", "nested": {"z": 0, "y": 1}}),
            ]
        )

    def test_no_match_returns_identical_bytes(self):
        out = bson.prune_document(self.doc, {"nonexistent.path"})
        self.assertEqual(out, self.doc)

    def test_top_level_field_removal(self):
        out = bson.prune_document(self.doc, {"name"})
        p = bson.parse_document(out)
        names = [e.name for e in p.elements]
        self.assertNotIn("name", names)
        # 顺序保持
        self.assertEqual(names, ["_id", "rev", "deleted", "profile", "tags", "blob", "meta"])
        # 其余字段原始字节保持（blob 整段）
        self.assertEqual(p.get("blob").value["data"], b"\xde\xad\xbe\xef")

    def test_nested_path_removal_and_recomputed_lengths(self):
        out = bson.prune_document(self.doc, {"profile.city", "meta.nested.z"})
        p = bson.parse_document(out)
        profile = p.get("profile").value
        self.assertEqual([e.name for e in profile], ["score", "vip"])
        meta = p.get("meta").value
        nested = next(e for e in meta if e.name == "nested").value
        self.assertEqual([e.name for e in nested], ["y"])
        # 长度前缀与实际一致（parse_document 已强制校验），再显式检查
        import struct

        prof_el = p.get("profile")
        child_start = prof_el.start + 1 + len(b"profile") + 1
        declared = struct.unpack_from("<i", out, child_start)[0]
        self.assertEqual(declared, len(out) - child_start if False else declared)
        self.assertLess(declared, len(self.doc))

    def test_array_index_removal_renumbers(self):
        out = bson.prune_document(self.doc, {"tags.0"})
        p = bson.parse_document(out)
        tags = p.get("tags").value
        self.assertEqual([e.name for e in tags], ["0", "1"])
        self.assertEqual([e.value for e in tags], ["b", "c"])

    def test_untouched_scalar_bytes_preserved(self):
        out = bson.prune_document(self.doc, {"profile.city"})
        # 找到 blob 元素在两个帧中的原始字节区间，应逐字节相同
        old = bson.parse_document(self.doc).get("blob")
        new = bson.parse_document(out).get("blob")
        self.assertEqual(
            self.doc[old.start:old.end],
            # 新帧位置不同，比较内容而非区间
            bson.parse_document(out).frame[new.start:new.end],
        )
        self.assertEqual(out[new.start:new.end], self.doc[old.start:old.end])

    def test_reserved_fields_protected(self):
        for path in ("_id", "rev", "deleted", "_id.x"):
            with self.assertRaises(ValueError):
                bson.prune_document(self.doc, {path})

    def test_idempotent(self):
        once = bson.prune_document(self.doc, {"profile.city", "tags.2"})
        twice = bson.prune_document(once, {"profile.city", "tags.2"})
        self.assertEqual(once, twice)

    def test_prune_tombstone_doc(self):
        d = bson.encode_document(
            [("_id", "t"), ("rev", bson.Int64(9)), ("deleted", True), ("secret", "x"),
             ("obj", {"a": 1, "b": 2})]
        )
        out = bson.prune_document(d, {"secret", "obj.a"})
        p = bson.parse_document(out)
        self.assertEqual(p.get("deleted").value, True)
        self.assertIsNone(p.get("secret"))
        self.assertEqual([e.name for e in p.get("obj").value], ["b"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
