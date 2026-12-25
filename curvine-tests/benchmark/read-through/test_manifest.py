import unittest

from manifest import freeze, unique


class ManifestTest(unittest.TestCase):
    def test_boundary_and_mount_override(self):
        for b in (2**20, 2**24):
            lengths = (0, 1, b - 1, b, b + 1, 2*b, 2*b + 1)
            files = {str(n): n for n in lengths}
            result = freeze(files, b)
            self.assertEqual(result["single"]["files"], 3)
            self.assertEqual(result["single"]["bytes"], 2*b)
            self.assertEqual(result["multi"]["files"], 3)
            self.assertEqual(result["multi"]["bytes"], 5*b + 2)
            self.assertEqual(result["empty"]["files"], 1)
            changed = freeze(files, 2*b)
            self.assertEqual(changed["multi"]["files"], 1)
            self.assertEqual(changed["all"], result["all"])

    def test_unique_coverage(self):
        files = unique([("a", 3), ("a", 3), ("b", 7), ("c", 20)])
        result = freeze(files, 7, {"a": 3, "b": 6, "extra": 4})
        all_files = result["all"]
        self.assertEqual((all_files["files"], all_files["bytes"]), (3, 30))
        self.assertEqual((all_files["ready_files"], all_files["ready_bytes"]), (1, 3))
        self.assertEqual(result["multi"]["ready_files"], 0)
        reordered = dict(reversed(list(files.items())))
        self.assertEqual(freeze(reordered, 7)["all"]["sha256"], all_files["sha256"])
        self.assertNotEqual(freeze({**files, "c": 21}, 7)["all"]["sha256"],
                            all_files["sha256"])

    def test_invalid_inputs(self):
        for rows in ([("a", 3), ("a", 4)], [("a", None)], [("a", -1)], [("", 1)]):
            with self.assertRaises(ValueError):
                unique(rows)
        with self.assertRaises(ValueError):
            freeze({"a": 1}, 0)
        with self.assertRaises(ValueError):
            freeze({}, 1)


if __name__ == "__main__":
    unittest.main()
