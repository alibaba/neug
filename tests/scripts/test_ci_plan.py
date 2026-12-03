import unittest

from scripts.ci_plan import resolve


class CiPlanTest(unittest.TestCase):
    def test_all_versions_are_filtered_only_for_windows_arm64(self):
        plan = resolve()
        for row in plan["matrix"]:
            with self.subTest(platform=row["platform"]):
                if row["platform"] == "windows-arm64":
                    self.assertEqual(row["python_versions"][0], "3.11")
                    self.assertTrue(
                        all(int(v.split(".")[1]) >= 11 for v in row["python_versions"])
                    )
                    self.assertTrue(row["python_spec"].startswith("3.11-"))
                else:
                    self.assertEqual(row["python_versions"], plan["python_versions"])
                    self.assertEqual(row["python_spec"], plan["python_spec"])
        self.assertIn("3.8", plan["python_versions"])
        self.assertIn("cp38-*", plan["cibw_build"])

    def test_explicit_version_selections(self):
        for selection, expected in (
            ("3.10-3.12", ["3.11", "3.12"]),
            ('["3.8", "3.11"]', ["3.11"]),
            ("3.11", ["3.11"]),
        ):
            with self.subTest(selection=selection):
                row = resolve("windows-arm64", selection)["matrix"][0]
                self.assertEqual(row["python_versions"], expected)
                self.assertEqual(
                    row["python_spec"],
                    expected[0] if len(expected) == 1 else "3.11-3.12",
                )

    def test_empty_arm64_selection_fails_during_planning(self):
        for selection in ("3.10", "3.8-3.10", '["3.8", "3.9"]'):
            with self.subTest(selection=selection):
                with self.assertRaisesRegex(ValueError, "Windows ARM64 requires"):
                    resolve("windows-arm64", selection)
                self.assertEqual(
                    resolve("windows-x86_64", selection)["matrix"][0][
                        "python_versions"
                    ],
                    resolve("windows-x86_64", selection)["python_versions"],
                )


if __name__ == "__main__":
    unittest.main()
