import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

from jsonflow_to_pyspark import (
    _pipeline_configs,
    _run_graphify,
    PLACEHOLDER_COMMUNITY,
)


class RunJsonFlowGraphifyTests(unittest.TestCase):
    def test_pipeline_discovery_only_reads_config_folders(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "finance").mkdir()
            (root / "graphify-out").mkdir()
            (root / "finance" / "job.json").touch()
            (root / "graphify-out" / "graph.json").touch()

            self.assertEqual(
                [path.relative_to(root).as_posix() for path in _pipeline_configs(root)],
                ["finance/job.json"],
            )

    def test_graphify_extracts_then_labels_with_selected_backend(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            output_directory = root / "graphify-out"
            output_directory.mkdir()
            (output_directory / "GRAPH_REPORT.md").write_text(
                '### Community 0 - "PySpark input handling"\n',
                encoding="utf-8",
            )

            with patch("jsonflow_to_pyspark.subprocess.run") as run:
                _run_graphify(root, "graphify", "ollama", "test-model")

            self.assertEqual(
                run.call_args_list,
                [
                    call(
                        [
                            "graphify",
                            "extract",
                            ".",
                            "--code-only",
                            "--force",
                            "--exclude",
                            "*.json",
                            "--exclude",
                            "graphify-out",
                            "--exclude",
                            ".venv",
                        ],
                        cwd=root,
                        check=True,
                    ),
                    call(
                        [
                            "graphify",
                            "label",
                            ".",
                            "--backend",
                            "ollama",
                            "--model",
                            "test-model",
                        ],
                        cwd=root,
                        check=True,
                    ),
                ],
            )

    def test_placeholder_community_names_are_reported_as_failure(self):
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            output_directory = root / "graphify-out"
            output_directory.mkdir()
            (output_directory / "GRAPH_REPORT.md").write_text(
                '### Community 0 - "Community 0"\n',
                encoding="utf-8",
            )

            with patch("jsonflow_to_pyspark.subprocess.run"):
                with self.assertRaisesRegex(RuntimeError, "without naming"):
                    _run_graphify(root, "graphify", None, None)

        self.assertRegex('### Community 0 - "Community 0"', PLACEHOLDER_COMMUNITY)


if __name__ == "__main__":
    unittest.main()
