"""Guard reproducible play-by-play snapshots against silent source changes."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import environment


class SourceIntegrityTests(unittest.TestCase):
    def test_offline_missing_snapshot_does_not_download(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(environment, "RAW", Path(directory)),
            patch.object(environment.urllib.request, "urlretrieve") as download,
        ):
            with self.assertRaises(FileNotFoundError):
                environment.season(2025, offline=True)
            download.assert_not_called()

    def test_tampered_snapshot_is_rejected_before_parsing(self):
        with tempfile.TemporaryDirectory() as directory:
            snapshot = Path(directory) / "play_by_play_2025.parquet"
            snapshot.write_bytes(b"changed data")
            snapshot.with_suffix(".source.json").write_text(
                json.dumps({"url": "unexpected source", "sha256": "old hash"})
            )
            with (
                patch.object(environment, "RAW", Path(directory)),
                self.assertRaisesRegex(ValueError, "Source or hash mismatch"),
            ):
                environment.season(2025, offline=True)


if __name__ == "__main__":
    unittest.main()
