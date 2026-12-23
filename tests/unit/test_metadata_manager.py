"""Unit tests for FileMetadataManager."""

from pathlib import Path

from mini_marmaray.common.metadata import FileMetadataManager


def test_load_missing_metadata_returns_empty_dict(tmp_path: Path) -> None:
    manager = FileMetadataManager(tmp_path / "job_meta.json")
    assert manager.load_metadata() == {}
    assert manager.get("last_offset", 0) == 0


def test_save_and_reload_metadata(tmp_path: Path) -> None:
    meta_file = tmp_path / "nested" / "job_meta.json"
    writer = FileMetadataManager(meta_file)
    writer.set("last_offset", 42)
    writer.set("batch_id", "batch-001")
    writer.save_metadata()

    assert meta_file.exists()
    assert not meta_file.with_suffix(".json.tmp").exists()

    reader = FileMetadataManager(meta_file)
    loaded = reader.load_metadata()
    assert loaded == {"batch_id": "batch-001", "last_offset": 42}
    assert reader.get("last_offset") == 42
