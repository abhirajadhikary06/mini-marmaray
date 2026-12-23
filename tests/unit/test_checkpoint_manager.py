"""Unit tests for CheckpointManager and recovery offset resolution."""

from pathlib import Path

from mini_marmaray.common.metadata import CheckpointManager, FileMetadataManager


def test_recovery_offset_defaults_when_no_checkpoint(tmp_path: Path) -> None:
    meta = FileMetadataManager(tmp_path / "meta.json")
    manager = CheckpointManager(meta)

    assert manager.load_checkpoint() is None
    assert manager.get_recovery_offset(default_offset=0) == 0


def test_save_and_recover_checkpoint(tmp_path: Path) -> None:
    meta_path = tmp_path / "meta.json"
    writer = CheckpointManager(FileMetadataManager(meta_path))

    saved = writer.save_checkpoint(run_id="run-001", last_offset=250, extra={"partition": 0})
    assert saved.status == "committed"

    reader = CheckpointManager(FileMetadataManager(meta_path))
    recovered = reader.load_checkpoint()

    assert recovered is not None
    assert recovered.run_id == "run-001"
    assert recovered.last_offset == 250
    assert recovered.extra == {"partition": 0}
    assert reader.get_recovery_offset() == 250
