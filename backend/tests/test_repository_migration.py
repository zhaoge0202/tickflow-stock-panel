"""旧仓库导入与新模块保持同一运行时状态，避免二开补丁作用于旧副本。"""
import app.repository as repository
import app.tickflow.repository as legacy_repository


def test_legacy_repository_import_uses_same_classes_and_patch_state(monkeypatch):
    assert legacy_repository is repository
    assert legacy_repository.DataStore is repository.DataStore
    assert legacy_repository.KlineRepository is repository.KlineRepository
    monkeypatch.setattr(legacy_repository, "_HISTORY_SYMBOL_BATCH_SIZE", 7)
    assert repository._HISTORY_SYMBOL_BATCH_SIZE == 7
