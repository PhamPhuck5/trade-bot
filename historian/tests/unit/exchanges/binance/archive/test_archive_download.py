
import pytest

from historian.exchanges.binance.archive.download import ArchiveDeferred, ScratchBudget


def test_scratch_budget_admission_is_bounded() -> None:
    budget = ScratchBudget(min_free_bytes=100, min_free_ratio=0.1, hard_cap=500)
    assert budget.admitted_bytes(1000, 800) == 500
    assert budget.admitted_bytes(1000, 150) == 50
    with pytest.raises(ArchiveDeferred):
        budget.admitted_bytes(1000, 100)
