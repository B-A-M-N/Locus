import threading

import pytest

from gateway.admission_controller import AdmissionController
from gateway.admission_client_totals import AdmissionClientTotals


def test_client_totals_fold_oldest_and_restore_full_checkpoint():
    owner = AdmissionClientTotals(threading.RLock(), 3, AdmissionController.OTHER_CLIENT)
    for client in ("a", "b", "c"):
        owner.record(client)
    before = owner.checkpoint()

    owner.record("d")
    assert dict(owner.snapshot()) == {
        "b": 1, "c": 1, AdmissionController.OTHER_CLIENT: 1, "d": 1,
    }

    owner.restore(before)
    assert owner.checkpoint() == before
    assert dict(owner.snapshot()) == {"a": 1, "b": 1, "c": 1}
    with pytest.raises(TypeError):
        owner.snapshot()["new"] = 1
