"""The values a store keeps to send only what changed."""

from __future__ import annotations

from substantial.stores import kept as module
from substantial.stores.kept import PART_BYTES, Kept, changed


def test_a_value_is_compared_by_parts() -> None:
    old = b"\7" * 2500
    new = old[:1100] + b"\x08" + old[1101:] + b"\x09" * 100
    assert changed(new, old) == [(1, new[1024:2048]), (2, new[2048:])]
    assert changed(old, old) == []
    assert len(changed(old, None)) == 3
    assert changed(old[:2000], old) == [(1, old[1024:2000])]
    assert changed(b"", None) == [(0, b"")]
    assert len(changed(new[:2048], old)) == 1


def test_a_store_keeps_a_bounded_size_of_the_values_it_wrote(monkeypatch) -> None:
    monkeypatch.setattr(module, "KEPT_BYTES", 10_000)
    kept = Kept()
    kept.wrote("a", "1", bytes(6000), None)
    kept.wrote("b", "1", bytes(4000), None)
    kept.wrote("a", "2", bytes(5000), None)
    assert kept.get("a", "1") is None and kept.get("a", "2") is not None
    kept.wrote("c", "1", bytes(2000), None)
    assert kept.get("b", "1") is None, "the one written longest ago"
    assert kept.get("a", "2") is not None and kept.get("c", "1") is not None
    assert kept._bytes == 7000
    kept.wrote("c", "2", bytes(2000), 1)
    kept.wrote("d", "1", bytes(PART_BYTES), None)
    assert kept.get("c", "2") is None and kept.get("d", "1") is None
    kept.wrote("e", "1", bytes(10_001), None)
    assert not kept._values and kept._bytes == 0
