"""
Spy on OpenSearch client.bulk calls without mocking them.

Each call is delegated to the real client; the spy records the document ids sent in update statements and the
per-item results OpenSearch returned (e.g. "updated", "noop", "created").
"""
import json
from dataclasses import dataclass
from dataclasses import field
from typing import List


@dataclass
class BulkCall:
    index: str
    update_ids: List[str]
    results: List[str]


@dataclass
class BulkSpy:
    calls: List[BulkCall] = field(default_factory=list)

    def clear(self) -> None:
        self.calls.clear()

    @property
    def update_ids(self) -> List[List[str]]:
        return [call.update_ids for call in self.calls]

    @property
    def results(self) -> List[str]:
        return [result for call in self.calls for result in call.results]

    def assert_no_writes(self) -> None:
        """Every bulk item sent (if any) came back as a no-op, so no document changed."""
        non_noop = [r for r in self.results if r != "noop"]
        assert not non_noop, f"expected only noop bulk results, got {non_noop}"


def install_bulk_spy(client, monkeypatch) -> BulkSpy:
    spy = BulkSpy()
    real_bulk = client.bulk

    def bulk(*args, **kwargs):
        body = kwargs.get("body", args[0] if args else "")
        statements = [json.loads(line) for line in body.splitlines() if line.strip()]
        update_ids = [s["update"]["_id"] for s in statements if "update" in s]
        response = real_bulk(*args, **kwargs)
        results = [next(iter(item.values())).get("result", "error") for item in response.get("items", [])]
        spy.calls.append(BulkCall(index=kwargs.get("index", ""), update_ids=update_ids, results=results))
        return response

    monkeypatch.setattr(client, "bulk", bulk)
    return spy
