import logging
import sys

import pytest
from pds.registrysweepers import driver


def _run_driver_with_args(monkeypatch, args, sweeper_kwargs=None):
    """
    Run the driver with stubbed sweepers and return the names of the sweepers called, in order.
    If a dict is provided as sweeper_kwargs, it is populated with the extra kwargs each sweeper was called with.
    """
    sweeper_calls = []

    def _make_sweeper(name):
        def _run(*, client, log_level, **kwargs):
            sweeper_calls.append(name)
            if sweeper_kwargs is not None:
                sweeper_kwargs[name] = kwargs

        return _run

    monkeypatch.setattr(driver, "configure_logging", lambda *args, **kwargs: None)
    monkeypatch.setattr(driver, "parse_log_level", lambda *_: logging.INFO)
    monkeypatch.setattr(driver, "get_opensearch_client_from_environment", lambda **kwargs: object())
    monkeypatch.setattr(driver, "is_dev_mode", lambda: False)
    monkeypatch.setattr(driver, "get_human_readable_elapsed_since", lambda *_: "0s")
    monkeypatch.setattr(driver, "limit_log_length", lambda text: text)

    monkeypatch.setitem(driver.SWEEPER_REGISTRY, "provenance", _make_sweeper("provenance"))
    monkeypatch.setitem(driver.SWEEPER_REGISTRY, "ancestry", _make_sweeper("ancestry"))
    monkeypatch.setitem(driver.SWEEPER_REGISTRY, "reindexer", _make_sweeper("reindexer"))
    monkeypatch.setitem(driver.SWEEPER_REGISTRY, "legacy-sync", _make_sweeper("legacy-sync"))

    monkeypatch.setattr(sys, "argv", ["registry-sweepers", *args])
    driver.run()

    return sweeper_calls


def test_run_with_no_flags_runs_default_sweepers(monkeypatch):
    sweeper_calls = _run_driver_with_args(monkeypatch, [])

    assert sweeper_calls == ["provenance", "ancestry", "reindexer"]


def test_run_add_legacy_sync(monkeypatch):
    sweeper_calls = _run_driver_with_args(monkeypatch, ["--add", "legacy-sync"])

    assert sweeper_calls == ["provenance", "ancestry", "reindexer", "legacy-sync"]


def test_run_add_does_not_duplicate_default_sweeper(monkeypatch):
    sweeper_calls = _run_driver_with_args(monkeypatch, ["--add", "legacy-sync", "ancestry"])

    assert sweeper_calls == ["provenance", "ancestry", "reindexer", "legacy-sync"]


def test_run_only_single_sweeper(monkeypatch):
    sweeper_calls = _run_driver_with_args(monkeypatch, ["--only", "ancestry"])

    assert sweeper_calls == ["ancestry"]


def test_run_only_multiple_sweepers(monkeypatch):
    sweeper_calls = _run_driver_with_args(monkeypatch, ["--only", "ancestry", "provenance"])

    assert sweeper_calls == ["ancestry", "provenance"]


def test_run_only_legacy_sync(monkeypatch):
    sweeper_calls = _run_driver_with_args(monkeypatch, ["--only", "legacy-sync"])

    assert sweeper_calls == ["legacy-sync"]


def test_dry_run_is_not_passed_by_default(monkeypatch):
    sweeper_kwargs = {}

    _run_driver_with_args(monkeypatch, ["--only", "legacy-sync"], sweeper_kwargs)

    assert "dry_run" not in sweeper_kwargs["legacy-sync"]


def test_dry_run_flag_is_passed_to_legacy_sync(monkeypatch):
    sweeper_kwargs = {}

    _run_driver_with_args(monkeypatch, ["--only", "legacy-sync", "--dry-run"], sweeper_kwargs)

    assert sweeper_kwargs["legacy-sync"]["dry_run"] is True


def test_dry_run_is_rejected_for_default_sweepers(monkeypatch):
    sweeper_calls = []

    with pytest.raises(SystemExit):
        sweeper_calls = _run_driver_with_args(monkeypatch, ["--dry-run"])

    assert sweeper_calls == []


def test_dry_run_is_rejected_when_any_selected_sweeper_does_not_support_it(monkeypatch):
    with pytest.raises(SystemExit):
        _run_driver_with_args(monkeypatch, ["--only", "legacy-sync", "ancestry", "--dry-run"])
