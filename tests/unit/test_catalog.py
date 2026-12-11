"""The catalog lists the specs and states the lineage that the specs carry (ADR-023)."""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pytest

from featureforge.catalog import build_catalog, describe_entry
from featureforge.cli import main

ROOT = Path(__file__).resolve().parents[2]
SPECS = ROOT / "feature_repo" / "specs"
LABELS = ROOT / "feature_repo" / "labels"


def repo_catalog():
    return build_catalog(sorted(SPECS.glob("*.yaml")), sorted(LABELS.glob("*.yaml")))


def run(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["featureforge", *args])
    with pytest.raises(SystemExit) as exc:
        main()
    return exc.value.code


def directories():
    return ["--specs-dir", str(SPECS), "--labels-dir", str(LABELS)]


def test_the_repository_specs_form_a_clean_catalog():
    entries, errors = repo_catalog()
    assert errors == []
    kinds = [entry.kind for entry in entries]
    assert kinds.count("feature") == len(list(SPECS.glob("*.yaml")))
    assert kinds.count("label") == len(list(LABELS.glob("*.yaml")))


def test_a_feature_entry_names_its_stores():
    entries, _ = repo_catalog()
    entry = next(entry for entry in entries if entry.kind == "feature")
    edges = describe_entry(entry, entries)["lineage"]["edges"]
    assert f"{entry.name} -> online:{entry.online_store}" in edges
    assert f"{entry.name} -> offline:{entry.offline_table}" in edges


def test_a_name_in_two_files_is_an_error(tmp_path):
    source = sorted(SPECS.glob("*.yaml"))[0]
    first, second = tmp_path / "a.yaml", tmp_path / "b.yaml"
    shutil.copy(source, first)
    shutil.copy(source, second)
    entries, errors = build_catalog([first, second], [])
    assert len(entries) == 1
    assert len(errors) == 1 and "appears in" in errors[0]


def test_an_invalid_file_is_reported(tmp_path):
    bad = tmp_path / "bad.yaml"
    bad.write_text("name: x\n", encoding="utf-8")
    entries, errors = build_catalog([bad], [])
    assert entries == []
    assert len(errors) == 1 and str(bad) in errors[0]


def test_list_prints_every_spec_as_json(monkeypatch, capsys):
    code = run(monkeypatch, "catalog", "list", "--format", "json", *directories())
    printed = json.loads(capsys.readouterr().out)
    assert code == 0
    assert len(printed) == len(repo_catalog()[0])


def test_describe_prints_the_lineage(monkeypatch, capsys):
    name = repo_catalog()[0][0].name
    code = run(monkeypatch, "catalog", "describe", name, "--format", "json", *directories())
    printed = json.loads(capsys.readouterr().out)
    assert code == 0
    assert printed["name"] == name and printed["lineage"]["edges"]


def test_describe_of_an_unknown_name_exits_with_2(monkeypatch, capsys):
    code = run(monkeypatch, "catalog", "describe", "no_such_spec", *directories())
    assert code == 2
    assert "no_such_spec" in capsys.readouterr().err


def test_list_as_a_table_exits_with_0(monkeypatch):
    monkeypatch.setenv("COLUMNS", "220")
    assert run(monkeypatch, "catalog", "list", *directories()) == 0
