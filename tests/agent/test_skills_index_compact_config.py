"""[tamako-local] agent.skills_index_compact: config-driven skills index demotion."""
import os
from types import SimpleNamespace

import pytest


def _agent(tmp_path, monkeypatch, raw):
    """A minimal agent whose skills dir is tmp_path/skills with two categories."""
    skills = tmp_path / "skills"
    for cat in ("creative", "messaging"):
        d = skills / cat
        d.mkdir(parents=True)
        (d / f"{cat}-demo").mkdir()
        (d / f"{cat}-demo" / "SKILL.md").write_text(
            "---\nname: {n}\ndescription: {n} demo skill for index tests\n---\n\nBody.\n".format(n=f"{cat}-demo"),
            encoding="utf-8")
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setattr("hermes_cli.config.load_config_readonly", lambda: {"agent": {"skills_index_compact": raw}})
    from agent.system_prompt import _skills_prompt
    agent = SimpleNamespace(valid_tool_names={"skills_list", "skill_view", "skill_manage"}, platform="cli")
    return _skills_prompt(agent)


def test_compact_list_demotes_only_listed_categories(tmp_path, monkeypatch):
    prompt = _agent(tmp_path, monkeypatch, ["creative"])
    assert "creative [names only]: creative-demo" in prompt
    # messaging keeps descriptions
    assert "messaging-demo demo skill for index tests" in prompt
    assert "messaging [names only]" not in prompt


def test_compact_empty_config_leaves_full_descriptions(tmp_path, monkeypatch):
    prompt = _agent(tmp_path, monkeypatch, [])
    assert "creative-demo demo skill for index tests" in prompt
    assert "[names only]" not in prompt


def test_compact_bad_type_is_ignored(tmp_path, monkeypatch):
    prompt = _agent(tmp_path, monkeypatch, "not-a-list")
    assert "creative-demo demo skill for index tests" in prompt
