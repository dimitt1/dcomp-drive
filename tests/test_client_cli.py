"""Valida parsing e mensagens da CLI sem depender dos servidores."""

import json

import pytest
from typer.testing import CliRunner

from src.client.cli import app


@pytest.mark.parametrize(
    "command",
    ["put", "get", "rm", "mv", "ls", "mkdir", "stat", "cluster-status", "drain"],
)
def test_commands_have_help(command):
    result = CliRunner().invoke(app, [command, "--help"])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    "arguments",
    [
        ["--concurrency", "0", "ls"],
        ["--timeout", "0", "ls"],
        ["--node-url", "invalid", "ls"],
        ["put", "missing-local-file", "/remote"],
    ],
)
def test_cli_rejects_invalid_options(arguments):
    result = CliRunner().invoke(app, arguments)
    assert result.exit_code != 0


def test_ls_accepts_optional_positional_path(monkeypatch):
    seen = []

    async def fake_ls(self, path="/"):
        seen.append(path)
        return {"path": path, "entries": []}

    monkeypatch.setattr("src.client.transfer.DriveClient.ls", fake_ls)
    runner = CliRunner()
    for arguments in (["--json", "ls"], ["--json", "ls", "/dados"]):
        result = runner.invoke(app, arguments)
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["path"] == seen[-1]
    assert seen == ["/", "/dados"]

def test_cli_logs_are_structured_and_json_output_is_parseable(monkeypatch):
    from io import StringIO
    from src.client import cli
    from src.common.logger import get_logger

    stream = StringIO()
    monkeypatch.setattr(cli, "logger", get_logger("test.cli.rf12", stream=stream))

    async def list_directory(self, path):
        return {"path": path, "entries": []}

    monkeypatch.setattr("src.client.transfer.DriveClient.ls", list_directory)
    result = CliRunner().invoke(app, ["--json", "ls", "/dados"])
    assert result.exit_code == 0
    assert json.loads(result.stdout)["path"] == "/dados"
    events = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert [e["event"] for e in events] == ["command_started", "command_completed"]
    assert all(e["operation"] == "ls" and e["timestamp"] for e in events)
    assert events[-1]["duration_ms"] >= 0
