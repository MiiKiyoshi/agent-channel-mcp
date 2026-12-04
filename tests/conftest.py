import pytest

from agent_channel_mcp import plugin_monitor


@pytest.fixture(autouse=True)
def no_plugin_monitor(tmp_path, monkeypatch):
    """No plugin monitor runs for a test's session, whatever runs for the one running the tests:
    neither in this process nor in the servers and waiters it starts, which look for the Claude
    Code process above them and would find the one running the tests."""
    cache = tmp_path / "no-monitor-cache"
    monkeypatch.setenv("XDG_CACHE_HOME", str(cache))
    monkeypatch.setattr(plugin_monitor, "DIRECTORY", cache / "agent-channel-mcp" / "monitor")
