import pytest


@pytest.fixture(autouse=True)
def _doctest_chdir(request, tmp_path, monkeypatch):
    """Run doctests in a temp cwd so example* files do not trash the repo root."""
    doctest_plugin = request.config.pluginmanager.getplugin("doctest")
    if doctest_plugin is None:
        yield
        return
    if isinstance(request.node, doctest_plugin.DoctestItem):
        monkeypatch.chdir(tmp_path)
    yield
