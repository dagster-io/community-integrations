import dagster_automatio


def test_version() -> None:
    assert isinstance(dagster_automatio.__version__, str)
    assert dagster_automatio.__version__
