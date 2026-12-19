import cht_purge


def test_package_exposes_version() -> None:
    assert cht_purge.__version__ == "0.1.0"
