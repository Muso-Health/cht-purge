import importlib.util

if importlib.util.find_spec("psycopg") is None:  # pragma: no cover
    collect_ignore_glob = ["test_*.py"]
