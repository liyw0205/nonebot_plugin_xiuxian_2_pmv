"""Connection boundary for importing historical SQLite pet snapshots."""

from . import backend as db_backend


def open_pet_import_connection(path):
    connection = db_backend.open_sqlite(path)
    connection.row_factory = db_backend.Row
    return connection
