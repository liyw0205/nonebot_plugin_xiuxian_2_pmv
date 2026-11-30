"""Connection boundary for importing historical SQLite pet snapshots."""

import sqlite3


def open_pet_import_connection(path):
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    return connection
