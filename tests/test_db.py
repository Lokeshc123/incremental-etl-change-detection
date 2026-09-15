import unittest

from etl.db import connect


class TestDb(unittest.TestCase):
    def test_server_settings(self):
        with connect() as conn:
            wal_level, commit_ts, version = conn.execute(
                "select current_setting('wal_level'), current_setting('track_commit_timestamp'),"
                " current_setting('server_version')"
            ).fetchone()
        self.assertEqual(wal_level, "logical")
        self.assertEqual(commit_ts, "on")
        self.assertTrue(version.startswith("17.11"), version)


if __name__ == "__main__":
    unittest.main()
