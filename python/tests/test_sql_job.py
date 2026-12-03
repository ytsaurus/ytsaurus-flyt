"""Shipping of a Flink SQL script as a file of the operation."""

from pathlib import Path

from ytsaurus_flyt.sql_job import upload_sql_script


def test_upload_sql_script_ships_a_temporary_operation_file(tmp_path: Path) -> None:
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT 1;", encoding="utf-8")

    class FakeYt:
        def __init__(self):
            self.files, self.removed = {}, []

        def mkdir(self, path, recursive):
            pass

        def write_file(self, path, stream):
            self.files[path] = stream.read()

        def remove(self, path, recursive, force):
            self.removed.append(path)

    yt = FakeYt()
    with upload_sql_script(yt, str(sql)) as script:
        tmp_dir = script.rsplit("/", 1)[0]
        assert script == f"{tmp_dir}/script.sql"
        assert yt.files == {script: b"SELECT 1;"}
        assert yt.removed == []
    assert yt.removed == [tmp_dir]
