"""put_inputs: files inside dataset.plain_dir are uploaded from the container mount, never docker-cp'd."""
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from etl import hadoop_util


class PutInputsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.plain = root / "plain"
        self.plain.mkdir()
        self.inside = self.plain / "NASA_access_log_Jul95"
        self.inside.write_bytes(b"x\n")
        self.outside = root / "sample.log"
        self.outside.write_bytes(b"y\n")
        self.cfg = {
            "dataset": {"plain_dir": str(self.plain)},
            "hadoop": {"container_name": "c", "docker_cmd": "docker", "host_data_mount": "/data/plain",
                       "hdfs_input_dir": "/in", "input_name_format": "{rank:02d}_{name}"},
        }

    def _run(self, files):
        calls = []
        with mock.patch.object(hadoop_util, "run_in_container", side_effect=lambda cfg, cmd, **k: calls.append(cmd)), \
                mock.patch.object(hadoop_util.subprocess, "run") as sp:
            sp.return_value = mock.Mock(returncode=0, stderr="")
            out = hadoop_util.put_inputs(self.cfg, [str(f) for f in files], hdfs_dir="/in/run")
        return out, calls, sp

    def test_file_inside_plain_dir_uses_the_mount_without_docker_cp(self):
        out, calls, sp = self._run([self.inside])
        sp.assert_not_called()
        self.assertEqual(out, ["/in/run/00_NASA_access_log_Jul95"])
        self.assertIn(["hdfs", "dfs", "-put", "-f", "/data/plain/NASA_access_log_Jul95",
                       "/in/run/00_NASA_access_log_Jul95"], calls)

    def test_file_outside_plain_dir_is_copied_in_first(self):
        out, calls, sp = self._run([self.outside])
        sp.assert_called_once()
        self.assertEqual(sp.call_args[0][0][:2], ["docker", "cp"])
        self.assertIn(["hdfs", "dfs", "-put", "-f", "/tmp/00_sample.log", "/in/run/00_sample.log"], calls)


if __name__ == "__main__":
    unittest.main()


class HiveStartupMarkerTest(unittest.TestCase):
    def test_marker_is_parsed_and_absent_marker_gives_none(self):
        from etl.pipelines.hive_pipeline import parse_startup_sec
        self.assertEqual(parse_startup_sec("noise\nHIVE_STARTUP_MS=84512\n1995-07-01\t200\n"), 84.512)
        self.assertIsNone(parse_startup_sec("1995-07-01\t200\n"))
        self.assertIsNone(parse_startup_sec("HIVE_STARTUP_MS=abc"))
        self.assertIsNone(parse_startup_sec(None))
