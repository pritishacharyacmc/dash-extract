import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import sync_netstorage_to_gcs as sync_mod


SAMPLE_MPD = b"""<?xml version="1.0" encoding="UTF-8"?>
<MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" mediaPresentationDuration="PT4S">
  <Period>
    <AdaptationSet mimeType="video/mp4">
      <SegmentTemplate timescale="1" duration="2" startNumber="1"
                       initialization="init.mp4" media="seg-$Number%03d$.m4s?hdnts=tok"/>
      <Representation id="v1" bandwidth="800000"/>
      <Representation id="v2" bandwidth="1600000"/>
    </AdaptationSet>
  </Period>
</MPD>
"""


class FakeResponse:
    def __init__(self, content):
        self.content = content

    def raise_for_status(self):
        return None


class SyncNetStorageToGcsTest(unittest.TestCase):
    def test_url_to_netstorage_path_strips_domain_and_query(self):
        self.assertEqual(
            sync_mod.url_to_netstorage_path(
                "https://cdn.example.com/vod/title1/seg-001.m4s?hdnts=abc#frag"
            ),
            "vod/title1/seg-001.m4s",
        )
        self.assertEqual(
            sync_mod.url_to_netstorage_path("https://cdn.example.com/vod//title1/./init.mp4"),
            "vod/title1/init.mp4",
        )

    def test_url_to_netstorage_path_rejects_invalid_inputs(self):
        for bad in (
            "/vod/seg.m4s",
            "ftp://cdn.example.com/vod/seg.m4s",
            "https://cdn.example.com/",
            "https://cdn.example.com/vod/",
            "https://cdn.example.com/vod/../secret.m4s",
        ):
            with self.subTest(url=bad):
                with self.assertRaises(ValueError):
                    sync_mod.url_to_netstorage_path(bad)

    def test_validate_args(self):
        self.assertEqual(
            sync_mod.validate_args("acct.rsync.upload.akamai.com", "/123456/", "gs://my-bucket/dash/"),
            ("123456", "gs://my-bucket/dash"),
        )
        for args in (
            ("sshacs@host", "123456", "gs://bucket"),
            ("host/path", "123456", "gs://bucket"),
            ("host", "123/456", "gs://bucket"),
            ("host", "123456", "https://bucket"),
            ("host", "123456", "gs://"),
        ):
            with self.subTest(args=args):
                with self.assertRaises(ValueError):
                    sync_mod.validate_args(*args)

    def test_build_commands(self):
        rsync_cmd = sync_mod.build_rsync_command(
            "acct.rsync.upload.akamai.com",
            "123456",
            "/tmp/my key.pem",
            Path("/tmp/job/files.txt"),
            Path("/tmp/job/data"),
        )
        self.assertEqual(
            rsync_cmd,
            [
                "rsync",
                "-av",
                "--partial",
                "--files-from=/tmp/job/files.txt",
                "-e",
                "ssh -i '/tmp/my key.pem' -o BatchMode=yes",
                "sshacs@acct.rsync.upload.akamai.com:/123456/",
                "/tmp/job/data/",
            ],
        )

        gcs_cmd = sync_mod.build_gcs_rsync_command(Path("/tmp/job/data"), "gs://my-bucket/out")
        self.assertEqual(
            gcs_cmd,
            ["gcloud", "storage", "rsync", "--recursive", "/tmp/job/data", "gs://my-bucket/out"],
        )

    def test_sync_all_extracts_deduped_paths_syncs_and_checkpoints(self):
        extractor = sync_mod.load_dash_extractor()
        mpd_url = "https://cdn.example.com/vod/movie1/manifest.mpd"
        recorded_cmds = []
        recorded_files_list = []

        def fake_run(cmd, check):
            self.assertTrue(check)
            recorded_cmds.append(cmd)
            if cmd[0] == "rsync":
                files_from = Path(next(a.split("=", 1)[1] for a in cmd if a.startswith("--files-from=")))
                data_dir = Path(cmd[-1])
                self.assertNotIn(data_dir, files_from.parents)
                recorded_files_list.append(files_from.read_text(encoding="utf-8").splitlines())

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            input_file = tmp_path / "input.txt"
            completed_file = tmp_path / "completed.txt"
            staging_dir = tmp_path / "staging"
            input_file.write_text(mpd_url + "\n", encoding="utf-8")

            prev_cwd = os.getcwd()
            os.chdir(tmp_path)
            try:
                with mock.patch.object(sync_mod.requests, "get", return_value=FakeResponse(SAMPLE_MPD)), \
                     mock.patch.object(sync_mod.subprocess, "run", side_effect=fake_run):
                    failures = sync_mod.sync_all(
                        input_file=input_file,
                        completed_file=completed_file,
                        netstorage_host="acct.rsync.upload.akamai.com",
                        cp_code="123456",
                        ssh_key="/keys/id_rsa",
                        gcs_dest="gs://my-bucket/vod/",
                        staging_dir=staging_dir,
                        extractor=extractor,
                    )
                    # Second run should skip the completed MPD.
                    failures_rerun = sync_mod.sync_all(
                        input_file=input_file,
                        completed_file=completed_file,
                        netstorage_host="acct.rsync.upload.akamai.com",
                        cp_code="123456",
                        ssh_key="/keys/id_rsa",
                        gcs_dest="gs://my-bucket/vod/",
                        staging_dir=staging_dir,
                        extractor=extractor,
                    )
            finally:
                os.chdir(prev_cwd)

            self.assertEqual(failures, 0)
            self.assertEqual(failures_rerun, 0)
            self.assertEqual(len(recorded_cmds), 2)
            self.assertEqual(recorded_cmds[0][0], "rsync")
            self.assertEqual(recorded_cmds[1][:4], ["gcloud", "storage", "rsync", "--recursive"])
            self.assertEqual(recorded_cmds[1][-1], "gs://my-bucket/vod")
            self.assertEqual(
                recorded_files_list,
                [[
                    "vod/movie1/manifest.mpd",
                    "vod/movie1/init.mp4",
                    "vod/movie1/seg-001.m4s",
                    "vod/movie1/seg-002.m4s",
                ]],
            )
            self.assertEqual(completed_file.read_text(encoding="utf-8").splitlines(), [mpd_url])
            self.assertFalse(sync_mod.staging_job_dir(staging_dir, mpd_url).exists())

    def test_sync_all_keeps_staging_on_upload_failure_and_continues(self):
        extractor = sync_mod.load_dash_extractor()
        url1 = "https://cdn.example.com/vod/fail/manifest.mpd"
        url2 = "https://cdn.example.com/vod/ok/manifest.mpd"
        fail_data_dir = None

        def fake_run(cmd, check):
            nonlocal fail_data_dir
            if cmd[0] == "gcloud" and Path(cmd[-2]) == fail_data_dir:
                raise subprocess.CalledProcessError(1, cmd)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            input_file = tmp_path / "input.txt"
            completed_file = tmp_path / "completed.txt"
            staging_dir = tmp_path / "staging"
            fail_data_dir = sync_mod.staging_job_dir(staging_dir, url1) / "data"
            input_file.write_text(f"{url1}\n{url2}\n", encoding="utf-8")

            prev_cwd = os.getcwd()
            os.chdir(tmp_path)
            try:
                with mock.patch.object(sync_mod.requests, "get", return_value=FakeResponse(SAMPLE_MPD)), \
                     mock.patch.object(sync_mod.subprocess, "run", side_effect=fake_run):
                    failures = sync_mod.sync_all(
                        input_file=input_file,
                        completed_file=completed_file,
                        netstorage_host="acct.rsync.upload.akamai.com",
                        cp_code="123456",
                        ssh_key="/keys/id_rsa",
                        gcs_dest="gs://my-bucket",
                        staging_dir=staging_dir,
                        extractor=extractor,
                    )
            finally:
                os.chdir(prev_cwd)

            self.assertEqual(failures, 1)
            self.assertTrue(sync_mod.staging_job_dir(staging_dir, url1).exists())
            self.assertFalse(sync_mod.staging_job_dir(staging_dir, url2).exists())
            self.assertEqual(completed_file.read_text(encoding="utf-8").splitlines(), [url2])

    def test_sync_all_dry_run_leaves_no_checkpoint_or_new_staging(self):
        extractor = sync_mod.load_dash_extractor()
        mpd_url = "https://cdn.example.com/vod/movie1/manifest.mpd"
        recorded_cmds = []

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            input_file = tmp_path / "input.txt"
            completed_file = tmp_path / "completed.txt"
            staging_dir = tmp_path / "staging"
            input_file.write_text(mpd_url + "\n", encoding="utf-8")

            prev_cwd = os.getcwd()
            os.chdir(tmp_path)
            try:
                with mock.patch.object(sync_mod.requests, "get", return_value=FakeResponse(SAMPLE_MPD)), \
                     mock.patch.object(sync_mod.subprocess, "run", side_effect=lambda cmd, check: recorded_cmds.append(cmd)):
                    failures = sync_mod.sync_all(
                        input_file=input_file,
                        completed_file=completed_file,
                        netstorage_host="acct.rsync.upload.akamai.com",
                        cp_code="123456",
                        ssh_key="/keys/id_rsa",
                        gcs_dest="gs://my-bucket",
                        staging_dir=staging_dir,
                        extractor=extractor,
                        dry_run=True,
                    )
            finally:
                os.chdir(prev_cwd)

            self.assertEqual(failures, 0)
            self.assertTrue(all("--dry-run" in cmd for cmd in recorded_cmds))
            self.assertFalse(completed_file.exists())
            self.assertFalse(sync_mod.staging_job_dir(staging_dir, mpd_url).exists())


if __name__ == "__main__":
    unittest.main()
