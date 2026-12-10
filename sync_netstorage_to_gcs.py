"""Download DASH manifests/segments from Akamai NetStorage and upload to GCS.

Reuses MPD parsing from dash-extract.py, pulls exact file lists per MPD from
Akamai NetStorage using Secure Rsync over SSH (--files-from), and syncs each
staged stream to Google Cloud Storage via `gcloud storage rsync`.
"""

import argparse
import hashlib
import importlib.util
from pathlib import Path
import posixpath
import shlex
import shutil
import subprocess
import sys
from urllib.parse import urlparse
from xml.etree import ElementTree as ET

import requests


def load_dash_extractor():
    """Load the sibling dash-extract.py script as a Python module."""
    module_path = Path(__file__).resolve().with_name("dash-extract.py")
    spec = importlib.util.spec_from_file_location("dash_extract", module_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Unable to load {module_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def url_to_netstorage_path(url):
    """Strip scheme, domain, query, and fragment to get a relative path under /<cp-code>/."""
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"Expected full HTTP(S) URL, got: {url!r}")
    raw_path = parsed.path.lstrip("/")
    if not raw_path or raw_path.endswith("/"):
        raise ValueError(f"URL does not point to a file: {url!r}")
    if ".." in raw_path.split("/"):
        raise ValueError(f"URL path contains parent traversal: {url!r}")
    normalized = posixpath.normpath(raw_path)
    if normalized in ("", "."):
        raise ValueError(f"URL does not point to a file: {url!r}")
    return normalized


def validate_args(netstorage_host, cp_code, gcs_dest):
    """Validate NetStorage host, CP code, and destination GCS URI."""
    if not netstorage_host or any(c in netstorage_host for c in ("@", ":", "/")) or netstorage_host.split() != [netstorage_host]:
        raise ValueError(f"Invalid NetStorage host: {netstorage_host!r}")
    cp = cp_code.strip("/")
    if not cp or "/" in cp or cp.split() != [cp]:
        raise ValueError(f"Invalid NetStorage CP code: {cp_code!r}")
    if not gcs_dest.startswith("gs://") or not gcs_dest[5:].split("/", 1)[0]:
        raise ValueError(f"Invalid GCS destination URI (expected gs://<bucket>[/prefix]): {gcs_dest!r}")
    return cp, gcs_dest.rstrip("/")


def fetch_mpd_paths(mpd_url, extractor, timeout=30):
    """Fetch an MPD over HTTPS and return deduplicated relative NetStorage paths."""
    # Matches dash-extract.py's convention for self-signed/misconfigured CDN certs.
    response = requests.get(mpd_url, verify=False, timeout=timeout)
    response.raise_for_status()
    root = ET.fromstring(response.content)
    urls = extractor.parse_mpd(mpd_url, root)
    return list(dict.fromkeys(url_to_netstorage_path(url) for url in urls))


def build_rsync_command(netstorage_host, cp_code, ssh_key, files_from, data_dir, dry_run=False):
    """Build the Akamai NetStorage Secure Rsync download command."""
    ssh_cmd = f"ssh -i {shlex.quote(str(ssh_key))} -o BatchMode=yes"
    cmd = [
        "rsync",
        "-av",
        "--partial",
        f"--files-from={files_from}",
        "-e",
        ssh_cmd,
    ]
    if dry_run:
        cmd.append("--dry-run")
    cmd.extend([f"sshacs@{netstorage_host}:/{cp_code}/", f"{data_dir}/"])
    return cmd


def build_gcs_rsync_command(data_dir, gcs_dest, dry_run=False):
    """Build the gcloud storage rsync upload command (never deletes unrelated objects)."""
    cmd = ["gcloud", "storage", "rsync", "--recursive"]
    if dry_run:
        cmd.append("--dry-run")
    cmd.extend([str(data_dir), gcs_dest])
    return cmd


def staging_job_dir(staging_dir, mpd_url):
    """Return a deterministic per-MPD staging path so interrupted rsync runs can resume."""
    digest = hashlib.sha256(mpd_url.encode("utf-8")).hexdigest()[:16]
    return Path(staging_dir) / digest


def sync_mpd(mpd_url, *, netstorage_host, cp_code, ssh_key, gcs_dest, staging_dir, extractor, dry_run=False, timeout=30):
    """Extract segment paths for one MPD, pull from NetStorage, and upload to GCS."""
    rel_paths = fetch_mpd_paths(mpd_url, extractor, timeout=timeout)
    extractor.log_progress(f"  -> {len(rel_paths)} unique file(s) to sync")

    job_dir = staging_job_dir(staging_dir, mpd_url)
    existed = job_dir.exists()
    data_dir = job_dir / "data"
    files_from = job_dir / "files.txt"
    data_dir.mkdir(parents=True, exist_ok=True)
    try:
        files_from.write_text("\n".join(rel_paths) + "\n", encoding="utf-8")

        rsync_cmd = build_rsync_command(
            netstorage_host, cp_code, ssh_key, files_from, data_dir, dry_run=dry_run
        )
        subprocess.run(rsync_cmd, check=True)

        if dry_run:
            extractor.log_progress(
                "  -> Dry run: staging directory contains no newly downloaded files"
            )
        gcs_cmd = build_gcs_rsync_command(data_dir, gcs_dest, dry_run=dry_run)
        subprocess.run(gcs_cmd, check=True)
    finally:
        if dry_run and not existed and job_dir.exists():
            shutil.rmtree(job_dir)

    if not dry_run:
        return job_dir
    return None


def sync_all(*, input_file, completed_file, netstorage_host, cp_code, ssh_key, gcs_dest, staging_dir, extractor, dry_run=False, timeout=30):
    """Sync all MPDs listed in input_file, skipping URLs recorded in completed_file."""
    cp, normalized_gcs_dest = validate_args(netstorage_host, cp_code, gcs_dest)
    urls = [
        line.strip()
        for line in Path(input_file).read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    completed_path = Path(completed_file)
    completed = (
        {
            line.strip()
            for line in completed_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        }
        if completed_path.exists()
        else set()
    )

    failures = 0
    for mpd_url in urls:
        if mpd_url in completed:
            extractor.log_progress(f"Skipping already completed MPD: {mpd_url}")
            continue
        extractor.log_progress(f"Syncing MPD: {mpd_url}")
        try:
            job_dir = sync_mpd(
                mpd_url,
                netstorage_host=netstorage_host,
                cp_code=cp,
                ssh_key=ssh_key,
                gcs_dest=normalized_gcs_dest,
                staging_dir=staging_dir,
                extractor=extractor,
                dry_run=dry_run,
                timeout=timeout,
            )
        except (requests.RequestException, ET.ParseError, ValueError, subprocess.CalledProcessError) as exc:
            extractor.log_progress(f"  ERROR syncing {mpd_url}: {exc}")
            failures += 1
            continue

        if not dry_run:
            with completed_path.open("a", encoding="utf-8") as fh:
                fh.write(mpd_url + "\n")
            completed.add(mpd_url)
            if job_dir is not None and job_dir.exists():
                shutil.rmtree(job_dir)
            extractor.log_progress(f"  -> Completed: {mpd_url}")

    return failures


def parse_args(argv=None):
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description="Fetch DASH MPDs over HTTPS, rsync files from Akamai NetStorage, and upload to GCS."
    )
    parser.add_argument(
        "--netstorage-host",
        required=True,
        help="Akamai NetStorage Secure Rsync upload hostname (e.g. <prefix>.rsync.upload.akamai.com).",
    )
    parser.add_argument(
        "--cp-code",
        required=True,
        help="Akamai NetStorage CP code root directory.",
    )
    parser.add_argument(
        "--ssh-key",
        required=True,
        help="Path to SSH private key for the Akamai NetStorage sshacs account.",
    )
    parser.add_argument(
        "--gcs-dest",
        required=True,
        help="Destination GCS URI (e.g. gs://my-bucket or gs://my-bucket/prefix).",
    )
    parser.add_argument(
        "--input",
        default="input.txt",
        help="Path to input file with one MPD URL per line (default: input.txt).",
    )
    parser.add_argument(
        "--staging-dir",
        default="staging",
        help="Local staging directory for per-MPD transfers (default: staging).",
    )
    parser.add_argument(
        "--completed",
        default="completed.txt",
        help="Checkpoint file of completed MPD URLs skipped on rerun (default: completed.txt).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run rsync and gcloud storage rsync with --dry-run without updating completed.txt.",
    )
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    try:
        validate_args(args.netstorage_host, args.cp_code, args.gcs_dest)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if not Path(args.ssh_key).is_file():
        print(f"ERROR: SSH key file not found: {args.ssh_key}", file=sys.stderr)
        return 2

    if not Path(args.input).is_file():
        print(f"ERROR: Input file not found: {args.input}", file=sys.stderr)
        return 2

    missing = [tool for tool in ("rsync", "gcloud") if shutil.which(tool) is None]
    if missing:
        print(f"ERROR: Required CLI tool(s) not found on PATH: {', '.join(missing)}", file=sys.stderr)
        return 2

    extractor = load_dash_extractor()
    failures = sync_all(
        input_file=args.input,
        completed_file=args.completed,
        netstorage_host=args.netstorage_host,
        cp_code=args.cp_code,
        ssh_key=args.ssh_key,
        gcs_dest=args.gcs_dest,
        staging_dir=args.staging_dir,
        extractor=extractor,
        dry_run=args.dry_run,
    )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
