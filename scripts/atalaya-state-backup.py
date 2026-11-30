#!/usr/bin/env python3
"""Private point-in-time backups of Atalaya's on-disk JSON and SQLite. Linux, Python 3."""
import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import sys
import tempfile
import time
import uuid
import zipfile

JSON = "state.json"
DB = JSON + ".v2.sqlite"
MANIFEST = "manifest.json"
FORMAT = "atalaya-state-1"
NAME = re.compile(r"atalaya-(full|legacy)-(\d{8}T\d{6}Z)-[0-9a-f]{12}\.zip")


class Refused(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Refused(message)


def signature(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def regular(path):
    st = path.lstat()
    require(stat.S_ISREG(st.st_mode), "not a regular file")
    return st


def private(directory):
    st = directory.lstat()
    require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and not st.st_mode & 0o077,
            "directory must be private and owned by the backup user")


def sync(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def check_json(data):
    obj = json.loads(data)
    require(isinstance(obj, dict) and isinstance(obj.get("today"), dict)
            and isinstance(obj.get("expectedContainers"), list), "not Atalaya state JSON")


def connect_ro(path, immutable=False):
    uri = path.absolute().as_uri() + ("?mode=ro&immutable=1" if immutable else "?mode=ro")
    db = sqlite3.connect(uri, uri=True, timeout=1)
    db.execute("PRAGMA temp_store=MEMORY")
    return db


def check_db(path):
    # Immutable applies only to our closed, standalone backup, never to the live source.
    with contextlib.closing(connect_ro(path, True)) as db:
        version = db.execute("PRAGMA user_version").fetchone()[0]
        require(version in (1, 2, 3, 4, 5), "unsupported SQLite schema")
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        needed = {"alerts", "signals"}
        if version >= 2:
            needed |= {"docker_policy", "docker_policy_log", "docker_sample", "docker_legacy", "docker_coverage"}
        if version >= 3:
            needed |= {"burst_groups", "burst_members", "burst_end_states"}
        if version >= 4:
            needed |= {"receipt_watch", "burst_compacted", "burst_seen"}
        if version >= 5:
            needed.add("docker_panel_changes")
        require(needed <= tables, "incomplete SQLite schema")
        require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "SQLite integrity failed")
        require(db.execute("PRAGMA foreign_key_check").fetchone() is None, "SQLite references failed")
        return version


class Changed(Exception):
    pass


def unchanged(state, fd):
    if signature(regular(state)) != signature(os.fstat(fd)):
        raise Changed()


def capture(state, work, legacy):
    source = Path(str(state) + ".v2.sqlite")
    before = signature(regular(state))
    with state.open("rb") as f:
        if before != signature(os.fstat(f.fileno())):
            raise Changed()
        data = f.read()
        check_json(data)
        if not os.path.lexists(source):
            require(legacy, "SQLite missing; no full backup published")
            require(not any(os.path.lexists(str(source) + s) for s in ("-wal", "-shm", "-journal")),
                    "SQLite sidecar without main database")
            if before != signature(os.fstat(f.fileno())):
                raise Changed()
            unchanged(state, f.fileno())
            if os.path.lexists(source):
                raise Changed()
            schema = None
        else:
            source_id = signature(regular(source))[:2]
            with contextlib.closing(connect_ro(source)) as src:
                src.execute("BEGIN")
                # The first actual read pins a snapshot. StateStore publishes JSON by rename.
                src.execute("SELECT count(*) FROM sqlite_master").fetchone()
                if source_id != signature(regular(source))[:2] or before != signature(os.fstat(f.fileno())):
                    raise Changed()
                unchanged(state, f.fileno())
                deadline = time.monotonic() + 10

                def progress(_status, _remaining, _total):
                    require(time.monotonic() < deadline, "SQLite snapshot timed out")

                with contextlib.closing(sqlite3.connect(work / DB)) as dst:
                    dst.execute("PRAGMA temp_store=MEMORY")
                    src.backup(dst, pages=256, progress=progress, sleep=0.05)
                src.rollback()
            schema = check_db(work / DB)
    (work / JSON).write_bytes(data)
    return schema


def unpack(archive, out):
    with zipfile.ZipFile(archive) as z:
        manifest = json.loads(z.read(MANIFEST))
        require(isinstance(manifest, dict) and manifest.get("format") == FORMAT, "unknown archive")
        schema = manifest.get("schema")
        require(manifest.get("kind") in ("legacy", "full"), "unknown archive kind")
        full = manifest["kind"] == "full"
        require((full and type(schema) is int and schema in (1, 2, 3, 4, 5)) or (not full and schema is None),
                "invalid archive schema")
        names = [JSON, DB] if full else [JSON]
        require(sorted(z.namelist()) == sorted(names + [MANIFEST])
                and set(manifest["sha256"]) == set(names), "unexpected archive contents")
        for name in names:
            with z.open(name) as src, (out / name).open("xb") as dst:
                shutil.copyfileobj(src, dst)
            require(digest(out / name) == manifest["sha256"][name], "archive checksum mismatch")
        check_json((out / JSON).read_bytes())
        if full:
            require(check_db(out / DB) == schema, "archive schema mismatch")
        return manifest


def verify(archive, scratch=None):
    with tempfile.TemporaryDirectory(prefix="atalaya-restore-", dir=scratch) as temp:
        return unpack(archive, Path(temp))


def prune(directory, cutoff, keep):
    for path in directory.iterdir():
        match = NAME.fullmatch(path.name)
        if path == keep or not match or path.is_symlink() or not path.is_file():
            continue
        published = dt.datetime.strptime(match[2], "%Y%m%dT%H%M%SZ").replace(tzinfo=dt.timezone.utc)
        if published.timestamp() < cutoff:
            # Do not delete unrelated files based on a filename alone.
            with zipfile.ZipFile(path) as z:
                m = json.loads(z.read(MANIFEST))
            if m.get("format") == FORMAT and m.get("kind") == match[1] and m.get("utc") == match[2]:
                path.unlink()


def mirror(archive, directory, mount, keep_hours):
    require(keep_hours >= 24, "retention must be at least 24 hours")
    require(NAME.fullmatch(archive.name) and mount.is_mount() and not directory.is_symlink()
            and mount.resolve() in directory.resolve().parents
            and directory.parent.stat().st_dev == mount.stat().st_dev, "mirror mount unavailable")
    directory.mkdir(mode=0o700, exist_ok=True)
    require(stat.S_ISDIR(directory.lstat().st_mode) and directory.stat().st_dev == mount.stat().st_dev,
            "invalid mirror directory")
    verify(archive)
    target = directory / archive.name
    expected = digest(archive)
    if os.path.lexists(target):
        regular(target)
        require(digest(target) == expected, "different mirror already exists; not overwritten")
    else:
        with tempfile.NamedTemporaryFile(prefix=".atalaya-copy-", dir=directory, delete=False) as f:
            tmp = Path(f.name)
        try:
            shutil.copyfile(archive, tmp)
            sync(tmp)
            require(digest(tmp) == expected, "mirror checksum mismatch")
            os.replace(tmp, target)
            sync(directory)
        finally:
            tmp.unlink(missing_ok=True)
    prune(directory, time.time() - keep_hours * 3600, target)
    return target


def backup(state, directory, allow_legacy, keep_hours, mount):
    require(keep_hours >= 24, "retention must be at least 24 hours")
    if mount:
        require(mount.is_mount() and mount.resolve() in directory.resolve().parents
                and directory.parent.stat().st_dev == mount.stat().st_dev, "backup mount unavailable")
    directory.mkdir(mode=0o700, exist_ok=True)
    private(directory)
    if mount:
        require(directory.stat().st_dev == mount.stat().st_dev, "backup target on different device")
    return publish(state, directory, allow_legacy, keep_hours)


@contextlib.contextmanager
def mounted_destination(mount, directory, device):
    require(mount.is_absolute() and directory.parent == mount and directory.name not in ("", ".", ".."),
            "destination must be a direct child of the mount")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with contextlib.ExitStack() as handles:
        mfd = os.open(mount, flags)
        handles.callback(os.close, mfd)
        mounted = os.fstat(mfd)
        require(mount.is_mount() and os.path.samestat(mounted, mount.stat())
                and mounted.st_dev != os.stat("/").st_dev, "dedicated backup mount unavailable")
        if device is not None:
            st = device.stat()
            require(stat.S_ISBLK(st.st_mode) and mounted.st_dev == st.st_rdev, "wrong backup volume")
        # All writes are relative to the pinned filesystem, even across a lazy unmount.
        try:
            os.mkdir(directory.name, mode=0o700, dir_fd=mfd)
        except FileExistsError:
            pass
        fd = os.open(directory.name, flags, dir_fd=mfd)
        handles.callback(os.close, fd)
        require(os.fstat(fd).st_dev == mounted.st_dev, "unexpected destination filesystem")
        yield Path(f"/proc/self/fd/{fd}")


def publish(state, directory, allow_legacy, keep_hours):
    require(keep_hours >= 24, "retention must be at least 24 hours")
    lockfd = os.open(directory / ".lock", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(lockfd, "wb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        marker = directory / ".full-required"
        with tempfile.TemporaryDirectory(prefix=".writing-", dir=directory) as temp:
            work = Path(temp)
            for attempt in range(3):
                try:
                    schema = capture(state, work, allow_legacy and not os.path.lexists(marker))
                    break
                except Changed:
                    if attempt == 2:
                        raise Refused("state changed repeatedly; no backup published") from None
                    time.sleep(0.1)
            kind = "legacy" if schema is None else "full"
            stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            files = [JSON] if schema is None else [JSON, DB]
            manifest = {"format": FORMAT, "kind": kind, "schema": schema, "utc": stamp,
                        "sha256": {name: digest(work / name) for name in files}}
            tmp = work / "snapshot.zip"
            with zipfile.ZipFile(tmp, "x", zipfile.ZIP_DEFLATED, compresslevel=3) as z:
                for name in files:
                    z.write(work / name, name)
                z.writestr(MANIFEST, json.dumps(manifest))
            verify(tmp, work)
            sync(tmp)
            if schema is not None and not marker.exists():
                marker.touch(mode=0o600, exist_ok=False)
                sync(marker)
                sync(directory)
            target = directory / f"atalaya-{kind}-{stamp}-{uuid.uuid4().hex[:12]}.zip"
            os.link(tmp, target)
            sync(directory)
        prune(directory, time.time() - keep_hours * 3600, target)
        return target


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    cmds = parser.add_subparsers(dest="cmd", required=True)
    b = cmds.add_parser("backup")
    b.add_argument("state", type=Path)
    b.add_argument("directory", type=Path)
    b.add_argument("--allow-pre-v2", action="store_true")
    b.add_argument("--keep-hours", type=int, default=48)
    b.add_argument("--require-mount", type=Path)
    b.add_argument("--mirror", type=Path)
    b.add_argument("--mirror-mount", type=Path)
    single = cmds.add_parser("backup-mounted", help="only destination and scratch: the specified Linux mount")
    single.add_argument("state", type=Path)
    single.add_argument("directory", type=Path)
    single.add_argument("--require-mount", type=Path, required=True)
    single.add_argument("--require-device", type=Path, help="stable /dev/disk/by-uuid path")
    single.add_argument("--keep-hours", type=int, default=48)
    single.add_argument("--allow-pre-v2", action="store_true")
    copy = cmds.add_parser("mirror")
    copy.add_argument("archive", type=Path)
    copy.add_argument("directory", type=Path)
    copy.add_argument("mount", type=Path)
    copy.add_argument("--keep-hours", type=int, default=48)
    v = cmds.add_parser("verify")
    v.add_argument("archive", type=Path)
    v.add_argument("--scratch", type=Path)
    r = cmds.add_parser("restore")
    r.add_argument("archive", type=Path)
    r.add_argument("new_directory", type=Path)
    a = parser.parse_args()
    if a.cmd == "backup":
        require(bool(a.mirror) == bool(a.mirror_mount), "mirror directory and mount must be specified together")
        target = backup(a.state, a.directory, a.allow_pre_v2, a.keep_hours, a.require_mount)
        print("local", target.name, flush=True)
        if a.mirror:
            print("mirror", mirror(target, a.mirror, a.mirror_mount, a.keep_hours).name)
    elif a.cmd == "backup-mounted":
        with mounted_destination(a.require_mount, a.directory, a.require_device) as directory:
            target = publish(a.state, directory, a.allow_pre_v2, a.keep_hours)
            print("mounted", target.name)
    elif a.cmd == "mirror":
        print("mirror", mirror(a.archive, a.directory, a.mount, a.keep_hours).name)
    elif a.cmd == "verify":
        m = verify(a.archive, a.scratch)
        print("verified", m["kind"], "schema", m["schema"])
    else:
        # Never overwrite a working directory or activate the restored producer.
        a.new_directory.mkdir(mode=0o700, exist_ok=False)
        try:
            m = unpack(a.archive, a.new_directory)
        except BaseException:
            shutil.rmtree(a.new_directory)
            raise
        print("restored", m["kind"], "schema", m["schema"])


if __name__ == "__main__":
    try:
        main()
    except Exception as err:
        # Exceptions from JSON/SQL/archives can contain private data. Only controlled text goes to cron.
        print("Atalaya backup:", str(err) if isinstance(err, Refused) else type(err).__name__, file=sys.stderr)
        sys.exit(1)
