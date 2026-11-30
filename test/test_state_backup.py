"""Run with: python3 -B -m unittest discover -s test -p test_state_backup.py."""
import contextlib
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "atalaya-state-backup.py"
spec = importlib.util.spec_from_file_location("state_backup", SCRIPT)
backup = importlib.util.module_from_spec(spec)
spec.loader.exec_module(backup)


class StateBackupTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.state = self.root / "source.json"
        self.raw = b'{"today":{},"expectedContainers":[],"history":[],"private":"test-only"}'
        self.state.write_bytes(self.raw)
        self.db = Path(str(self.state) + ".v2.sqlite")
        self.out = self.root / "hourly"

    def cli(self, *args, ok=True):
        p = subprocess.run([sys.executable, "-B", str(SCRIPT), *map(str,args)],
                           capture_output=True, text=True)
        self.assertEqual(p.returncode == 0, ok, (p.stdout, p.stderr))
        self.assertNotIn("test-only", p.stderr)
        return p.stdout.strip()

    def save(self, *options):
        return self.out / self.cli("backup", self.state, self.out, *options).split()[1]

    def make_db(self):
        conn = sqlite3.connect(self.db)
        self.addCleanup(conn.close)
        conn.executescript("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;"
                           "CREATE TABLE alerts(id INTEGER PRIMARY KEY, payload TEXT);"
                           "CREATE TABLE signals(id INTEGER); PRAGMA user_version=1;")
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.execute("INSERT INTO alerts VALUES(1,'test-only')")
        conn.commit()
        return conn

    def test_wal_legacy_latch_and_non_destructive_restore(self):
        self.cli("backup", self.state, self.out, ok=False)
        self.assertFalse(self.db.exists())
        pre = self.save("--allow-pre-v2")
        self.assertIn("legacy", self.cli("verify", pre))
        self.make_db()
        full = self.save("--allow-pre-v2")
        self.assertGreater(Path(str(self.db)+"-wal").stat().st_size,0)
        self.assertEqual(stat.S_IMODE(full.stat().st_mode), 0o600)
        dest = self.root / "restored"
        self.cli("restore", full, dest)
        self.assertEqual((dest / backup.JSON).read_bytes(), self.raw)
        with contextlib.closing(backup.connect_ro(dest / backup.DB, True)) as restored:
            self.assertEqual(restored.execute("SELECT payload FROM alerts").fetchone(), ("test-only",))
        self.cli("restore", pre, dest, ok=False)
        self.assertTrue((dest / backup.DB).exists())
        self.db.rename(self.root / "moved.sqlite")
        self.cli("backup", self.state, self.out, "--allow-pre-v2", ok=False)
        self.assertEqual(len(list(self.out.glob("*.zip"))),2)

    def test_corruption_and_unexpected_members_fail_restore(self):
        archive = self.save("--allow-pre-v2")
        with zipfile.ZipFile(archive) as z:
            manifest = z.read(backup.MANIFEST)
        for extra in (False, True):
            tampered = self.root / "bad.zip"
            with zipfile.ZipFile(tampered,"w") as z:
                z.writestr(backup.JSON, self.raw if extra else self.raw+b" ")
                z.writestr(backup.MANIFEST, manifest)
                if extra:
                    z.writestr("../escape", "no")
            dest = self.root / "restored"
            self.cli("restore", tampered, dest, ok=False)
            self.assertFalse(dest.exists())
            self.assertFalse((self.root/"escape").exists())

    def test_bad_input_does_not_publish_or_prune(self):
        previous = self.save("--allow-pre-v2")
        self.state.write_bytes(b"broken")
        self.cli("backup", self.state, self.out, "--allow-pre-v2", ok=False)
        self.state.write_bytes(self.raw)
        self.db.write_bytes(b"bad db")
        self.cli("backup", self.state, self.out, "--allow-pre-v2", ok=False)
        self.assertEqual(list(self.out.glob("*.zip")), [previous])
        self.assertFalse((self.out / ".full-required").exists())

    def test_refuses_unmounted_disk_public_directory_and_orphan_sidecar(self):
        self.cli("backup", self.state, self.out, "--allow-pre-v2","--require-mount",self.root,ok=False)
        self.assertFalse(self.out.exists())
        self.out.mkdir(mode=0o755)
        self.out.chmod(0o755)
        self.cli("backup", self.state, self.out, "--allow-pre-v2",ok=False)
        self.out.chmod(0o700)
        Path(str(self.db)+"-wal").touch()
        self.cli("backup", self.state, self.out, "--allow-pre-v2",ok=False)
        self.assertFalse(list(self.out.glob("*.zip")))

    def test_json_rename_while_pinning_sqlite_retries(self):
        self.make_db()
        original = backup.unchanged
        calls = []
        def race(state, fd):
            if not calls:
                replacement = self.root / "next"
                replacement.write_bytes(self.raw+b"\n")
                os.replace(replacement, state)
            calls.append(1)
            original(state,fd)
        with patch.object(backup, "unchanged", race):
            archive = backup.backup(self.state, self.out, False, 48, None)
        with zipfile.ZipFile(archive) as z:
            self.assertEqual(z.read(backup.JSON), self.raw+b"\n")
        self.assertEqual(len(calls), 2)

    def test_prune_only_recognized_archives_after_verified_publish(self):
        previous = self.save("--allow-pre-v2")
        old = "20000101T000000Z"
        dated = self.out / ("atalaya-legacy-"+old+"-"+"0"*12+".zip")
        with zipfile.ZipFile(previous) as z, zipfile.ZipFile(dated,"w") as dst:
            manifest = json.loads(z.read(backup.MANIFEST))
            manifest["utc"] = old
            dst.writestr(backup.JSON,z.read(backup.JSON))
            dst.writestr(backup.MANIFEST,json.dumps(manifest))
        unrelated = self.out / "manual.zip"
        shutil.copyfile(previous, unrelated)
        self.save("--allow-pre-v2")
        self.assertFalse(dated.exists())
        self.assertTrue(previous.exists() and unrelated.exists())

    def test_mirror_fails_closed_when_mount_missing_and_retains_local(self):
        dest = self.root / "mirror"
        self.cli("backup", self.state, self.out, "--allow-pre-v2", "--mirror", dest,
                 "--mirror-mount", self.root, ok=False)
        self.assertFalse(dest.exists())
        archive, = self.out.glob("*.zip")
        self.cli("verify", archive)

    def test_mounted_refuses_root_and_absent_mount_without_fallback(self):
        for mount in (self.root, self.root/"missing", Path("/")):
            dest = mount/("atalaya-fixture-"+self.root.name)
            self.cli("backup-mounted", self.state, dest, "--allow-pre-v2", "--require-mount", mount, ok=False)
            self.assertFalse(dest.exists())

    def test_mounted_writes_and_validates_full_snapshot_on_target_only(self):
        mount = Path("/dev/shm")
        if not mount.is_mount() or not os.access(mount,os.W_OK):
            self.skipTest("requires writable tmpfs")
        self.make_db()
        with tempfile.TemporaryDirectory(dir=mount) as tmp:
            dest = Path(tmp)
            create = tempfile.TemporaryDirectory
            used = []
            def restricted(*args, **kwargs):
                p = Path(kwargs["dir"]).resolve()
                self.assertTrue(p == dest or dest in p.parents)
                used.append(p)
                return create(*args, **kwargs)
            with backup.mounted_destination(mount, dest, None) as pinned:
                with patch.object(tempfile, "TemporaryDirectory", restricted):
                    name = backup.publish(self.state,pinned,False,48).name
            self.assertEqual(len(used),2)
            self.assertEqual(self.cli("verify", dest/name, "--scratch", dest),"verified full schema 1")
            self.assertTrue((dest/".full-required").is_file())
            self.assertFalse(self.out.exists())

    def test_mounted_rejects_wrong_device_and_symlink_destination(self):
        mount = Path("/dev/shm")
        if not mount.is_mount() or not os.access(mount,os.W_OK):
            self.skipTest("requires writable tmpfs")
        with tempfile.TemporaryDirectory(dir=mount) as tmp:
            target = Path(tmp)
            self.cli("backup-mounted",self.state,target,"--require-mount",mount,
                     "--require-device",self.state,"--allow-pre-v2",ok=False)
            self.assertEqual(list(target.iterdir()),[])
            link = target.with_name(target.name+"-symlink")
            link.symlink_to(self.root,target_is_directory=True)
            try:
                self.cli("backup-mounted",self.state,link,"--require-mount",mount,"--allow-pre-v2",ok=False)
                self.assertFalse((self.root/".lock").exists())
            finally:
                link.unlink()

    def test_mirror_is_identical_idempotent_and_leaves_conflict_untouched(self):
        archive = self.save("--allow-pre-v2")
        dest = self.root / "mirror"
        with patch.object(Path,"is_mount",lambda p:p==self.root):
            copied = backup.mirror(archive, dest, self.root, 48)
            self.assertEqual(copied.read_bytes(),archive.read_bytes())
            self.assertEqual(backup.mirror(archive, dest, self.root, 48),copied)
            copied.write_bytes(b"unexpected")
            with self.assertRaises(backup.Refused):
                backup.mirror(archive, dest, self.root, 48)
            self.assertEqual(copied.read_bytes(), b"unexpected")


if __name__ == "__main__":
    unittest.main()
