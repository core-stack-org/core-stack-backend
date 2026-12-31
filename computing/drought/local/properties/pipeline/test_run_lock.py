"""One run at a time, and folders another user owns (primer 2.11; store.run_lock, run_in_progress, RunInProgress, not_writable, NotWritable).

store.run_lock(paths): a context manager that takes an exclusive lock on <drought>/.lock (creating the folder) or raises RunInProgress at once; the lock is
released when the block ends, with or without an error. store.run_in_progress(paths) tells whether a lock is held without taking it. store.not_writable(*roots)
returns a message naming the folders (and .lock files) this process cannot write, with the chown command that fixes it, or None; NotWritable (a
PermissionError) is what run_pipeline raises with it, before anything starts.
Use world.py (plumbing_world().paths); a read-only folder is made with os.chmod. Start from: nothing to generate; these are states.
"""
import contextlib
import os
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pytest

from computing.drought.local import pipeline
from computing.drought.local.properties.pipeline import oracle
from computing.drought.local.properties.pipeline.world import fake_stages, plumbing_world
from computing.drought.local.store import NotWritable, RunInProgress, not_writable, run_as_checkout_owner, run_in_progress, run_lock


# A written example, to set the pattern: the lock is exclusive, and it is let go when the block ends, even through an error.
def test_RL1_one_run_at_a_time():
    """RL1. Inside `with run_lock(paths)`: run_in_progress is True and a second run_lock raises RunInProgress at once; after the block run_in_progress is
    False and the lock can be taken again; the same when the first block ends with an exception."""
    with plumbing_world() as w:
        assert run_in_progress(w.paths) is False                  # no lock file yet
        with run_lock(w.paths):
            assert run_in_progress(w.paths) is True
            with pytest.raises(RunInProgress):
                with run_lock(w.paths):
                    pass
        assert run_in_progress(w.paths) is False
        with pytest.raises(ZeroDivisionError):
            with run_lock(w.paths):
                1 / 0
        assert run_in_progress(w.paths) is False
        with run_lock(w.paths):                                    # and it can be taken again
            pass


def test_RL3_asking_never_blocks():
    """RL3. run_in_progress(paths) while no lock is held leaves the lock free: a run_lock right after succeeds; it is False when the lock file does not exist.
    Also covered here (by the exact comparison or a pinned example):
    - RL2: After a run_lock on a data folder with no drought/ yet: paths.base exists and paths.lock_file (.lock in it) exists.
    - RL4: The RunInProgress message names paths.base ('Another run is using <folder>. Wait for it to finish.').
    """
    with plumbing_world() as w:
        assert not w.paths.base.exists() and run_in_progress(w.paths) is False
        with run_lock(w.paths):
            assert w.paths.base.is_dir() and w.paths.lock_file.is_file() and w.paths.lock_file.parent == w.paths.base and w.paths.lock_file.name == ".lock"
            with pytest.raises(RunInProgress) as error:
                with run_lock(w.paths):
                    pass
            assert str(error.value) == f"Another run is using {w.paths.base}. Wait for it to finish."
        assert w.paths.lock_file.is_file()
        for _ in range(3):                      # the lock file stays; asking, however often, takes nothing
            assert run_in_progress(w.paths) is False
        with run_lock(w.paths):
            assert run_in_progress(w.paths) is True
            assert run_in_progress(w.paths) is True                # asking does not let the lock go either
            with pytest.raises(RunInProgress):
                with run_lock(w.paths):
                    pass
        assert run_in_progress(w.paths) is False


@contextlib.contextmanager
def read_only(*paths, mode=0o500):
    """Make folders (or files) read-only for the block; the mode comes back at the end so that the temporary folder can be deleted."""
    before = [(p, p.stat().st_mode & 0o777) for p in paths]
    try:
        for p in paths:
            os.chmod(p, mode)
        yield
    finally:
        for p, old in before:
            os.chmod(p, old)


AS_ROOT = pytest.mark.skipif(os.geteuid() == 0, reason="root can write anywhere")


@AS_ROOT
def test_RL5_unwritable_folders_named():
    """RL5. not_writable(root) is None for a writable tree and for a root that does not exist; after os.chmod(folder, 0o500) it names that folder, the uid
    and gid, and 'chown -R <uid>:<gid> <root>'; restore the mode so the temporary folder can be deleted.
    Also covered here (by the exact comparison or a pinned example):
    - RL6: With 7 read-only subfolders: five are listed then 'and 2 more'; a .lock file with mode 0o400 in a writable folder is listed.
    """
    with plumbing_world() as w:
        root = w.data_dir / "drought"
        (root / "a" / "b").mkdir(parents=True)
        assert not_writable(root) is None and not_writable(w.data_dir / "missing") is None and not_writable() is None
        uid, gid = os.getuid(), os.getgid()
        with read_only(root / "a"):
            message = not_writable(root)
            assert str(root / "a") in message and str(root / "a" / "b") not in message
            assert f"uid {uid}" in message and f"chown -R {uid}:{gid} {root}" in message and "more" not in message
        with read_only(root / "a" / "b"):
            assert str(root / "a" / "b") in not_writable(root)
        assert not_writable(root) is None                          # the modes are back
        assert not_writable(root, w.data_dir / "missing") is None
        with read_only(root / "a"):
            assert f"{root} {w.data_dir}" in not_writable(root, w.data_dir)


@AS_ROOT
@pytest.mark.parametrize("count", [5, 6, 7, 9])
def test_RL6_only_five_are_listed(count):
    with plumbing_world() as w:
        root = w.data_dir / "drought"
        folders = [root / f"f{i}" for i in range(count)]
        for folder in folders:
            folder.mkdir(parents=True)
        with read_only(*folders):
            message = not_writable(root)
        shown = message.split("(uid")[1].split("They were made")[0]
        assert sum(str(f) in shown for f in folders) == min(count, 5)
        assert (f"and {count - 5} more" in shown) == (count > 5)


@AS_ROOT
def test_RL6_lock_files_listed():
    with plumbing_world() as w:
        root = w.data_dir / "drought"
        root.mkdir()
        (root / ".lock").touch()
        (root / "status.json").touch()
        with read_only(root / ".lock", root / "status.json", mode=0o400):
            message = not_writable(root)
        assert str(root / ".lock") in message and str(root / "status.json") not in message          # only lock files are checked, not other files


@AS_ROOT
def test_RL7_refused_when_unwritable():
    """RL7. With the drought folder read-only: run_pipeline raises NotWritable (a PermissionError) and creates no lock file, no status.json, and calls no
    stage (fake_stages records no call). Skip when running as root (root can write anywhere)."""
    with plumbing_world() as w:
        w.put_mask()
        w.paths.base.mkdir(parents=True)
        with fake_stages(w) as calls, read_only(w.paths.base):
            with pytest.raises(NotWritable, match="Not writable by this process") as error:
                pipeline.run_pipeline(seasons=[2023], data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
            assert isinstance(error.value, PermissionError) and str(w.paths.base) in str(error.value)
            assert calls == [] and not w.paths.lock_file.exists() and not w.paths.status_file.exists()
        with fake_stages(w) as calls:                               # the same folder, writable again: the run goes through
            pipeline.run_pipeline(seasons=[2023], data_dir=w.data_dir, lulc_dir=w.data_dir / "lulc")
        assert [stage for stage, _ in calls] == oracle.STAGES


HOLDER = """
import sys
from computing.drought.local.config import Paths
from computing.drought.local.store import run_lock
with run_lock(Paths.build(sys.argv[1], sys.argv[2])):
    print("held", flush=True)
    sys.stdin.readline()
"""
REPO = Path(__file__).resolve().parents[5]


def child(code, *args):
    return subprocess.Popen([sys.executable, "-c", code, *map(str, args)], cwd=REPO, env={**os.environ, "PYTHONPATH": str(REPO)},
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)


def test_RL8_lock_across_processes():
    """RL8. A second PROCESS (subprocess running run_lock) is refused while this process holds the lock; run_as_checkout_owner(repo_dir) returns without
    changing uid when not root (it cannot be tested as root without side effects: leave to an observation).
    Also: the other way round, this process is refused while a child holds it, and when the child is killed the lock is free at once (the system lets go of it)."""
    with plumbing_world() as w:
        lulc = w.data_dir / "lulc"
        with run_lock(w.paths):
            other = child(HOLDER, w.data_dir, lulc)
            out, err = other.communicate(timeout=60)
            assert other.returncode != 0 and "RunInProgress" in err and "held" not in out
        holder = child(HOLDER, w.data_dir, lulc)
        try:
            assert holder.stdout.readline().strip() == "held"
            assert run_in_progress(w.paths) is True
            with pytest.raises(RunInProgress):
                with run_lock(w.paths):
                    pass
            holder.kill()                                           # no clean exit: the lock must still be let go
            holder.wait(timeout=30)
            assert run_in_progress(w.paths) is False
            with run_lock(w.paths):
                pass
        finally:
            if holder.poll() is None:
                holder.kill()
                holder.wait(timeout=30)
            holder.stdin.close(), holder.stdout.close(), holder.stderr.close()


@AS_ROOT
def test_RL8_checkout_owner_unchanged_when_not_root():
    before = (os.getuid(), os.getgid(), dict(os.environ))
    run_as_checkout_owner(REPO)
    assert (os.getuid(), os.getgid(), dict(os.environ)) == before


@pytest.mark.parametrize("euid, owner, switches", [(0, 1000, True), (0, 0, False), (501, 1000, False)])
def test_RL8_checkout_owner_switch(euid, owner, switches):
    """run_as_checkout_owner with the system calls replaced by recorders (nothing is really switched): started as root in a checkout that another user owns, it
    makes the home folder for that user, drops the extra groups, then the group, then the user (in that order, so that the group can still be set), and sets
    HOME, USER and LOGNAME; started as root in a root-owned checkout, or as anyone else, it does nothing."""
    calls = []
    record = lambda name: (lambda *args, **kwargs: calls.append((name, *args)))
    with mock.patch.object(os, "geteuid", return_value=euid), mock.patch.object(os, "stat", return_value=mock.Mock(st_uid=owner, st_gid=owner + 1)), \
            mock.patch.object(Path, "mkdir", record("mkdir")), mock.patch.object(os, "chown", record("chown")), mock.patch.object(os, "setgroups", record("setgroups")), \
            mock.patch.object(os, "setgid", record("setgid")), mock.patch.object(os, "setuid", record("setuid")), mock.patch.dict(os.environ, clear=False):
        run_as_checkout_owner("/some/checkout")
        env = {k: os.environ.get(k) for k in ("HOME", "USER", "LOGNAME")}
    home = Path("/tmp/corestack-home")
    if switches:
        assert [c[0] for c in calls] == ["mkdir", "chown", "setgroups", "setgid", "setuid"]
        assert calls[1][1:] == (home, owner, owner + 1) and calls[2][1:] == ([],) and calls[3][1:] == (owner + 1,) and calls[4][1:] == (owner,)
        assert env == {"HOME": str(home), "USER": "corestack", "LOGNAME": "corestack"}
    else:
        assert calls == []
