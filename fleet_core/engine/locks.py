""
from __future__ import annotations

import errno
import fcntl
import logging
import os
import sys
from pathlib import Path
from typing import Optional, Union

log = logging.getLogger("fleet_core.engine.locks")

__all__ = ["DBLockHeld", "DBLock", "lock_path_for", "acquire_db_lock", "acquire_or_die"]

class DBLockHeld(RuntimeError):
    ""

    def __init__(self, lock_path: Path, holder: str = ""):
        self.lock_path = Path(lock_path)
        self.holder = holder
        msg = "db lock already held: %s" % lock_path
        if holder:
            msg += " (holder: %s)" % holder
        super().__init__(msg)

def lock_path_for(db_path: Union[str, Path]) -> Path:
    ""
    p = Path(db_path)
    return p.with_name(p.name + ".lock")

class DBLock:
    ""

    def __init__(self, lock_path: Path, fd: int):
        self.lock_path = Path(lock_path)
        self._fd = fd

    @property
    def held(self) -> bool:
        return self._fd is not None

    def release(self) -> None:
        ""
        if self._fd is None:
            return
        try:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        finally:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None
            log.info("released db lock %s", self.lock_path)

    def __enter__(self) -> "DBLock":
        return self

    def __exit__(self, *exc) -> None:
        self.release()

    def __repr__(self) -> str:
        return "DBLock(path=%r, held=%s)" % (str(self.lock_path), self.held)

def _read_holder(lock_path: Path) -> str:
    try:
        return lock_path.read_text().strip()[:200]
    except OSError:
        return ""

def acquire_db_lock(db_path: Union[str, Path], role: str = "engine") -> DBLock:
    ""
    lock_path = lock_path_for(db_path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as e:
        holder = _read_holder(lock_path)
        os.close(fd)
        if e.errno in (errno.EACCES, errno.EAGAIN):
            raise DBLockHeld(lock_path, holder)
        raise

    try:
        os.ftruncate(fd, 0)
        os.write(fd, ("pid=%d role=%s\n" % (os.getpid(), role)).encode())
        os.fsync(fd)
    except OSError:
        pass
    log.info("acquired exclusive db lock %s (role=%s pid=%d)", lock_path, role, os.getpid())
    return DBLock(lock_path, fd)

def acquire_or_die(db_path: Union[str, Path], role: str = "engine") -> DBLock:
    ""
    try:
        return acquire_db_lock(db_path, role=role)
    except DBLockHeld as e:
        log.critical(
            "CRITICAL: dual-writer guard tripped — %s is already flocked%s. "
            "Exactly one writer may run (p3_rollout.md §4 F10). Refusing to start.",
            e.lock_path,
            (" by [%s]" % e.holder) if e.holder else "",
        )
        sys.exit(1)
