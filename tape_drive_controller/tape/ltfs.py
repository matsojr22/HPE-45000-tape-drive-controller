"""
LTFS (Linear Tape File System) support: format tape for LTFS using mkltfs,
mount/tape detection (tape_has_ltfs), and rsync backup to LTFS (run_ltfs_rsync).
Requires LTFS to be installed (e.g. build from LinearTapeFileSystem/ltfs or use IBM/Quantum packages).
"""
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
from typing import Callable, Optional

try:
    import pty
except ImportError:
    pty = None  # type: ignore[assignment]

from .capacity import nst_to_sg
from .backup import TapeBackupError, rewind

LTFS_MOUNT_TIMEOUT_SEC = 300


def _compute_total_size(paths: list[str], timeout: int = 3600) -> int:
    """Return total byte size of paths (sum of du -sb). Returns 0 on error or if unavailable."""
    if not paths:
        return 0
    try:
        r = subprocess.run(
            ["du", "-sb"] + paths,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if r.returncode != 0:
            return 0
        total = 0
        for line in (r.stdout or "").strip().splitlines():
            parts = line.split(None, 1)
            if parts:
                total += int(parts[0])
        return total
    except (FileNotFoundError, ValueError, subprocess.TimeoutExpired):
        return 0


def is_ltfs_available() -> bool:
    """Return True if mkltfs (and optionally mount.ltfs) are available in PATH."""
    return shutil.which("mkltfs") is not None


def format_ltfs(
    device: str,
    *,
    on_log: Optional[Callable[[str], None]] = None,
    force: bool = False,
) -> None:
    """
    Format the tape for LTFS using mkltfs. The device (e.g. /dev/nst0) is resolved to the
    corresponding SCSI generic device (e.g. /dev/sg0) which mkltfs requires.
    Raises TapeBackupError if mkltfs is not installed or format fails.
    """
    if not is_ltfs_available():
        raise TapeBackupError(
            "LTFS not installed. Install the LTFS package or build from source "
            "(e.g. https://github.com/LinearTapeFileSystem/ltfs)."
        )

    sg_device = nst_to_sg(device)
    if not sg_device:
        raise TapeBackupError(
            f"Cannot resolve tape device {device} to SCSI generic device (e.g. /dev/sg0). "
            "LTFS requires the sg device."
        )

    def log(line: str) -> None:
        if on_log:
            on_log(line)

    log("Formatting tape for LTFS (device: %s)…" % sg_device)
    cmd = ["mkltfs", "-d", sg_device]
    if force:
        cmd.append("-f")

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    assert proc.stdout is not None
    try:
        for line in proc.stdout:
            log(line.rstrip())
        proc.wait()
    except FileNotFoundError:
        raise TapeBackupError(
            "LTFS not installed; mkltfs not found. Build from source or use IBM/Quantum LTFS packages."
        ) from None
    if proc.returncode != 0:
        raise TapeBackupError("mkltfs failed with exit code %s" % proc.returncode)
    log("LTFS format completed.")


def is_ltfs_mount_available() -> bool:
    """Return True if ltfs (mount) and rsync are available in PATH."""
    return bool(shutil.which("ltfs") and shutil.which("rsync"))


def tape_has_ltfs(device: str) -> bool:
    """
    Return True if the tape in the drive appears to be LTFS-formatted.
    Tries to mount the tape with ltfs; if mount succeeds, unmounts and returns True.
    Returns False if device cannot be resolved to sg, ltfs not in PATH, or mount fails/timeout.
    """
    sg_device = nst_to_sg(device)
    if not sg_device or not shutil.which("ltfs"):
        return False
    mount_point = None
    ltfs_proc = None
    try:
        try:
            rewind(device)
        except TapeBackupError:
            pass
        mount_point = tempfile.mkdtemp(prefix="ltfs_detect_")
        ltfs_proc = subprocess.Popen(
            ["ltfs", "-o", "devname=" + sg_device, mount_point],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        timeout = LTFS_MOUNT_TIMEOUT_SEC
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if ltfs_proc.poll() is not None:
                # Process may have daemonized; keep waiting for mount to appear
                if os.path.ismount(mount_point):
                    break
            elif os.path.ismount(mount_point):
                break
            time.sleep(0.5)
        if not os.path.ismount(mount_point):
            return False
        # Unmount
        for cmd in (["fusermount", "-u", mount_point], ["umount", mount_point]):
            try:
                subprocess.run(cmd, capture_output=True, timeout=10)
                break
            except (FileNotFoundError, subprocess.TimeoutExpired):
                continue
        return True
    except Exception:
        return False
    finally:
        if ltfs_proc and ltfs_proc.poll() is None:
            ltfs_proc.terminate()
            try:
                ltfs_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                ltfs_proc.kill()
        if mount_point and os.path.exists(mount_point):
            try:
                if os.path.ismount(mount_point):
                    subprocess.run(
                        ["fusermount", "-u", mount_point],
                        capture_output=True,
                        timeout=5,
                    )
                os.rmdir(mount_point)
            except Exception:
                pass


# rsync --info=progress2: "105.45M 13% 602.83kB/s 0:02:50" or "1,234,567  12%" or similar
_RSYNC_PROGRESS2 = re.compile(r"^\s*([\d.,]+\s*[KMG]?)\s+(\d+)%")
_RSYNC_CLOSE_FAILED = re.compile(
    r'close failed on "([^"]+)".*Input/output error',
    re.I | re.S,
)
_RSYNC_FAILED_SET_TIMES = re.compile(r"failed to set times on ", re.I)


def _remount_ltfs(
    device: str,
    mount_point: str,
    ltfs_proc_holder: list,
    process_holder: Optional[list],
    on_log: Optional[Callable[[str], None]] = None,
) -> None:
    """
    Unmount and remount LTFS at mount_point (e.g. after volume went read-only).
    Kills the old ltfs, force/lazy-unmounts, rewinds, then mounts again.
    Updates ltfs_proc_holder[0] and appends the new ltfs process to process_holder.
    """
    def log(line: str) -> None:
        if on_log:
            on_log(line)

    def _drain_ltfs_stderr(proc: Optional[subprocess.Popen]) -> str:
        if proc is None or proc.stderr is None:
            return ""
        try:
            return (proc.stderr.read() or "").strip()
        except (OSError, ValueError):
            return ""

    sg_device = nst_to_sg(device)
    if not sg_device:
        raise TapeBackupError(
            "Cannot resolve tape device to SCSI generic device for LTFS remount."
        )

    log("Remounting LTFS at %s…" % mount_point)

    old = ltfs_proc_holder[0] if ltfs_proc_holder else None
    if old is not None and old.poll() is None:
        log("Terminating previous ltfs process…")
        old.terminate()
        try:
            old.wait(timeout=5)
        except subprocess.TimeoutExpired:
            old.kill()
            try:
                old.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
    if process_holder is not None:
        process_holder[:] = [
            p for p in process_holder
            if p is not old and p.poll() is None
        ]

    unmount_cmds = (
        ["fusermount", "-u", mount_point],
        ["fusermount", "-uz", mount_point],
        ["umount", mount_point],
        ["umount", "-l", mount_point],
    )
    unmount_deadline = time.monotonic() + 60
    while os.path.ismount(mount_point) and time.monotonic() < unmount_deadline:
        for cmd in unmount_cmds:
            if not os.path.ismount(mount_point):
                break
            try:
                r = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
                detail = (r.stderr or r.stdout or "").strip()
                log(
                    "Unmount %s → exit %s%s"
                    % (
                        " ".join(cmd),
                        r.returncode,
                        ((": " + detail) if detail else ""),
                    )
                )
            except FileNotFoundError:
                continue
            except subprocess.TimeoutExpired:
                log("Unmount timed out: %s" % " ".join(cmd))
                continue
        if os.path.ismount(mount_point):
            time.sleep(0.5)

    if os.path.ismount(mount_point):
        raise TapeBackupError(
            "LTFS remount aborted: could not unmount %s (still mounted after force/lazy attempts)."
            % mount_point
        )

    log("Rewinding tape before LTFS remount…")
    rewind(device)
    time.sleep(2.0)

    ltfs_proc = subprocess.Popen(
        ["ltfs", "-o", "devname=" + sg_device, mount_point],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    ltfs_proc_holder[0] = ltfs_proc
    if process_holder is not None:
        process_holder.append(ltfs_proc)

    deadline = time.monotonic() + LTFS_MOUNT_TIMEOUT_SEC
    while time.monotonic() < deadline:
        if ltfs_proc.poll() is not None:
            if os.path.ismount(mount_point):
                log("LTFS remounted at %s" % mount_point)
                return
            err = _drain_ltfs_stderr(ltfs_proc)
            raise TapeBackupError(
                "LTFS remount failed (ltfs exited early)."
                + (" mount_point still claimed." if os.path.ismount(mount_point) else "")
                + (("\nltfs stderr: " + err) if err else "")
            )
        if os.path.ismount(mount_point):
            log("LTFS remounted at %s" % mount_point)
            return
        time.sleep(0.5)

    still_running = ltfs_proc.poll() is None
    still_mounted = os.path.ismount(mount_point)
    err = ""
    if still_running:
        ltfs_proc.terminate()
        try:
            ltfs_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            ltfs_proc.kill()
            try:
                ltfs_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
    err = _drain_ltfs_stderr(ltfs_proc)
    raise TapeBackupError(
        "LTFS remount timed out."
        + (" ltfs still running until killed." if still_running else " ltfs had already exited.")
        + (" mount_point was mounted." if still_mounted else " mount_point was not mounted.")
        + (("\nltfs stderr: " + err) if err else "")
    )


def _parse_rsync_progress2(line: str) -> tuple[Optional[int], Optional[int]]:
    """Parse rsync progress2 line; return (bytes_approx, percentage) or (None, None)."""
    line = line.strip().replace("\r", "")
    m = _RSYNC_PROGRESS2.search(line)
    if not m:
        return None, None
    size_str, pct_str = m.group(1).strip(), m.group(2)
    try:
        pct = int(pct_str)
    except ValueError:
        return None, None
    # Parse size: 105.45M, 602.83k, 123, 1,234,567
    size_str = size_str.upper().replace(" ", "").replace(",", "")
    mult = 1
    if size_str.endswith("K"):
        mult = 1024
        size_str = size_str[:-1]
    elif size_str.endswith("M"):
        mult = 1024 * 1024
        size_str = size_str[:-1]
    elif size_str.endswith("G"):
        mult = 1024 * 1024 * 1024
        size_str = size_str[:-1]
    try:
        return int(float(size_str) * mult), pct
    except ValueError:
        return None, pct


def _rsync_stderr_is_times_only(lines: list[str]) -> bool:
    """True if every substantive rsync error line is a directory/file utimes failure."""
    saw_times = False
    for line in lines:
        seg = (line or "").strip()
        if not seg:
            continue
        parsed_bytes, pct = _parse_rsync_progress2(seg)
        if pct is not None or parsed_bytes is not None:
            continue
        low = seg.lower()
        if low.startswith("rsync error:"):
            continue
        if "some files/attrs were not transferred" in low:
            continue
        if _RSYNC_CLOSE_FAILED.search(seg):
            return False
        if _RSYNC_FAILED_SET_TIMES.search(seg):
            saw_times = True
            continue
        if "read-only file system" in low:
            saw_times = True
            continue
        return False
    return saw_times


def unmount_leftover_ltfs_mounts(on_log: Optional[Callable[[str], None]] = None) -> int:
    """
    Find and unmount any leftover LTFS mounts under /tmp/ltfs_tape_* (e.g. from a crashed run).
    Returns the number of mounts unmounted. Optional on_log is called for each log line.
    """
    count = 0
    try:
        candidates = list(os.path.join("/tmp", d) for d in os.listdir("/tmp") if d.startswith("ltfs_tape_"))
    except OSError:
        return 0
    for path in candidates:
        if not os.path.isdir(path):
            continue
        if not os.path.ismount(path):
            continue
        if on_log:
            on_log("Unmounting leftover LTFS mount: %s" % path)
        for cmd in (["fusermount", "-u", path], ["umount", path]):
            if not os.path.ismount(path):
                break
            try:
                subprocess.run(cmd, capture_output=True, timeout=10)
            except (FileNotFoundError, subprocess.TimeoutExpired):
                continue
        if not os.path.ismount(path):
            count += 1
            try:
                os.rmdir(path)
            except OSError:
                pass
    return count


def unmount_ltfs(
    mount_point: str,
    ltfs_proc: Optional[subprocess.Popen] = None,
    *,
    on_log: Optional[Callable[[str], None]] = None,
) -> None:
    """
    Unmount an LTFS mount and optionally terminate the LTFS process.
    Calls fusermount -u (or umount) on mount_point; if ltfs_proc is provided and
    still running, terminate() and wait(). Optional on_log for "Unmounting…" message.
    """
    def log(line: str) -> None:
        if on_log:
            on_log(line)

    if not mount_point or not os.path.exists(mount_point):
        return
    if os.path.ismount(mount_point):
        log("Unmounting LTFS: %s" % mount_point)
        for cmd in (["fusermount", "-u", mount_point], ["umount", mount_point]):
            try:
                subprocess.run(cmd, capture_output=True, timeout=10)
                break
            except (FileNotFoundError, subprocess.TimeoutExpired):
                continue
    if ltfs_proc is not None and ltfs_proc.poll() is None:
        ltfs_proc.terminate()
        try:
            ltfs_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            ltfs_proc.kill()
    if mount_point and os.path.exists(mount_point) and not os.path.ismount(mount_point):
        try:
            os.rmdir(mount_point)
        except OSError:
            pass


def mount_ltfs_only(
    device: str,
    *,
    on_log: Optional[Callable[[str], None]] = None,
    mount_point_holder: Optional[list] = None,
    process_holder: Optional[list] = None,
) -> None:
    """
    Mount the tape as LTFS (no rsync). Unmount leftovers, create temp dir,
    run ltfs -o devname=<sg> <mount_point>, wait for mount, set mount_point_holder[0]
    and append ltfs_proc to process_holder. Raise TapeBackupError on failure.
    """
    if not shutil.which("ltfs"):
        raise TapeBackupError(
            "LTFS (ltfs) not installed. Install LTFS to mount tape as LTFS."
        )
    sg_device = nst_to_sg(device)
    if not sg_device:
        raise TapeBackupError(
            "Cannot resolve tape device to SCSI generic device (e.g. /dev/sg0). LTFS requires the sg device."
        )

    def log(line: str) -> None:
        if on_log:
            on_log(line)

    unmount_leftover_ltfs_mounts(on_log=log)
    rewind(device)
    log("Rewound tape before LTFS mount.")
    mount_point = tempfile.mkdtemp(prefix="ltfs_tape_")
    log("Mounting LTFS at %s" % mount_point)
    ltfs_proc = subprocess.Popen(
        ["ltfs", "-o", "devname=" + sg_device, mount_point],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    if process_holder is not None:
        process_holder.append(ltfs_proc)
    timeout = LTFS_MOUNT_TIMEOUT_SEC
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if ltfs_proc.poll() is not None:
                if os.path.ismount(mount_point):
                    break
                err = ""
                if ltfs_proc.stderr:
                    try:
                        err = ltfs_proc.stderr.read()
                    except (OSError, ValueError):
                        pass
                err = (err or "").strip()
                if err:
                    lines = err.splitlines()
                    if len(lines) > 30:
                        lines = lines[-30:]
                    err = "\nltfs stderr: " + "\n".join(lines)
                else:
                    err = ""
                raise TapeBackupError("LTFS mount failed (ltfs exited early)." + err)
            if os.path.ismount(mount_point):
                break
            time.sleep(0.5)
        if not os.path.ismount(mount_point):
            ltfs_proc.terminate()
            ltfs_proc.wait(timeout=5)
            err = ""
            if ltfs_proc.stderr:
                try:
                    err = ltfs_proc.stderr.read().strip()
                except (OSError, ValueError):
                    pass
            err = "\nltfs stderr: " + err if err else ""
            raise TapeBackupError("LTFS mount timed out." + err)
        if mount_point_holder is not None:
            mount_point_holder[0] = mount_point
        log("LTFS mounted at %s" % mount_point)
    except Exception:
        if mount_point and os.path.exists(mount_point):
            if os.path.ismount(mount_point):
                try:
                    subprocess.run(
                        ["fusermount", "-u", mount_point],
                        capture_output=True,
                        timeout=10,
                    )
                except FileNotFoundError:
                    subprocess.run(
                        ["umount", mount_point],
                        capture_output=True,
                        timeout=10,
                    )
            try:
                os.rmdir(mount_point)
            except OSError:
                pass
        if ltfs_proc.poll() is None:
            ltfs_proc.terminate()
            try:
                ltfs_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                ltfs_proc.kill()
        if process_holder and process_holder[-1] is ltfs_proc:
            process_holder.pop()
        raise


def _rsync_to_mount_with_retries(
    mount_point: str,
    paths: list[str],
    *,
    device: str,
    ltfs_proc_holder: list,
    total_bytes: Optional[int],
    on_progress: Optional[Callable[[str], None]],
    on_progress_update: Optional[Callable[[int, Optional[int], float], None]],
    on_log: Optional[Callable[[str], None]],
    cancel_check: Optional[Callable[[], bool]],
    process_holder: Optional[list],
) -> None:
    """
    Rsync paths onto an already-mounted LTFS volume.
    On receiver Input/output error (close failed), auto-exclude that path, remount
    LTFS (volume may have gone read-only), and retry so a multi-TB backup does not
    abort on one bad file. Times-only exit 23 is treated as success.
    """
    def log(line: str) -> None:
        if on_log:
            on_log(line)

    exclude_extra: list[str] = []
    max_auto_excludes = 100
    remounted_for_exit_23 = False
    start_time = time.monotonic()
    while True:
        if cancel_check and cancel_check():
            raise TapeBackupError("Backup to LTFS cancelled by user")
        extra_excludes: list[str] = []
        for pat in exclude_extra:
            extra_excludes.extend(["--exclude", pat])
        log("Running rsync to %s" % mount_point)
        cmd = [
            "rsync", "-rltD", "--omit-dir-times", "--partial", "--append-verify",
            "--no-perms", "--no-owner", "--no-group",
            "--exclude", "Thumbs.db", "--exclude", ".DS_Store",
        ] + extra_excludes + [
            "--outbuf=L",
            "--info=progress2,flist2,stats2",
        ] + paths + [mount_point + "/"]
        log(" ".join(cmd))
        use_pty = pty is not None
        attempt_stderr: list[str] = []
        master_fd = None
        slave_fd = None
        try:
            if use_pty:
                master_fd, slave_fd = pty.openpty()
        except OSError:
            use_pty = False
            if master_fd is not None:
                try:
                    os.close(master_fd)
                except OSError:
                    pass
                master_fd = None
            slave_fd = None

        if use_pty and master_fd is not None:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=slave_fd,
            )
            try:
                os.close(slave_fd)
            except OSError:
                pass
            slave_fd = -1
        else:
            if master_fd is not None:
                try:
                    os.close(master_fd)
                except OSError:
                    pass
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                bufsize=1,
            )

        if process_holder is not None:
            process_holder.append(proc)
        bytes_ref = [0]
        seen_progress2 = [False]
        seen_non_progress2 = [False]
        stop_timer = threading.Event()
        stderr_buffer = ""

        def timer_tick():
            # Refresh elapsed/ETA only. Do not du the mount: on resume the tape
            # already holds data and that falsely snaps progress to 100%.
            while not stop_timer.wait(1.0):
                if proc.poll() is not None:
                    return
                elapsed = time.monotonic() - start_time
                if on_progress_update:
                    on_progress_update(bytes_ref[0], total_bytes, elapsed)

        timer_thread = threading.Thread(target=timer_tick, daemon=True)
        timer_thread.start()
        try:
            chunk_size = 4096
            while True:
                if cancel_check and cancel_check():
                    proc.terminate()
                    proc.wait(timeout=10)
                    raise TapeBackupError("Backup to LTFS cancelled by user")
                if use_pty and master_fd is not None:
                    try:
                        chunk_bytes = os.read(master_fd, chunk_size)
                    except OSError:
                        chunk_bytes = b""
                    chunk = chunk_bytes.decode("utf-8", errors="replace") if chunk_bytes else ""
                else:
                    chunk = proc.stderr.read(chunk_size) if proc.stderr else ""
                if chunk:
                    stderr_buffer += chunk
                parts = re.split(r"[\r\n]+", stderr_buffer)
                if chunk or proc.poll() is not None:
                    stderr_buffer = parts.pop() if parts else ""
                else:
                    continue
                for segment in parts:
                    seg = segment.strip()
                    if not seg:
                        continue
                    parsed_bytes, pct = _parse_rsync_progress2(segment)
                    elapsed = time.monotonic() - start_time
                    if pct is not None or parsed_bytes is not None:
                        if not seen_progress2[0] and on_progress:
                            seen_progress2[0] = True
                            on_progress("Copying to tape…")
                        if pct is not None and total_bytes and total_bytes > 0:
                            bytes_ref[0] = int(total_bytes * pct / 100)
                        elif parsed_bytes is not None:
                            bytes_ref[0] = parsed_bytes
                        if on_progress_update:
                            on_progress_update(bytes_ref[0], total_bytes, elapsed)
                    else:
                        if not seen_non_progress2[0] and on_progress:
                            seen_non_progress2[0] = True
                            on_progress("Building file list…")
                        attempt_stderr.append(seg)
                        if on_log:
                            log(seg)
                if not chunk and proc.poll() is not None:
                    if stderr_buffer.strip():
                        parsed_bytes, pct = _parse_rsync_progress2(stderr_buffer)
                        if pct is not None or parsed_bytes is not None:
                            if pct is not None and total_bytes and total_bytes > 0:
                                bytes_ref[0] = int(total_bytes * pct / 100)
                            elif parsed_bytes is not None:
                                bytes_ref[0] = parsed_bytes
                            if on_progress_update:
                                on_progress_update(
                                    bytes_ref[0], total_bytes,
                                    time.monotonic() - start_time,
                                )
                        else:
                            attempt_stderr.append(stderr_buffer.strip())
                            if on_log:
                                log(stderr_buffer.strip())
                    break
            proc.wait()
        finally:
            stop_timer.set()
            timer_thread.join(timeout=2.0)
            if master_fd is not None:
                try:
                    os.close(master_fd)
                except OSError:
                    pass

        if process_holder is not None and process_holder and process_holder[-1] is proc:
            process_holder.pop()

        if proc.returncode == 0:
            break
        err_text = "\n".join(attempt_stderr)
        if stderr_buffer.strip():
            err_text = (err_text + "\n" + stderr_buffer.strip()).strip()
        m = _RSYNC_CLOSE_FAILED.search(err_text)
        if m is not None and len(exclude_extra) < max_auto_excludes:
            failed_abs = m.group(1)
            prefix = mount_point.rstrip("/") + "/"
            if failed_abs.startswith(prefix):
                rel = failed_abs[len(prefix):]
            else:
                rel = os.path.basename(failed_abs)
            log("Auto-excluding after I/O error: %s" % rel)
            exclude_extra.append(rel)
            try:
                if os.path.lexists(failed_abs):
                    os.remove(failed_abs)
            except OSError as e:
                log("Could not remove partial %s: %s" % (failed_abs, e))
            _remount_ltfs(
                device, mount_point, ltfs_proc_holder, process_holder, on_log=on_log,
            )
            remounted_for_exit_23 = False
            continue
        if proc.returncode == 23 and _rsync_stderr_is_times_only(
            [ln for ln in err_text.splitlines() if ln.strip()]
        ):
            log(
                "Warning: data transferred but some timestamps could not be set "
                "(rsync exit 23; volume may have been read-only)."
            )
            break
        if proc.returncode == 23 and not remounted_for_exit_23:
            log("rsync exit 23 with non-times errors; remounting LTFS and retrying…")
            _remount_ltfs(
                device, mount_point, ltfs_proc_holder, process_holder, on_log=on_log,
            )
            remounted_for_exit_23 = True
            continue
        raise TapeBackupError(
            "rsync failed with exit code %s" % proc.returncode
            + (("\n" + err_text[-2000:]) if err_text else "")
        )
    if exclude_extra:
        log("Skipped %s file(s) after I/O errors:" % len(exclude_extra))
        for rel in exclude_extra:
            log("  " + rel)
    if on_progress_update and total_bytes:
        on_progress_update(total_bytes, total_bytes, time.monotonic() - start_time)
    if on_progress:
        on_progress("Backup to LTFS completed.")


def run_ltfs_rsync(
    device: str,
    paths: list[str],
    *,
    on_progress: Optional[Callable[[str], None]] = None,
    on_progress_update: Optional[Callable[[int, Optional[int], float], None]] = None,
    on_log: Optional[Callable[[str], None]] = None,
    cancel_check: Optional[Callable[[], bool]] = None,
    process_holder: Optional[list] = None,
    mount_point_holder: Optional[list] = None,
) -> None:
    """
    Mount the tape as LTFS, rsync the given paths to the mount, then unmount.
    Uses the same directory list as tar backup; each path appears as a top-level dir on tape.
    Raises TapeBackupError on missing ltfs/rsync, mount timeout, rsync failure, or cancel.
    If process_holder is provided, [ltfs_proc, rsync_proc] are appended so the caller can
    terminate them on exit (e.g. when closing the app).
    If mount_point_holder is provided (e.g. [None]), it is set to the mount path when mounted
    and cleared in finally so the caller can unmount cleanly before terminating (e.g. on close).
    """
    if not shutil.which("ltfs"):
        raise TapeBackupError(
            "LTFS (ltfs) not installed. Install LTFS to use Backup to LTFS (rsync)."
        )
    if not shutil.which("rsync"):
        raise TapeBackupError(
            "rsync not found. Install rsync to use Backup to LTFS (rsync)."
        )
    sg_device = nst_to_sg(device)
    if not sg_device:
        raise TapeBackupError(
            "Cannot resolve tape device to SCSI generic device (e.g. /dev/sg0). LTFS requires the sg device."
        )
    total_bytes = _compute_total_size(paths)
    if total_bytes == 0:
        total_bytes = None
    mount_point = None
    ltfs_proc_holder: list = [None]

    def log(line: str) -> None:
        if on_log:
            on_log(line)

    try:
        unmount_leftover_ltfs_mounts(on_log=log)
        rewind(device)
        log("Rewound tape before LTFS mount.")
        mount_point = tempfile.mkdtemp(prefix="ltfs_tape_")
        if on_progress:
            on_progress("Mounting LTFS…")
        ltfs_proc = subprocess.Popen(
            ["ltfs", "-o", "devname=" + sg_device, mount_point],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        ltfs_proc_holder[0] = ltfs_proc
        if process_holder is not None:
            process_holder.append(ltfs_proc)
        timeout = LTFS_MOUNT_TIMEOUT_SEC
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if ltfs_proc.poll() is not None:
                if os.path.ismount(mount_point):
                    break  # daemonized; mount is valid
                err = ""
                if ltfs_proc.stderr:
                    try:
                        err = ltfs_proc.stderr.read()
                    except (OSError, ValueError):
                        pass
                err = (err or "").strip()
                if err:
                    lines = err.splitlines()
                    if len(lines) > 30:
                        lines = lines[-30:]
                    err = "\nltfs stderr: " + "\n".join(lines)
                else:
                    err = ""
                raise TapeBackupError("LTFS mount failed (ltfs exited early)." + err)
            if os.path.ismount(mount_point):
                break
            time.sleep(0.5)
        if not os.path.ismount(mount_point):
            ltfs_proc.terminate()
            ltfs_proc.wait(timeout=5)
            err = ""
            if ltfs_proc.stderr:
                try:
                    err = ltfs_proc.stderr.read().strip()
                except (OSError, ValueError):
                    pass
            err = "\nltfs stderr: " + err if err else ""
            raise TapeBackupError("LTFS mount timed out." + err)
        if mount_point_holder is not None:
            mount_point_holder[0] = mount_point
        if on_progress_update:
            on_progress_update(0, total_bytes, 0.0)
        if on_progress:
            on_progress("Copying to tape…")
        _rsync_to_mount_with_retries(
            mount_point,
            paths,
            device=device,
            ltfs_proc_holder=ltfs_proc_holder,
            total_bytes=total_bytes,
            on_progress=on_progress,
            on_progress_update=on_progress_update,
            on_log=on_log,
            cancel_check=cancel_check,
            process_holder=process_holder,
        )
    finally:
        if mount_point_holder is not None:
            mount_point_holder[0] = None
        if mount_point and os.path.exists(mount_point):
            if os.path.ismount(mount_point):
                try:
                    subprocess.run(
                        ["fusermount", "-u", mount_point],
                        capture_output=True,
                        timeout=10,
                    )
                except FileNotFoundError:
                    subprocess.run(
                        ["umount", mount_point],
                        capture_output=True,
                        timeout=10,
                    )
            try:
                os.rmdir(mount_point)
            except OSError:
                pass
        ltfs_proc = ltfs_proc_holder[0]
        if ltfs_proc and ltfs_proc.poll() is None:
            ltfs_proc.terminate()
            try:
                ltfs_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                ltfs_proc.kill()
