"""Start the background helpers once per collector job (called each 15-minute cycle; read-only, never trades):
paper_bot.py (pretend reward bids, checked every second). The ntfy watcher (watch/watch.py) is switched off
(Taylor, Dec 24: no ntfy); launch() stops it if it is still running.
Also copies the paper bot's live files into data/paper_rewards/ so this cycle's commit includes them."""
import hashlib, os, pathlib, shutil, signal, subprocess, sys

ROOT = pathlib.Path(__file__).resolve().parent


def _start(name, args, cwd, log):
    """Start the helper unless it is already running the current version of its script (restart it after a code change)."""
    lock = pathlib.Path(f"/tmp/{name}.pid")   # lives on the runner, not in git
    sha = hashlib.sha256((pathlib.Path(cwd) / args[0]).read_bytes()).hexdigest()
    if lock.exists():
        parts = lock.read_text().split()
        try:
            pid = int(parts[0]); os.kill(pid, 0)
            if len(parts) >= 2 and parts[1] == sha: return       # still running this version
            os.killpg(pid, signal.SIGTERM); print(f"{name}: script changed, restarting")
        except Exception:
            pass
    p = subprocess.Popen([sys.executable, "-u"] + args, cwd=cwd, stdout=open(log, "a"), stderr=subprocess.STDOUT,
                         start_new_session=True)
    lock.write_text(f"{p.pid} {sha}")
    print(f"{name} started, pid", p.pid)


def copy_paper():
    src, dst = pathlib.Path("/tmp/paper_rewards"), ROOT / "data" / "paper_rewards"
    if not src.exists(): return
    dst.mkdir(parents=True, exist_ok=True)
    for f in ("bids.csv", "events.csv", "status.json", "state.json"):
        if (src / f).exists(): shutil.copyfile(src / f, dst / f)


def _stop(name):
    lock = pathlib.Path(f"/tmp/{name}.pid")
    if not lock.exists(): return
    try:
        os.killpg(int(lock.read_text().split()[0]), signal.SIGTERM); print(f"{name} stopped")
    except Exception:
        pass
    lock.unlink()


def launch():
    _stop("order_watch")                       # ntfy watcher switched off (Taylor, Dec 24)
    if (ROOT / "paper_bot.py").exists():
        copy_paper()
        _start("paper_bot", ["paper_bot.py"], ROOT, "/tmp/paper_bot.log")
