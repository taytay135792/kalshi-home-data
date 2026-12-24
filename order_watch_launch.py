"""Start the background helpers once per collector job (called each 15-minute cycle; read-only, never trades):
watch/watch.py (per-minute alerts for Taylor's real bids) and paper_bot.py (pretend reward bids, checked every second).
Also copies the paper bot's live files into data/paper_rewards/ so this cycle's commit includes them."""
import os, pathlib, shutil, subprocess, sys

ROOT = pathlib.Path(__file__).resolve().parent


def _start(name, args, cwd, log):
    lock = pathlib.Path(f"/tmp/{name}.pid")   # lives on the runner, not in git
    if lock.exists():
        try:
            os.kill(int(lock.read_text().strip()), 0); return   # still running
        except Exception:
            pass
    p = subprocess.Popen([sys.executable, "-u"] + args, cwd=cwd, stdout=open(log, "a"), stderr=subprocess.STDOUT,
                         start_new_session=True)
    lock.write_text(str(p.pid))
    print(f"{name} started, pid", p.pid)


def copy_paper():
    src, dst = pathlib.Path("/tmp/paper_rewards"), ROOT / "data" / "paper_rewards"
    if not src.exists(): return
    dst.mkdir(parents=True, exist_ok=True)
    for f in ("bids.csv", "events.csv", "status.json", "state.json"):
        if (src / f).exists(): shutil.copyfile(src / f, dst / f)


def launch():
    if (ROOT / "watch" / "watch.py").exists():
        _start("order_watch", ["watch.py"], ROOT / "watch", "/tmp/order_watch.log")
    if (ROOT / "paper_bot.py").exists():
        copy_paper()
        _start("paper_bot", ["paper_bot.py"], ROOT, "/tmp/paper_bot.log")
