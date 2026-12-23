"""Start watch/watch.py in the background once per collector job (called each 15-minute cycle; read-only, never trades)."""
import os, pathlib, subprocess, sys

LOCK = pathlib.Path("/tmp/order_watch.pid")   # lives on the runner, not in git


def launch():
    if LOCK.exists():
        try:
            os.kill(int(LOCK.read_text().strip()), 0); return   # still running
        except Exception:
            pass
    here = pathlib.Path(__file__).resolve().parent / "watch"
    if not (here / "watch.py").exists(): return
    p = subprocess.Popen([sys.executable, "-u", "watch.py"], cwd=here, stdout=open("/tmp/order_watch.log", "a"),
                         stderr=subprocess.STDOUT, start_new_session=True)
    LOCK.write_text(str(p.pid))
    print("order watch started, pid", p.pid)
