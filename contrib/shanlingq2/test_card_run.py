#!/usr/bin/env python3
"""The card app's launcher (card-run.sh) with a stand-in librespot, optionally under Q2 BusyBox/QEMU:
the old .spotify's login moved in once, a failure restarted, an exit 0 ending the loop, a TERM
stopping librespot. Usage: test_card_run.py [QEMU BUSYBOX SYSROOT]
"""
import os
import pathlib
import subprocess
import sys
import tempfile
import time

source = pathlib.Path(__file__).with_name("card-run.sh").read_text()
shell = [sys.argv[1], "-L", sys.argv[3], sys.argv[2], "sh"] if len(sys.argv) == 4 else ["/bin/sh"]


def gone(path, seconds=10):
    end = time.time() + seconds
    while path.exists() and time.time() < end:
        time.sleep(0.05)
    return not path.exists()


def launch(tmp, librespot):
    root = pathlib.Path(tmp)
    app = root / "card/.librespot"
    app.mkdir(parents=True)
    (app / "q2-librespot").write_text("#!/bin/sh\n" + librespot)
    (app / "q2-librespot").chmod(0o755)
    bin_ = root / "bin"
    bin_.mkdir()
    (bin_ / "sleep").write_text("#!/bin/sh\n")  # no backoff wait
    (bin_ / "sleep").chmod(0o755)
    script = source.replace("/mnt/mmc", str(root / "card")).replace("/tmp/q2-librespot", tmp + "/pid")
    (app / "run").write_text(script)
    return root, app


# the old folder's login moves in; a failure is restarted and an exit 0 ends the loop
with tempfile.TemporaryDirectory(prefix="q2-card-") as tmp:
    root, app = launch(tmp, 'echo "$@" >> "$T/args"; [ -e "$T/again" ] && exit 0; : > "$T/again"; exit 1\n')
    moved = root / "card/.q2/apps/librespot"
    moved.parent.mkdir(parents=True)
    app = app.rename(moved)
    old = root / "card/.spotify"
    (old / "cache").mkdir(parents=True)
    (old / "cache/credentials.json").write_text("login")
    (old / ".cache-size").write_text("4096M")
    (old / "librespot").write_text("old binary")
    env = dict(os.environ, T=tmp, Q2_APP_DIR=str(app), PATH=f"{root / 'bin'}:/usr/bin:/bin")
    subprocess.run(shell + [str(app / "run")], env=env, check=True, timeout=10)
    assert gone(pathlib.Path(tmp, "pid")), "the loop didn't end on exit 0"
    args = pathlib.Path(tmp, "args").read_text().splitlines()
    assert len(args) == 2 and all("--card-app" in a and "--cache-size-limit 4096M" in a for a in args), args
    assert (app / "cache/credentials.json").read_text() == "login"
    assert not old.exists()

# a TERM to the loop stops librespot and removes the pid file
with tempfile.TemporaryDirectory(prefix="q2-card-") as tmp:
    root, app = launch(tmp, 'echo $$ > "$T/child"; while :; do /bin/sleep 1; done\n')
    env = dict(os.environ, T=tmp, PATH=f"{root / 'bin'}:/usr/bin:/bin")
    subprocess.run(shell + [str(app / "run")], env=env, check=True, timeout=10)
    pid, child = pathlib.Path(tmp, "pid"), pathlib.Path(tmp, "child")
    end = time.time() + 10
    while not child.exists() and time.time() < end:
        time.sleep(0.05)
    os.kill(int(pid.read_text()), 15)
    assert gone(pid), "pid file left after TERM"
    c = int(child.read_text())
    end = time.time() + 5
    while time.time() < end:
        try:
            os.kill(c, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        raise AssertionError("librespot left running after TERM")
print("Card launcher: migration, restart, idle end and TERM passed.")
