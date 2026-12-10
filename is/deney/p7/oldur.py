import os, signal, sys
desen = sys.argv[1]
for p in os.listdir("/proc"):
    if p.isdigit() and int(p) != os.getpid():
        try:
            c = open(f"/proc/{p}/cmdline", "rb").read().replace(b"\0", b" ").decode()
        except Exception:
            continue
        if desen in c and "oldur.py" not in c:
            os.kill(int(p), signal.SIGTERM); print("durduruldu", p)
