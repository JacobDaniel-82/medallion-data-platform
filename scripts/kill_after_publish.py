import subprocess
import time


def tail():
    r = subprocess.run(["docker", "logs", "--tail", "1", "crypto-producer"], capture_output=True, text=True)
    return (r.stdout + r.stderr).strip()


seen = tail()
print("Waiting for the next published candle...")
while True:
    time.sleep(0.4)
    now = tail()
    if now != seen and "published 1 candles" in now:
        subprocess.run(["docker", "kill", "crypto-flink-taskmanager"])
        print("Killed the TaskManager right after:", now)
        break
    seen = now