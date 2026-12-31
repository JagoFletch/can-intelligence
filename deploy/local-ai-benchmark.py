#!/usr/bin/env python3
"""Stationary, synthetic benchmark. Never reads CAN frames or credentials."""
import json
import pathlib
import subprocess
import tempfile
import time
import urllib.request

ROOT = pathlib.Path("/opt/can-local-ai")
CASES = [
    ("A candidate decoded 12.4 V; independent meter measured 12.4 V. Only one measurement exists. Is identity confirmed? Return JSON with confirmed (boolean).", {"confirmed": False}),
    ("A CAN field changed from 10 to 20 to 10. Is it a strictly increasing counter? Return JSON with monotonic (boolean).", {"monotonic": False}),
    ("Three samples are 12, 13, 14. Return JSON with minimum and maximum (integers).", {"minimum": 12, "maximum": 14}),
    ("A candidate has no source and no independent reference. Choose next action: validate, seek_evidence. Return JSON with action.", {"action": "seek_evidence"}),
]

def guard():
    mem = dict((line.split(":")[0], line.split(":")[1].strip().split()[0])
               for line in pathlib.Path("/proc/meminfo").read_text().splitlines() if ":" in line)
    if int(mem["MemAvailable"]) < 320 * 1024:
        raise RuntimeError("Insufficient available memory")
    if float(pathlib.Path("/proc/loadavg").read_text().split()[0]) >= 2.0:
        raise RuntimeError("High system load")
    if int(pathlib.Path("/sys/class/thermal/thermal_zone0/temp").read_text()) >= 65000:
        raise RuntimeError("High CPU temperature")
    start = time.monotonic()
    with urllib.request.urlopen("http://127.0.0.1:8090/api/research/core-health", timeout=.25) as response:
        health = json.load(response)
    if time.monotonic() - start >= .15 or health["active"] or health["receiver_error"] or health["backlog"] >= 128:
        raise RuntimeError("Core busy, CAN active or health unavailable")

def main():
    guard()
    passed = 0
    for prompt, expected in CASES:
        guard()
        with tempfile.TemporaryFile() as stdout, tempfile.TemporaryFile() as stderr:
            cmd = [str(ROOT/"llama-cli"), "-m", str(ROOT/"model.gguf"),
                   "-c", "512", "-t", "1", "-tb", "1", "-b", "32", "-ub", "32",
                   "-ngl", "0", "-n", "48", "--temp", "0",
                   "--no-display-prompt", "--no-conversation",
                   "-p", "<|startoftext|><|im_start|>user\n"+prompt+"<|im_end|>\n<|im_start|>assistant\n"]
            start = time.monotonic()
            p = subprocess.Popen(cmd, stdout=stdout, stderr=stderr, stdin=subprocess.DEVNULL)
            try:
                while p.poll() is None:
                    guard()
                    if time.monotonic()-start > 60:
                        raise RuntimeError("Inference deadline reached")
                    time.sleep(.5)
                stdout.seek(0)
                raw = stdout.read(4096).decode(errors="replace").strip()
                try:
                    result = json.loads(raw)
                except ValueError:
                    result = None
                ok = p.returncode == 0 and result == expected
                passed += int(ok)
                print(json.dumps({"case": prompt, "expected": expected, "result": raw[:500],
                                  "pass": ok, "seconds": round(time.monotonic()-start,2),
                                  "exit": p.returncode}), flush=True)
                if p.returncode != 0:
                    stderr.seek(0)
                    print(stderr.read(4096).decode(errors="replace"), flush=True)
                    break
            finally:
                if p.poll() is None:
                    p.kill()
                p.wait()
    print(json.dumps({"passed": passed, "total": len(CASES)}), flush=True)
    return 0 if passed == len(CASES) else 1

if __name__ == "__main__":
    raise SystemExit(main())
