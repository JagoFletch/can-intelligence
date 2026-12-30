#!/usr/bin/env python3
"""Interactive local provisioning. Credentials never passed via shell arguments."""
import configparser
import getpass
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import uuid

def ask(label, default=None):
    value=input(label+(f" [{default}]" if default else "")+": ").strip()
    return value or default or ""

def password(label):
    while True:
        value=getpass.getpass(label+": ")
        if 8<=len(value.encode("utf-8"))<=63 and all(32<=ord(c)<=126 for c in value):
            if value==getpass.getpass("Confirm password: "):
                return value
        print("Use matching passwords of 8–63 printable ASCII characters.")

def ssid(label, default=None):
    while True:
        value=ask(label,default)
        if 1<=len(value.encode())<=32 and all(ord(c)>=32 and ord(c)!=127 for c in value):
            return value
        print("SSID must be 1–32 bytes, without control characters.")

def psk(name,secret):
    return hashlib.pbkdf2_hmac("sha1",secret.encode(),name.encode(),4096,32).hex()

def write_private(path, text):
    path=Path(path)
    path.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd,"w") as f:
            f.write(text)
        os.chmod(tmp,0o600)
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)

def nm_escape(value):
    return value.replace("\\","\\\\").replace(" ","\\s")

def main():
    if os.geteuid()!=0: raise SystemExit("Run as root")
    hostname=ask("Hostname","mileagepi")
    if not re.fullmatch(r"[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?",hostname):
        raise SystemExit("Invalid hostname")
    admin=ask("Administrator username",os.environ.get("SUDO_USER") or "pi")
    if not re.fullmatch(r"[a-z_][a-z0-9_-]{0,30}",admin) or admin in ("root","mileage"):
        raise SystemExit("Choose a non-root administrator distinct from the mileage service account")
    # Collect before writing configuration. passwd reads directly from the terminal.
    homes=[]
    while True:
        name=ssid("Known Wi-Fi SSID")
        secret=password("Known Wi-Fi password")
        homes.append((name,psk(name,secret)))
        del secret
        if ask("Add another Wi-Fi network? (y/N)","n").lower()!="y":break
    hotspot=ssid("Local hotspot SSID","MileagePi")
    hotspot_key=psk(hotspot,password("Local hotspot password"))
    subprocess.run(["hostnamectl","set-hostname",hostname],check=True)
    # Keep the Debian local hostname entry consistent.
    hosts=Path("/etc/hosts")
    lines=[line for line in hosts.read_text().splitlines() if not re.match(r"^127\.0\.1\.1\s",line)]
    hosts.write_text("\n".join(lines+[f"127.0.1.1\t{hostname}"])+"\n")
    if subprocess.run(["id","-u",admin],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode:
        subprocess.run(["adduser","--disabled-password","--gecos","",admin],check=True)
    subprocess.run(["usermod","-aG","sudo",admin],check=True)
    print("Set the administrator login password:")
    subprocess.run(["passwd",admin],check=True)
    for i,(name,key) in enumerate(homes,1):
        profile=f"Mileage-HOME-{i}"
        # NM keyfiles support SSID byte arrays; avoid escaping user-supplied
        # SSIDs as syntax by using decimal bytes.
        raw=";".join(str(b) for b in name.encode())+";"
        text=f"""[connection]
id={profile}
uuid={uuid.uuid4()}
type=wifi
interface-name=wlan0
autoconnect=true
autoconnect-retries=0
autoconnect-priority={len(homes)-i}

[wifi]
mode=infrastructure
ssid={raw}

[wifi-security]
key-mgmt=wpa-psk
psk={key}

[ipv4]
method=auto

[ipv6]
method=auto
"""
        write_private(f"/etc/NetworkManager/system-connections/{profile}.nmconnection",text)
    base=(Path(__file__).resolve().parent/"config/hostapd.conf.template").read_text()
    write_private("/etc/hostapd/hostapd.conf",base+"ssid2="+hotspot.encode().hex()+"\nwpa_psk="+hotspot_key+"\n")
    print("Credentials saved locally in root-only configuration files.")

if __name__=="__main__":main()
