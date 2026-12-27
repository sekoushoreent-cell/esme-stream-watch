#!/usr/bin/env python3
"""Prepare private local configuration and launchd templates. Never starts services."""
from pathlib import Path
import argparse, os, plistlib, shutil, sys
ROOT=Path(__file__).resolve().parents[1]
LOCAL=ROOT/'.local'
def private_dir(p):
    p.mkdir(mode=0o700,parents=True,exist_ok=True)
    if p.is_symlink() or not p.is_dir(): raise RuntimeError("Unsafe local directory")
def copy_new(src,dest):
    if dest.exists() or dest.is_symlink(): return
    with dest.open("xb") as f:
        os.fchmod(f.fileno(),0o600);f.write(src.read_bytes())
def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--templates',action='store_true',help='generate launchd templates in .local/launchd');args=parser.parse_args()
    os.umask(0o077);private_dir(LOCAL)
    for name in ('horizontal','vertical','recovery','launchd'):
        private_dir(LOCAL/name)
    for name in ('horizontal','vertical'):
        private_dir(LOCAL/name/'incoming');copy_new(ROOT/'config'/f'targets.{name}.example.json',LOCAL/name/'targets.json')
    copy_new(ROOT/'config/recovery.example.json',LOCAL/'recovery/config.json')
    copy_new(ROOT/'config/credentials.example.json',LOCAL/'recovery/credentials.json')
    if args.templates:
        node=shutil.which('node');python=sys.executable
        if not node: raise RuntimeError("Node.js 22+ is required")
        path=os.environ.get('PATH','/usr/bin:/bin')
        jobs=[
         ('horizontal',[python,str(ROOT/'streaming/horizontal/autopilot.py')],{},True,None),
         ('vertical',[python,str(ROOT/'streaming/vertical/autopilot.py')],{},True,None),
         ('recovery',[node,str(ROOT/'recovery/daemon.mjs')],{},True,None),
         ('watch',[node,str(ROOT/'watch/collect.mjs')],{},False,120)]
        for name,argv,extra,keep,interval in jobs:
            label='io.esme.streamwatch.'+name
            data={'Label':label,'ProgramArguments':argv,'WorkingDirectory':str(ROOT),'EnvironmentVariables':{'PATH':path,**extra},'RunAtLoad':True,'StandardOutPath':str(LOCAL/name)+'.stdout.log','StandardErrorPath':str(LOCAL/name)+'.stderr.log','ThrottleInterval':15}
            if keep: data['KeepAlive']=True
            if interval: data['StartInterval']=interval
            dest=LOCAL/'launchd'/f'{label}.plist'
            if not dest.exists() and not dest.is_symlink():
                with dest.open('xb') as f:os.fchmod(f.fileno(),0o600);plistlib.dump(data,f)
    print("Private configuration prepared in .local; no jobs installed or started.")
if __name__=='__main__':main()
