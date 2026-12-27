#!/usr/bin/env python3
"""Loopback-only smoke test; generates a silent color pattern, never broadcasts."""
import json, os, shutil, socket, subprocess, sys, tempfile, time
from pathlib import Path
from urllib.request import urlopen
ROOT=Path(__file__).resolve().parents[1]
def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1',0));return s.getsockname()[1]
def get(p,route):
    with urlopen(f'http://127.0.0.1:{p}{route}',timeout=2) as r:return r.read()
def until(fn,timeout=55):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        try:
            result=fn()
            if result:return result
        except (OSError,ValueError):pass
        time.sleep(.4)
    raise AssertionError('loopback playout did not become ready')
def test(orient,root):
    runtime=root/orient;runtime.mkdir();inbox=runtime/'incoming';inbox.mkdir()
    (runtime/'targets.json').write_text('{"targets":[]}')
    fixture=inbox/'fixture.mp4'
    subprocess.run([shutil.which('ffmpeg') or 'ffmpeg','-hide_banner','-loglevel','error','-f','lavfi','-i','color=c=gray:s=320x240:r=30','-t','6','-c:v','libx264','-pix_fmt','yuv420p',str(fixture)],check=True,timeout=25)
    os.utime(fixture,(time.time()-10,time.time()-10))
    p=port();env={**os.environ,'STREAMWATCH_PLAYOUT_ROOT':str(runtime),'STREAMWATCH_MEDIA_DIR':str(inbox),'STREAMWATCH_PORT':str(p)}
    with (runtime/'test.log').open('wb') as log:
        child=subprocess.Popen([sys.executable,str(ROOT/'streaming'/orient/'autopilot.py')],env=env,stdout=log,stderr=log)
        try:
            def ready():
                s=json.loads(get(p,'/status'));return s if s['hls_ready'] and s['prepared_clips'] else None
            status=until(ready);assert status['publishers']=={},'unexpected publisher'
            playlist=get(p,'/live.m3u8').decode();assert '#EXTM3U' in playlist and '#EXTINF' in playlist
            seg=next(l for l in playlist.splitlines() if l and not l.startswith('#'))
            assert get(p,'/'+seg.lstrip('/')), 'empty segment'
            until(lambda:json.loads(get(p,'/status'))['segments_served']>status['segments_served'],12)
            print(f'PASS {orient}: normalized synthetic media, HLS segment delivered, sequence advances, no publisher',flush=True)
        finally:
            child.terminate()
            try:child.wait(timeout=12)
            except subprocess.TimeoutExpired:child.kill();child.wait()
if __name__=='__main__':
    with tempfile.TemporaryDirectory(prefix='esme-streamwatch-smoke-') as tmp:
        for orient in ('horizontal','vertical'):test(orient,Path(tmp))
