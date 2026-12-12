"""Run with python3 -m scalp_v011 --help."""
import argparse
import json
import os
from pathlib import Path
import signal
import threading

from .legacy import migrate
from .review import explain, replay, status
from .runner import run
from .storage import initialize


def main():
    parser = argparse.ArgumentParser(description='Scalp AI 0.1.1 • public data, SHADOW only')
    sub = parser.add_subparsers(dest='command',required=True)
    for name in ('init','migrate','status','replay','explain','run'):
        cmd = sub.add_parser(name)
        if name == 'migrate':
            cmd.add_argument('snapshot',type=Path,help='Standalone v0.1 backup, paused and flat')
        cmd.add_argument('path',type=Path)
        if name == 'explain':
            cmd.add_argument('signal',type=int)
        if name == 'status':
            cmd.add_argument('--after',type=int,default=0)
            cmd.add_argument('--limit',type=int,default=10)
        if name == 'run':
            cmd.add_argument('--web',action='store_true',help='Loopback dashboard, requires SCALP_PASSWORD')
            control = cmd.add_mutually_exclusive_group()
            control.add_argument('--start-shadow',action='store_true')
            control.add_argument('--pause',action='store_true',help='Only monitor existing shadows')
    args = parser.parse_args()
    if args.command == 'init':
        initialize(args.path)
    elif args.command == 'migrate':
        migrate(args.snapshot,args.path)
    elif args.command == 'explain':
        print(json.dumps(explain(args.path,args.signal),separators=(',',':')))
    elif args.command == 'status':
        print(json.dumps(status(args.path,args.after,args.limit),separators=(',',':')))
    elif args.command == 'replay':
        print(json.dumps(replay(args.path)))
    else:
        stop = threading.Event()
        for sig in (signal.SIGTERM,signal.SIGINT):
            signal.signal(sig,lambda *_:stop.set())
        web = None
        if args.web:
            web = dict(password=os.getenv('SCALP_PASSWORD'),origin=os.getenv('SCALP_ORIGIN'),
                       port=os.getenv('SCALP_PORT',os.getenv('PORT','8080')))
        run(args.path,stop,args.start_shadow,args.pause,web=web)


if __name__ == '__main__':
    main()
