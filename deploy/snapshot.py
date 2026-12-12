"""Local backups and offline restore to NEW paths only. No service operations."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
import time

from scalp_v011 import BASE_SHA256
from scalp_v011.legacy import digest_rows
from scalp_v011.storage import checked_series, connect, decode_event, file_sha, verify


def free_space(parent, variable):
    if shutil.disk_usage(parent).free < 4*1024**3 + (variable*5+3)//4:
        raise OSError('insufficient free space including 4 GiB reserve')


def publish(tmp, path):
    with open(tmp,'rb') as f:
        os.fsync(f.fileno())
    os.link(tmp,path)
    d=os.open(path.parent,os.O_DIRECTORY)
    try:
        os.fsync(d)
    finally:
        os.close(d)


def legacy_summary(db, old):
    state='state' if old else 'legacy_source'
    table='trades' if old else 'legacy'
    source=db.execute(f'SELECT cast(data AS BLOB) FROM {state}').fetchone()
    if not source:
        if old:
            raise ValueError('missing legacy state')
        return
    raw=source[0]
    account=json.loads(raw)
    sql=f'SELECT id,cohort,grp,cast(data AS BLOB) FROM {table} ORDER BY id'
    digest=digest_rows(raw,db.execute(sql))
    groups={}
    for i,cohort,grp,data in db.execute(sql):
        row=json.loads(data)
        key=json.dumps([cohort,grp],separators=(',',':'))
        g=groups.setdefault(key,dict(n=0,first=i,last=i,r=0.,pnl=0.,gaps=0))
        g.update(n=g['n']+1,last=i,r=g['r']+row['r'],pnl=g['pnl']+row['pnl'],
                 gaps=g['gaps']+int(bool(row.get('gap'))))
    n=sum(v['n'] for v in groups.values())
    if not old and (digest,n)!=tuple(db.execute('SELECT digest,total FROM legacy_source').fetchone()):
        raise ValueError('legacy digest mismatch')
    return dict(count=n,digest=digest,state_sha256=hashlib.sha256(raw).hexdigest(),
                groups=groups,balance=account['balance'],paused=account['running'] is False,
                flat=account['shadow']=={} and account['positions']=={})


def inspect(path):
    # Only for a standalone file inside our private staging directory.
    with closing(connect(path,immutable=True)) as db:
        verify(db)
        schema=db.execute('PRAGMA user_version').fetchone()[0]
        if schema==0:
            return dict(version='v0.1',base_reference=BASE_SHA256,legacy=legacy_summary(db,True))
        series=checked_series(db)
        applied=db.execute('SELECT applied FROM runtime').fetchone()[0]
        last=0
        for row in db.execute('SELECT * FROM events ORDER BY seq'):
            last+=1
            if row['seq']!=last:
                raise ValueError('journal gap')
            decode_event(row)
        if last-applied not in (0,1):
            raise ValueError('checkpoint conflict')
        return dict(version='v0.1.1',schema=schema,series=series['id'],manifest=series['digest'],
                    accepted=last,applied=applied,legacy=legacy_summary(db,False))


def manifest_path(archive):
    return Path(str(archive)+'.json')


def backup(source,archive):
    source,archive=Path(source).resolve(strict=True),Path(archive)
    manifest=manifest_path(archive)
    if archive.exists() or manifest.exists():
        raise FileExistsError(archive)
    with tempfile.TemporaryDirectory(dir=archive.parent) as tmp:
        raw,packed,summary=[Path(tmp)/name for name in ('db','gz','meta')]
        raw.touch(mode=0o600)
        deadline=time.monotonic()+900
        def progress(status,remaining,total):
            if time.monotonic()>deadline:
                raise TimeoutError('backup exceeded 15 minutes')
        with closing(connect(source)) as src, closing(connect(raw,writable=True)) as dst:
            size=src.execute('PRAGMA page_size').fetchone()[0]*src.execute('PRAGMA page_count').fetchone()[0]
            free_space(archive.parent,2*size+64*2**20)
            # Pin the last committed prefix, including a possible pending event.
            src.execute('BEGIN')
            src.execute('SELECT count(*) FROM sqlite_master').fetchone()
            src.backup(dst,pages=256,progress=progress,sleep=.1)
        meta=inspect(raw)
        packed.touch(mode=0o600)
        with raw.open('rb') as inp,gzip.open(packed,'wb',compresslevel=5) as out:
            shutil.copyfileobj(inp,out,256*1024)
        sha=file_sha(raw)
        with gzip.open(packed,'rb') as f:
            if hashlib.file_digest(f,'sha256').hexdigest()!=sha:
                raise ValueError('compression mismatch')
        doc=dict(at=datetime.now(timezone.utc).isoformat(),db_sha256=sha,bytes=raw.stat().st_size,
                 gzip_sha256=file_sha(packed),metadata=meta)
        summary.touch(mode=0o600)
        summary.write_text(json.dumps(doc,sort_keys=True,allow_nan=False)+'\n')
        publish(packed,archive)
        publish(summary,manifest)
        return doc


def restore(archive,dest,rollback=False,*,park=False):
    archive,dest=Path(archive),Path(dest)
    doc=json.loads(manifest_path(archive).read_text())
    if file_sha(archive)!=doc['gzip_sha256']:
        raise ValueError('archive hash mismatch')
    free_space(dest.parent,doc['bytes'])
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        raw=Path(tmp)/'new.sqlite'
        raw.touch(mode=0o600)
        with gzip.open(archive,'rb') as f,raw.open('wb') as out:
            while chunk:=f.read(256*1024):
                if out.tell()+len(chunk)>doc['bytes']:
                    raise ValueError('size mismatch')
                out.write(chunk)
        if raw.stat().st_size!=doc['bytes'] or file_sha(raw)!=doc['db_sha256']:
            raise ValueError('restore hash mismatch')
        meta=inspect(raw)
        if meta!=doc['metadata']:
            raise ValueError('manifest mismatch')
        if rollback and (meta['version']!='v0.1' or not meta['legacy']['paused']
                         or not meta['legacy']['flat']):
            raise ValueError('rollback requires paused flat v0.1')
        if park:
            if meta['version']!='v0.1.1' or rollback:
                raise ValueError('park requires v0.1.1')
            # Only the verified staging copy is modified. Recover the exact
            # pending event before recording the new boot and pause.
            from scalp_v011.market import Clock
            from scalp_v011.runner import Session
            with closing(Session(raw,Clock())) as session:
                session.send('pause')
            with closing(connect(raw,writable=True)) as db:
                if db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]:
                    raise RuntimeError('busy checkpoint')
                if db.execute('SELECT running FROM runtime').fetchone()[0]:
                    raise RuntimeError('not paused')
            doc['paused_copy']=dict(metadata=inspect(raw),sha256=file_sha(raw))
        if any(os.path.lexists(str(dest)+s) for s in ('','-wal','-shm','-journal','.incidents.jsonl')):
            raise FileExistsError(dest)
        publish(raw,dest)
        return doc


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=['backup','restore','park','rollback'])
    parser.add_argument('source',type=Path)
    parser.add_argument('destination',type=Path)
    args=parser.parse_args()
    doc=(backup(args.source,args.destination) if args.action=='backup' else
         restore(args.source,args.destination,rollback=args.action=='rollback',park=args.action=='park'))
    print(json.dumps(doc,sort_keys=True))


if __name__=='__main__':
    main()
