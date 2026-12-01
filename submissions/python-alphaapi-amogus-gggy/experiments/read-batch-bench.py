import asyncio
import itertools
import sqlite3
import statistics
import sys
import time
from pathlib import Path
import tempfile

import _btree
import rsloop
from server import ReadBatcher, Response

def percentile(values, p):
    s=sorted(values)
    return s[int((len(s)-1)*p)]

async def sample(con, delay, rate, count):
    loop=asyncio.get_running_loop()
    class Batch(ReadBatcher):
        DELAY=delay
        def flush(self):
            sizes.append(len(self.pending))
            super().flush()
    sizes=[]
    batch=Batch(con,loop)
    waits=[]
    finished=loop.create_future()
    keys=itertools.cycle([0,256,0,254,0,252,0,250])
    def done(fut, deadline):
        assert fut.result().status_code==200
        waits.append((time.monotonic()-deadline)*1000)
        if len(waits)==count: finished.set_result(True)
    def admit(key,deadline):
        if delay is None:
            resp=Response(_btree.read(con,key), 200, None, "application/json")
            assert resp.status_code==200
            waits.append((time.monotonic()-deadline)*1000)
            if len(waits)==count: finished.set_result(True)
        else:
            fut=batch.submit(key)
            fut.add_done_callback(lambda f: done(f,deadline))
    # Schedule waves of 1 millisecond of arrivals at a known offered rate.
    start=time.monotonic()+.2
    for i in range(count):
        deadline=start+(i//(rate//1000))/1000
        loop.call_later(max(0,deadline-time.monotonic()),admit,next(keys),deadline)
    await finished
    return percentile(waits,.95), statistics.mean(sizes) if sizes else 1

async def main():
    with tempfile.TemporaryDirectory() as tmp:
        name=tmp+'/feed.db'
        db=sqlite3.connect(name)
        db.executescript(Path('work/challenge/schema.sql').read_text())
        db.execute("INSERT INTO users (username) VALUES ('alice')")
        db.executemany("INSERT INTO posts (id,user_id,body) VALUES (?,1,?)",[(i,'Some text '*14) for i in range(1,257)])
        db.executemany("INSERT INTO likes (user_id,post_id) VALUES (1,?)",[(i,) for i in range(1,257)])
        db.commit()
        db.execute("PRAGMA journal_mode=WAL")
        db.close()
        con=_btree.open(name)
        for rate in [16000]:
            for delay in [.050,.002,.002,.050]:
                print(rate,delay,*await sample(con,delay,rate,rate),flush=True)

rsloop.install()
asyncio.run(main())
