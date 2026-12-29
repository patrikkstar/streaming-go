
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from inference import classify

import pyarrow as pa
from confluent_kafka import Producer, Consumer, TopicPartition
from jsonschema import Draft202012Validator, FormatChecker
from data import catalog

server = {'bootstrap.servers':'localhost:19092'}
schemas = {t: Draft202012Validator(json.loads(Path(t+'.schema.json').read_text()),
                                   format_checker=FormatChecker()) for t in ('vacancies','answers')}
arrow = pa.schema([('vacancy_id',pa.int64())]+[(k,pa.string()) for k in
                  ('grade','work_format','model','answered_at')])


def now():
    return datetime.now(timezone.utc).isoformat()


def send(p, topic, row):
    schemas[topic].validate(row)
    errors = []
    p.produce(topic, key=str(row['vacancy_id']), value=json.dumps(row,ensure_ascii=False).encode(),
              on_delivery=lambda err,msg: errors.append(err))
    if p.flush(30) or errors != [None]:
        raise RuntimeError(errors)


def run(mode, db):
    batch = json.loads(Path('batch.json').read_text())
    if mode in ('producer','decision'):
        p = Producer(dict(server, **{'enable.idempotence':True}))
    if mode == 'producer':
        for r in batch:
            send(p,'vacancies',dict(r,sent_at=now()))
            print(now(),'sent',r['vacancy_id'])
        return
    decision = mode == 'decision'
    topic = 'vacancies' if decision else 'answers'
    if not decision:
        cat = catalog(db)
        table = cat.create_table_if_not_exists('hw.answers',schema=arrow)
        existing = table.scan().to_arrow().to_pylist()
        known = {r['vacancy_id'] for r in existing}
        if len(existing)!=len(known) or not known <= {r['vacancy_id'] for r in batch}:
            raise ValueError('Проверь существующую таблицу hw.answers')
    c = Consumer({**server,'group.id':'go-'+mode,'enable.auto.commit':False,
                  'auto.offset.reset':'earliest','session.timeout.ms':10000,'max.poll.interval.ms':3600000})
    c.subscribe([topic])
    try:
        while True:
            m = c.poll(1)
            if m is None:
                continue
            if m.error():
                raise RuntimeError(m.error())
            r = json.loads(m.value())
            schemas[topic].validate(r)
            vid = r['vacancy_id']
            if decision:
                result = classify(r)
                print('timing',vid,r['sent_at'],m.timestamp()[1],now(),flush=True)
                send(p,'answers',dict(result,vacancy_id=vid,answered_at=now()))
            elif vid not in known:
                table.append(pa.Table.from_pylist([r],schema=arrow))
                known.add(vid)
            else:
                print(now(),'duplicate skipped',vid)
            parts = c.commit(message=m,asynchronous=False)
            if any(t.error for t in parts):
                raise RuntimeError(parts)
            n = m.offset()+1
            print(now(), 'committed',n,vid,time.time(),flush=True)
            if decision and n==75 and os.getenv('TEST_STOP'):
                os.kill(os.getpid(),signal.SIGSTOP)
            if not decision and len(known)==len(batch):
                return
    finally:
        c.close()


if __name__=='__main__':
    run(*sys.argv[1:])
