from collections import Counter
from pathlib import Path
import json
import re
import sys


def catalog(path):
    from pyiceberg.catalog.sql import SqlCatalog
    db = Path(path).resolve(strict=True)
    return SqlCatalog('lake', uri=f'sqlite:///{db}', warehouse=(db.parent/'warehouse').as_uri())


def select(rows):
    seen, batch = set(), []
    for r in sorted(rows, key=lambda r: (r['published'], int(r['vacancy_id'])), reverse=True):
        d = r['description']
        if d in seen:
            continue
        if not isinstance(d, str):
            raise ValueError('Пустое значение description (NULL)')
        seen.add(d)
        batch.append(dict(vacancy_id=int(r['vacancy_id']), name=r['name'], description=d))
        if len(batch) == 150:
            break
    if len({v['vacancy_id'] for v in batch}) != 150:
        raise ValueError('Недостаточно уникальных ID после отбора')
    return batch


def enrich(cat, silver):
    # Restore complete groups only. No arbitrary pairing of identical titles.
    import pyarrow as pa
    b = cat.load_table('hw.bronze')
    fields = [f.name for f in b.schema().fields]
    print('Bronze', fields)
    ident = next(k for k in ('vacancy_id','id') if k in fields)
    date = next(k for k in fields if 'publish' in k.lower() or k in ['date','created_at','publication_date'])
    keys = ['name','role','area','published']
    def key(r):
        return tuple(r[k] for k in keys)
    counts = Counter(map(key, silver))
    out = []
    cols = ('name','role','area',date,ident,'description')
    for chunk in b.scan(selected_fields=cols).to_arrow_batch_reader():
        for r in chunk.to_pylist():
            if (r['role'] or '').strip() != 'Программист, разработчик' or not re.search(r'\b(?:go|golang)\b',r['name'] or '',re.I):
                continue
            from datetime import datetime
            for fmt in ('%Y-%m-%d','%d.%m.%Y'):
                try:
                    r['published'] = datetime.strptime((r[date] or '').strip()[:10],fmt).date()
                    break
                except ValueError:
                    pass
            if 'published' in r and key(r) in counts:
                out.append(dict(zip(keys,key(r)), vacancy_id=int(r[ident]), description=r['description']))
    if Counter(map(key,out)) != counts:
        raise ValueError('Состав групп Silver и Bronze различается. Проверь дату и схему.')
    table = pa.Table.from_pylist(out)
    if cat.table_exists('hw.silver_stream'):
        prev = cat.load_table('hw.silver_stream').scan().to_arrow().to_pylist()
        if Counter(tuple(r[k] for k in table.column_names) for r in prev) != Counter(tuple(r[k] for k in table.column_names) for r in out):
            raise ValueError('Существующая silver_stream отличается от источника')
        return prev
    dest = cat.create_table('hw.silver_stream',schema=table.schema)
    dest.append(table)
    return dest.scan().to_arrow().to_pylist()


def prepare(path):
    cat = catalog(path)
    rows = cat.load_table('hw.silver').scan().to_arrow().to_pylist()
    print('Silver',len(rows),list(rows[0]))
    if 'published' not in rows[0]:
        from datetime import date
        for r in rows:
            r['published'] = date.fromisoformat(str(r['published_at'])[:10])
    if not {'vacancy_id','description'} <= rows[0].keys():
        rows = enrich(cat,rows)
        print('hw.silver_stream',len(rows))
    batch = select(rows)
    dates = {int(r['vacancy_id']):str(r['published']) for r in rows}
    import csv
    with open('selection.csv','w',newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['rank','vacancy_id','published','description_length'])
        for i,r in enumerate(batch,1):
            writer.writerow([i,r['vacancy_id'],dates[r['vacancy_id']],len(r['description'])])
    Path('batch.json').write_text(json.dumps(batch,ensure_ascii=False))
    print('Selected', len(batch),batch[0]['vacancy_id'],batch[-1]['vacancy_id'])


if __name__ == '__main__':
    prepare(sys.argv[1])
