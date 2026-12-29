import csv
import os
from inference import benchmark
import json
import subprocess as sp
import sys
import time
from pathlib import Path
from data import catalog

db = str(Path(sys.argv[1]).resolve(strict=True))
logs = Path('logs')
python = sys.executable
children = []


def cli(tool,*args):
    return sp.check_output(['docker','compose','exec','-T','kafka','/opt/kafka/bin/kafka-'+tool+'.sh',
                            '--bootstrap-server','localhost:19092',*args],text=True,timeout=45)


def start(mode, test=False):
    args = ['backend.py'] if mode=='backend' else ['pipeline.py',mode,db]
    with (logs/(mode+'.log')).open('a') as f:
        p = sp.Popen([python,'-u',*args],stdout=f,stderr=sp.STDOUT,
                     env={**os.environ,**({'TEST_STOP':'1'} if test else {})})
    children.append(p)
    return p


def events(mode):
    return [line.split() for line in (logs/(mode+'.log')).read_text().splitlines()
            if ' committed ' in line and len(line.split())==5]


def snapshot(label):
    raw = cli('consumer-groups','--describe','--group','go-decision')
    with (logs/'lag.log').open('a') as f:
        print(time.time(),label,raw,file=f)
    row = next(l.split() for l in raw.splitlines() if 'vacancies' in l and l.split()[0]=='go-decision')
    if row[3]=='-':
        print('Ожидаю первый commit')
        return None
    offset,end,lag = map(int,row[3:6])
    saved = len(catalog(db).load_table('hw.answers').scan(selected_fields=('vacancy_id',)).to_arrow())
    point = [round(time.time()-begin,2),label,offset,end,lag,saved,150-saved]
    print(*point,flush=True)
    with (logs/'metrics.csv').open('a') as f:
        csv.writer(f).writerow(point)
    return offset,lag


def check():
    expected = {v['vacancy_id'] for v in json.loads(Path('batch.json').read_text())}
    rows = catalog(db).load_table('hw.answers').scan().to_arrow().to_pylist()
    ids = {r['vacancy_id'] for r in rows}
    audit = dict(count=len(rows),duplicates=len(rows)-len(ids),missing=sorted(expected-ids),extra=sorted(ids-expected))
    (logs/'check.json').write_text(json.dumps(audit,indent=2))
    if ids!=expected or len(rows)!=150:
        raise ValueError(audit)
    with open('answers.csv','w',encoding='utf-8',newline='') as f:
        writer = csv.DictWriter(f,fieldnames=['vacancy_id','grade','work_format','model','answered_at'])
        writer.writeheader()
        writer.writerows(sorted(rows,key=lambda r:r['answered_at']))


def experiment():
    global begin
    import socket
    if logs.exists() or Path('answers.csv').exists() or catalog(db).table_exists('hw.answers'):
        sys.exit('Нужен чистый запуск. Существующие результаты сохранены. См. README.')
    engine = sys.argv[2] if len(sys.argv)>2 else 'ollama'
    if engine not in ('ollama','regex'):
        sys.exit('Выбери ollama или regex')
    os.environ['ENGINE'] = engine
    os.environ.pop('TEST_STOP',None)
    if engine=='regex':
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',18765))
    logs.mkdir()
    with open(logs/'prepare.log','w') as f:
        sp.run([python,'-u','data.py',db],stdout=f,check=True)
    batch = json.loads(Path('batch.json').read_text())
    if engine=='ollama':
        method = benchmark(batch)
    else:
        method = ('Для снижения нагрузки на память выбран отдельный HTTP-сервис Regex. '
                  'Он учитывает регистр, русские основы слов и синонимы. Грейд в названии имеет приоритет. '
                  'При отсутствии признаков грейд равен unknown. Упоминание офиса в описании бонусов может вызвать ошибку. '
                  'Искусственная задержка составляет 1,5 с на вакансию. По условиям ДЗ эксперимент на 20 текстах пропущен.')
    (logs/'method.md').write_text(method)
    sp.run(['docker','compose','up','-d'],check=True)
    for _ in range(30):
        try:
            topics = cli('topics','--list').splitlines()
            break
        except sp.CalledProcessError:
            time.sleep(2)
    else:
        raise RuntimeError('Kafka unavailable')
    for topic in ['vacancies','answers']:
        if topic in topics:
            raise RuntimeError('Topic exists: '+topic)
        print(cli('topics','--create','--topic',topic,'--partitions','1','--replication-factor','1'))
    (logs/'topics.log').write_text(cli('topics','--describe'))
    back = start('backend') if engine=='regex' else None
    sink = start('sink')
    if start('producer').wait(timeout=180):
        raise RuntimeError('producer.log')
    begin = time.time()
    model = start('decision',True)
    (logs/'metrics.csv').write_text('elapsed_s,stage,offset,end,lag,iceberg,pending\n')
    next_sample = begin+20
    restarted = False
    while time.time()-begin<43200:
        if model.poll()!=None or (back and back.poll()!=None) or sink.poll() not in (None,0):
            raise RuntimeError('Сервис остановился, см. logs')
        done = events('decision')
        if len(done)==75 and not restarted:
            model.kill()
            model.wait()
            stop = time.time()
            if snapshot('stop')!=(75,75):
                raise RuntimeError('Unexpected offset')
            time.sleep(max(0,120-(time.time()-stop)))
            if snapshot('paused')!=(75,75):
                raise RuntimeError('Offset changed')
            resume = time.time()
            model = start('decision')
            restarted = True
            next_sample = resume+20
            continue
        if len(done)==150 and sink.poll()==0:
            finish = float(done[-1][-1])
            if snapshot('finish')!=(150,0):
                raise RuntimeError('Nonzero lag')
            break
        if done and time.time()>=next_sample:
            snapshot('active')
            next_sample = time.time()+20
        time.sleep(.25)
    else:
        raise TimeoutError()
    check()
    if not restarted or [int(e[2]) for e in done]!=list(range(1,151)):
        raise RuntimeError('Restart test failed')
    if [int(e[3]) for e in done]!=[v['vacancy_id'] for v in batch]:
        raise RuntimeError('Порядок ID нарушен')
    with open(logs/'restart.json','w') as f:
        json.dump(dict(kill_epoch=stop,restart_epoch=resume,previous_id=done[74][3],
                       next_id=done[75][3],first_offset_after_restart=int(done[75][2])-1),f,indent=2)
    with open(logs/'speed.csv','w',newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['start_s','end_s','confirmed','per_minute'])
        for left in range(0,int(finish-begin)+1,60):
            right = min(left+60,finish-begin)
            if right>left:
                count = sum(left<float(e[-1])-begin<=right for e in done)
                writer.writerow([left,round(right,3),count,round(count*60/(right-left),2)])
    pause = resume-stop
    total = finish-begin
    points = list(csv.reader(open(logs/'metrics.csv')))[1:]
    chart = '\n'.join('| '+' | '.join(row)+' |' for row in points)
    source = 'hw.silver_stream' if 'hw.silver_stream' in (logs/'prepare.log').read_text() else 'hw.silver'
    Path('report.md').write_text(f"""# ДЗ № 7. Потоковая обработка больших данных

Короткевич Анастасия Владимировна, J3312. Вариант 7 — разработчики на Go.

## Данные и конвейер

В ДЗ № 6 Spark рассчитывал агрегаты по всему набору. В этом эксперименте конечная выборка имитирует поток, и каждый ответ можно записать до завершения обработки остальных вакансий (лекция 7, слайд 5). Источник — lake.{source}.
{'Для восстановления ID и описаний из Bronze сверены размеры всех групп Silver по названию, роли, региону и дате. Обогащённая проекция записана отдельно.' if source.endswith('stream') else ''}
Сортировка по убыванию даты публикации и числового ID выполнена до удаления точных повторов описаний. В поток вошли первые 150 записей.

Producer отправляет по одной вакансии в vacancies. В каждом топике одна партиция. Группа go-decision вызывает локальный HTTP-сервис и подтверждает offset после доставки результата в answers. Группа go-sink подтверждает чтение после записи в Iceberg. Каталог SQLite общий с ДЗ № 6.

## Выбор метода

{method}

## Время событий и устройство Kafka

По лекции 7 (слайды 7–8) различаю дату публикации из Silver (selection.csv), время добавления сообщения брокером (LogAppendTime, миллисекунды Unix) и время обработки. В строках timing журнала decision.log после ID записаны время отправки, метка брокера и время получения результата. Для исторических вакансий интервал с даты публикации не характеризует скорость сервиса.

Брокер отделяет отправителя от получателей. Ключ сообщения — vacancy_id. Порядок гарантирован внутри партиции, offset отсчитывается с нуля. Одна партиция позволяет проверить порядок всех 150 вакансий, но ограничивает параллелизм группы (слайды 10–13). Потребитель сохраняет позицию следующего чтения. Тест охватывает сбой процесса, отказ единственного брокера не проверялся.

## Скорость и отставание

За {total:.2f} с от запуска Decision до последнего подтверждения обработано 150 вакансий. Скорость с остановкой составила {9000/total:.2f} вакансий/мин, без времени остановки — {9000/(total-pause):.2f}. Вторая оценка включает запуск процессов и подключение к группе.

| Секунды | Этап | Offset | Конец | Lag | В Iceberg | Осталось записать |
|---:|---|---:|---:|---:|---:|---:|
{chart}

В logs/speed.csv приведены непересекающиеся минутные окна по времени подтверждения. Для последнего неполного окна скорость пересчитана на минуту. Lag равен разности конца партиции и подтверждённого offset группы go-decision. Последний столбец равен 150 минус число строк в Iceberg. Запись в таблицу происходит отдельно, замеры последовательны.

## Остановка и проверка

После 75 подтверждений процесс принудительно завершён сигналом SIGKILL. За {pause:.2f} с остановки offset остался 75. После перезапуска та же группа обработала сообщение с offset 75 (ID {done[75][3]}). Подтверждённые позиции прошли от 1 до 150 без повторов. При сбое между отправкой ответа и фиксацией позиции возможна повторная доставка. Один приёмник проверяет ID перед добавлением, включая ранее сохранённые строки.

В lake.hw.answers 150 строк, 150 уникальных ID. Множества ID источника и результата совпали. Выгрузка answers.csv получена чтением таблицы. Подробности в logs/check.json, logs/decision.log и logs/lag.log.

## Источники

ИТМО, «Инженерия данных». Лекция 7 «Потоковая обработка больших данных», слайды 5, 7–8, 10–13. Задание № 7, этапы 1–5. ДЗ № 6 — https://github.com/patrikkstar/iceberg-go.
""")
    print('OK: report.md, answers.csv, logs/')


try:
    experiment()
finally:
    for p in children:
        if p.poll() is None:
            p.terminate()
    for p in children:
        p.wait()
