import json
import unittest
import threading
from urllib.request import urlopen
from http.server import HTTPServer
from backend import Handler, classify
from data import select


class Tests(unittest.TestCase):
    def test_order(self):
        rows = [dict(published=1,vacancy_id=str(i),name='Go',description=str(i)) for i in range(160)]
        rows.extend([dict(rows[0],published=2,description='159'),dict(rows[2],vacancy_id='200',description=' 159')])
        result = select(rows)
        self.assertEqual([r['vacancy_id'] for r in result],[0,200]+list(range(158,10,-1)))

    def test_rules(self):
        for title,body,g,f in [('Go','', 'unknown','не указано'),('Джуниор Go','senior, из дома','junior','удалённо'),
                               ('Team Lead','гибридный график, офис','lead','гибрид'),
                               ('Middle','в офисе','middle','офис'),('Старший','без удалёнки','senior','не указано')]:
            r = classify(dict(name=title,description=body))
            self.assertEqual((r['grade'],r['work_format']),(g,f))

    def test_http(self):
        with HTTPServer(('127.0.0.1',0),Handler) as server:
            t = threading.Thread(target=server.handle_request,daemon=True)
            t.start()
            with urlopen(f'http://127.0.0.1:{server.server_port}/',b'{"name":"Senior Go","description":"remote"}',timeout=5) as r:
                self.assertEqual(json.load(r)['work_format'],'удалённо')
            t.join()


    def test_chunks(self):
        from inference import chunks
        for size in [15,1999,2001,4030,10241]:
            parts = chunks('я'*size)
            self.assertEqual(''.join(parts),'я'*size)
            self.assertGreaterEqual(len(parts),2)
            self.assertLessEqual(max(map(len,parts)),2000)

    def test_experiment(self):
        from unittest.mock import patch
        from tempfile import TemporaryDirectory
        from pathlib import Path
        import csv
        import os
        import inference
        rows = [dict(vacancy_id=i,name='Go',description='x'*i+'remote') for i in range(30)]
        cwd = Path.cwd()
        with TemporaryDirectory() as tmp, patch.dict(os.environ), patch.object(inference,'ask',return_value='офис'):
            try:
                os.chdir(tmp)
                Path('logs').mkdir()
                inference.benchmark(rows)
                with open('logs/long20.csv') as f:
                    self.assertEqual([int(r['vacancy_id']) for r in csv.DictReader(f)],list(range(29,9,-1)))
                self.assertEqual(os.environ['SPLIT'],'0')
            finally:
                os.chdir(cwd)

    def test_merge(self):
        import inference
        from unittest.mock import patch
        with patch.object(inference,'ask',side_effect=['офис','удалённо','гибрид']):
            self.assertEqual(inference.work(dict(name='Go',description='a'*5000),True),'гибрид')


if __name__=='__main__':
    unittest.main()
