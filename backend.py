import json
import re
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

grades = {
    'lead': r'lead|team[ -]?lead|лид(?:а|ом|у)?|тимлид\w*|ведущ\w*|руководител\w*',
    'senior': r'senior|sr|сеньор\w*|синьор\w*|старш\w*',
    'middle': r'middle|mid|мидд?л\w*',
    'junior': r'junior|jr|джун\w*|младш\w*|стажер\w*|intern',
}
formats = {
    'гибрид': r'гибрид\w*|hybrid|комбинированн\w* формат',
    'удалённо': r'удален\w*|удал[е]?нк\w*|remote\w*|дистанционн\w*|из дома',
    'офис': r'офис\w*|office|on[ -]?site|очно',
}


def match(text, rules, default):
    text = re.sub(r'<[^>]+>', ' ', text.lower().replace('ё', 'е'))
    text = re.sub(r'\b(?:без|нет|не) (?:удален\w*|гибрид\w*|офис\w*)\b', '', text)
    return next((k for k, v in rules.items() if re.search(r'\b(?:'+v+r')\b', text)), default)


def classify(v):
    title, body = v['name'], v['description']
    return dict(grade=match(title, grades, None) or match(body, grades, 'unknown'),
                work_format=match(title+' '+body, formats, 'не указано'), model='regex-go-v1')


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        v = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        time.sleep(1.5)
        data = json.dumps(classify(v)).encode()
        self.send_response(200)
        self.end_headers()
        self.wfile.write(data)


if __name__ == '__main__':
    HTTPServer(('127.0.0.1', 18765), Handler).serve_forever()
