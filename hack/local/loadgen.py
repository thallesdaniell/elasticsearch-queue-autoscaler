"""Lab-only Elasticsearch workload shaped like contact-engine traffic.

contacts: bulk scripted upserts, _id=contact, routing=tenant_id, retry_on_conflict.
percolates: percolator queries per tenant, searched with routing=tenant_id.
Tenants follow a Zipf distribution so a few tenants concentrate most data,
which produces uneven shards as custom routing does in production.

Modes: seed | load | api METHOD PATH [JSON]. Uses the ECK elastic user and must
only run inside the disposable local lab.
"""
import base64
import bisect
import json
import os
import random
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request

ES = os.environ.get('ES_URL', 'https://search-es-http:9200')
TENANTS = int(os.environ.get('TENANTS', '2000'))
ZIPF_S = float(os.environ.get('ZIPF_S', '1.1'))
SEED_DOCS = int(os.environ.get('SEED_DOCS', '200000'))
FILLER_BYTES = int(os.environ.get('FILLER_BYTES', '2000'))
QUERIES = int(os.environ.get('QUERIES', '20000'))
CONTACT_SHARDS = int(os.environ.get('CONTACT_SHARDS', '6'))
PERCOLATE_SHARDS = int(os.environ.get('PERCOLATE_SHARDS', '3'))
WRITERS = int(os.environ.get('WRITERS', '2'))
PERCOLATORS = int(os.environ.get('PERCOLATORS', '2'))
BULK = int(os.environ.get('BULK', '200'))
REPORT_SECONDS = int(os.environ.get('REPORT_SECONDS', '10'))
TAGS = ['lead', 'mql', 'sql', 'customer', 'webinar', 'ebook', 'trial', 'churn-risk']
STAGES = ['subscriber', 'lead', 'qualified', 'opportunity', 'customer']
SCRIPT = ('ctx._source.lead_score = params.lead_score; ctx._source.lifecycle = params.lifecycle; '
          'ctx._source.last_event = params.last_event; '
          'if (ctx._source.tags == null) { ctx._source.tags = []; } '
          'if (!ctx._source.tags.contains(params.tag)) { ctx._source.tags.add(params.tag); }')


def cumulative(n=TENANTS, s=ZIPF_S):
    total, out = 0.0, []
    for rank in range(1, n + 1):
        total += 1 / rank ** s
        out.append(total)
    return out


CUM = cumulative()


def tenant_of(contact):
    """Deterministic tenant for a contact number, Zipf-distributed."""
    u = random.Random(contact).random() * CUM[-1]
    return 1 + bisect.bisect_left(CUM, u)


def contact_doc(contact, rng):
    tenant = tenant_of(contact)
    return tenant, {
        'tenant_id': str(tenant), 'contact_uuid': f'c{contact}', 'email': f'c{contact}@t{tenant}.lab',
        'lead_score': rng.randint(0, 100), 'lifecycle': rng.choice(STAGES),
        'tags': rng.sample(TAGS, rng.randint(1, 3)), 'last_event': 'seed',
        'created_at': int(time.time() * 1000), 'filler': filler(rng)}


def filler(rng):
    # Random text so stored fields do not compress away; shard size must be real.
    return base64.b64encode(rng.randbytes(FILLER_BYTES * 3 // 4)).decode()


def stored_query(q, rng):
    tenant = tenant_of(rng.randrange(SEED_DOCS))
    clause = rng.choice([
        {'range': {'lead_score': {'gte': rng.randint(10, 90)}}},
        {'term': {'tags': rng.choice(TAGS)}},
        {'term': {'lifecycle': rng.choice(STAGES)}},
    ])
    return tenant, {'tenant_id': str(tenant),
                    'query': {'bool': {'filter': [{'term': {'tenant_id': str(tenant)}}, clause]}}}


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(p / 100 * (len(ordered) - 1))))]


class Client:
    def __init__(self):
        password = open('/auth/elastic').read().strip()
        self.auth = 'Basic ' + base64.b64encode(f'elastic:{password}'.encode()).decode()
        self.ctx = ssl.create_default_context(cafile='/ca/tls.crt')

    def call(self, method, path, body=None, ndjson=False, timeout=120):
        data = None
        headers = {'Authorization': self.auth}
        if body is not None:
            data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
            headers['Content-Type'] = 'application/x-ndjson' if ndjson else 'application/json'
        req = urllib.request.Request(ES + path, method=method, data=data, headers=headers)
        try:
            with urllib.request.urlopen(req, context=self.ctx, timeout=timeout) as res:
                raw = res.read()
                return res.status, json.loads(raw) if raw.strip().startswith((b'{', b'[')) else raw.decode()
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except ValueError:
                return e.code, raw.decode(errors='replace')


def create_indices(c):
    common = {'tenant_id': {'type': 'keyword'}, 'contact_uuid': {'type': 'keyword'}, 'email': {'type': 'keyword'},
              'lead_score': {'type': 'integer'}, 'lifecycle': {'type': 'keyword'}, 'tags': {'type': 'keyword'},
              'last_event': {'type': 'keyword'}, 'created_at': {'type': 'date'}}
    contacts = {'settings': {'number_of_shards': CONTACT_SHARDS, 'number_of_replicas': 1, 'refresh_interval': '30s'},
                'mappings': {'_routing': {'required': True}, 'properties': {
                    **common, 'filler': {'type': 'text', 'index': False}}}}
    percolates = {'settings': {'number_of_shards': PERCOLATE_SHARDS, 'number_of_replicas': 1},
                  'mappings': {'_routing': {'required': True}, 'properties': {
                      **common, 'query': {'type': 'percolator'}}}}
    for name, body in (('contacts', contacts), ('percolates', percolates)):
        status, out = c.call('PUT', f'/{name}', body)
        if status != 200 and 'resource_already_exists_exception' not in json.dumps(out):
            raise RuntimeError(f'create {name}: {status} {out}')


def bulk(c, lines):
    status, out = c.call('POST', '/_bulk', '\n'.join(lines) + '\n', ndjson=True)
    if status != 200 or out.get('errors'):
        raise RuntimeError(f'bulk failed: {status} {json.dumps(out)[:500]}')


def seed(c):
    create_indices(c)
    rng, lines, started = random.Random(42), [], time.monotonic()
    for n in range(SEED_DOCS):
        tenant, doc = contact_doc(n, rng)
        lines += [json.dumps({'index': {'_index': 'contacts', '_id': doc['contact_uuid'], 'routing': str(tenant)}}),
                  json.dumps(doc)]
        if len(lines) >= 4000:
            bulk(c, lines)
            lines = []
    for q in range(QUERIES):
        tenant, doc = stored_query(q, rng)
        lines += [json.dumps({'index': {'_index': 'percolates', '_id': f'q{q}', 'routing': str(tenant)}}),
                  json.dumps(doc)]
        if len(lines) >= 4000:
            bulk(c, lines)
            lines = []
    if lines:
        bulk(c, lines)
    c.call('POST', '/contacts,percolates/_refresh')
    print(json.dumps({'seeded_docs': SEED_DOCS, 'queries': QUERIES,
                      'seconds': round(time.monotonic() - started, 1)}), flush=True)


class Stats:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        self.data = {}

    def record(self, op, ms, status):
        with self.lock:
            d = self.data.setdefault(op, {'lat': [], 'err': 0, 'rej': 0})
            d['lat'].append(ms)
            if status == 429:
                d['rej'] += 1
            elif status >= 300:
                d['err'] += 1

    def flush(self):
        with self.lock:
            data, self.data = self.data, {}
        now = int(time.time())
        for op, d in sorted(data.items()):
            print(json.dumps({'ts': now, 'op': op, 'n': len(d['lat']), 'err': d['err'], 'rej': d['rej'],
                              'p50': percentile(d['lat'], 50), 'p99': percentile(d['lat'], 99),
                              'max': max(d['lat']) if d['lat'] else None}), flush=True)


def writer(c, stats, seed_value):
    rng = random.Random(seed_value)
    while True:
        lines = []
        for _ in range(BULK):
            n = rng.randrange(SEED_DOCS)
            tenant = tenant_of(n)
            params = {'lead_score': rng.randint(0, 100), 'lifecycle': rng.choice(STAGES),
                      'last_event': rng.choice(['email_open', 'conversion', 'page_view']), 'tag': rng.choice(TAGS)}
            lines += [json.dumps({'update': {'_index': 'contacts', '_id': f'c{n}', 'routing': str(tenant),
                                             'retry_on_conflict': 3}}),
                      json.dumps({'script': {'lang': 'painless', 'source': SCRIPT, 'params': params}})]
        started = time.monotonic()
        try:
            status, out = c.call('POST', '/_bulk', '\n'.join(lines) + '\n', ndjson=True, timeout=60)
            if status == 200 and out.get('errors'):
                items = [i['update'].get('status', 500) for i in out['items'] if i['update'].get('error')]
                status = 429 if 429 in items else 500
        except Exception:
            status = 599
        stats.record('bulk', (time.monotonic() - started) * 1000, status)


def percolator(c, stats, seed_value):
    rng = random.Random(seed_value)
    while True:
        n = rng.randrange(SEED_DOCS)
        tenant, doc = contact_doc(n, rng)
        doc.pop('filler')
        body = {'size': 0, 'track_total_hits': True, 'query': {'bool': {'filter': [
            {'term': {'tenant_id': str(tenant)}}, {'percolate': {'field': 'query', 'document': doc}}]}}}
        started = time.monotonic()
        try:
            status, _ = c.call('POST', f'/percolates/_search?routing={tenant}', body, timeout=30)
        except Exception:
            status = 599
        stats.record('percolate', (time.monotonic() - started) * 1000, status)


def load(c):
    stats = Stats()
    for i in range(WRITERS):
        threading.Thread(target=writer, args=(c, stats, 1000 + i), daemon=True).start()
    for i in range(PERCOLATORS):
        threading.Thread(target=percolator, args=(c, stats, 2000 + i), daemon=True).start()
    while True:
        time.sleep(REPORT_SECONDS)
        stats.flush()


def main(argv):
    mode = argv[1] if len(argv) > 1 else 'load'
    c = Client()
    if mode == 'seed':
        seed(c)
    elif mode == 'load':
        load(c)
    elif mode == 'api':
        body = argv[4] if len(argv) > 4 and argv[4] else None
        status, out = c.call(argv[2], argv[3], json.loads(body) if body else None)
        print(json.dumps({'status': status, 'body': out}))
    elif mode == 'idle':
        while True:
            time.sleep(3600)
    else:
        raise SystemExit(f'unknown mode {mode}')


if __name__ == '__main__':
    main(sys.argv)
