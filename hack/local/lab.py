#!/usr/bin/env python3
"""Isolated Compose cluster harness. Never uses the host kubeconfig."""
import argparse
from datetime import datetime, timedelta, timezone
import base64
import json
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
NS = 'elastic-system'
RESOURCE = 'elasticsearchqueueautoscalers.autoscaling.queue-autoscaler.io'
COMPOSE = ['docker', 'compose', '-f', str(ROOT / 'compose.yaml')]


def run(args, data=None, capture=True):
    result = subprocess.run(args, input=data, text=True, capture_output=capture, cwd=ROOT)
    if result.returncode:
        # Do not dump command arguments/stdin: they can contain bootstrap secrets.
        raise RuntimeError(result.stderr if capture else 'Command failed')
    return result.stdout if capture else ''


def compose(*args, **kwargs):
    return run(COMPOSE + list(args), **kwargs)


def kube(*args, data=None):
    return compose('exec', '-T', 'k3s', 'kubectl', *args, data=data)


def helm(*args):
    # Compose run replaces command, so supply the wrapper explicitly.
    return compose('run', '--rm', 'helm',
                   'sed "s/127.0.0.1/k3s/g" /input/kubeconfig.yaml > /tmp/kubeconfig; '
                   'export KUBECONFIG=/tmp/kubeconfig; exec helm "$@"', '--', *args)


def apply(obj):
    return kube('apply', '-f', '-', data=json.dumps(obj))


def get(kind, name):
    return json.loads(kube('-n', NS, 'get', kind, name, '-o', 'json'))


def patch(kind, name, obj):
    return kube('-n', NS, 'patch', kind, name, '--type=merge', '-p', json.dumps(obj))


def wait(label, predicate, seconds=900):
    print(f'Waiting: {label}', flush=True)
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                print(f'PASS: {label}', flush=True)
                return
        except (RuntimeError, KeyError, ValueError) as exc:
            last = str(exc)
        time.sleep(5)
    raise RuntimeError(f'Timeout: {label}; last error: {last}')


def count(es=None):
    es = es or get('elasticsearch', 'search')
    return next(n['count'] for n in es['spec']['nodeSets'] if n['name'] == 'hot-data')


def ready():
    es = get('elasticsearch', 'search')
    return (es.get('status', {}).get('phase') == 'Ready'
            and es['status'].get('health') == 'green'
            and es['status'].get('observedGeneration') == es['metadata']['generation'])


def backlog(value):
    if value < 0:
        raise ValueError('Backlog must be nonnegative')
    kube('-n', NS, 'exec', 'deploy/backlog', '--', 'python', '-c',
         f'from pathlib import Path; Path("/tmp/backlog").write_text("{value}")')


def deployment(name, image, **container):
    return {'apiVersion': 'apps/v1', 'kind': 'Deployment', 'metadata': {'name': name, 'namespace': NS},
            'spec': {'replicas': 1, 'selector': {'matchLabels': {'app': name}},
                     'template': {'metadata': {'labels': {'app': name}}, 'spec': {
                         'containers': [{'name': name, 'image': image, **container}]}}}}


def service(name, port):
    return {'apiVersion': 'v1', 'kind': 'Service', 'metadata': {'name': name, 'namespace': NS},
            'spec': {'selector': {'app': name}, 'ports': [{'port': port, 'targetPort': port}]}}


def bootstrap_key():
    # Temporary Job consumes mounted secrets. The API key is captured, never printed.
    code = '''import base64,json,ssl,urllib.request,urllib.error
from pathlib import Path
password=Path('/auth/elastic').read_text().strip()
headers={'Content-Type':'application/json','Authorization':'Basic '+base64.b64encode(('elastic:'+password).encode()).decode()}
context=ssl.create_default_context(cafile='/ca/tls.crt')
index=urllib.request.Request('https://search-es-http:9200/lab-check',method='PUT',data=json.dumps({'settings':{'number_of_shards':3,'number_of_replicas':0}}).encode(),headers=headers)
try:
 urllib.request.urlopen(index,context=context).close()
except urllib.error.HTTPError as e:
 if e.code != 400 or 'resource_already_exists_exception' not in e.read().decode(): raise
body=json.dumps({'name':'eqa-local-monitor','role_descriptors':{'monitor':{'cluster':['monitor'],'indices':[{'names':['*'],'privileges':['monitor','view_index_metadata'],'allow_restricted_indices':True}]}}}).encode()
req=urllib.request.Request('https://search-es-http:9200/_security/api_key',data=body,headers={'Content-Type':'application/json','Authorization':'Basic '+base64.b64encode(('elastic:'+password).encode()).decode()})
with urllib.request.urlopen(req,context=ssl.create_default_context(cafile='/ca/tls.crt')) as r:
 print(json.load(r)['encoded'])
'''
    kube('-n', NS, 'delete', 'job', 'bootstrap-key', '--ignore-not-found=true')
    job = {'apiVersion': 'batch/v1', 'kind': 'Job', 'metadata': {'name': 'bootstrap-key', 'namespace': NS},
           'spec': {'backoffLimit': 2, 'template': {'spec': {'restartPolicy': 'Never',
                'containers': [{'name': 'key', 'image': 'python:3.12-alpine', 'command': ['python', '-c', code],
                                'volumeMounts': [{'name': 'auth', 'mountPath': '/auth', 'readOnly': True},
                                                 {'name': 'ca', 'mountPath': '/ca', 'readOnly': True}]}],
                'volumes': [{'name': 'auth', 'secret': {'secretName': 'search-es-elastic-user'}},
                            {'name': 'ca', 'secret': {'secretName': 'search-es-http-certs-public'}}]}}}}
    apply(job)
    try:
        kube('-n', NS, 'wait', '--for=condition=complete', 'job/bootstrap-key', '--timeout=180s')
        key = kube('-n', NS, 'logs', 'job/bootstrap-key').strip()
        if not key or '\n' in key:
            raise RuntimeError('Invalid bootstrap response')
        apply({'apiVersion': 'v1', 'kind': 'Secret', 'metadata': {'name': 'eqa-es-monitor', 'namespace': NS},
               'type': 'Opaque', 'data': {'api-key': base64.b64encode(key.encode()).decode()}})
    finally:
        kube('-n', NS, 'delete', 'job', 'bootstrap-key', '--ignore-not-found=true')


def up():
    compose('up', '-d', 'k3s', capture=False)
    wait('Kubernetes API', lambda: 'ok' in kube('get', '--raw=/readyz'), 240)
    kube('wait', '--for=condition=Ready', 'node', '--all', '--timeout=240s')
    print('Installing pinned KEDA and ECK lab versions', flush=True)
    helm('upgrade', '--install', 'keda', 'keda', '--repo', 'https://kedacore.github.io/charts',
         '--version', '2.17.2', '-n', 'keda', '--create-namespace', '--wait', '--timeout', '5m')
    helm('upgrade', '--install', 'elastic-operator', 'eck-operator', '--repo', 'https://helm.elastic.co',
         '--version', '3.0.0', '-n', 'elastic-system', '--create-namespace', '--wait', '--timeout', '5m')
    kube('apply', '-f', '/repo/config/crd/bases')
    kube('wait', '--for=condition=Established', 'crd/elasticsearchqueueautoscalers.autoscaling.queue-autoscaler.io', '--timeout=60s')
    def nodeset(name, roles, memory):
        return {'name': name, 'count': 1, 'config': {'node.roles': roles, 'node.store.allow_mmap': False},
                # Auto heap (~60% of 1Gi) plus direct memory exceeds the limit and gets OOMKilled.
                'podTemplate': {'spec': {'containers': [{'name': 'elasticsearch',
                     'env': [{'name': 'ES_JAVA_OPTS', 'value': '-Xms384m -Xmx384m'}],
                     'resources': {'requests': {'cpu': '250m', 'memory': memory}, 'limits': {'memory': memory}}}],
                     'volumes': [{'name': 'elasticsearch-data', 'emptyDir': {}}]}}}
    # Disposable storage and a single master are intentional lab-only settings.
    apply({'apiVersion': 'elasticsearch.k8s.elastic.co/v1', 'kind': 'Elasticsearch',
           'metadata': {'name': 'search', 'namespace': NS,
                        'annotations': {'queue-autoscaler.io/owners': '{"hot-data":"search-queue"}'}},
           'spec': {'version': '8.17.3', 'nodeSets': [nodeset('master', ['master'], '1Gi'),
                                                   nodeset('hot-data', ['data', 'ingest'], '1Gi')]}})
    wait('Elasticsearch green', ready)
    bootstrap_key()
    wait('seed index green', ready)
    print('Building and importing local operator image', flush=True)
    run(['docker', 'build', '-t', 'elasticsearch-queue-autoscaler:dev', '.'], capture=False)
    # Stream image without keeping a large archive or depending on a registry.
    producer = subprocess.Popen(['docker', 'save', 'elasticsearch-queue-autoscaler:dev'], stdout=subprocess.PIPE)
    try:
        consumer = subprocess.run(COMPOSE + ['exec', '-T', 'k3s', 'ctr', 'images', 'import', '-'], stdin=producer.stdout)
        producer.stdout.close()
        if producer.wait() or consumer.returncode:
            raise RuntimeError('Image import failed')
    finally:
        if producer.poll() is None:
            producer.terminate()
    helm('upgrade', '--install', 'eqa', '/repo/charts/elasticsearch-queue-autoscaler', '-n', NS,
         '--set', 'replicaCount=1', '--set', 'image.repository=elasticsearch-queue-autoscaler',
         '--set', 'image.tag=dev', '--set', 'image.pullPolicy=Never', '--wait', '--timeout', '3m')
    exporter = (ROOT / 'hack/local/exporter.py').read_text()
    apply({'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': {'name': 'backlog-code', 'namespace': NS}, 'data': {'exporter.py': exporter}})
    deploy = deployment('backlog', 'python:3.12-alpine', command=['python', '/app/exporter.py'],
                        volumeMounts=[{'name': 'code', 'mountPath': '/app', 'readOnly': True}])
    deploy['spec']['template']['spec']['volumes'] = [{'name': 'code', 'configMap': {'name': 'backlog-code'}}]
    apply(deploy)
    apply(service('backlog', 8080))
    prometheus = 'global:\n  scrape_interval: 5s\nscrape_configs:\n  - job_name: backlog\n    static_configs:\n      - targets: ["backlog:8080"]\n'
    apply({'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': {'name': 'prometheus', 'namespace': NS}, 'data': {'prometheus.yml': prometheus}})
    deploy = deployment('prometheus', 'prom/prometheus:v3.2.1', args=['--config.file=/etc/prometheus/prometheus.yml', '--storage.tsdb.path=/prometheus'],
                        volumeMounts=[{'name': 'config', 'mountPath': '/etc/prometheus', 'readOnly': True}, {'name': 'data', 'mountPath': '/prometheus'}])
    deploy['spec']['template']['spec']['volumes'] = [{'name': 'config', 'configMap': {'name': 'prometheus'}}, {'name': 'data', 'emptyDir': {}}]
    apply(deploy)
    apply(service('prometheus', 9090))
    kube('-n', NS, 'rollout', 'status', 'deployment/backlog', '--timeout=180s')
    kube('-n', NS, 'rollout', 'status', 'deployment/prometheus', '--timeout=180s')
    apply({'apiVersion': 'autoscaling.queue-autoscaler.io/v1alpha1', 'kind': 'ElasticsearchQueueAutoscaler',
           'metadata': {'name': 'search-queue', 'namespace': NS}, 'spec': {
               'provider': 'KEDA', 'mode': 'Audit', 'requestedReplicas': 1,
               'targetRef': {'name': 'search', 'nodeSet': 'hot-data'},
               'scaling': {'minReplicas': 1, 'maxReplicas': 3, 'maxStep': 1, 'pollSeconds': 15,
                           'stabilizationSeconds': 0, 'cooldownSeconds': 60, 'convergenceTimeoutSeconds': 600},
               'safety': {'requiredHealth': 'green', 'maxDiskUsedPercent': 95, 'maxShardsPerNode': 800,
                          'blockScaleDown': True, 'requireDistinctNodes': False}}})
    kube('apply', '-f', '/repo/config/samples/keda-rbac.yaml')
    wait('operator publishes /scale selector', lambda: bool(get(RESOURCE, 'search-queue').get('status', {}).get('selector')), 120)
    now = datetime.now(timezone.utc)
    start, end = now - timedelta(minutes=5), now + timedelta(hours=2)
    cron = {'timezone': 'Etc/UTC', 'start': start.strftime('%M %H * * *'), 'end': end.strftime('%M %H * * *')}
    apply({'apiVersion': 'keda.sh/v1alpha1', 'kind': 'ScaledObject', 'metadata': {'name': 'search-demand', 'namespace': NS},
           'spec': {'scaleTargetRef': {'apiVersion': 'autoscaling.queue-autoscaler.io/v1alpha1', 'kind': 'ElasticsearchQueueAutoscaler', 'name': 'search-queue'},
                    'pollingInterval': 5, 'minReplicaCount': 1, 'maxReplicaCount': 3,
                    'advanced': {'restoreToOriginalReplicaCount': False, 'horizontalPodAutoscalerConfig': {'behavior': {
                        'scaleDown': {'selectPolicy': 'Disabled'}, 'scaleUp': {'stabilizationWindowSeconds': 0}}}},
                    'triggers': [{'type': 'prometheus', 'metricType': 'AverageValue', 'metadata': {
                        'serverAddress': 'http://prometheus.elastic-system.svc:9090',
                        'query': 'max(lab_backlog and (time() - timestamp(lab_backlog) < 30))',
                        'threshold': '100', 'ignoreNullValues': 'false'}},
                        {'type': 'cron', 'name': 'floor-one', 'metadata': {**cron, 'desiredReplicas': '1'}},
                        {'type': 'cron', 'name': 'floor-two', 'metadata': {**cron, 'desiredReplicas': '2'}}]}})
    kube('-n', NS, 'wait', '--for=condition=Ready', 'scaledobject/search-demand', '--timeout=180s')
    print('Lab ready in Audit. Run: python3 hack/local/lab.py test')


def decision(reason):
    obj = get(RESOURCE, 'search-queue')
    return any(c.get('reason') == reason and c.get('observedGeneration') == obj['metadata']['generation']
               for c in obj.get('status', {}).get('conditions', []))


def observe_constant(expected, seconds=75):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if count() != expected:
            raise RuntimeError(f'Unexpected data count; expected {expected}')
        time.sleep(5)


def scenario():
    if count() != 1 or get(RESOURCE, 'search-queue')['spec']['mode'] != 'Audit':
        raise RuntimeError('Tests require a fresh Audit lab with one data node. Recreate with down, then up.')
    try:
        wait('overlapping KEDA cron floors select 2, not their sum', lambda: get(RESOURCE, 'search-queue')['spec']['requestedReplicas'] == 2, 180)
        backlog(250)
        wait('real KEDA/HPA requests 3 replicas through /scale', lambda: get(RESOURCE, 'search-queue')['spec']['requestedReplicas'] == 3, 180)
        wait('operator evaluates Audit intent', lambda: decision('Audit'), 120)
        observe_constant(1, 45)
        print('PASS: Audit preserves ECK count', flush=True)
        patch(RESOURCE, 'search-queue', {'spec': {'mode': 'DryRun'}})
        wait('API-server DryRun accepted', lambda: decision('DryRun'), 120)
        observe_constant(1, 45)
        print('PASS: DryRun preserves ECK count', flush=True)
        patch(RESOURCE, 'search-queue', {'spec': {'mode': 'Auto'}})
        wait('Auto reaches 3 data nodes', lambda: count() == 3 and ready(), 900)
        # Stop HPA writes to explicitly test operator no-downscale independently of HPA policy.
        kube('-n', NS, 'annotate', 'scaledobject/search-demand', 'autoscaling.keda.sh/paused=true', '--overwrite')
        wait('KEDA acknowledges pause', lambda: any(c['type'] == 'Paused' and c['status'] == 'True'
             for c in get('scaledobject', 'search-demand').get('status', {}).get('conditions', [])), 120)
        backlog(0)
        patch(RESOURCE, 'search-queue', {'spec': {'requestedReplicas': 1}})
        observe_constant(3)
        print('PASS: zero backlog and request=1 do not downscale ECK', flush=True)
        es = get('elasticsearch', 'search')
        if next(n['count'] for n in es['spec']['nodeSets'] if n['name'] == 'master') != 1:
            raise RuntimeError('Unauthorized master NodeSet changed')
        print('PASS: master NodeSet preserved. Live scenario complete.', flush=True)
    finally:
        # Audit is required to stop persistent intent; pausing KEDA alone is insufficient.
        patch(RESOURCE, 'search-queue', {'spec': {'mode': 'Audit'}})


# --- ADR 0006 pre-validation: workload and ECK downscale experiments ---------
# These act on ECK directly (not through this operator) to learn how ECK drains
# a data node. The operator stays in Audit so it never competes for count.
DATA_SET = 'search-es-hot-data'
RESULTS = ROOT / 'hack/local/results'


def workload():
    code = (ROOT / 'hack/local/loadgen.py').read_text()
    apply({'apiVersion': 'v1', 'kind': 'ConfigMap', 'metadata': {'name': 'loadgen-code', 'namespace': NS},
           'data': {'loadgen.py': code}})
    for name, mode, replicas in (('es-toolbox', 'idle', 1), ('loadgen', 'load', 0)):
        d = deployment(name, 'python:3.12-alpine', command=['python', '/app/loadgen.py', mode],
                       resources={'requests': {'cpu': '100m', 'memory': '128Mi'}, 'limits': {'memory': '256Mi'}},
                       volumeMounts=[{'name': 'code', 'mountPath': '/app', 'readOnly': True},
                                     {'name': 'auth', 'mountPath': '/auth', 'readOnly': True},
                                     {'name': 'ca', 'mountPath': '/ca', 'readOnly': True}])
        d['spec']['replicas'] = replicas
        d['spec']['template']['spec']['volumes'] = [
            {'name': 'code', 'configMap': {'name': 'loadgen-code'}},
            {'name': 'auth', 'secret': {'secretName': 'search-es-elastic-user'}},
            {'name': 'ca', 'secret': {'secretName': 'search-es-http-certs-public'}}]
        apply(d)
    # ConfigMap volumes refresh lazily; restart so new code is used immediately.
    kube('-n', NS, 'rollout', 'restart', 'deployment/es-toolbox', 'deployment/loadgen')
    kube('-n', NS, 'rollout', 'status', 'deployment/es-toolbox', '--timeout=180s')


def es(method, path, body=None):
    out = kube('-n', NS, 'exec', 'deploy/es-toolbox', '--', 'python', '/app/loadgen.py', 'api', method, path,
               json.dumps(body) if body is not None else '')
    res = json.loads(out)
    if res['status'] >= 300:
        raise RuntimeError(f'{method} {path}: HTTP {res["status"]}')
    return res['body']


def seed(env=None):
    args = ['-n', NS, 'exec', 'deploy/es-toolbox', '--', 'env'] + [f'{k}={v}' for k, v in (env or {}).items()]
    print(kube(*args, 'python', '/app/loadgen.py', 'seed').strip(), flush=True)


def set_load(on):
    kube('-n', NS, 'scale', 'deployment/loadgen', f'--replicas={1 if on else 0}')
    if on:
        kube('-n', NS, 'rollout', 'status', 'deployment/loadgen', '--timeout=180s')


def load_stats(since):
    out = kube('-n', NS, 'logs', 'deployment/loadgen', f'--since-time={since}')
    return [json.loads(line) for line in out.splitlines() if line.startswith('{')]


def set_count(n):
    es_obj = get('elasticsearch', 'search')
    i = next(i for i, s in enumerate(es_obj['spec']['nodeSets']) if s['name'] == 'hot-data')
    kube('-n', NS, 'patch', 'elasticsearch', 'search', '--type=json',
         '-p', json.dumps([{'op': 'replace', 'path': f'/spec/nodeSets/{i}/count', 'value': n}]))


def data_pods():
    items = json.loads(kube('-n', NS, 'get', 'pods', '-l',
                            f'elasticsearch.k8s.elastic.co/statefulset-name={DATA_SET}', '-o', 'json'))['items']
    return {p['metadata']['name']: p['metadata']['uid'] for p in items if not p['metadata'].get('deletionTimestamp')}


def snapshot(start):
    h = es('GET', '/_cluster/health')
    shutdown = es('GET', '/_nodes/shutdown').get('nodes', [])
    return {'t': round(time.monotonic() - start, 1), 'count': count(), 'pods': sorted(data_pods()),
            'health': h['status'], 'relocating': h['relocating_shards'], 'initializing': h['initializing_shards'],
            'unassigned': h['unassigned_shards'],
            'shutdown': [{'node': s.get('node_id', '')[:8], 'type': s.get('type'), 'status': s.get('status'),
                          'remaining': s.get('shard_migration', {}).get('shard_migrations_remaining')}
                         for s in shutdown]}


def observe(start, timeline, until, seconds, label):
    print(f'Observing: {label}', flush=True)
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            snap = snapshot(start)
        except RuntimeError as exc:
            snap = {'t': round(time.monotonic() - start, 1), 'error': str(exc)[:200]}
        timeline.append(snap)
        print(json.dumps(snap), flush=True)
        if 'error' not in snap and until(snap):
            return snap
        time.sleep(5)
    return None


def ensure_data_nodes(n):
    if count() != n:
        set_count(n)
    wait(f'{n} data nodes green', lambda: count() == n and len(data_pods()) == n and ready(), 900)


def allocation():
    rows = es('GET', '/_cat/allocation?format=json&bytes=b&h=node,shards,disk.indices')
    return {r['node']: {'shards': int(r['shards']), 'bytes': int(r['disk.indices'] or 0)} for r in rows if r['node'] != 'UNASSIGNED'}


def save(name, result):
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / f'{name}-{datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")}.json'
    path.write_text(json.dumps(result, indent=2))
    print(f'Result: {path}', flush=True)


def experiment(name, with_load):
    if get(RESOURCE, 'search-queue')['spec']['mode'] != 'Audit':
        raise RuntimeError('Experiments require the operator in Audit so only the experiment writes count.')
    ensure_data_nodes(3)
    start, timeline = time.monotonic(), []
    since = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    result = {'experiment': name, 'load': with_load, 'started_at': since, 'allocation_before': allocation(),
              'docs_before': es('GET', '/contacts/_count')['count']}
    victim = f'{DATA_SET}-2'
    if with_load:
        set_load(True)
        time.sleep(30)
    try:
        if name == 'scaleup-during-drain':
            uid = data_pods()[victim]
            set_count(2)
            moving = observe(start, timeline, lambda s: s['relocating'] > 0 or s['shutdown'], 300, 'drain starts')
            result['drain_started'] = moving is not None
            time.sleep(10)
            set_count(3)
            result['count_restored_at'] = round(time.monotonic() - start, 1)
            end = observe(start, timeline, lambda s: s['count'] == 3 and len(s['pods']) == 3 and s['health'] == 'green'
                          and not s['shutdown'] and s['relocating'] == 0, 900, 'cluster settles at 3')
            result['settled'] = end is not None
            result['victim_pod_replaced'] = data_pods().get(victim) != uid
        elif name == 'drain-time':
            moved = allocation().get(victim, {})
            set_count(2)
            end = observe(start, timeline, lambda s: len(s['pods']) == 2 and s['health'] == 'green' and s['relocating'] == 0
                          and s['initializing'] == 0, 1800, 'node removed and green')
            result['completed'] = end is not None
            if end:
                result['seconds'] = end['t']
                result['victim_bytes'] = moved.get('bytes', 0)
                result['victim_shards'] = moved.get('shards', 0)
                result['mib_per_second'] = round(moved.get('bytes', 0) / 2**20 / max(end['t'], 1), 2)
        elif name == 'replicas-block':
            es('PUT', '/percolates/_settings', {'index': {'number_of_replicas': 2}})
            wait('percolates replicas=2 green', ready, 600)
            set_count(2)
            # Expected from ECK docs: migration cannot complete, so the Pod must stay.
            observe(start, timeline, lambda s: len(s['pods']) == 2, 300, 'does ECK remove the node anyway?')
            result['pods_after_wait'] = sorted(data_pods())
            result['node_removed'] = len(result['pods_after_wait']) == 2
            if result['node_removed']:
                # The Pod disappears before Elasticsearch notices the node left; watch the aftermath.
                observe(start, timeline, lambda s: False, 120, 'health after the node left')
                result['health_after_removal'] = es('GET', '/_cluster/health')['status']
                result['percolates_shards_after_removal'] = es(
                    'GET', '/_cat/shards/percolates?format=json&h=shard,prirep,state,node')
            result['eck_events'] = kube('-n', NS, 'get', 'events', '--field-selector', 'involvedObject.name=search',
                                        '-o', 'custom-columns=TIME:.lastTimestamp,REASON:.reason,MSG:.message').splitlines()[-15:]
            set_count(3)
            es('PUT', '/percolates/_settings', {'index': {'number_of_replicas': 1}})
        else:
            raise RuntimeError(f'unknown experiment {name}')
    finally:
        result['timeline'] = timeline
        if with_load:
            result['load_stats'] = load_stats(since)
            set_load(False)
        try:
            result['docs_after'] = es('GET', '/contacts/_count')['count']
            result['health_after'] = es('GET', '/_cluster/health')['status']
        except RuntimeError as exc:
            result['after_error'] = str(exc)[:200]
        save(name, result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['up', 'test', 'status', 'backlog', 'down', 'workload', 'seed', 'load',
                                           'experiment'])
    parser.add_argument('value', nargs='?')
    parser.add_argument('--load', action='store_true', help='run the contacts/percolates workload during an experiment')
    parser.add_argument('--docs', type=int, help='contacts to seed (default 200000)')
    args = parser.parse_args()
    if args.action == 'up':
        up()
    elif args.action == 'test':
        scenario()
    elif args.action == 'backlog':
        if args.value is None or not args.value.isdigit():
            parser.error('backlog requires a numeric value')
        backlog(int(args.value))
    elif args.action == 'status':
        print(kube('-n', NS, 'get', 'elasticsearch,elasticsearchqueueautoscaler,scaledobject,hpa,pods'))
    elif args.action == 'workload':
        workload()
    elif args.action == 'seed':
        seed({'SEED_DOCS': args.docs} if args.docs else None)
    elif args.action == 'load':
        if args.value not in ('on', 'off'):
            parser.error('load requires on or off')
        set_load(args.value == 'on')
    elif args.action == 'experiment':
        if args.value not in ('scaleup-during-drain', 'drain-time', 'replicas-block'):
            parser.error('experiment requires scaleup-during-drain, drain-time or replicas-block')
        experiment(args.value, args.load)
    else:
        compose('down', '--volumes', capture=False)

if __name__ == '__main__':
    try:
        main()
    except (RuntimeError, FileNotFoundError) as error:
        sys.exit(str(error))
