import importlib.util
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent


def load(name):
    spec = importlib.util.spec_from_file_location(name, HERE / f'{name}.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


lab, exporter, loadgen = load('lab'), load('exporter'), load('loadgen')


class LocalLabTests(unittest.TestCase):
    def test_exporter_serves_updated_backlog(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(exporter, 'VALUE', Path(directory) / 'value'):
                server = exporter.HTTPServer(('127.0.0.1', 0), exporter.Handler)
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    address = f'http://127.0.0.1:{server.server_port}/metrics'
                    with urlopen(address) as response:
                        self.assertIn(b'lab_backlog 0', response.read())
                    exporter.VALUE.write_text('250')
                    with urlopen(address) as response:
                        self.assertIn(b'lab_backlog 250.0', response.read())
                finally:
                    server.shutdown()
                    thread.join()
                    server.server_close()

    def test_kubectl_is_always_inside_isolated_compose(self):
        with patch.object(lab, 'run', return_value='ok') as run:
            lab.kube('get', 'nodes')
            command = run.call_args.args[0]
            self.assertEqual(command[:2], ['docker', 'compose'])
            self.assertEqual(command[-6:], ['exec', '-T', 'k3s', 'kubectl', 'get', 'nodes'])

    def test_scenario_refuses_existing_scaled_cluster(self):
        with patch.object(lab, 'count', return_value=3), patch.object(lab, 'patch') as mutate:
            with self.assertRaises(RuntimeError):
                lab.scenario()
            mutate.assert_not_called()

    def test_scenario_returns_to_audit_on_failure(self):
        with patch.object(lab, 'count', return_value=1), \
             patch.object(lab, 'get', return_value={'spec': {'mode': 'Audit'}}), \
             patch.object(lab, 'wait', side_effect=RuntimeError('metric timeout')), \
             patch.object(lab, 'patch') as mutate:
            with self.assertRaises(RuntimeError):
                lab.scenario()
            mutate.assert_called_once_with(lab.RESOURCE, 'search-queue', {'spec': {'mode': 'Audit'}})

    def test_old_status_cannot_pass_audit_or_dryrun_assertion(self):
        obj = {'metadata': {'generation': 4}, 'status': {'conditions': [
            {'reason': 'DryRun', 'observedGeneration': 3}]}}
        with patch.object(lab, 'get', return_value=obj):
            self.assertFalse(lab.decision('DryRun'))
            obj['status']['conditions'][0]['observedGeneration'] = 4
            self.assertTrue(lab.decision('DryRun'))



    def test_loadgen_tenants_are_deterministic_and_skewed(self):
        self.assertEqual([loadgen.tenant_of(n) for n in range(50)], [loadgen.tenant_of(n) for n in range(50)])
        tenants = [loadgen.tenant_of(n) for n in range(20000)]
        self.assertTrue(all(1 <= t <= loadgen.TENANTS for t in tenants))
        top = tenants.count(1) / len(tenants)
        self.assertGreater(top, 0.05, 'Zipf head tenant should hold a large share, like the default cluster')

    def test_loadgen_percentile(self):
        self.assertIsNone(loadgen.percentile([], 99))
        self.assertEqual(loadgen.percentile([5, 1, 3], 50), 3)
        self.assertEqual(loadgen.percentile(list(range(1, 101)), 99), 99)

    def test_stored_queries_are_scoped_to_their_tenant(self):
        import random
        tenant, doc = loadgen.stored_query(0, random.Random(1))
        self.assertEqual(doc['tenant_id'], str(tenant))
        self.assertIn({'term': {'tenant_id': str(tenant)}}, doc['query']['bool']['filter'])

    def test_experiment_requires_audit(self):
        with patch.object(lab, 'get', return_value={'spec': {'mode': 'Auto'}}), \
             patch.object(lab, 'set_count') as scale:
            with self.assertRaises(RuntimeError):
                lab.experiment('drain-time', False)
            scale.assert_not_called()

    def test_set_count_patches_only_the_data_nodeset(self):
        es = {'spec': {'nodeSets': [{'name': 'master', 'count': 1}, {'name': 'hot-data', 'count': 3}]}}
        with patch.object(lab, 'get', return_value=es), patch.object(lab, 'kube') as kube:
            lab.set_count(2)
            body = kube.call_args.args[-1]
            self.assertEqual(json.loads(body), [{'op': 'replace', 'path': '/spec/nodeSets/1/count', 'value': 2}])


if __name__ == '__main__':
    unittest.main()
