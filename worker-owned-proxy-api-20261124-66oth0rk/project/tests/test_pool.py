import ast
import inspect
import io
import threading
import time
import unittest
from unittest.mock import patch

from test_proxy import fixture
from ownedlab import proxy_bench as module


class MemorySocket:
    def makefile(self,*args,**kwargs):
        return io.BytesIO(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK')
    def sendall(self,value):pass
    def settimeout(self,value):pass
    def close(self):pass


def run_thousand_pool_check():
    requests=[];threads=[];sockets=[];workers_at_fetch=[]
    def fetch(api,timeout,count):
        requests.append(count)
        workers_at_fetch.append(sum(t.name.startswith('proxy-worker-') for t in threading.enumerate()))
        return tuple((f'10.0.{i//256}.{i%256}',1080) for i in range(count))
    def connect(*args):
        threads.append(threading.current_thread())
        sock=MemorySocket();sockets.append(sock);return sock
    with patch.object(module,'fetch_proxies',fetch),patch.object(module,'open_socks5',connect):
        result=module.run_benchmark('http://fixture.invalid',1000,2,target='http://baidu.fixture.invalid/')
    assert requests==[1000] and workers_at_fetch==[0]
    assert (result['ok'],result['failed'],result['supplier_requests'])==(1000,0,1),result
    assert len({id(t) for t in threads})==len({id(s) for s in sockets})==1000
    assert len({row['pool_slot'] for row in result['rows']})==1000
    assert result['pool_entries']==result['pool_unique_addresses']==1000
    assert result['worker_ip_waits']==0 and result['launched_workers']==1000
    assert all(row['supplier_attempts']==0 for row in result['rows'])
    assert not result['pool_refill_thread_alive']
    return {'fixture':'LOCAL IN-MEMORY sockets; not supplier capacity','workers':1000,'http_200':1000,
            'num_requested':[1000],'supplier_requests':1,'worker_api_requests':0,
            'worker_threads_alive_before_batch':0,'worker_ip_waits':0,'pool_entries':1000,
            'unique_proxy_addresses':1000,'independent_worker_threads':1000,
            'worker_pool_read_uses_application_lock':False}


class ReusablePoolTests(unittest.TestCase):
    def test_thousand_workers_get_one_prepared_batch_without_ip_waiters(self):
        self.assertEqual(run_thousand_pool_check()['http_200'],1000)

    def test_choose_and_worker_have_no_business_lock_queue_or_wait(self):
        p=module.ProxyPool('http://unused.invalid',2,1,30,1)
        p._state=module.PoolSnapshot((('127.0.0.1',1080),('127.0.0.1',1081)))
        before=p._state
        self.assertEqual(p.choose(0)[0],p.choose(2)[0]);self.assertIs(before,p._state)
        nodes=[]
        for source,name in ((inspect.getsource(module.ProxyPool),'choose'),(inspect.getsource(module.run_benchmark),'worker')):
            node=next(n for n in ast.walk(ast.parse(source)) if isinstance(n,ast.FunctionDef) and n.name==name)
            nodes.extend(ast.walk(node))
        self.assertFalse(any(isinstance(n,(ast.With,ast.AsyncWith)) for n in nodes))
        self.assertFalse({n.attr for n in nodes if isinstance(n,ast.Attribute)} & {'wait','acquire','release','pop','put','append'})

    def test_bulk_parser_supports_over_1000_items_and_overrides_num(self):
        with fixture() as (api,counts):
            proxies=module.fetch_proxies(api+'&num=1&custom=fixture',2,1501)
        self.assertEqual(len(proxies),1501)
        self.assertEqual((counts['supplier'],counts['num_requested']),(1,[1501]))

    def test_single_refiller_refreshes_whole_batch_without_changing_old_snapshot(self):
        with fixture() as (api,counts):
            pool=module.ProxyPool(api,2,1,.05,1);pool.start()
            try:
                self.assertTrue(pool.ready.wait(2));before=pool._state
                deadline=time.monotonic()+2
                while pool.snapshot()['pool_refreshes']<1 and time.monotonic()<deadline:time.sleep(.01)
                self.assertGreaterEqual(pool.snapshot()['pool_refreshes'],1)
                self.assertIsNot(before,pool._state);self.assertEqual(len(before.proxies),2)
            finally:pool.close()
            self.assertGreaterEqual(counts['supplier'],2)
            self.assertTrue(all(n==2 for n in counts['num_requested']))

    def test_partial_batch_is_published_once_without_serial_fill(self):
        with patch.object(module,'fetch_proxies',return_value=(('127.0.0.1',1080),)) as fetch,patch.object(module,'open_socks5',side_effect=lambda *a:MemorySocket()):
            result=module.run_benchmark('http://unused.invalid',6,1,target='http://baidu.fixture.invalid/',pool_size=3)
        fetch.assert_called_once()
        self.assertEqual((result['ok'],result['pool_entries'],result['pool_shortfall']),(6,1,2))
        self.assertEqual((result['worker_ip_waits'],result['launched_workers']),(0,6))

    def test_empty_batch_fails_before_any_worker_starts(self):
        with patch.object(module,'fetch_proxies',side_effect=module.ProxyTestError('supplier_test_failure')) as fetch,patch.object(module,'open_socks5') as connect:
            result=module.run_benchmark('http://unused.invalid',3,1)
        fetch.assert_called_once();connect.assert_not_called()
        self.assertEqual((result['ok'],result['failed'],result['launched_workers']),(0,3,0))
        self.assertTrue(all(row['stage']=='not_started' and row['supplier_attempts']==0 for row in result['rows']))

    def test_stop_during_batch_prepare_starts_no_workers(self):
        cancel=threading.Event()
        def fetch(api,timeout,count):cancel.set();return (('127.0.0.1',1080),)*count
        with patch.object(module,'fetch_proxies',fetch):
            result=module.run_benchmark('http://unused.invalid',20,1,cancel_event=cancel)
        self.assertEqual((result['ok'],result['failed'],result['cancelled'],result['launched_workers']),(0,0,20,0))
        self.assertFalse(result['pool_refill_thread_alive'])

    def test_validation_and_no_fixed_pool_upper_bound(self):
        for kwargs in ({'pool_size':-1},{'pool_size':True},{'pool_size':1.5},{'pool_refresh_interval':0},{'pool_warmup_timeout':0}):
            with self.assertRaises(ValueError):module.run_benchmark('http://unused.invalid',**kwargs)
        with patch.object(module,'fetch_proxies',return_value=(('127.0.0.1',1080),)) as fetch,patch.object(module,'open_socks5',side_effect=lambda *a:MemorySocket()):
            result=module.run_benchmark('http://unused.invalid',1,1,target='http://baidu.fixture.invalid/',pool_size=10001)
        self.assertEqual(fetch.call_args.args[2],10001)
        self.assertEqual(result['pool_requested_count'],10001)


if __name__=='__main__':unittest.main()
