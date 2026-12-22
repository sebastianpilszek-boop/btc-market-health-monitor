import unittest, tempfile, gzip, zipfile
from pathlib import Path
from engine import *
class Tests(unittest.TestCase):
    def test_bybit(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'a.gz'; d='2026-01-01'
            with gzip.open(p,'wt') as f:
                f.write('timestamp,symbol,side,size,price,trdMatchID\n')
                for i in range(24):f.write(f'{start(d)+i*3600},BTCUSDT,{"Buy" if i<12 else "Sell"},2,50000,{i}\n')
            self.assertEqual(bybit(p,d,'FUTURES',Path(t)/'db'),(D(24),D(24),24))
            with gzip.open(p,'at') as f:f.write(f'{start(d)},BTCUSDT,Buy,2,50000,0\n')
            with self.assertRaises(sqlite3.IntegrityError):bybit(p,d,'FUTURES',Path(t)/'db2')
    def test_binance(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'a.zip';d='2026-01-01';a=start(d)*1000000
            with zipfile.ZipFile(p,'w') as z:z.writestr('a.csv',f'{a},1,2,1,2,10,{a+86400000000-1},20,5,6,12,0\n')
            self.assertEqual(binance(p,d),(D(6),D(4),5))
    def test_windows(self):
        rr=[row(f'2026-01-{i:02}','Binance','SPOT',D(6),D(4),5,'SHA256_VERIFIED','','') for i in range(1,8)]
        self.assertEqual(windows(rr,7)[0][6],14);self.assertEqual(windows(rr[:-1],7),[])
    def test_spot_volume(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/'spot.gz';d='2026-01-01'
            with gzip.open(p,'wt') as f:
                f.write('id,timestamp,price,volume,side,rpi\n')
                for i in range(24):f.write(f'{i},{(start(d)+i*3600)*1000},50000,0.5,buy,0\n')
            self.assertEqual(bybit(p,d,'SPOT',Path(t)/'db'),(D(12),D(0),24))
    def test_priority(self):
        dates=['2026-01-03','2026-01-02','2026-01-01']
        self.assertEqual(select_days(dates,{},'Bybit','SPOT',2,set()),dates[:2])
        self.assertEqual(select_days(dates,{},'Bybit','SPOT',2,{(dates[0],'Bybit','SPOT')}),dates[1:])
    def test_volume(self):
        from unittest.mock import patch,Mock
        r=Mock();r.json.return_value={'retCode':0,'result':{'symbol':'BTCUSDT','category':'spot','list':[[str(start('2026-01-01')*1000),0,0,0,0,'10']]}}
        with patch('engine.requests.get',return_value=r):
            self.assertEqual(bybit_volume('SPOT','2026-01-01',D(6),D(4))[0],'CANDIDATE_VOLUME_MATCH')
            self.assertEqual(bybit_volume('SPOT','2026-01-01',D(6),D(5))[0],'CANDIDATE_VOLUME_MISMATCH')
    def test_batch_checkpoint(self):
        from unittest.mock import Mock
        api=Mock(); api.get.return_value.execute.return_value={'sheets':[{'properties':{'title':n}} for n in NAMES]}
        api.values.return_value.batchGet.return_value.execute.return_value={'valueRanges':[{'values':[]} for n in NAMES]}
        store=SheetsStore(api);store.load();store.save({'PY_FLOW_1D':(HEADER,[]),'PY_FLOW_AUDIT':(AUDIT_HEADER,[])})
        self.assertEqual(api.values.return_value.batchGet.call_count,1)
        self.assertEqual(api.values.return_value.batchUpdate.call_count,1)
        self.assertEqual(len(api.values.return_value.batchUpdate.call_args.kwargs['body']['data']),2)
        self.assertEqual(store.cache['PY_FLOW_1D'],[HEADER])
    def test_retry_429(self):
        from unittest.mock import Mock,patch
        class Error(Exception):pass
        e=Error();e.resp=Mock(status=429);e.resp.get.return_value='2'
        req=Mock();req.execute.side_effect=[e,{'ok':True}]
        with patch('engine.time.sleep') as sleep:
            self.assertEqual(SheetsStore(None).execute(lambda:req),{'ok':True});sleep.assert_called_once()
    def test_failed_checkpoint(self):
        from unittest.mock import Mock
        api=Mock();store=SheetsStore(api);store.cache={'PY_FLOW_1D':[]}
        api.values.return_value.batchUpdate.return_value.execute.side_effect=ValueError('failed')
        with self.assertRaises(ValueError):store.save({'PY_FLOW_1D':(HEADER,[])})
        self.assertEqual(store.cache['PY_FLOW_1D'],[])
    def test_bybit_403_circuit(self):
        from unittest.mock import Mock,patch
        import engine
        response=Mock(status_code=403);err=requests.HTTPError('403',response=response)
        with patch('engine.BYBIT_BLOCK_UNTIL',0),patch('engine.requests.get',side_effect=err) as get:
            for _ in range(2):self.assertEqual(bybit_volume('SPOT','2026-01-01',D(1),D(1))[0],'CANDIDATE_24H_LOCAL_HASH')
            self.assertEqual(get.call_count,1)
    def test_resume(self):
        dates=['2026-01-03','2026-01-02','2026-01-01'];idx={(dates[0],'Binance','SPOT'):True}
        self.assertEqual(select_days(dates,idx,'Binance','SPOT',30,set()),dates[1:])
