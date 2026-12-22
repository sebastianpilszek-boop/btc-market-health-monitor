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
