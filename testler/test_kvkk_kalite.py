# -*- coding: utf-8 -*-
"""KVKK IP maskeleme ve kirli veri doğrulama kuralları için birim testleri."""
import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "araclar")))
from kvkk_ve_kalite import kayit_gecerli_mi_python, maskele_ip_python


class TestKvkkVeKalite(unittest.TestCase):
    def setUp(self):
        self.ornek_gecerli = {
            "olay_zamani": "2026-12-01T19:15:23.456Z",
            "ip": "10.42.19.88",
            "yontem": "GET",
            "yol": "/urun/12",
            "durum": 200,
            "bayt": 4096,
            "sure_ms": 34.5,
            "ajan": "Mozilla/5.0 (Windows NT 10.0)",
        }

    def test_maskele_ip_ipv4(self):
        self.assertEqual(maskele_ip_python("10.42.19.88"), "10.42.19.0/24")
        self.assertEqual(maskele_ip_python("192.168.1.1"), "192.168.1.0/24")

    def test_maskele_ip_bos_ve_gecersiz(self):
        self.assertIsNone(maskele_ip_python(None))
        self.assertIsNone(maskele_ip_python("   "))
        self.assertEqual(maskele_ip_python("bilinmiyor"), "gecersiz-ip")

    def test_gecerli_kayit(self):
        self.assertTrue(kayit_gecerli_mi_python(self.ornek_gecerli))

    def test_eksik_ve_bos_alanlar_reddedilir(self):
        eksik = dict(self.ornek_gecerli)
        eksik.pop("yol")
        self.assertFalse(kayit_gecerli_mi_python(eksik))

        bos_durum = dict(self.ornek_gecerli, durum=None)
        self.assertFalse(kayit_gecerli_mi_python(bos_durum))

        bos_ajan = dict(self.ornek_gecerli, ajan="  ")
        self.assertFalse(kayit_gecerli_mi_python(bos_ajan))

    def test_aralik_disi_degerler_reddedilir(self):
        self.assertFalse(kayit_gecerli_mi_python(dict(self.ornek_gecerli, durum=99)))
        self.assertFalse(kayit_gecerli_mi_python(dict(self.ornek_gecerli, durum=700)))
        self.assertFalse(kayit_gecerli_mi_python(dict(self.ornek_gecerli, bayt=-1)))
        self.assertFalse(kayit_gecerli_mi_python(dict(self.ornek_gecerli, sure_ms=-0.1)))
        self.assertFalse(kayit_gecerli_mi_python(dict(self.ornek_gecerli, ip="bozuk")))


if __name__ == "__main__":
    unittest.main(verbosity=2)
