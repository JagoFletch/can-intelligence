import importlib.machinery
import importlib.util
from pathlib import Path
import unittest

ROOT=Path(__file__).resolve().parents[1]/"scripts"
def load(name):
    loader=importlib.machinery.SourceFileLoader(name,str(ROOT/name))
    spec=importlib.util.spec_from_loader(name,loader)
    module=importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module

supervisor=load("mileage-network-supervisor")
settings=load("mileage-network-settings")

class SupervisorTests(unittest.TestCase):
    def test_channels(self):
        self.assertEqual(supervisor.frequency_channel(2462),11)
        self.assertEqual(supervisor.frequency_channel(2437),6)
        self.assertIsNone(supervisor.frequency_channel(5180))
    def test_escaped_fields(self):
        for module in (supervisor,settings):
            self.assertEqual(module.split_nm(r"Office\:WiFi:11"),["Office:WiFi","11"])
    def test_priority(self):
        profiles=[dict(uuid="a",ssid="Home",priority=10),dict(uuid="b",ssid="Van",priority=0)]
        networks=[dict(ssid="Van",channel=6,signal=95),dict(ssid="Home",channel=11,signal=25)]
        self.assertEqual(supervisor.candidates(profiles,networks,6)[0]["uuid"],"a")
    def test_ap_configuration(self):
        base="interface=wlan0\nchannel=6\nssid=MileagePi\nwpa_psk=secret\nctrl_interface=/old\n"
        result=supervisor.ap_config(base,11)
        self.assertIn("interface=wlan1\n",result)
        self.assertIn("channel=11\n",result)
        self.assertIn("wpa_psk=secret\n",result)
        self.assertNotIn("interface=wlan0",result)
        with self.assertRaises(ValueError): supervisor.ap_config(base,36)

class SettingsTests(unittest.TestCase):
    def test_ssid(self):
        self.assertTrue(settings.valid_ssid("Home: Wi-Fi"))
        self.assertFalse(settings.valid_ssid("bad\nname"))
        self.assertFalse(settings.valid_ssid("x"*33))
    def test_key(self):
        self.assertEqual(settings.key_for("IEEE","password"),"f42c6fc52df0ebef9ebb4b90b38a5f902e83fe1b135a70e23aed762e9710a12e")
        with self.assertRaises(ValueError): settings.key_for("SSID","short")

if __name__=="__main__": unittest.main()
