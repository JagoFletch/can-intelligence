import json
import tempfile
from pathlib import Path
import unittest
from PIL import Image, ImageDraw, ImageFont
from network_display import read_status, draw_network

class NetworkDisplayTests(unittest.TestCase):
    def test_stale_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"status.json"
            p.write_text(json.dumps({"mode":"automatic","wifi":{"state":"connected","ssid":"Chilly"},"hotspot":{"state":"ready","ssid":"MileagePi"},"updated_at":100}))
            self.assertEqual(read_status(p,110)["wifi"]["ssid"],"Chilly")
            self.assertEqual(read_status(p,131)["wifi"]["state"],"error")
            p.write_text("invalid")
            self.assertEqual(read_status(p,110)["hotspot"]["state"],"error")
    def test_render(self):
        font=ImageFont.load_default()
        for mode in ("automatic","hotspot_only"):
            for wifi in ("connected","searching","connecting","error","disabled"):
                for ap in ("ready","starting","error"):
                    image=Image.new("1",(128,64))
                    draw_network(ImageDraw.Draw(image),font,{"mode":mode,"wifi":{"state":wifi,"ssid":"A very long network name"},"hotspot":{"state":ap,"ssid":"MileagePi"}},123.0)
                    self.assertIsNotNone(image.getbbox())
