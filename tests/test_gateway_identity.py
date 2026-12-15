import os
import unittest
from unittest.mock import Mock
from chirpstack_api import gw
from google.protobuf.json_format import MessageToJson
from pacer import gateway_identity_matches, identity_checked_gateways, Pacer

class GatewayIdentity(unittest.TestCase):
    ids=identity_checked_gateways({'MQTT_IDENTITY_GATEWAYS':'0011223344556677,8899aabbccddeeff'})

    def test_formats_and_identities(self):
        for eui in self.ids:
            other = next(x for x in self.ids if x != eui)
            for verb, frame in [('up',gw.UplinkFrame(rx_info=gw.UplinkRxInfo(gateway_id=eui))),('stats',gw.GatewayStats(gateway_id=eui))]:
                for wire in [frame.SerializeToString(), MessageToJson(frame).encode()]:
                    self.assertTrue(gateway_identity_matches(self.ids,f'gateway/{eui}/event/{verb}',wire))
                    self.assertFalse(gateway_identity_matches(self.ids,f'gateway/{other}/event/{verb}',wire))
                self.assertFalse(gateway_identity_matches(self.ids,f'gateway/{eui}/event/{verb}',b'malformed'))
            self.assertFalse(gateway_identity_matches(self.ids,f'gateway/{eui}/event/ack',b'data'))
            self.assertFalse(gateway_identity_matches(self.ids,f'gateway/{eui}/event/up',b''))
            legacy = gw.GatewayStats(gateway_id=eui, gateway_id_legacy=bytes.fromhex(other))
            self.assertFalse(gateway_identity_matches(self.ids,f'gateway/{eui}/event/stats',legacy.SerializeToString()))

    def test_legacy_and_configuration(self):
        self.assertTrue(gateway_identity_matches(self.ids,'gateway/legacy/event/up',b'unchanged'))
        self.assertFalse(identity_checked_gateways({}))
        with self.assertRaises(ValueError):
            identity_checked_gateways({'MQTT_IDENTITY_GATEWAYS':'gateway/#'})

    def test_pacer_denies_before_spooling(self):
        p = Pacer({'SPOOL_PATH':':memory:'})
        p.identity_gateways = self.ids
        p.spool = Mock()
        eui=next(iter(self.ids))
        msg=Mock(topic=f'gateway/{eui}/event/up',payload=b'',qos=1,mid=17)
        client=Mock()
        p.on_message(client,None,msg)
        client.ack.assert_called_once_with(17,1)
        p.spool.put.assert_not_called()
if __name__ == '__main__':
    unittest.main()
