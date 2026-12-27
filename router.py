#!/usr/bin/env python
"""
router.py
A tool for aggregating your MeshCore observers into a single broker and routing
their MQTT packets to multiple online collectors.

Author: Nathan Campos <hi@nathancampos.me>
"""

import time
import yaml

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion, MQTTErrorCode


class Aggregator:
    """Responsible for aggregating all MeshCore messages in a single place for
    us to later route to other brokers."""

    def __init__(self):
        """Constructs the aggregator object and sets up the MQTT client."""
        self.client = mqtt.Client(CallbackAPIVersion.VERSION2)
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

    def connect(self, host: str, port: int = 1883, keepalive: int = 60,
                username: str | None = None, password: str| None = None):
        """Connects to the aggregator broker."""
        self.client.username_pw_set(username, password)
        err = self.client.connect(host, port, keepalive)
        if err != MQTTErrorCode.MQTT_ERR_SUCCESS:
            raise Exception('Failed to connect to aggregator broker')

    def start(self):
        """Starts the MQTT client loop."""
        print('aggregator client loop starting...')
        self.client.loop_start()

    def stop(self):
        """Stops the MQTT client loop."""
        print('aggregator client loop stopping...')
        self.client.loop_stop()

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        """Event handler that's called whenever we have connected to an MQTT
        broker successfully. Subscribes to all MeshCore messages."""
        print(f'connected to aggregator broker ({reason_code})')
        self.client.subscribe('meshcore/#')  # Subscribe to MeshCore messages.

    def _on_message(self, client, userdata, msg):
        """Event handler that's called whenever we have a new message from the
        MQTT broker."""
        print(msg.topic+" "+str(msg.payload))


# Application's main entry point.
if __name__ == '__main__':
    # Set up the aggregator and start up its work.
    aggregator = Aggregator()
    aggregator.connect('127.0.0.1')
    aggregator.start()

    # Now all we have to do is wait...
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass

    # Stop everything and quit.
    aggregator.stop()

