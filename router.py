#!/usr/bin/env python
"""
router.py
A tool for aggregating your MeshCore observers into a single broker and routing
their MQTT packets to multiple online collectors.

Author: Nathan Campos <hi@nathancampos.me>
"""

import time
import yaml
import json
import pprint
import base64
import hashlib
import os.path

from termcolor import colored

import paho.mqtt.client as mqtt
from paho.mqtt.enums import CallbackAPIVersion, MQTTErrorCode

from ed25519_orlp import ed25519_sign, ed25519_verify

from meshcoredecoder import MeshCoreDecoder


class JWTCredentials:
    """JWT-based credentials manager."""

    def __init__(self, public_key: str, private_key: str,
                 expiry_secs: int | None = None, audience: str | None = None):
        """Constructs the JWT-based credentials object."""
        self.public_key = public_key
        self.private_key = private_key
        self.expiry_secs = expiry_secs
        self.audience = audience

    def username(self):
        """Gets the username for the MQTT broker authentication."""
        return f'v1_{self.public_key}'

    def password(self):
        """Generates the JWT password token for the MQTT broker
        authentication."""
        claims = {}
        if self.audience is not None:
            claims['aud'] = self.audience

        return self.create_token(self.public_key, self.private_key,
                                 self.expiry_secs, **claims)

    @staticmethod
    def create_token(public_key_hex: str, private_key_hex: str,
                     expiry_seconds: int | None = None, **claims: any) -> str:
        """
        Create a JWT-style auth token for MeshCore MQTT authentication
        Source: https://github.com/Cisien/meshcoretomqtt/blob/main/auth_token.py

        Args:
            public_key_hex: 32-byte public key in MeshCore format
            private_key_hex: 64-byte private key in MeshCore hex format
            expiry_seconds: Token expiry time in seconds (default 24 hours)
            **claims: Additional JWT claims (aud="mqtt.example.com", exp=3600)

        Returns:
            JWT-style token string
        """
        try:
            # Normalize keys
            pubkey_bytes = bytes.fromhex(public_key_hex)
            prvkey_bytes = bytes.fromhex(private_key_hex)

            # Check key lengths for good measure.
            if len(pubkey_bytes) != 32:
                raise ValueError('Public key must be 32 bytes, got ' + \
                        f'{len(pubkey_bytes)}')
            if len(prvkey_bytes) != 64:
                raise ValueError('Private key must be 64 bytes, got ' + \
                        f'{len(prvkey_bytes)}')

            # Create header and payload.
            header = {'alg': 'Ed25519', 'typ': 'JWT'}
            iat = int(time.time())
            if expiry_seconds is not None:
                claims['exp'] = iat + expiry_seconds
            payload = {'publicKey': public_key_hex.upper(), 'iat': iat}
            payload.update(claims)

            # Encode header and payload to JSON (no spaces to match Node.js)
            header_json = json.dumps(header, separators=(',', ':'))
            payload_json = json.dumps(payload, separators=(',', ':'))

            # Base64url encode
            header_encoded = base64.urlsafe_b64encode(
                    header_json.encode('utf-8')).rstrip(b'=').decode('utf-8')
            payload_encoded = base64.urlsafe_b64encode(
                    payload_json.encode('utf-8')).rstrip(b'=').decode('utf-8')

            # Signing input: header.payload
            signing_input = f'{header_encoded}.{payload_encoded}'

            # Sign the input
            signature_bytes = ed25519_sign(signing_input.encode('utf-8'),
                                           pubkey_bytes, prvkey_bytes)
            signature_hex = signature_bytes.hex().upper()

            return f'{signing_input}.{signature_hex}'
        except Exception as e:
            raise RuntimeError(f'Failed to generate auth token: {str(e)}')


class BrokerConnection:
    """Manages the connection with an MQTT broker."""

    def __init__(self, name: str, subscribe: list[str] = []):
        """Constructs the connection object and sets up the MQTT client with a
        specific name to keep track of multiple connections."""
        self.name = name
        self._onconn_subscribe = subscribe
        self.client = mqtt.Client(CallbackAPIVersion.VERSION2,
                                  reconnect_on_failure=False)
        self.jwt_credentials: JWTCredentials | None = None
        self.host: str | None = None
        self.port: int = 1883

        # Set up MQTT client callbacks.
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect

    def connect(self, host: str, port: int = 1883, keepalive: int = 60,
                retry: int = 5):
        """Connects to an MQTT broker. All other connection parameters should be
        set before calling this method."""
        # Cache host and port for reconnection attempts upon disconnection.
        self.host = host
        self.port = port

        try:
            # Try to connect to the MQTT broker.
            err = self.client.connect(host, port, keepalive)
            if err != MQTTErrorCode.MQTT_ERR_SUCCESS:
                raise RuntimeError(f'Failed to connect to {self.name} ' + \
                        f'broker @ {host}: ({err}) {mqtt.error_string(err)}')
        except Exception as e:
            # Inform the user of the error.
            print(colored('error:', 'red') + f' {e}')

            # Retry the connection if possible.
            if retry > 0:
                # Wait for a second, be polite to the broker.
                retry -= 1
                time.sleep(1)

                # Retry the connection.
                print(f'reconnecting to {self.name} broker... {retry}')
                self.connect(host, port, keepalive, retry)

    def connect_simple(self, host: str, port: int = 1883, keepalive: int = 60,
                username: str | None = None, password: str| None = None):
        """Connects to the MQTT broker using simple username and password
        authentication method."""
        self.jwt_credentials: JWTCredentials = None
        self.client.username_pw_set(username, password)
        self.connect(host, port, keepalive)

    def connect_jwt(self, host: str, port: int, creds: JWTCredentials,
                    keepalive: int = 60):
        """Connects to the MQTT broker using the convoluted JWT authentication
        method."""
        self.jwt_credentials = creds
        self.refresh_auth_token()
        self.connect(host, port, keepalive)

    def connect_with_config(self, broker_config: dict,
                            observer_config: dict | None = None):
        """Connect to the MQTT broker using the configured settings."""
        c = broker_config

        # Should we switch to another transport other than TCP?
        if 'transport' in c and c['transport'] != 'tcp':
            self.client.transport = c['transport']

        # Should we use TLS encryption?
        if 'tls' in c and c['tls']:
            self.client.tls_set()

        # Connect to broker.
        if 'auth' in c:
            # Authentication mechanism provided.
            if c['auth']['type'] == 'jwt':
                # JWT authentication.
                if observer_config is None:
                    raise ValueError('observer_config parameter is required' + \
                            ' when authenticating using JWT')

                # Connect to the broker using JWT authentication.
                keys = observer_config['keys']
                jwt = JWTCredentials(keys['public'], keys['private'])
                if 'expiry' in c['auth']:
                    jwt.expiry_secs = c['auth']['expiry']
                if 'audience' in c['auth']:
                    jwt.audience = c['auth']['audience']
                self.connect_jwt(c['host'], c['port'], jwt)
            else:
                # Username and password authentication.
                self.connect_simple(host=c['host'], port=c['port'],
                                    username=c['auth']['username'],
                                    password=c['auth']['password'])
        else:
            # No authentication required for the connection.
            self.connect_simple(c['host'], c['port'])

    def reconnect(self, retry: int = 5):
        """Reconnects to the MQTT broker using the cached credentials."""
        self.connect(self.host, self.port, retry=retry)

    def disconnect(self):
        """Disconnects from the MQTT broker."""
        if self.client.is_connected():
            print(f'disconnecting from {self.name}...')
            self.client.disconnect()

    def start(self):
        """Starts the MQTT client loop."""
        self.client.loop_start()

    def stop(self):
        """Stops the MQTT client loop."""
        self.disconnect()
        self.client.loop_stop()

    def publish(self, topic: str, payload: str, retain: bool = False) \
            -> mqtt.MQTTMessageInfo:
        """Publishes a message to the MQTT broker."""
        return self.client.publish(topic, payload, retain=retain)

    def refresh_auth_token(self):
        """Refreshes the authentication token in case of JWT authentication."""
        self.client.username_pw_set(self.jwt_credentials.username(),
                                    self.jwt_credentials.password())

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        """Event handler that's called whenever we have connected to an MQTT
        broker successfully. Automatically subscribes to all topics passed to
        the constructor."""
        print(colored('connected', 'green') + f' to {self.name} broker ' + \
                f'({reason_code})')
        for topic in self._onconn_subscribe:
            self.client.subscribe(topic)

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        """Event handler that's called whenever we disconnect from an MQTT
        broker, intentionally or otherwise."""
        print(colored('disconnected', 'red') + f' from {self.name} broker: ' + \
                reason_code.getName())

        # Reconnect to broker if the disconnect was unintended.
        if reason_code.is_failure:
            # Refresh authentication token if required.
            if self.jwt_credentials is not None:
                self.refresh_auth_token()
                print(f'refreshed authentication token for {self.name}')

            # Reconnect using the cached information.
            self.reconnect(10)


class Observer:
    """Manages the information about an observer that's feeding the system."""

    def __init__(self, name: str, private_key: str, public_key: str):
        """Constructs the observer object with a name and its key pair, which
        will be normalized according to the standards for collectors."""
        self.name = name
        self.private_key = private_key.upper()
        self.public_key = public_key.upper()
        self.collectors: list[BrokerConnection] = []

    @staticmethod
    def from_config(config: dict) -> 'Observer':
        """Builds the observer object from the configuration object."""
        return Observer(config['name'], config['keys']['private'],
                        config['keys']['public'])

    @staticmethod
    def all_from_config(config: dict, key: str = 'observers') \
            -> list['Observer']:
        """Build a list of all observers in the configuration file."""
        observers = []
        for oc in config[key]:
            observers.append(Observer.from_config(oc))

        return observers

    def connect_collector(self, coll_params: dict):
        """Connects to a collector using the connection configuration
        parameters."""
        # Build up the observer configuration parameters.
        config = {'name': self.name,
                  'keys': {'private': self.private_key,
                           'public': self.public_key }}

        # Connect to the broker and append it to the collectors list.
        conn = BrokerConnection(f'{self.name}/{coll_params["name"]}')
        conn.connect_with_config(coll_params, config)
        conn.start()
        self.collectors.append(conn)

    def connect_collectors_from_config(self, config: list[dict]):
        """Creates connections pertaining to be from this observer to the
        collectors list in the configuration."""
        for col in config:
            self.connect_collector(col)

    def disconnect_all(self):
        """Disconnects and disposes of all collector connections."""
        for collector in self.collectors:
            collector.stop()
        self.collectors.clear()

    def republish(self, topic: str, payload: str, retain: bool = False):
        """Republishes a message to all connected collectors."""
        subtopic = topic.split('/')[3]
        payload_hash = hashlib.md5(payload).hexdigest()
        print(colored(f'republishing from {self.name}', 'cyan') + \
                f' /{subtopic}: {payload.decode("utf-8")} ({payload_hash})')

        # Republish message to collectors.
        for collector in self.collectors:
            try:
                info = collector.publish(topic, payload, retain=retain)
                info.wait_for_publish(0.5)

                # Check if publishing was successful.
                if info.is_published():
                    print(colored('republished message', 'cyan') + ' from ' + \
                            f'{self.name} to {collector.name} successfully ' + \
                            f'({payload_hash})')
                else:
                    print(colored('failed to republish message ', 'red') + \
                            f'from {self.name} to {collector.name}: reason ' + \
                            f'({info.rc}) {mqtt.error_string(info.rc)} ' + \
                            f'({payload_hash})')
            except Exception as e:
                print(colored('error:', 'red') + ' republishing from ' + \
                        f'{self.name} to {collector.name} failed with an ' + \
                        f'exception: {e}')

    def is_our_topic(self, topic: str) -> bool:
        """Determines if an MQTT topic was generated by this observer."""
        return topic.split('/')[2] == self.public_key


class Router:
    """Routes packets to multiple public collectors."""

    def __init__(self, observers: list[Observer], local_rpts: list[str]):
        """Constructs the packet router object. Takes in a list of observers and
        a list of our own repeaters, used to detect local packets."""
        self.observers = observers
        self.local_rpts = self._build_repeaters_list(local_rpts)
        print(f'local repeaters: {pprint.pformat(self.local_rpts)}')

    def connect_all(self, collectors: list[dict]):
        """Connects all collectors to all of our observers."""
        for observer in self.observers:
            observer.connect_collectors_from_config(collectors)

    def disconnect_all(self):
        """Disconnects all collectors for our observers."""
        for observer in self.observers:
            observer.disconnect_all()

    def republish(self, topic: str, payload: str, retain: bool = False) -> bool:
        """Republishes a message to all of the observer's collectors. Returns
        True when the republishing was successful."""
        # Get the observer associated with this message.
        observer = self.observer_from_topic(topic)
        if observer is None:
            print(colored('unknown observer', 'red') + f' for topic {topic}')
            return False

        # Republish the message.
        observer.republish(topic, payload, retain=retain)
        return True

    def is_packet_local(self, pkt: str) -> bool:
        """Determines if the JSON received from the aggregator broker contains
        an packet that was sent by uslocally  and should thus be ignored from
        publishing to public collectors since it may never have been heard."""
        # Decode the packet and get its path and hash size.
        packet = MeshCoreDecoder.decode(json.loads(pkt)['raw'])
        hash_size = packet.path_hash_size
        path = packet.path

        # No path provided.
        if path is None:
            print(colored('warn:', 'yellow') + ' packet with no path: ' + \
                    pprint.pformat(packet.to_dict()))
            return True

        # No hash size provided, try to infer it.
        if hash_size is None:
            # Infer hash size from path.
            if len(path) > 0:
                hash_size = round(len(path[0]) / 2)
            else:
                print(colored('warn:', 'yellow') + ' packet with no hash ' + \
                        'size: ' + pprint.pformat(packet.to_dict()))
                return True

        # Pop our own repeaters from the end of the path list.
        while len(path) > 0 and path[-1] in self.local_rpts[hash_size - 1]:
            path.pop()

        return len(path) == 0

    def observer_from_topic(self, topic: str) -> Observer | None:
        """Gets the observer for an specific topic. None is returned if a match
        wasn't found."""
        for observer in self.observers:
            if observer.is_our_topic(topic):
                return observer

        return None

    @staticmethod
    def _build_repeaters_list(rpts: list[str]) -> list[list[str]]:
        """Builds a cache of our repeaters list with values for 1-byte, 2-byte,
        and 3-byte hashes."""
        hashes = []

        # Create a list for every hash size possibility.
        for byte in [1, 2, 3]:
            bhash = []
            for r in rpts:
                bhash.append(r[0:byte * 2].upper())

            # Add the hash list to our hashes array.
            hashes.append(bhash)

        return hashes


class Aggregator(BrokerConnection):
    """Responsible for aggregating all MeshCore messages in a single place for
    us to later route to other brokers."""

    def __init__(self, router: Router):
        """Constructs the aggregator object and sets up the MQTT client."""
        super().__init__('aggregator', ['meshcore/#'])
        self.router = router
        self.client.on_message = self._on_message

    def _on_message(self, client: mqtt.Client, userdata: any,
                    msg: mqtt.MQTTMessage):
        """Event handler that's called whenever we have a new message from the
        MQTT broker."""
        # Only republish packets that aren't directly ours.
        if (msg.topic.endswith('/packets') and
            self.router.is_packet_local(msg.payload)):
            # This packet came from within our QTH.
            print(colored('ignored local packet: ', 'yellow') + \
                    msg.payload.decode('utf-8'))
            return

        # Republish the message.
        self.router.republish(msg.topic, msg.payload, msg.retain)


def load_config(fname: str) -> dict | None:
    """Loads the configuration file to be used by all objects. Returns None if
    loading has failed."""

    # Check if the file exists.
    if not os.path.exists(fname):
        print(colored('error:', 'red') + f' configuration file {fname} ' + \
                'does not exist.')
        return None

    # Load configuration from YAML file.
    with open(fname, 'r') as stream:
        try:
            return yaml.safe_load(stream)
        except yaml.YAMLError as e:
            print(colored('error:', 'red') + ' failed to load ' + \
                    f'configuration file: {e}')
            return None


# Application's main entry point.
if __name__ == '__main__':
    # Load configuration.
    config = load_config('config.yml')
    if config is None:
        exit(1)

    # Set up the packet router and connect to collectors.
    router = Router(Observer.all_from_config(config), config['local_repeaters'])
    router.connect_all(config['collectors'])

    # Set up the aggregator and start up its work.
    aggregator = Aggregator(router)
    aggregator.connect_with_config(config['aggregator'])
    aggregator.start()

    # Now all we have to do is wait...
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        print('stop requested by user.')
        pass

    # Stop everything and quit.
    aggregator.stop()
    router.disconnect_all()
