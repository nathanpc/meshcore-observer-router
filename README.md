# MeshCore Observer Router - MOR

A tool for aggregating your [MeshCore](https://meshcore.io/) observers into a
single broker and routing their MQTT packets to multiple online collectors, all
while filtering your own messages that have only been repeated by your own
repeaters and listened by no one.

This tool is designed to be extremely simple, contained within a single script
(`router.py`), and to [do one thing and do it well](https://en.wikipedia.org/wiki/Unix_philosophy#Do_One_Thing_and_Do_It_Well).
It will receive packets from your own MQTT broker and forward them to as many
collectors as you want.

## Deployment

Deploying the application is extremely simple and can be done manually or using
Docker containers.

If you wish to deploy this application manually, all that's required is the
installation of all Python requirements and the creation of `config.yml`
according to the [configuration section below](#configuration):

```sh
pip install -r requirements.txt
vim config.yml
python3 router.py
```

For deployment using Docker, it's recommended to use a `docker-compose.yml`
file, such as the one in the example below:

```yaml
services:
  router:
    image: ghcr.io/nathanpc/meshcore-observer-router:main
    container_name: 'meshcore-observer-router'
    restart: unless-stopped
    volumes:
      - './config.yml:/app/config.yml'
```

### Configuration

In order to configure the router you must create a `config.yml` file in the same
directory as the project. The configuration itself is very simple and
straightforward, here's an example:

```yaml
aggregator:
  transport: tcp
  host: 127.0.0.1
  port: 1883
  auth:
    type: simple
    username: user
    password: supersecure123
local_repeaters:
  - c1f1e03d9b06c01ee17fbb524719e46d53092624ef0fe6ab0416771ad2f8f12c
  - 82c2f83a45540b910680b4ee5f19eed8eb93a442b05addf6c586695c11f588e5
observers:
  - name: observer-868
    keys:
      private: PRIVATE_KEY_OF_RADIO
      public: PUBLIC_KEY_OF_RADIO
  - name: companion-obs-433
    keys:
      private: PRIVATE_KEY_OF_RADIO
      public: PUBLIC_KEY_OF_RADIO
collectors:
  - name: meshcore-analyzer-eu
    transport: websockets
    host: mqtt.meshcore-analyzer.eu
    port: 443
    tls: true
    auth:
      type: jwt
      audience: mqtt.meshcore-analyzer.eu
      expiry: 3600
```

The `aggregator` parameter configures the main MQTT broker, which will receive
the messages from all of your `observers`, and this application will republish
these messages to all of the configured `collectors`.

The `observers` name isn't the actual radio name, but an internal name used to
keep track of your devices in the logs, so choose this accordingly. The
`observers` have their `private` and `public` keys configured here in order to
allow for JWT authentication, which is used by most public collectors.

## AI Usage

**This project was made for humans by humans.** No AI tool, be it an agent, LLM,
or AI-powered search engine was used to create this project. AI is not welcome
here.

## License

This application is free software; you may redistribute and/or modify it under 
the terms of the [Mozilla Public License 2.0](https://www.mozilla.org/en-US/MPL/2.0/).
