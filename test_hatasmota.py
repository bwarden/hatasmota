#!/usr/bin/env python3
"""Test tool for Hatasmota."""
import argparse
import asyncio
import getpass
import json
import logging
import os
import sys

# Add the current directory to sys.path to allow importing hatasmota
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

try:
    import paho.mqtt.client as mqtt
except ImportError:
    print("paho-mqtt is required. Please install it with: pip install paho-mqtt")
    sys.exit(1)

try:
    from hatasmota.discovery import TasmotaDiscovery
    from hatasmota.mqtt import TasmotaMQTTClient
except ImportError as err:
    print(f"Could not import hatasmota: {err}")
    print("Please ensure you are in the root of the repository and dependencies are installed.")
    print("Try running: pip install -r requirements.txt")
    sys.exit(1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)


class HATasmotaMessage:
    """Mock Home Assistant message object."""

    def __init__(self, topic, payload):
        self.topic = topic
        self.payload = payload


async def main_loop(args):
    """Run the main discovery loop."""
    loop = asyncio.get_running_loop()

    async def on_device_discovered(config, mac):
        print(f"\n--- Discovered Device {mac} ---")
        print(json.dumps(config, indent=4, sort_keys=True))
        print("-----------------------------")

    async def on_sensors_discovered(sensors, mac):
        print(f"\n--- Discovered Sensors for {mac} ---")
        for sensor_config, _ in sensors:
            print(sensor_config)
        print("------------------------------------")

    discovery_callback = None

    async def publish(topic, payload, qos, retain):
        pass

    async def subscribe(sub_state, topics):
        nonlocal discovery_callback
        for t in topics.values():
            if "msg_callback" in t:
                discovery_callback = t["msg_callback"]
        return sub_state

    async def unsubscribe(sub_state):
        pass

    tasmota_mqtt = TasmotaMQTTClient(publish, subscribe, unsubscribe)
    discovery = TasmotaDiscovery(args.discovery_topic, tasmota_mqtt)
    await discovery.start_discovery(on_device_discovered, on_sensors_discovered)

    client = mqtt.Client()
    if args.username:
        client.username_pw_set(args.username, args.password)

    if args.tls or args.ca_certs or args.certfile or args.keyfile:
        client.tls_set(
            ca_certs=args.ca_certs,
            certfile=args.certfile,
            keyfile=args.keyfile,
        )
        if args.tls_insecure:
            client.tls_insecure_set(True)

    connection_future = loop.create_future()

    def on_connect(client, userdata, flags, rc):
        if not connection_future.done():
            loop.call_soon_threadsafe(connection_future.set_result, rc)

        if rc == 0:
            logger.info("Connected to MQTT broker")
            topic = f"{args.discovery_topic}/#"
            client.subscribe(topic)
            logger.info(f"Subscribed to {topic}")
        elif connection_future.done():
            logger.error(f"Failed to connect to MQTT broker with result code {rc}")

    def on_message(client, userdata, msg):
        try:
            payload = msg.payload.decode("utf-8")
            if discovery_callback:
                ha_msg = HATasmotaMessage(msg.topic, payload)
                asyncio.run_coroutine_threadsafe(discovery_callback(ha_msg), loop)
        except Exception as err:
            logger.error(f"Error processing message: {err}")

    client.on_connect = on_connect
    client.on_message = on_message

    if not args.host:
        logger.error("No MQTT host provided.")
        return

    try:
        client.connect(args.host, args.port, 60)
    except Exception as err:
        logger.error(f"Could not connect to MQTT broker: {err}")
        return

    client.loop_start()

    try:
        try:
            rc = await asyncio.wait_for(connection_future, timeout=10)
        except asyncio.TimeoutError:
            logger.error("Connection timed out waiting for CONNACK")
            return

        if rc != 0:
            logger.error(f"Failed to connect to MQTT broker with result code {rc}")
            return

        logger.info("Listening for discovery messages... Press Ctrl+C to exit.")
        while True:
            await asyncio.sleep(1)
    except asyncio.CancelledError:
        pass
    finally:
        client.loop_stop()


def main():
    """Parse arguments and start the tool."""
    parser = argparse.ArgumentParser(description="Test tool for Hatasmota discovery")
    parser.add_argument(
        "--host", default="localhost", help="MQTT broker host (default: localhost)"
    )
    parser.add_argument(
        "--port", type=int, default=1883, help="MQTT broker port (default: 1883)"
    )
    parser.add_argument("--username", help="MQTT username")
    parser.add_argument("--password", help="MQTT password")
    parser.add_argument(
        "--discovery-topic",
        default="tasmota/discovery",
        help="Discovery topic prefix (default: tasmota/discovery)",
    )
    parser.add_argument(
        "--tls", action="store_true", help="Enable TLS connection"
    )
    parser.add_argument("--ca-certs", help="Path to CA certificate")
    parser.add_argument("--certfile", help="Path to client certificate")
    parser.add_argument("--keyfile", help="Path to client key")
    parser.add_argument(
        "--tls-insecure", action="store_true", help="Do not verify TLS certificate"
    )

    args = parser.parse_args()

    if args.username and not args.password:
        args.password = getpass.getpass("MQTT Password: ")

    try:
        asyncio.run(main_loop(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()