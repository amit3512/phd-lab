import json
import paho.mqtt.client as mqtt

# Use "127.0.0.1" if the broker runs locally on Jetson 6, or "172.22.251.251"
BROKER_IP = "127.0.0.1"
BROKER_PORT = 1883
TOPIC = "sensors/jetson1/data"


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0 or getattr(reason_code, "is_failure", False) is False:
        print(f"Connected to broker at {BROKER_IP}:{BROKER_PORT}")
        client.subscribe(TOPIC, qos=1)
        print(f"Subscribed to topic '{TOPIC}'")
    else:
        print(f"Failed to connect to broker: {reason_code}")


def on_message(client, userdata, msg):
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        print(f"Invalid payload on {msg.topic}: {exc}")
        return

    temp = data.get("temperature")
    pressure = data.get("pressure")
    timestamp = data.get("timestamp")

    status = "OK"
    if temp is not None and temp > 50:
        status = "HIGH TEMP ALERT!"

    print(f"Time: {timestamp}, Temp: {temp}°C, Pressure: {pressure} hPa -> {status}")

    lat = data.get("latitude")
    lon = data.get("longitude")
    alt = data.get("altitude")
    speed = data.get("speed")

    if lat is not None and lon is not None:
        print(f"GPS -> Lat: {lat}, Lon: {lon}, Alt: {alt} m, Speed: {speed} m/s")
    else:
        print("GPS data not available")


def main():
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="jetson6_collector"
    )
    client.on_connect = on_connect
    client.on_message = on_message

    client.connect(BROKER_IP, BROKER_PORT, keepalive=60)
    client.loop_forever()


if __name__ == "__main__":
    main()