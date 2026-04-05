import paho.mqtt.client as mqtt
import time
import random
import json
import threading

client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
client.connect("localhost", 1883, 60)

def send_aqi():
    while True:
        # FAKE AQI DATA + TIMESTAMP
        aqi_data = {
            "aqi": random.randint(30, 150),
            "timestamp": time.time() * 1000,  # ms precision
            "size_bytes": 64 + random.randint(0, 32)  # Variable payload
        }
        
        payload = json.dumps(aqi_data).encode('utf-8')
        topic = f"skysense/aqi/{random.randint(1,5)}"  # Multi-node sim
        
        client.publish(topic, payload)
        
        print(f"📤 SENT AQI:{aqi_data['aqi']} ts:{aqi_data['timestamp']:.0f} sz:{len(payload)}B")
        time.sleep(random.uniform(0.5, 2.5))  # Realistic bursty traffic

threading.Thread(target=send_aqi, daemon=True).start()
client.loop_forever()

