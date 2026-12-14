import network
import time
import json
import machine
import uasyncio as asyncio
from machine import Pin, ADC, time_pulse_us
from umqtt.simple import MQTTClient

# ================= KONFIGURASI =================
NIM = "2420304005"
WIFI_SSID = "nisa"
WIFI_PASS = "876543211"

MQTT_BROKER = "broker.emqx.io"
MQTT_PORT = 1883
CLIENT_ID = f"esp32_uas_{2420304005}"

TOPIC_TELEMETRY = f"trjt/uas/{2420304005}/telemetry"
TOPIC_POMPA = f"trjt/uas/{2420304005}/pompa"
TOPIC_OTA = f"trjt/uas/{2420304005}/ota"

# ================= PIN HARDWARE =================
led = Pin(2, Pin.OUT)
pompa = Pin(32, Pin.OUT)   # Buzzer (simulasi pompa) di Pin 32
trig = Pin(5, Pin.OUT)
echo = Pin(18, Pin.IN)

adc_soil = ADC(Pin(34))
adc_soil.atten(ADC.ATTN_11DB)  # Rentang pembacaan 0 - 3.3V

# Kalibrasi Sensor Kelembapan Tanah
SOIL_DRY = 3500  # Nilai ADC saat kering di udara
SOIL_WET = 1200  # Nilai ADC saat dicelup air

# ================= VARIABEL STATUS =================
led_mode = "STARTUP"        # STARTUP, NORMAL, MQTT_TX, MANUAL_PUMP
pump_status = False         # False = OFF, True = ON
manual_override = False
manual_end_time = 0
mqtt_client = None

try:
    with open("version.txt", "r") as f:
        APP_VERSION = f.read().strip()
except:
    APP_VERSION = "1.0"

# ================= FUNGSI SENSOR & AKTUATOR =================
def set_pump(state):
    global pump_status
    pump_status = state
    pompa.value(1 if state else 0)

def read_moisture():
    raw = adc_soil.read()
    pct = (SOIL_DRY - raw) * 100 / (SOIL_DRY - SOIL_WET)
    return round(max(0.0, min(100.0, pct)), 1)

def read_plant_height():
    trig.value(0)
    time.sleep_us(2)
    trig.value(1)
    time.sleep_us(10)
    trig.value(0)
    
    duration = time_pulse_us(echo, 1, 30000)
    if duration < 0:
        return 0.0
    distance_cm = (duration * 0.0343) / 2
    height_cm = 50.0 - distance_cm
    return round(max(0.0, min(50.0, height_cm)), 1)

def get_thresholds(height):
    if height < 10:
        return 65, 75
    elif height < 20:
        return 55, 65
    elif height < 30:
        return 45, 55
    else:
        return 40, 50

# ================= CALLBACK MQTT =================
def mqtt_callback(topic, msg):
    global manual_override, manual_end_time, led_mode
    topic_str = topic.decode()
    payload = msg.decode().strip().upper()
    print(f"Pesan masuk [{topic_str}]: {payload}")

    if topic_str == TOPIC_POMPA:
        if payload in ["ON", "1", "TRUE"]:
            manual_override = True
            manual_end_time = time.ticks_add(time.ticks_ms(), 10000)  # 10 detik
            set_pump(True)
            led_mode = "MANUAL_PUMP"
            print("Buzzer/Pompa Manual ON selama 10 detik")
        elif payload in ["OFF", "0", "FALSE"]:
            manual_override = False
            set_pump(False)
            led_mode = "NORMAL"
            print("Buzzer/Pompa Manual dimatikan")

    elif topic_str == TOPIC_OTA:
        if payload == "UPDATE":
            print("Perintah OTA diterima! Restarting untuk update...")
            time.sleep(1)
            machine.reset()

# ================= TASK ASYNCIO =================
async def task_led():
    global led_mode
    while True:
        if led_mode == "STARTUP":
            led.value(not led.value())
            await asyncio.sleep(0.2)
            
        elif led_mode == "MANUAL_PUMP":
            led.value(1)  # Menyala terus selama pompa manual hidup
            await asyncio.sleep(0.1)
            
        elif led_mode == "MQTT_TX":
            # Kedip cepat 4 kali (interval 0,25 detik)
            for _ in range(4):
                led.value(1)
                await asyncio.sleep(0.125)
                led.value(0)
                await asyncio.sleep(0.125)
            led_mode = "MANUAL_PUMP" if manual_override else "NORMAL"
            
        else:  # NORMAL
            led.value(not led.value())
            await asyncio.sleep(1.0)

async def task_control_loop():
    global manual_override, led_mode
    while True:
        if manual_override:
            if time.ticks_diff(manual_end_time, time.ticks_ms()) <= 0:
                manual_override = False
                set_pump(False)
                led_mode = "NORMAL"
                print("Timer 10 detik selesai. Kembali ke mode otomatis.")
        else:
            height = read_plant_height()
            moisture = read_moisture()
            th_on, th_off = get_thresholds(height)
            
            if not pump_status and moisture < th_on:
                set_pump(True)
            elif pump_status and moisture >= th_off:
                set_pump(False)
                
        await asyncio.sleep(0.2)

async def task_telemetry():
    global led_mode, mqtt_client
    while True:
        await asyncio.sleep(3.0)  # Kirim setiap 3 detik
        
        height = read_plant_height()
        moisture = read_moisture()
        th_on, th_off = get_thresholds(height)
        
        data = {
            "nim": NIM,
            "version": APP_VERSION,
            "tinggi_tanaman": height,
            "kelembapan": moisture,
            "status_pompa": "ON" if pump_status else "OFF",
            "threshold_on": th_on,
            "threshold_off": th_off
        }
        
        try:
            mqtt_client.publish(TOPIC_TELEMETRY, json.dumps(data))
            print("Terkirim:", data)
            if not manual_override:
                led_mode = "MQTT_TX"
        except Exception as e:
            print("Gagal publish MQTT:", e)

async def task_mqtt_listener():
    global mqtt_client
    while True:
        try:
            mqtt_client.check_msg()
        except Exception as e:
            print("Reconnect MQTT...", e)
            try:
                mqtt_client.connect()
                mqtt_client.subscribe(TOPIC_POMPA)
                mqtt_client.subscribe(TOPIC_OTA)
            except:
                pass
        await asyncio.sleep(0.1)

async def main():
    global led_mode, mqtt_client
    set_pump(False)
    
    asyncio.create_task(task_led())
    
    wlan = network.WLAN(network.STA_IF)
    if not wlan.isconnected():
        wlan.active(False)
        await asyncio.sleep(0.5)
        wlan.active(True)
        await asyncio.sleep(0.5)
        wlan.connect(WIFI_SSID, WIFI_PASS)
        while not wlan.isconnected():
            await asyncio.sleep(0.2)
            
    led_mode = "NORMAL"
    print(f"Sistem siap! Versi Firmware: {APP_VERSION}")
    
    mqtt_client = MQTTClient(CLIENT_ID, MQTT_BROKER, port=MQTT_PORT)
    mqtt_client.set_callback(mqtt_callback)
    mqtt_client.connect()
    mqtt_client.subscribe(TOPIC_POMPA)
    mqtt_client.subscribe(TOPIC_OTA)
    
    await asyncio.gather(
        task_control_loop(),
        task_telemetry(),
        task_mqtt_listener()
    )

asyncio.run(main())
