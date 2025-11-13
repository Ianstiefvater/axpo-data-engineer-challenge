import json, time
import paho.mqtt.client as mqtt
import psycopg
from settings import *
from s3_writer import get_s3_client, put_ndjson_batch, ensure_bucket
from pg_writer import insert_event
import time, psycopg

DSN = f"host={PG_HOST} port={PG_PORT} user={PG_USER} password={PG_PASSWORD} dbname={PG_DB}"

def connect_with_retry(dsn: str, attempts: int = 30, delay: float = 1.5):
    last_err = None
    for i in range(1, attempts + 1):
        try:
            return psycopg.connect(dsn, connect_timeout=3)
        except Exception as e:
            last_err = e
            print(f"[collector] PG not ready (try {i}/{attempts}): {e}")
            time.sleep(delay)
    raise last_err

def on_connect(client, userdata, flags, rc):
    client.subscribe(MQTT_TOPIC)

def main():
    s3 = get_s3_client(S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY)
    ensure_bucket(s3, S3_BUCKET)

    # PG conn
    conn = connect_with_retry(DSN)

    batch = {}     
    last_flush = time.time()
    last_mv_refresh = time.time()     
    did_initial_mv_refresh = False  

    def on_message(client, userdata, msg):
        nonlocal batch
        d = json.loads(msg.payload.decode("utf-8"))
        sensor_id = d["id"]
        dt = d["dt"]          
        value = d.get("value")
        insert_event(conn, sensor_id, dt, value, d)   
        batch.setdefault(sensor_id, []).append(d)

    client = mqtt.Client()  
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT)
    client.loop_start()

    try:
        while True:
            time.sleep(1)

            # 1) Flush de RAW a S3 cada 30s
            if time.time() - last_flush > 30:
                for sid, records in list(batch.items()):
                    if records:
                        put_ndjson_batch(s3, S3_BUCKET, records, sid)
                        batch[sid] = []
                last_flush = time.time()

            if not did_initial_mv_refresh:
                try:
                    with conn.cursor() as cur:
                        cur.execute("SELECT COUNT(*) FROM events;")
                        cnt = cur.fetchone()[0]
                    if cnt > 50: 
                        with conn.cursor() as cur:
                            cur.execute("REFRESH MATERIALIZED VIEW events_1m;")
                        conn.commit()
                        did_initial_mv_refresh = True
                        last_mv_refresh = time.time()
                        print("[collector] Initial MV refresh done.")
                except Exception as e:
                    print("[collector] initial MV refresh failed:", e)

            if did_initial_mv_refresh and time.time() - last_mv_refresh > 60:
                try:
                    with conn.cursor() as cur:
                        cur.execute("REFRESH MATERIALIZED VIEW CONCURRENTLY events_1m;")
                    conn.commit()
                    print("[collector] MV concurrent refresh done.")
                except Exception as e:
                    print("[collector] MV concurrent refresh failed:", e)
                last_mv_refresh = time.time()
    finally:
        client.loop_stop()
        conn.close()

if __name__ == "__main__":
    main()