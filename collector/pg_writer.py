import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Json  
def get_conn(dsn):
    return psycopg.connect(dsn, row_factory=dict_row)

def insert_event(conn, sensor_id, dt, value, payload):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO events(sensor_id, dt, value, payload)
            VALUES (%s, %s::timestamptz, %s, %s)
            """,
            (sensor_id, dt, value, Json(payload))
        )
    conn.commit()