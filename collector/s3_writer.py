import io, json, datetime, re
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

def slugify(s: str) -> str:
    s = s.strip().lower()
    s = re.sub(r'\s+', '_', s)           
    s = re.sub(r'[^a-z0-9_\-]', '', s)  
    return s or "unknown"

def get_s3_client(endpoint, access_key, secret_key):
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

def ensure_bucket(s3, bucket):
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchBucket", "NotFound"):
            s3.create_bucket(Bucket=bucket)
        else:
            raise

def put_ndjson_batch(s3, bucket, records, sensor_id):
    if not records:
        return
    now = datetime.datetime.utcnow()
    sensor_key = slugify(sensor_id)  # <<< clave del fix
    key = f"raw/dt={now:%Y-%m-%d}/sensor_id={sensor_key}/events-{now:%H}.ndjson"
    body = "\n".join(json.dumps(r) for r in records) + "\n"
    s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/x-ndjson")