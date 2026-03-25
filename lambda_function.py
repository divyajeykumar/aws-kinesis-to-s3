import json
import base64
import boto3
import logging
from datetime import datetime, timezone
from config import STREAM_CONFIGS, BATCH_SIZE

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Cache for cross-account STS clients
_sts_clients = {}
_s3_clients = {}


def get_s3_client(account_id=None):
    """Get an S3 client, optionally assuming a role for cross-account access."""
    if account_id is None:
        if "default" not in _s3_clients:
            _s3_clients["default"] = boto3.client("s3")
        return _s3_clients["default"]

    if account_id not in _s3_clients:
        sts = boto3.client("sts")
        role_arn = f"arn:aws:iam::{account_id}:role/KinesisCrossAccountReadRole"
        
        try:
            response = sts.assume_role(
                RoleArn=role_arn,
                RoleSessionName="kinesis-to-s3-session"
            )
            credentials = response["Credentials"]
            _s3_clients[account_id] = boto3.client(
                "s3",
                aws_access_key_id=credentials["AccessKeyId"],
                aws_secret_access_key=credentials["SecretAccessKey"],
                aws_session_token=credentials["SessionToken"],
            )
            logger.info(f"Assumed role for account {account_id}")
        except Exception as e:
            logger.error(f"Failed to assume role for account {account_id}: {e}")
            raise

    return _s3_clients[account_id]


def get_stream_config(stream_arn):
    """Get configuration for a given stream ARN."""
    for config in STREAM_CONFIGS:
        if config["stream_name"] in stream_arn:
            return config
    return None


def decode_kinesis_record(record):
    """Decode a single Kinesis record from base64."""
    payload = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")
    return payload


def write_to_s3(s3_client, bucket, prefix, records, stream_name):
    """Write decoded records to S3 as JSON (one object per line)."""
    now = datetime.now(timezone.utc)
    timestamp = now.strftime("%Y/%m/%d/%H/%M")
    
    key = f"{prefix}{timestamp}/{stream_name}-{now.strftime('%Y%m%d-%H%M%S')}-{now.microsecond}.json"
    
    # Join records with newlines (JSON Lines format)
    content = "\n".join(records)
    
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=content.encode("utf-8"),
        ContentType="application/x-ndjson",
    )
    
    logger.info(f"Wrote {len(records)} records to s3://{bucket}/{key}")
    return key


def lambda_handler(event, context):
    """
    Lambda handler triggered by Kinesis event source mappings.
    
    Expected event format:
    {
        "Records": [
            {
                "kinesis": {
                    "kinesisSchemaVersion": "1.0",
                    "partitionKey": "...",
                    "sequenceNumber": "...",
                    "data": "base64-encoded-data",
                    "approximateArrivalTimestamp": ...
                },
                "eventSource": "aws:kinesis",
                "eventVersion": "1.0",
                "eventID": "...",
                "eventName": "aws:kinesis:record",
                "invokeIdentityArn": "...",
                "awsRegion": "...",
                "eventSourceARN": "arn:aws:kinesis:region:account:stream/stream-name"
            }
        ]
    }
    """
    logger.info(f"Received {len(event.get('Records', []))} Kinesis records")
    
    # Get the stream ARN from the first record
    if not event.get("Records"):
        logger.warning("No records in event")
        return {"statusCode": 200, "body": "No records"}
    
    stream_arn = event["Records"][0]["eventSourceARN"]
    config = get_stream_config(stream_arn)
    
    if not config:
        logger.error(f"No configuration found for stream: {stream_arn}")
        raise ValueError(f"Unknown stream: {stream_arn}")
    
    # Decode all records
    decoded_records = []
    for record in event["Records"]:
        try:
            decoded = decode_kinesis_record(record)
            decoded_records.append(decoded)
        except Exception as e:
            logger.error(f"Failed to decode record: {e}")
            # Continue processing other records
    
    if not decoded_records:
        logger.warning("No valid records to process")
        return {"statusCode": 200, "body": "No valid records"}
    
    # Get S3 client (with cross-account support if configured)
    s3_client = get_s3_client(config.get("account_id"))
    
    # Write to S3
    s3_key = write_to_s3(
        s3_client=s3_client,
        bucket=config["s3_bucket"],
        prefix=config.get("s3_prefix", ""),
        records=decoded_records,
        stream_name=config["stream_name"],
    )
    
    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "Success",
            "records_processed": len(decoded_records),
            "s3_key": s3_key,
        }),
    }