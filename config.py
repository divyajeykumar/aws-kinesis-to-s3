# Kinesis to S3 mapping configuration
# Each entry maps a Kinesis stream to an S3 bucket
# account_id is optional - only needed for cross-account access

STREAM_CONFIGS = [
    {
        "stream_name": "my-stream-1",
        "account_id": "123456789012",  # Optional: for cross-account streams
        "s3_bucket": "my-bucket-1",
        "s3_prefix": "stream1/",  # Optional: prefix for S3 keys
    },
    {
        "stream_name": "my-stream-2",
        "account_id": None,  # Same account as Lambda
        "s3_bucket": "my-bucket-2",
        "s3_prefix": "stream2/",
    },
    {
        "stream_name": "my-stream-3",
        "account_id": "987654321098",
        "s3_bucket": "my-bucket-3",
        "s3_prefix": "stream3/",
    },
]

# Batch size for Kinesis GetRecords (max 10000, default 100)
BATCH_SIZE = 100