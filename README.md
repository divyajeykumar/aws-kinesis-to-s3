# Kinesis to S3 Lambda Function

Lambda function that reads from multiple Kinesis streams and writes to different S3 buckets. Supports cross-account Kinesis streams.

## Files

- `lambda_function.py` - Main Lambda handler
- `config.py` - Stream-to-bucket mapping configuration
- `requirements.txt` - Python dependencies

## Configuration

Edit `config.py` to define your stream-to-bucket mappings:

```python
STREAM_CONFIGS = [
    {
        "stream_name": "my-stream-1",
        "account_id": "123456789012",  # Optional: for cross-account streams
        "s3_bucket": "my-bucket-1",
        "s3_prefix": "stream1/",  # Optional: prefix for S3 keys
    },
]
```

- `stream_name` - Kinesis stream name (matched against the stream ARN)
- `account_id` - AWS account ID where the stream lives (omit for same-account streams)
- `s3_bucket` - Destination S3 bucket
- `s3_prefix` - Optional prefix for S3 object keys

## S3 Output Format

Records are written in JSON Lines format (one JSON object per line) with date-partitioned keys:

```
s3://bucket/prefix/2024/01/15/14/30/stream-name-20240115-143012-123456.json
```

## IAM Permissions

### Lambda Execution Role

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "logs:CreateLogGroup",
        "logs:CreateLogStream",
        "logs:PutLogEvents"
      ],
      "Resource": "arn:aws:logs:*:*:*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "kinesis:DescribeStream",
        "kinesis:GetRecords",
        "kinesis:GetShardIterator",
        "kinesis:ListShards"
      ],
      "Resource": "arn:aws:kinesis:*:*:stream/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:PutObject",
      "Resource": "arn:aws:s3:::*/*"
    },
    {
      "Effect": "Allow",
      "Action": "sts:AssumeRole",
      "Resource": "arn:aws:iam::*:role/KinesisCrossAccountReadRole"
    }
  ]
}
```

### Cross-Account Access (in external AWS accounts)

Create a role named `KinesisCrossAccountReadRole` in each account that has Kinesis streams:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "kinesis:DescribeStream",
        "kinesis:GetRecords",
        "kinesis:GetShardIterator",
        "kinesis:ListShards"
      ],
      "Resource": "arn:aws:kinesis:*:ACCOUNT_ID:stream/*"
    }
  ],
  "Principal": {
    "AWS": "arn:aws:iam::LAMBDA_ACCOUNT_ID:role/LAMBDA_ROLE_NAME"
  }
}
```

## Deployment

1. Package the Lambda:

```bash
zip -r function.zip lambda_function.py config.py
```

2. Create Lambda function with the packaged zip

3. Add Kinesis event source mappings for each stream:
   - Set batch size (recommended: 100-1000)
   - Set starting position (TRIM_HORIZON or LATEST)
   - Set batch window (e.g., 60 seconds) to batch records before invoking

## Batch Size Notes

- Lambda receives up to `BATCH_SIZE` records per invocation from the event source mapping
- Records are written to S3 in a single file per invocation
- Increase batch size for higher throughput; decrease for lower latency