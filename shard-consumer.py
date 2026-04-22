import boto3
import json
import time
import logging
from datetime import datetime, timezone

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger(__name__)

STREAM_NAME    = 'demo-stream'
APP_NAME       = 'demo-consumer'       # DynamoDB table name for checkpoints
REGION         = 'us-east-1'
POLL_INTERVAL  = 1.0                   # seconds between GetRecords calls
CHECKPOINT_EVERY = 10                  # checkpoint after every N records

kinesis  = boto3.client('kinesis',  region_name=REGION)
dynamodb = boto3.resource('dynamodb', region_name=REGION)


# ── Checkpoint helpers (DynamoDB) ─────────────────────────────────────────────

def ensure_checkpoint_table():
    """Create checkpoint table if it doesn't exist."""
    table_names = [t.name for t in dynamodb.tables.all()]
    if APP_NAME not in table_names:
        log.info(f"Creating checkpoint table: {APP_NAME}")
        table = dynamodb.create_table(
            TableName=APP_NAME,
            KeySchema=[{'AttributeName': 'shard_id', 'KeyType': 'HASH'}],
            AttributeDefinitions=[{'AttributeName': 'shard_id', 'AttributeType': 'S'}],
            BillingMode='PAY_PER_REQUEST'
        )
        table.wait_until_exists()
    return dynamodb.Table(APP_NAME)


def load_checkpoint(table, shard_id):
    """Return last checkpointed sequence number, or None."""
    resp = table.get_item(Key={'shard_id': shard_id})
    return resp.get('Item', {}).get('sequence_number')


def save_checkpoint(table, shard_id, sequence_number):
    table.put_item(Item={
        'shard_id': shard_id,
        'sequence_number': sequence_number,
        'updated_at': datetime.now(timezone.utc).isoformat()
    })
    log.info(f"Checkpointed shard {shard_id} @ {sequence_number}")


# ── Shard iterator ────────────────────────────────────────────────────────────

def get_shard_iterator(shard_id, checkpoint):
    """Resume from checkpoint, or start at TRIM_HORIZON if no checkpoint."""
    if checkpoint:
        log.info(f"Resuming shard {shard_id} after sequence {checkpoint}")
        return kinesis.get_shard_iterator(
            StreamName=STREAM_NAME,
            ShardId=shard_id,
            ShardIteratorType='AFTER_SEQUENCE_NUMBER',
            StartingSequenceNumber=checkpoint
        )['ShardIterator']
    else:
        log.info(f"No checkpoint for {shard_id}, starting at TRIM_HORIZON")
        return kinesis.get_shard_iterator(
            StreamName=STREAM_NAME,
            ShardId=shard_id,
            ShardIteratorType='TRIM_HORIZON'
        )['ShardIterator']


# ── Record processor ──────────────────────────────────────────────────────────

def process_record(record):
    """Your business logic goes here."""
    data = json.loads(record['Data'])
    seq  = record['SequenceNumber']
    log.info(f"  seq={seq[-8:]}…  data={data}")
    return seq


# ── Shard consumer loop ───────────────────────────────────────────────────────

def consume_shard(shard_id, table):
    checkpoint    = load_checkpoint(table, shard_id)
    shard_iter    = get_shard_iterator(shard_id, checkpoint)
    records_since_checkpoint = 0
    last_seq      = checkpoint

    while True:
        try:
            resp   = kinesis.get_records(ShardIterator=shard_iter, Limit=100)
            records = resp.get('Records', [])

            for record in records:
                last_seq = process_record(record)
                records_since_checkpoint += 1

                if records_since_checkpoint >= CHECKPOINT_EVERY:
                    save_checkpoint(table, shard_id, last_seq)
                    records_since_checkpoint = 0

            # Advance iterator; None means shard is closed (resharded)
            shard_iter = resp.get('NextShardIterator')
            if not shard_iter:
                log.info(f"Shard {shard_id} closed (resharded?). Checkpointing and exiting.")
                if last_seq:
                    save_checkpoint(table, shard_id, last_seq)
                break

            if not records:
                time.sleep(POLL_INTERVAL)

        except kinesis.exceptions.ExpiredIteratorException:
            # Iterator went stale (> 5 min idle) — refresh from last checkpoint
            log.warning(f"Iterator expired for {shard_id}, refreshing from checkpoint")
            checkpoint = load_checkpoint(table, shard_id)
            shard_iter = get_shard_iterator(shard_id, checkpoint)


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    table  = ensure_checkpoint_table()
    shards = kinesis.list_shards(StreamName=STREAM_NAME)['Shards']
    log.info(f"Found {len(shards)} shard(s) on '{STREAM_NAME}'")

    # For demo: process shards sequentially
    # For production: use threading.Thread or multiprocessing per shard
    for shard in shards:
        consume_shard(shard['ShardId'], table)


if __name__ == '__main__':
    main()
