import boto3, json, time

kinesis = boto3.client('kinesis', region_name='us-east-1')
STREAM_NAME = 'demo-stream'

shards = kinesis.describe_stream(StreamName=STREAM_NAME)['StreamDescription']['Shards']
iterators = [
    kinesis.get_shard_iterator(
        StreamName=STREAM_NAME,
        ShardId=shard['ShardId'],
        ShardIteratorType='TRIM_HORIZON'
    )['ShardIterator']
    for shard in shards
]

def main():
    global iterators
    while iterators:
        next_iterators = []
        for it in iterators:
            response = kinesis.get_records(ShardIterator=it, Limit=1)
            for record in response['Records']:
                data = json.loads(record['Data'])
                # print(json.dumps(record, default=str))
                print(json.dumps(data))
                time.sleep(1)
            if response.get('NextShardIterator'):
                next_iterators.append(response['NextShardIterator'])
        iterators = next_iterators


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('\nStopped.')
