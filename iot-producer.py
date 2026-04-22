import boto3, json, time, random, uuid
from datetime import datetime, timezone

kinesis = boto3.client('kinesis', region_name='us-east-1')
STREAM_NAME = 'demo-stream'
DEVICES = [f'sensor-{i:03d}' for i in range(10)]

def main():
    while True:
        device = random.choice(DEVICES)
        record = {
            'device_id': device,
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'temperature': round(random.gauss(72, 5), 2),
            'humidity': round(random.uniform(30, 80), 2),
            'pressure': round(random.gauss(1013, 10), 2)
        }
        kinesis.put_record(
            StreamName=STREAM_NAME,
            Data=json.dumps(record),
            PartitionKey=device  # shard affinity per device
        )
        print(f"Sent: {record}")
        time.sleep(1)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('\nStopped.')
