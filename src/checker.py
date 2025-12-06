import os
import time
import urllib.request
import json
import boto3
from datetime import datetime

dynamodb = boto3.resource('dynamodb')
sns = boto3.client('sns')

TABLE_NAME = os.getenv('DDB_TABLE', 'UptimeMonitorResults')
TOPIC_ARN = os.getenv('SNS_TOPIC_ARN', '')
MONITOR_URLS = os.getenv('MONITOR_URLS', 'https://example.com')
LATENCY_THRESHOLD_MS = int(os.getenv('LATENCY_THRESHOLD_MS', '2000'))

def check_url(url, timeout=10):
    start = time.time()
    try:
        resp = urllib.request.urlopen(url, timeout=timeout)
        status = resp.getcode()
        latency_ms = int((time.time() - start) * 1000)
        return True, latency_ms, None, status
    except Exception as e:
        return False, None, str(e), None

def save_result(url, success, latency, error, status_code):
    table = dynamodb.Table(TABLE_NAME)
    table.put_item(Item={
        'url': url,
        'timestamp': int(time.time()),
        'iso_timestamp': datetime.utcnow().isoformat() + 'Z',
        'success': bool(success),
        'latency_ms': latency if latency else -1,
        'status_code': status_code,
        'error': error or ''
    })

def notify(url, subject, message):
    if not TOPIC_ARN:
        return
    sns.publish(TopicArn=TOPIC_ARN, Subject=subject, Message=message)

def lambda_handler(event, context):
    urls = [u.strip() for u in MONITOR_URLS.split(',')]
    results = []
    for url in urls:
        success, latency, error, status_code = check_url(url)
        save_result(url, success, latency, error, status_code)

        if not success:
            notify(url, f"[DOWN] {url}", f"{url} is DOWN.\nError: {error}")
        elif latency and latency > LATENCY_THRESHOLD_MS:
            notify(url, f"[SLOW] {url}", f"{url} latency high: {latency} ms")

        results.append({'url': url, 'success': success, 'latency': latency})

    return {'statusCode': 200, 'body': json.dumps(results)}
