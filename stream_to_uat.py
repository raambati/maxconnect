"""
DynamoDB Streams -> UAT replicator (Lambda, runs in the PROD account).

Triggered by the stream on a PROD table. For each change it writes the same change to the matching UAT table:
  INSERT / MODIFY -> put_item(NewImage)      REMOVE -> delete_item(Keys)

Environment variables
  TABLE_MAP        JSON  {"<prod table name>": "<uat table name>"}   e.g. {"macp-uk-mgmt-prod-agent-state": "macp-uk-mgmt-uat-agent-state"}
  TARGET_ROLE_ARN  role in the UAT account that this Lambda assumes (needs PutItem/DeleteItem + KMS on the UAT tables)
  TARGET_REGION    default eu-west-2
  SKIP_TEST        "true" (default) skips the t.* test agents

Set the event source mapping with FunctionResponseTypes=["ReportBatchItemFailures"] so one bad record does not block the stream.
"""
import json, os, re, time
import boto3
from boto3.dynamodb.types import TypeDeserializer

TABLE_MAP = json.loads(os.environ.get("TABLE_MAP", "{}"))
ROLE_ARN = os.environ.get("TARGET_ROLE_ARN", "")
REGION = os.environ.get("TARGET_REGION", "eu-west-2")
SKIP_TEST = os.environ.get("SKIP_TEST", "true").lower() == "true"
TEST_AGENT = re.compile(r"^t\.(bm|bg|bgm|b|b2|mind|basic)@", re.I)
_des = TypeDeserializer()
_cache = {"res": None, "exp": 0}

def _dynamo():
    now = time.time()
    if _cache["res"] and now < _cache["exp"]:
        return _cache["res"]
    if ROLE_ARN:
        c = boto3.client("sts").assume_role(RoleArn=ROLE_ARN, RoleSessionName="stream-to-uat", DurationSeconds=3600)["Credentials"]
        res = boto3.resource("dynamodb", region_name=REGION, aws_access_key_id=c["AccessKeyId"],
                             aws_secret_access_key=c["SecretAccessKey"], aws_session_token=c["SessionToken"])
        _cache["exp"] = now + 3000
    else:                                    # same-account / local testing
        res = boto3.resource("dynamodb", region_name=REGION); _cache["exp"] = now + 3000
    _cache["res"] = res
    return res

def _plain(image):
    return {k: _des.deserialize(v) for k, v in image.items()}

def lambda_handler(event, context):
    failures = []
    for rec in event.get("Records", []):
        seq = rec["dynamodb"].get("SequenceNumber")
        try:
            src = rec["eventSourceARN"].split("/")[1]
            dst = TABLE_MAP.get(src)
            if not dst:
                print(f"no mapping for {src}, skipped"); continue
            table = _dynamo().Table(dst)
            d = rec["dynamodb"]
            if rec["eventName"] == "REMOVE":
                table.delete_item(Key=_plain(d["Keys"]))
            else:
                item = _plain(d["NewImage"])
                if SKIP_TEST and any(isinstance(v, str) and TEST_AGENT.match(v) for v in item.values()):
                    continue
                table.put_item(Item=item)
        except Exception as e:
            print(f"failed {seq}: {e}")
            failures.append({"itemIdentifier": seq})
    return {"batchItemFailures": failures}
