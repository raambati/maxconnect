#!/usr/bin/env python3
"""
Copy the small Phase 2 DynamoDB tables from one account to another (Dev -> UAT).

SAFE BY DEFAULT: without --apply nothing is written; it only reports what it would do.

What it copies (default):   queue-priority-config, config, instance-details
What it NEVER copies unless you name it with --tables:
    agent-state, queue-state   (live Phase 1 feed; UAT must run its own)
    decision-log, demand-counters, priority-scores (rebuilt in UAT: run priority_calc after loading config)

Test data is always dropped: the t.* test agents and anything tagged layer3-demo / logged-suite.

Usage (CloudShell):
  python3 sync_tables.py --src-profile dev --dst-profile uat --region eu-west-2 \
      --src-prefix mc-dev --dst-prefix mc-uat            # dry run
  ... add --apply to write

If the UAT table names differ from the prefix pattern, pass --map '{"srcTable":"dstTable"}'.
If instance IDs differ between source and target, pass --instance-map '{"oldId":"newId"}'.
The target tables MUST already exist (created by the Terraform pipeline), with their KMS key.
"""
import argparse, json, re, sys
import boto3

TEST_AGENT = re.compile(r"^t\.(bm|bg|bgm|b|b2|mind|basic)@", re.I)
TEST_TAGS = ("layer3-demo", "logged-suite")

DEFAULT_TABLES = {                       # key: (source name template, target name template)
    "queue-priority-config": ("{p}-queue-priority-config",),
    "config":                ("{p}-config",),
    "instance-details":      ("macp-uk-mgmt-{e}-instance-details",),
}
# Live Phase 1 tables: only for the ONE-OFF first load before the stream is switched on.
EXTRA_TABLES = {
    "agent-state": ("macp-uk-mgmt-{e}-agent-state",),
    "queue-state": ("macp-uk-mgmt-{e}-queue-state",),
}
ALL_TABLES = {**DEFAULT_TABLES, **EXTRA_TABLES}

def is_test(item):
    for v in item.values():
        if isinstance(v, str):
            if TEST_AGENT.match(v) or any(t in v for t in TEST_TAGS):
                return True
    return False

def remap(obj, imap):
    if not imap: return obj
    if isinstance(obj, str):
        for a, b in imap.items(): obj = obj.replace(a, b)
        return obj
    if isinstance(obj, dict): return {k: remap(v, imap) for k, v in obj.items()}
    if isinstance(obj, list): return [remap(v, imap) for v in obj]
    return obj

def scan_all(table):
    kw = {}
    while True:
        r = table.scan(**kw)
        yield from r["Items"]
        if "LastEvaluatedKey" not in r: break
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--src-profile"); ap.add_argument("--dst-profile")
    ap.add_argument("--region", default="eu-west-2")
    ap.add_argument("--src-prefix", default="mc-dev"); ap.add_argument("--dst-prefix", default="mc-uat")
    ap.add_argument("--src-env", default="dev"); ap.add_argument("--dst-env", default="uat")
    ap.add_argument("--tables", nargs="*", default=list(DEFAULT_TABLES))
    ap.add_argument("--map", default="{}"); ap.add_argument("--instance-map", default="{}")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    tmap = json.loads(a.map); imap = json.loads(a.instance_map)
    src = boto3.Session(profile_name=a.src_profile, region_name=a.region).resource("dynamodb")
    dst = boto3.Session(profile_name=a.dst_profile, region_name=a.region).resource("dynamodb")

    for key in a.tables:
        if key not in ALL_TABLES:
            print(f"!! {key}: not a known table key, skipped (known: {', '.join(ALL_TABLES)})"); continue
        tmpl = ALL_TABLES[key][0]
        s_name = tmpl.format(p=a.src_prefix, e=a.src_env)
        d_name = tmpl.format(p=a.dst_prefix, e=a.dst_env)
        s_name = tmap.get(s_name, s_name) if s_name in tmap else s_name
        d_name = tmap.get(s_name, d_name)
        try:
            items = list(scan_all(src.Table(s_name)))
        except Exception as e:
            print(f"!! cannot read {s_name}: {e}"); continue
        keep = [remap(i, imap) for i in items if not is_test(i)]
        print(f"{s_name} -> {d_name}: read {len(items)}, dropped test {len(items)-len(keep)}, to write {len(keep)}")
        if not a.apply: continue
        try:
            dst.meta.client.describe_table(TableName=d_name)
        except Exception as e:
            print(f"!! target {d_name} not found or no access: {e}"); continue
        with dst.Table(d_name).batch_writer(overwrite_by_pkeys=None) as bw:
            for i in keep: bw.put_item(Item=i)
        print(f"   wrote {len(keep)} items to {d_name}")
    if not a.apply: print("\nDRY RUN: nothing written. Add --apply to write.")

if __name__ == "__main__":
    main()
