import json

paths = [
    r'c:\chisel\eval\results\paper\workload_agg\agg_cache8g.json',
    r'c:\chisel\eval\results\paper\workload_agg\eval_results_real.json',
    r'c:\chisel\eval\results\paper\rep1\eval_results_real.json'
]

for p in paths:
    print('Checking:', p)
    try:
        with open(p) as f:
            data = json.load(f)
        for r in data:
            if r.get('baseline') in ['pixels_style', 'chisel']:
                print(f"  Baseline: {r['baseline']}")
                spill_keys = {k: v for k, v in r.items() if 'spill' in k.lower()}
                print('    Spill keys:', spill_keys)
                disk_keys = {k: v for k, v in r.items() if 'disk' in k.lower()}
                print('    Disk keys:', disk_keys)
                spark_keys = {k: v for k, v in r.items() if 'spark' in k.lower()}
                print('    Spark keys:', spark_keys)
    except Exception as e:
        print('    Error:', e)

