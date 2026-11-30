"""Fix corrupted eval files by truncating at duplicate sections."""
import os

BASE = os.path.dirname(os.path.abspath(__file__))

def fix(filename, marker):
    path = os.path.join(BASE, filename)
    content = open(path, 'r', encoding='utf-8').read()
    idx = content.find(marker)
    if idx > 0:
        clean = content[:idx].rstrip() + '\n'
        open(path, 'w', encoding='utf-8').write(clean)
        print(f'Fixed {filename}: {len(clean.splitlines())} lines')
    else:
        print(f'{filename}: marker not found (file may be clean already, {len(content.splitlines())} lines)')

# Fix plot_results.py — the old 'import argparse\nimport json\nimport os' appears after our content
fix('plot_results.py', '\nimport argparse\nimport json\nimport os\n\nimport matplotlib\nmatplotlib.use("Agg")\nimport matplotlib.pyplot as plt\n\nPALETTE')

# Fix run_eval_real.py
fix('run_eval_real.py', '\nRuns all 5 baselines: ingest_order')
