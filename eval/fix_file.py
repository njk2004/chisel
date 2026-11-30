"""Utility: truncate run_eval_real.py at the duplicate section."""
import os

path = os.path.join(os.path.dirname(__file__), 'run_eval_real.py')
content = open(path, 'r', encoding='utf-8').read()

marker = '\nRuns all 5 baselines: ingest_order'
idx = content.find(marker)
if idx > 0:
    clean = content[:idx].rstrip() + '\n'
    open(path, 'w', encoding='utf-8').write(clean)
    print(f'Fixed: {len(clean.splitlines())} lines')
else:
    # Find last main() sentinel
    sentinel = '\nif __name__ == "__main__":\n    main()\n'
    last_idx = content.rfind(sentinel)
    if last_idx > 0:
        clean = content[:last_idx + len(sentinel)]
        open(path, 'w', encoding='utf-8').write(clean)
        print(f'Fixed via sentinel: {len(clean.splitlines())} lines')
    else:
        print('No duplicate found, file may be clean already')
        lines = content.splitlines()
        print(f'Total lines: {len(lines)}')
        print('Last 5 lines:')
        for l in lines[-5:]:
            print(repr(l))
