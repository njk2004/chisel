path = r'c:\chisel\eval\paper_figures_final.py'
with open(path, 'r', encoding='utf-8') as f:
    content = f.read()

# Normalise to \n for matching
content_n = content.replace('\r\n', '\n').replace('\r', '\n')

old = (
    '    axes[0].set_yscale("log")\n'
    '    ing, ch = sorted(pts["ingest_order"])[-1], sorted(pts["chisel"])[-1]\n'
    '    axes[0].annotate("", xy=(ch[0], ch[1] * 1.3), xytext=(ing[0], ing[1] / 1.3),\n'
    '                     arrowprops=dict(arrowstyle="<->", color=HIGHLIGHT, lw=0.8))\n'
    '    axes[0].text(ch[0] - 0.12, 7, f"{ing[1] / ch[1]:.0f}x\\nless", ha="right", va="center",\n'
    '                 fontsize=6.6, color=HIGHLIGHT, fontweight="bold")'
)

new = (
    '    axes[0].set_yscale("log")\n'
    '    ing, ch = sorted(pts["ingest_order"])[-1], sorted(pts["chisel"])[-1]\n'
    '    # Arrow anchored exactly at Ingest-Order and CHISEL data points so it\n'
    '    # cannot be visually confused with Static-Sort (~40 GB on the log axis).\n'
    '    axes[0].annotate("", xy=(ch[0], ch[1]), xytext=(ing[0], ing[1]),\n'
    '                     arrowprops=dict(arrowstyle="<->", color=HIGHLIGHT, lw=0.8,\n'
    '                                     shrinkA=3, shrinkB=3))\n'
    '    # Label placed between the two endpoints on the log axis\n'
    '    import math\n'
    '    mid_y = math.exp((math.log(ing[1]) + math.log(ch[1])) / 2)\n'
    '    axes[0].text(ch[0] - 0.12, mid_y, f"{ing[1] / ch[1]:.0f}x less\\n(vs Ingest-Order)",\n'
    '                 ha="right", va="center",\n'
    '                 fontsize=6.0, color=HIGHLIGHT, fontweight="bold")'
)

if old in content_n:
    result = content_n.replace(old, new)
    with open(path, 'w', encoding='utf-8', newline='\n') as f:
        f.write(result)
    print('SUCCESS: file updated')
else:
    print('NOT FOUND')
    # Try to show what the lines look like
    for i, line in enumerate(content_n.splitlines(), 1):
        if 200 <= i <= 215:
            print(i, repr(line))

