path = r'c:\chisel\paper\ieee6\chisel_6page.tex'
with open(path, 'r', encoding='utf-8') as f:
    content = f.read()

content_n = content.replace('\r\n', '\n').replace('\r', '\n')

# ---- FIX 1: Rewrite time -- clarify 3984 (average) vs 3567 (rep 1) ----
# Current text:
#   "The three rewrites took 3984~s on average, read 17.8~GB and wrote 8.0~GB, ...
#    Rewrite time also grew faster than the data, from 82~s at 0.24~GB to 3567~s at 2.97~GB"
# Fix: clarify that 3984 is the average over both runs, and 3567 is rep1 total.

old1 = (
    "The three rewrites took 3984~s on average, read 17.8~GB and wrote 8.0~GB, "
    "against 957~s for one static sort written by the same code. "
    "In bytes they pay off, since \\chisel{} read 58.3~GB less than \\ingest{} (net of cache fills) "
    "while its rewrites moved 25.8~GB. In wall-clock time they do not, at least within 375 queries. "
    "The queries finished 360~s sooner than on ingest-order files, against about an hour of rewriting, "
    "which would take several thousand queries to recover. "
    "Rewrite time also grew faster than the data, from 82~s at 0.24~GB to 3567~s at 2.97~GB, "
    "most likely because the sort spills once it no longer fits the 4~GB heap. "
    "The laptop was not dedicated to the runs, and single rewrites varied between 694 and 2467~s."
)

new1 = (
    "The three rewrites totalled 3,567~s in the first run and 4,401~s in the second, "
    "an average of 3,984~s per run, against 957~s for one static sort written by the same code. "
    "Each rewrite read the full dataset twice (source + destination) and wrote one sorted copy. "
    "In bytes the rewrites pay off, since \\chisel{} read 58.3~GB less than \\ingest{} "
    "(net of cache fills) while its rewrites moved 25.8~GB. "
    "In wall-clock time they do not, at least within 375 queries. "
    "The queries finished 360~s sooner than on ingest-order files, against about an hour of rewriting, "
    "which would take several thousand queries to recover. "
    "Rewrite time also grew faster than the data, from 82~s at 0.24~GB to 3,567~s (rep.\\ 1 total) "
    "at 2.97~GB, most likely because the sort spills once it no longer fits the 4~GB heap. "
    "The laptop was not dedicated to the runs, and individual rewrites varied between 694 and 2,467~s."
)

# ---- FIX 2: Cache memory 4.9 GB with a 4 GB heap ----
# Current: "The cache occupies 4.9~GB of Spark memory for the whole run, whereas \\chisel{} keeps..."
# The 4.9 GB is Spark managed/off-heap memory (not JVM heap), so add a clarification.

old2 = (
    "The cache occupies 4.9~GB of Spark memory for the whole run, whereas \\chisel{} keeps "
    "its sorted copies in object storage, which costs far less per GB, and needs memory only briefly."
)

new2 = (
    "The cache occupies 4.9~GB in Spark's managed (off-heap) memory for the whole run---more than "
    "the 4~GB JVM heap because Spark allocates column data in off-heap buffers---whereas \\chisel{} "
    "keeps its sorted copies in object storage, which costs far less per GB, and needs memory only briefly."
)

# ---- FIX 3: Cache fills not counted in Table 1 storage column ----
# Current Table 1 footnote: "$\pm$: standard deviation; $^\ast$one run."
# Add clarification that the Storage (GB) column is query reads only.

old3 = (
    "\\multicolumn{6}{@{}l}{\\scriptsize $\\pm$: standard deviation; $^\\ast$one run.}"
)

new3 = (
    "\\multicolumn{6}{@{}l}{\\scriptsize $\\pm$: std.\ dev.\ over two runs; $^\\ast$one run; "
    "Storage = query reads only (excludes cache-fill and rewrite I/O).}"
)

fixes = [
    ("FIX 1 (rewrite time)", old1, new1),
    ("FIX 2 (cache memory)", old2, new2),
    ("FIX 3 (cache fills footnote)", old3, new3),
]

result = content_n
for name, old, new in fixes:
    if old in result:
        result = result.replace(old, new)
        print(f'{name}: OK')
    else:
        print(f'{name}: NOT FOUND -- checking snippets')
        # Print first 80 chars of old to debug
        snippet = old[:80]
        if snippet in result:
            print(f'  Snippet found, but full string did not match')
        else:
            print(f'  Snippet also NOT found: {repr(snippet)}')

with open(path, 'w', encoding='utf-8', newline='\n') as f:
    f.write(result)
print('Done writing tex file')

