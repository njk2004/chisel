import zipfile, os

zip_path = r'C:\chisel\paper\__Adaptive__Budget_Aware_Layout_Reorganization_for_Cloud_Parquet_Data_Lakes__5_.zip'
with zipfile.ZipFile(zip_path, 'r') as z:
    base = z.read('chisel_6page1.tex').decode('utf-8')

# The 3 modifications to apply to chisel_6page1:
# 1. Table 1 footnote
old_fn = r'\multicolumn{6}{@{}l}{\scriptsize $\pm$: standard deviation; $^\ast$one run.}'
new_fn = r'\multicolumn{6}{@{}l}{\scriptsize $\pm$: std.\ dev.\ over two runs; $^\ast$one run; Storage = query reads only (excludes cache-fill and rewrite I/O).}'

# 2. Section IV-C off-heap cache
old_cache = r'The cache occupies 4.9~GB of Spark memory for the whole run, whereas \chisel{} keeps its sorted copies in object storage, which costs far less per GB, and needs memory only briefly.'
new_cache = r'The cache occupies 4.9~GB in Spark\'s managed (off-heap) memory for the whole run---more than the 4~GB JVM heap because Spark allocates column data in off-heap buffers---whereas \chisel{} keeps its sorted copies in object storage, which costs far less per GB, and needs memory only briefly.'

# 3. Section IV-E rewrite time
old_rew = (
    r'The three rewrites took 3984~s on average, read 17.8~GB and wrote 8.0~GB, against 957~s for one static sort written by the same code. '
    r'In bytes they pay off, since \chisel{} read 58.3~GB less than \ingest{} (net of cache fills) while its rewrites moved 25.8~GB. '
    r'In wall-clock time they do not, at least within 375 queries. '
    r'The queries finished 360~s sooner than on ingest-order files, against about an hour of rewriting, which would take several thousand queries to recover. '
    r'Rewrite time also grew faster than the data, from 82~s at 0.24~GB to 3567~s at 2.97~GB, most likely because the sort spills once it no longer fits the 4~GB heap. '
    r'The laptop was not dedicated to the runs, and single rewrites varied between 694 and 2467~s.'
)

new_rew = (
    r'The three rewrites totalled 3,567~s in the first run and 4,401~s in the second, an average of 3,984~s per run, against 957~s for one static sort written by the same code. '
    r'Each rewrite read the full dataset twice (source + destination) and wrote one sorted copy. '
    r'In bytes the rewrites pay off, since \chisel{} read 58.3~GB less than \ingest{} (net of cache fills) while its rewrites moved 25.8~GB. '
    r'In wall-clock time they do not, at least within 375 queries. '
    r'The queries finished 360~s sooner than on ingest-order files, against about an hour of rewriting, which would take several thousand queries to recover. '
    r'Rewrite time also grew faster than the data, from 82~s at 0.24~GB to 3,567~s (rep.\ 1 total) at 2.97~GB, most likely because the sort spills once it no longer fits the 4~GB heap. '
    r'The laptop was not dedicated to the runs, and individual rewrites varied between 694 and 2,467~s.'
)

assert old_fn in base, 'Footnote not found in chisel_6page1.tex'
assert old_cache in base, 'Cache text not found in chisel_6page1.tex'
assert old_rew in base, 'Rewrite text not found in chisel_6page1.tex'

updated_tex = base.replace(old_fn, new_fn).replace(old_cache, new_cache).replace(old_rew, new_rew)

print('All 3 replacements verified successfully!')

# 1. Update on disk: c:\chisel\paper\ieee6\chisel_6page.tex
with open(r'c:\chisel\paper\ieee6\chisel_6page.tex', 'w', encoding='utf-8') as f:
    f.write(updated_tex)
print('Updated c:\\chisel\\paper\\ieee6\\chisel_6page.tex on disk.')

# 2. Update chisel_6page.tex inside the zip file while leaving chisel_6page1.tex completely untouched!
temp_zip = zip_path + '.tmp'
with zipfile.ZipFile(zip_path, 'r') as zin, zipfile.ZipFile(temp_zip, 'w', compression=zipfile.ZIP_DEFLATED) as zout:
    for item in zin.infolist():
        if item.filename == 'chisel_6page.tex':
            zout.writestr('chisel_6page.tex', updated_tex.encode('utf-8'))
            print('Replaced chisel_6page.tex in zip.')
        else:
            zout.writestr(item, zin.read(item.filename))
            if item.filename == 'chisel_6page1.tex':
                print('Preserved chisel_6page1.tex unchanged in zip.')

os.replace(temp_zip, zip_path)
print('Updated zip file in-place!')

