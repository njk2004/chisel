import zipfile, os

zip_path = r'C:\chisel\paper\__Adaptive__Budget_Aware_Layout_Reorganization_for_Cloud_Parquet_Data_Lakes__5_.zip'
tex_path = r'c:\chisel\paper\ieee6\chisel_6page.tex'

with open(tex_path, 'r', encoding='utf-8') as f:
    tex = f.read()

old_p = (
    r"A 1~GiB cache is a small allowance, so we repeated the run with an 8~GiB cache, as much as \chisel's budget. "
    r"The cache then held the four columns and answered 369 of the 375 queries from memory. "
    r"It read less from storage than \chisel{} (3.5 versus 10.8~GB) and had a better tail (2209 versus 6635~ms at P95). "
    r"\chisel{} was still faster, 1.5 times on the mean (1479 versus 2255~ms) and 3.8 times at the median (456 versus 1739~ms), "
    r"since a query on a sorted copy reads a few row groups while a cached query scans all four columns in memory. "
    r"The two also use different resources and access strategies. The \pixstyle{} cache implementation uses Spark's "
    r"\texttt{MEMORY\_AND\_DISK} persistence strategy; with an 8~GiB cache budget and a 4~GB JVM heap, the 4.9~GB measured "
    r"cache footprint exceeded available heap storage, causing Spark's BlockManager to spill excess cached partitions to local "
    r"container disk. Reads from spilled partitions are served from local disk rather than MinIO, and are consequently not "
    r"included in the S3A object-store traffic reported in Table~\ref{tab:agg} (3.5~GB). Examining Spark's internal task metrics "
    r"reveals the substantial I/O involved: cached queries scanned 3.2~GB per query (1.19~TB total) across memory and local disk spill. "
    r"This explains why \chisel{} achieved a 3.8$\times$ lower median latency (456 vs.\ 1739~ms) despite fewer nominal cache hits: "
    r"\chisel{} uses sorted copies and Parquet row-group pruning to reduce the data accessed to 28.8~MB per query, avoiding local disk spilling entirely."
)

new_p = (
    r"A 1~GiB cache is a small allowance, so we repeated the run with an 8~GiB cache, as much as \chisel's budget. "
    r"The cache then held the four columns and recorded 369 cache hits out of the 375 queries. "
    r"It read less from object storage than \chisel{} (3.5 versus 10.8~GB) and had a better tail (2209 versus 6635~ms at P95). "
    r"\chisel{} was still faster, 1.5 times on the mean (1479 versus 2255~ms) and 3.8 times at the median (456 versus 1739~ms), "
    r"since a query on a sorted copy reads a few row groups while a cached query scans all four columns across memory and spilled local blocks. "
    r"The two also use different resources and access strategies: a cache hit does not imply every block was purely memory-resident. "
    r"The \pixstyle{} cache implementation uses Spark's \texttt{MEMORY\_AND\_DISK} persistence strategy; with an 8~GiB cache budget "
    r"and a 4~GB JVM heap, the 4.9~GB measured cache footprint exceeded available heap storage, causing Spark's BlockManager to spill "
    r"excess cached partitions to local container disk. Reads from spilled partitions are served from local disk rather than MinIO, "
    r"and are consequently not included in the S3A object-store traffic reported in Table~\ref{tab:agg} (3.5~GB). Examining Spark's "
    r"internal task metrics reveals the substantial I/O involved: cached queries scanned 3.2~GB per query (1.19~TB total) across memory "
    r"and local disk spill. This explains why \chisel{} achieved a 3.8$\times$ lower median latency (456 vs.\ 1739~ms) despite fewer "
    r"nominal cache hits: \chisel{} uses sorted copies and Parquet row-group pruning to reduce the data accessed to 28.8~MB per query, "
    r"avoiding local disk spilling entirely."
)

assert old_p in tex, "old_p target not found in chisel_6page.tex"

updated_tex = tex.replace(old_p, new_p)

with open(tex_path, 'w', encoding='utf-8') as f:
    f.write(updated_tex)
print("Updated chisel_6page.tex on disk successfully!")

# Update in zip
temp_zip = zip_path + '.tmp'
with zipfile.ZipFile(zip_path, 'r') as zin, zipfile.ZipFile(temp_zip, 'w', compression=zipfile.ZIP_DEFLATED) as zout:
    for item in zin.infolist():
        if item.filename == 'chisel_6page.tex':
            zout.writestr('chisel_6page.tex', updated_tex.encode('utf-8'))
            print('Replaced chisel_6page.tex in zip.')
        else:
            zout.writestr(item, zin.read(item.filename))
os.replace(temp_zip, zip_path)
print("Updated zip file in-place!")

