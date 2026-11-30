import zipfile, os

zip_path = r'C:\chisel\paper\__Adaptive__Budget_Aware_Layout_Reorganization_for_Cloud_Parquet_Data_Lakes__5_.zip'
tex_path = r'c:\chisel\paper\ieee6\chisel_6page.tex'

with open(tex_path, 'r', encoding='utf-8') as f:
    tex = f.read()

old_p = (
    r"The two also use different resources. The cache occupies 4.9~GB in Spark\'s managed (off-heap) memory "
    r"for the whole run---more than the 4~GB JVM heap because Spark allocates column data in off-heap buffers---"
    r"whereas \chisel{} keeps its sorted copies in object storage, which costs far less per GB, and needs memory only briefly."
)

new_p = (
    r"The two also use different resources and access strategies. The \pixstyle{} cache implementation uses Spark's "
    r"\texttt{MEMORY\_AND\_DISK} persistence strategy; with an 8~GiB cache budget and a 4~GB JVM heap, the 4.9~GB measured "
    r"cache footprint exceeded available heap storage, causing Spark's BlockManager to spill excess cached partitions to local "
    r"container disk. Reads from spilled partitions are served from local disk rather than MinIO, and are consequently not "
    r"included in the S3A object-store traffic reported in Table~\ref{tab:agg} (3.5~GB). Examining Spark's internal task metrics "
    r"reveals the substantial I/O involved: cached queries scanned 3.2~GB per query (1.19~TB total) across memory and local disk spill. "
    r"This explains why \chisel{} achieved a 3.8$\times$ lower median latency (456 vs.\ 1739~ms) despite fewer nominal cache hits: "
    r"\chisel{} uses sorted copies and Parquet row-group pruning to reduce the data accessed to 28.8~MB per query, avoiding local disk spilling entirely."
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
