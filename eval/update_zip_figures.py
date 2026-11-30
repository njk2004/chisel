import zipfile, os

zip_path = r'C:\chisel\paper\__Adaptive__Budget_Aware_Layout_Reorganization_for_Cloud_Parquet_Data_Lakes__5_.zip'
disk_png = r'c:\chisel\paper\ieee6\figs\fig_scalability2.png'
disk_pdf = r'c:\chisel\paper\ieee6\figs\fig_scalability2.pdf'
tex_path = r'c:\chisel\paper\ieee6\chisel_6page.tex'

with open(disk_png, 'rb') as f:
    new_png_data = f.read()

with open(disk_pdf, 'rb') as f:
    new_pdf_data = f.read()

print(f"Read new PNG: {len(new_png_data)} bytes")
print(f"Read new PDF: {len(new_pdf_data)} bytes")

# Read current chisel_6page.tex
with open(tex_path, 'r', encoding='utf-8') as f:
    tex = f.read()

# Change fig_scalability2.png to fig_scalability2 so pdflatex prefers vector PDF or PNG
if "fig_scalability2.png" in tex:
    tex = tex.replace("fig_scalability2.png", "fig_scalability2.pdf")
    with open(tex_path, 'w', encoding='utf-8') as f:
        f.write(tex)
    print("Updated chisel_6page.tex on disk: now includes fig_scalability2.pdf explicitly.")

# Update the zip file
temp_zip = zip_path + '.tmp'
with zipfile.ZipFile(zip_path, 'r') as zin, zipfile.ZipFile(temp_zip, 'w', compression=zipfile.ZIP_DEFLATED) as zout:
    for item in zin.infolist():
        if item.filename == 'figs/fig_scalability2.png':
            zout.writestr('figs/fig_scalability2.png', new_png_data)
            print("Replaced figs/fig_scalability2.png in zip.")
        elif item.filename == 'figs/fig_scalability2.pdf':
            zout.writestr('figs/fig_scalability2.pdf', new_pdf_data)
            print("Replaced figs/fig_scalability2.pdf in zip.")
        elif item.filename == 'chisel_6page.tex':
            zout.writestr('chisel_6page.tex', tex.encode('utf-8'))
            print("Replaced chisel_6page.tex in zip.")
        else:
            zout.writestr(item, zin.read(item.filename))

os.replace(temp_zip, zip_path)
print("Updated zip file completely in-place!")

