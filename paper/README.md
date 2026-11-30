# Paper artifacts

**CHISEL: Adaptive, Budget-Aware Layout Reorganization for Cloud Parquet Data Lakes**

Manuscripts, figures, PDFs, and ZIP exports are preserved from the research
workspace. Use the editable LaTeX sources when making revisions. Exported
PDFs and ZIPs are separate snapshots and may not match the current sources.

| Path | Role |
| --- | --- |
| `ieee6/chisel_6page.tex` | Editable six-page IEEE conference manuscript |
| `ieee6/figs/` | Six-page manuscript figures and TikZ architecture source |
| `ieee6/chisel_6page.pdf` | Compiled PDF saved beside the six-page source |
| `CHISEL_final_6page_IEEE.pdf` / `.zip` | Export labeled final in the original workspace |
| `CHISEL_6page_IEEE.pdf` / `.zip` | Earlier six-page exports |
| `ieee/chisel_ieee_paper.tex` | Editable extended IEEE manuscript |
| `ieee/figs/` | Extended manuscript figures |
| `ieee/chisel_ieee_paper.pdf`, `CHISEL_extended.pdf` | Saved extended manuscript PDFs |
| `CHISEL_paper_revised.zip` | Extended manuscript source export |
| `__Adaptive__Budget_Aware_Layout_Reorganization_for_Cloud_Parquet_Data_Lakes__5_.zip` | Additional manuscript export, retained under its original name |
| `ieee6/figs.zip`, `architecture_preview.png` | Supporting figure export and preview |
| `draft.md` | Earlier Markdown manuscript draft |

The six-page source points to `eval/results/paper/` as its experiment evidence.
See the [results index](../eval/results/README.md) and
[reproducibility guide](../docs/REPRODUCIBILITY.md) for provenance and limitations.

To build with a local LaTeX installation containing `IEEEtran` and the packages
listed in the source, run pdfLaTeX twice from `paper/ieee6/`:

```sh
pdflatex -interaction=nonstopmode chisel_6page.tex
pdflatex -interaction=nonstopmode chisel_6page.tex
```

For the extended manuscript, run the same process in `paper/ieee/` with
`chisel_ieee_paper.tex`. On Overleaf, upload the chosen source and its `figs/`
directory. Review author information, dataset citations, and submission
requirements in the selected version before submission. No acceptance,
publication, or DOI is asserted here.
