# Documentation

| Document | Purpose |
| --- | --- |
| [REPRODUCIBILITY.md](REPRODUCIBILITY.md) | Environment, data preparation, experiment entry points, and artifact provenance |
| [VALIDATION.md](VALIDATION.md) | Initial snapshot checks and the existing Windows concurrency-test failure |
| [RUN_STEPS.md](RUN_STEPS.md) | Original PowerShell runbook, including staged long-running experiments |
| [CHANGES.md](CHANGES.md) | Earlier correctness fixes and regression coverage |
| [IMPROVEMENTS.md](IMPROVEMENTS.md) | Implementation changes and experimental methodology notes |
| [DEVELOPMENT_NOTES.md](DEVELOPMENT_NOTES.md) | Original project README, preserved as historical development notes |
| [compact_docker_disk.txt](compact_docker_disk.txt) | Original machine-specific Docker disk maintenance commands; review paths before use |

Run experiment commands from the repository root, even when reading a document
inside `docs/`. The original runbook refers to `C:\chisel`; substitute your own
checkout path. Historical notes may describe earlier versions, planned work,
or environment limitations from when they were written. Use the root README
and current command-line help as the starting point.
