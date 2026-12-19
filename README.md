# DS-Final — Distributed Montage Mosaic on AWS

A 3-node cluster on AWS Learner Lab (SLURM + Nextflow + GlusterFS) that builds a three-color infrared mosaic of the Omega Nebula (M17) from 120 2MASS images with Montage.

![M17 color mosaic](results-1deg/M17_color_small.png)

**Start here → [BUILD_GUIDE.md](BUILD_GUIDE.md)** — the step-by-step guide to rebuild the whole project from zero. 中文版：[BUILD_GUIDE.zh-CN.md](BUILD_GUIDE.zh-CN.md)

| Folder | Content |
|---|---|
| `montage-nf/` | the Nextflow pipeline, helper scripts and the scaling-experiment scripts |
| `docs/` | architecture, workflow and experiment figures (SVG + PNG) |
| `results-1deg/` | final 1° run: color mosaic previews, Nextflow report, timeline and trace |
| `experiments-results/` | scaling experiments: per-run trace, timeline and the summary table |
