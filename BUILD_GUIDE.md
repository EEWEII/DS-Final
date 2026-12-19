# Distributed Montage Mosaic on AWS — Build Guide

**English** | [中文](BUILD_GUIDE.zh-CN.md)

**Stack:** SLURM (scheduling) · Nextflow (workflow) · GlusterFS (shared storage) · Montage (astronomy image mosaicking)
**Platform:** AWS Learner Lab, 3 × EC2 (Ubuntu 24.04)
**Result:** a seamless, three-color infrared mosaic of the Omega Nebula (M17), computed across a 2-worker cluster.

> This guide contains only the final, working configuration. Follow the steps in order; each step ends with a **✅ Check** — do not continue until it passes.

---

## Contents

0. [Overview](#0-overview)
1. [Prerequisites](#1-prerequisites)
2. [Step 1 — Create the AWS resources](#2-step-1--create-the-aws-resources)
3. [Step 2 — Base setup on all nodes](#3-step-2--base-setup-on-all-nodes)
4. [Step 3 — GlusterFS shared storage](#4-step-3--glusterfs-shared-storage)
5. [Step 4 — SLURM cluster](#5-step-4--slurm-cluster)
6. [Step 5 — Nextflow smoke test and reboot test](#6-step-5--nextflow-smoke-test-and-reboot-test)
7. [Step 6 — The Montage pipeline](#7-step-6--the-montage-pipeline)
8. [Step 7 — Collect results and evidence](#8-step-7--collect-results-and-evidence)
9. [Step 8 — Scaling experiments (optional)](#9-step-8--scaling-experiments-optional)
10. [Daily operations](#10-daily-operations)
11. [Troubleshooting and known behaviors](#11-troubleshooting-and-known-behaviors)
12. [Design notes](#12-design-notes)
13. [Appendix — Full source of every project file](#13-appendix--full-source-of-every-project-file)

---

## 0. Overview

### Architecture

![Cluster architecture](docs/architecture.svg)

| Component | Role in this project |
|---|---|
| **SLURM** | Decides which worker runs each task. `head` only schedules; `worker1` and `worker2` compute. |
| **Nextflow** | Breaks the Montage workflow into tasks, tracks their dependencies, and submits each task to SLURM with `sbatch`. |
| **GlusterFS** | One shared filesystem (`/shared`) seen by all three nodes, so a file produced on `worker1` can be read on `worker2` in the next step. Replica 3 = every file is stored on all three nodes. |
| **Montage** | The scientific application: reprojects, background-matches and co-adds 2MASS images into one mosaic. |

### The Montage workflow

![Montage workflow](docs/workflow.svg)

Each band goes through the same seven stages. The three ★ stages are split into chunks that run **in parallel** as separate SLURM jobs; the grey stages need all data of the band and run as a single job. The three bands (J, H, K) run at the same time and are finally combined into a color image with `mViewer` (full size plus a small preview).

| Stage | What it does | Montage tool |
|---|---|---|
| Download | Fetch the 2MASS images covering the sky region from IRSA | (`curl` + IRSA SIA) |
| Reproject ★ | Put every image onto one common pixel grid (the "canvas") | `mProjectPP` |
| Overlaps | List every pair of images that overlap | `mImgtbl`, `mOverlaps` |
| Fit diffs ★ | Measure the brightness difference in each overlap | `mDiffFitExec` |
| BG model | Solve for one brightness correction per image | `mBgModel` |
| BG correct ★ | Apply the correction to each image | `mBackground` |
| Co-add | Stack all corrected images into one mosaic | `mImgtbl`, `mAdd` |

The pipeline also co-adds the *uncorrected* images (`*_nobg`), so the effect of background correction can be shown side by side: without it, the 2MASS scan strips (observed on different nights, under different sky brightness) show up as visible vertical stripes of different color.

### Conventions used in this guide

Each command block is labeled with **where** to run it:

| Label | Run on |
|---|---|
| `[LOCAL]` | your own computer (PowerShell on Windows) |
| `[HEAD]` | the `head` node |
| `[WORKERS]` | `worker1` **and** `worker2` |
| `[ALL]` | all three nodes |

Values in `<ANGLE_BRACKETS>` must be replaced with your own (e.g. `<HEAD_PUBLIC_IP>`).

---

## 1. Prerequisites

- Access to an **AWS Academy Learner Lab** course.
- An SSH client. Windows 10/11 already includes OpenSSH (`ssh`, `scp` in PowerShell).
- About **2 hours** for the full build (one Learner Lab session is 4 hours).
- Budget impact: 3 × t3.medium ≈ USD 0.13 / hour while running. Instances are stopped automatically when the Lab session ends.

> **Learner Lab facts you need to know**
> - When a session ends, instances are **stopped** (not deleted) and resume on the next *Start Lab*.
> - **Private IPs never change** across stop/start. **Public IPs do change** — always check the console for the current public IP before SSH.
> - You cannot create IAM roles. This project does not need any.

---

## 2. Step 1 — Create the AWS resources

### 1.1 Open the console

In Learner Lab, click **Start Lab**, wait for the green dot, then click **AWS**. Keep the region as **us-east-1**.

### 1.2 Security group

**EC2 → Security Groups → Create security group**

- Name: `ds-cluster-sg`, VPC: default
- Inbound rule: **SSH**, port 22, source **My IP**
- Click **Create**

Then open the new group → **Edit inbound rules** → **Add rule**:

- Type **All traffic**, Source **Custom** → select this same security group (`sg-...`)
- **Save**

> The self-referencing rule lets the three nodes talk to each other freely, so SLURM, GlusterFS and munge ports don't need to be opened one by one.

### 1.3 Launch three instances

**EC2 → Launch instances**

| Setting | Value |
|---|---|
| Name | `node` (renamed later) |
| AMI | **Ubuntu Server 24.04 LTS** (x86_64) |
| Instance type | **t3.medium** |
| Key pair | **vockey** |
| Network settings → Edit | pick one fixed subnet (e.g. `us-east-1a`); *Select existing security group* → `ds-cluster-sg` |
| Storage | **30 GiB** gp3 |
| Number of instances (right panel) | **3** |

Click **Launch**. In the instance list, rename the three instances to `head`, `worker1`, `worker2` (pencil icon next to the name).

Write down each instance's **Private IPv4** — you will need them in Step 2:

| Node | Private IPv4 |
|---|---|
| head | `<HEAD_PRIVATE_IP>` |
| worker1 | `<WORKER1_PRIVATE_IP>` |
| worker2 | `<WORKER2_PRIVATE_IP>` |

### 1.4 SSH key

In Learner Lab, click **AWS Details → Download PEM** and save it as `labsuser.pem` in `~\.ssh\`. Then restrict its permissions, otherwise SSH refuses to use it:

`[LOCAL]`
```powershell
icacls $HOME\.ssh\labsuser.pem /inheritance:r
icacls $HOME\.ssh\labsuser.pem /grant:r "$($env:USERNAME):R"
```

### 1.5 Connect

Open **three PowerShell windows**, one per node:

`[LOCAL]`
```powershell
ssh -i $HOME\.ssh\labsuser.pem ubuntu@<NODE_PUBLIC_IP>
```

### ✅ Check

From `head`, both workers must answer:

`[HEAD]`
```bash
ping -c 2 <WORKER1_PRIVATE_IP>
ping -c 2 <WORKER2_PRIVATE_IP>
```

Expected: `2 packets transmitted, 2 received, 0% packet loss` for both.

---

## 3. Step 2 — Base setup on all nodes

### 2.1 Hostnames

Run **one** of these on the matching node:

`[HEAD]`
```bash
sudo hostnamectl set-hostname head
```
`worker1`
```bash
sudo hostnamectl set-hostname worker1
```
`worker2`
```bash
sudo hostnamectl set-hostname worker2
```

Then stop cloud-init from resetting the hostname after a reboot:

`[ALL]`
```bash
echo "preserve_hostname: true" | sudo tee /etc/cloud/cloud.cfg.d/99-hostname.cfg
```

> The shell prompt keeps showing `ip-172-...` until you log in again. That is cosmetic.

### 2.2 /etc/hosts

`[ALL]` — identical on every node:
```bash
sudo tee -a /etc/hosts <<EOF
<HEAD_PRIVATE_IP> head
<WORKER1_PRIVATE_IP> worker1
<WORKER2_PRIVATE_IP> worker2
EOF
```

### 2.3 Packages

`[ALL]`
```bash
sudo apt update && sudo apt install -y glusterfs-server munge montage
sudo systemctl enable --now glusterd
```

`[HEAD]`
```bash
sudo apt install -y slurmctld slurm-client openjdk-17-jre-headless
```

`[WORKERS]`
```bash
sudo apt install -y slurmd slurm-client
```

> - If a purple *"Which services should be restarted?"* dialog appears, just press **Enter**.
> - `slurmctld` / `slurmd` may report that they failed to start. That is expected — they have no configuration yet (Step 4).

Versions on Ubuntu 24.04: SLURM 23.11, GlusterFS 11.1, Montage 6.0, OpenJDK 17.

### ✅ Check

`[ALL]`
```bash
hostname; getent hosts head worker1 worker2; systemctl is-active glusterd munge; which mProjectPP
```

Expected: the node's own name, three `IP name` lines, `active` twice, and `/usr/bin/mProjectPP`.

`[HEAD]`
```bash
java -version
```

Expected: `openjdk version "17..."`.

---

## 4. Step 3 — GlusterFS shared storage

### 3.1 Brick directory

A *brick* is the directory where GlusterFS stores its data on each node.

`[ALL]`
```bash
sudo mkdir -p /data/brick1/gv0
```

### 3.2 Create the cluster and the volume

`[HEAD]`
```bash
sudo gluster peer probe worker1
sudo gluster peer probe worker2
sudo gluster volume create gv0 replica 3 head:/data/brick1/gv0 worker1:/data/brick1/gv0 worker2:/data/brick1/gv0 force
sudo gluster volume start gv0
sudo gluster volume info
```

> `force` is required because the bricks live on the root disk; GlusterFS refuses that by default.

### 3.3 Mount at /shared

Every node mounts the volume from itself. The mount is **on-demand** (`x-systemd.automount`): it happens on the first access to `/shared`, which avoids a boot-time race where the mount runs before `glusterd` is ready.

`[ALL]`
```bash
sudo mkdir -p /shared
echo "localhost:/gv0 /shared glusterfs defaults,_netdev,noauto,x-systemd.automount,x-systemd.requires=glusterd.service 0 0" | sudo tee -a /etc/fstab
sudo systemctl daemon-reload
sudo systemctl restart remote-fs.target
ls /shared
```

### 3.4 Ownership

Ownership is stored in the volume, so this only needs to be done once:

`[HEAD]`
```bash
sudo chown ubuntu:ubuntu /shared
```

### ✅ Check

`[HEAD]`
```bash
echo "hello from head" > /shared/test.txt
```

`worker2`
```bash
cat /shared/test.txt; df -h /shared
```

Expected: `hello from head`, and the `df` line starts with **`localhost:/gv0`**. If it starts with `/dev/root`, `/shared` is *not* mounted — see [Troubleshooting](#11-troubleshooting-and-known-behaviors).

`[HEAD]` — `sudo gluster volume info` must show `Type: Replicate`, `Status: Started`, `Number of Bricks: 1 x 3 = 3`.

---

## 5. Step 4 — SLURM cluster

### 4.1 Shared munge key

SLURM nodes authenticate each other with munge, so all nodes need the **same** key. We take the head's key and distribute it through `/shared`.

`[HEAD]`
```bash
sudo cp /etc/munge/munge.key /shared/munge.key
```

`[WORKERS]`
```bash
sudo cp /shared/munge.key /etc/munge/munge.key
sudo chown munge:munge /etc/munge/munge.key && sudo chmod 400 /etc/munge/munge.key
sudo systemctl restart munge
```

`[HEAD]` — after both workers are done, remove the copy and create a test credential:
```bash
sudo rm /shared/munge.key
munge -n > /shared/cred
```

`worker1` — decode it (valid for 5 minutes):
```bash
unmunge < /shared/cred
```

Expected: `STATUS: Success (0)` and `ENCODE_HOST: head`.

### 4.2 slurm.conf

`[HEAD]`
```bash
cat > /shared/slurm.conf <<'EOF'
ClusterName=ds
SlurmctldHost=head
AuthType=auth/munge
SlurmUser=slurm
StateSaveLocation=/var/lib/slurm/slurmctld
SlurmdSpoolDir=/var/lib/slurm/slurmd
SlurmctldLogFile=/var/log/slurm/slurmctld.log
SlurmdLogFile=/var/log/slurm/slurmd.log
ProctrackType=proctrack/linuxproc
TaskPlugin=task/none
SelectType=select/cons_tres
SelectTypeParameters=CR_CPU
ReturnToService=2
SchedulerParameters=bf_interval=5

NodeName=worker[1-2] CPUs=2 RealMemory=3500 State=UNKNOWN
PartitionName=main Nodes=worker[1-2] Default=YES MaxTime=INFINITE State=UP
EOF
```

| Line | Why |
|---|---|
| `ProctrackType=proctrack/linuxproc`, `TaskPlugin=task/none` | No cgroup plugins — avoids cgroup v2 setup issues on Ubuntu 24.04 |
| `SelectTypeParameters=CR_CPU` | Allocate per CPU; each worker runs 2 one-CPU tasks at a time |
| `ReturnToService=2` | Nodes become available again automatically after a Lab restart |
| `SchedulerParameters=bf_interval=5` | Run the backfill scheduler every 5 s instead of 30 s (see [Troubleshooting](#11-troubleshooting-and-known-behaviors) → `InvalidAccount`) |
| `NodeName=worker[1-2]` | Only the workers compute; `head` only schedules |

### 4.3 Install the config and start the daemons

`[ALL]`
```bash
sudo cp /shared/slurm.conf /etc/slurm/slurm.conf
sudo mkdir -p /var/lib/slurm/slurmctld /var/lib/slurm/slurmd /var/log/slurm
sudo chown -R slurm:slurm /var/lib/slurm /var/log/slurm
```

`[HEAD]`
```bash
sudo systemctl enable slurmctld && sudo systemctl restart slurmctld
```

`[WORKERS]`
```bash
sudo systemctl enable slurmd && sudo systemctl restart slurmd
```

> Whenever you change `slurm.conf` later: edit `/shared/slurm.conf`, copy it to `/etc/slurm/` on **all** nodes, then run `sudo scontrol reconfigure` on `head`.

### ✅ Check

`[HEAD]`
```bash
sinfo
srun -N2 hostname
```

Expected: `main*  up  infinite  2  idle  worker[1-2]`, then `worker1` and `worker2` (in any order).

---

## 6. Step 5 — Nextflow smoke test and reboot test

Nextflow runs **only on `head`**. It wraps each task as an `sbatch` job; the workers only need `bash` and the tools the task calls.

### 5.1 Install Nextflow

`[HEAD]`
```bash
cd ~ && curl -s https://get.nextflow.io | bash
sudo mv nextflow /usr/local/bin/
nextflow -version
```

(Tested with Nextflow 26.10.8.)

### 5.2 Hello pipeline

The project directory **must be under `/shared`**: Nextflow creates its `work/` directory there, and the workers must be able to read and write it.

`[HEAD]`
```bash
mkdir -p /shared/hello && cd /shared/hello

cat > nextflow.config <<'EOF'
process.executor = 'slurm'
process.queue    = 'main'
process.cpus     = 1
EOF

cat > main.nf <<'EOF'
process sayHello {
    input:
    val x

    output:
    stdout

    script:
    """
    echo "task ${x} ran on \$(hostname)"
    sleep 10
    """
}

workflow {
    sayHello(channel.of(1..8)).view()
}
EOF

nextflow run main.nf -ansi-log false
```

While it runs, you can watch the jobs in a second `head` window with `watch -n 2 squeue`.

### ✅ Check

Expected: `8 of 8 ✔` (or eight `Submitted process` lines), and the output lines mention **both** `worker1` and `worker2`.

### 5.3 Reboot test

Make sure the cluster comes back on its own — this is exactly what happens at every new Lab session.

1. EC2 console → select all three instances → **Instance state → Reboot**.
2. Wait 1–2 minutes, SSH to `head` again (public IPs do not change on reboot).

`[HEAD]`
```bash
ls /shared; df -h /shared; sinfo; srun -N2 hostname
sudo gluster volume status gv0 | head -8
```

### ✅ Check

- `ls` shows `hello`, `slurm.conf`, `test.txt`, …
- `df` starts with **`localhost:/gv0`**
- both nodes `idle`, `srun` prints both worker names
- every `Brick` line shows `Online Y`

---

## 7. Step 6 — The Montage pipeline

### 6.1 Data source check

The images come from the IRSA 2MASS archive (*Simple Image Access* service). Quick test with a 0.2° region around M17:

`[HEAD]`
```bash
mkdir -p /shared/test && cd /shared/test
curl -s "https://irsa.ipac.caltech.edu/cgi-bin/2MASS/IM/nph-im_sia?POS=275.108,-16.177&SIZE=0.2" > sia.xml
grep -o 'https://[^]]*nph-im?[^]]*name=ji[^]]*\.fits' sia.xml > urls.txt
wc -l urls.txt
```

Expected: `6 urls.txt`. (`name=ji` selects the J band; `hi` = H, `ki` = K.)

### 6.2 Create the project

The project lives in `/shared/montage-nf`:

```
montage-nf/
├── main.nf               the workflow (9 processes)
├── nextflow.config       SLURM executor + trace/report/timeline/dag
├── bin/                  helper scripts — Nextflow puts this folder on every task's PATH
│   ├── make_hdr.sh       builds the canvas header (center, size, 1"/pixel)
│   ├── fetch_2mass.sh    downloads one band from IRSA (parallel, verified, retried)
│   ├── split_table.sh    splits a Montage table into N chunks (keeps the header)
│   ├── concat_tables.sh  merges chunk tables back into one
│   └── bg_chunk.sh       background-corrects one chunk of images with mBackground
└── experiments/          optional scaling experiments (Step 8)
    ├── run_all.sh        runs the pipeline 4 times with different settings
    └── analyze.py        turns the trace files into a comparison table
```

Choose **one** of the two ways:

**Option A — copy the folder** (if you have it, e.g. from the team repository):

`[LOCAL]`
```powershell
scp -i $HOME\.ssh\labsuser.pem -r <PATH_TO>\montage-nf ubuntu@<HEAD_PUBLIC_IP>:/shared/
```

**Option B — create every file on `head`** by pasting the blocks in the [Appendix](#13-appendix--full-source-of-every-project-file).

Then, in both cases:

`[HEAD]`
```bash
cd /shared/montage-nf && chmod +x bin/*
```

### 6.3 Test run — 0.2° (about a minute)

A small region first, written to its own folder `results-test/`:

`[HEAD]`
```bash
cd /shared/montage-nf
nextflow run main.nf --size 0.2 --outdir results-test
```

While it runs, `watch -n 2 squeue` in a second window shows the jobs spreading over both workers.

### ✅ Check

All processes end with ✔ and:

`[HEAD]`
```bash
ls results-test
```

Expected (`report.html`, `timeline.html`, `dag.html` and `trace.txt` always go to `results/`):
```
M17_color.png   M17_color_nobg.png   M17_color_nobg_small.png   M17_color_small.png
M17_h.fits      M17_h_nobg.fits      M17_j.fits                 M17_j_nobg.fits
M17_k.fits      M17_k_nobg.fits
```

### 6.4 Full run — 1°

The default parameters are the full run: a 1° × 1° region around M17, 40 images per band (120 in total, ~180 MB download), a 3600 × 3600-pixel mosaic. On our cluster a full run takes **about 3–4 minutes** (download included).

Run it **in the background** (`-bg`), so that closing the SSH window or losing the connection does not stop it:

`[HEAD]`
```bash
cd /shared/montage-nf
nextflow run main.nf -bg > run.log
tail -f run.log
```

`Ctrl+C` only stops `tail`; the pipeline keeps running. To check whether it has finished:

`[HEAD]`
```bash
nextflow log | tail -1
```

The `STATUS` column shows `OK` when the run is complete.

### ✅ Check

`[HEAD]`
```bash
ls -lh results
```

Expected: the same file names as the test run, with `M17_*.fits` around **99 MB** each, plus `report.html`, `timeline.html`, `dag.html` and `trace.txt`.

### 6.5 Parameters

Any parameter can be overridden on the command line with `--name value`:

| Parameter | Default | Meaning |
|---|---|---|
| `--name` | `M17` | output file prefix |
| `--ra` / `--dec` | `275.108` / `-16.177` | center of the region (degrees) |
| `--size` | `1.0` | side length of the region (degrees) |
| `--bands` | `j,h,k` | 2MASS bands (all three are needed for the color images) |
| `--nchunks` | `4` | how many parallel chunks each ★ stage is split into, per band |
| `--outdir` | `results` | where final files are copied |

### 6.6 Resuming

If a run stops halfway (a failed task, or the Lab session ended), fix the cause and add `-resume`: finished tasks are reused (shown as `Cached`) and only the rest is recomputed.

`[HEAD]`
```bash
nextflow run main.nf -resume -bg > run.log
```

> A resumed run **overwrites** `report.html`, `timeline.html` and `trace.txt` with the record of the resumed run (mostly cached tasks). For the final evidence in your report, do one clean run without `-resume`.

---

## 8. Step 7 — Collect results and evidence

### 7.1 Download the results

The full-size files are large (`.fits` ≈ 99 MB, full PNG ≈ 23 MB, preview PNG ≈ 3 MB). Download the **small previews and the reports** first; fetch the full-size PNG only if your connection is fast. `scp` takes several sources in one command (it does **not** understand `*.{png,html}`):

`[LOCAL]`
```powershell
mkdir <LOCAL_FOLDER> -Force
scp -i $HOME\.ssh\labsuser.pem "ubuntu@<HEAD_PUBLIC_IP>:/shared/montage-nf/results/*_small.png" "ubuntu@<HEAD_PUBLIC_IP>:/shared/montage-nf/results/*.html" "ubuntu@<HEAD_PUBLIC_IP>:/shared/montage-nf/results/*.txt" <LOCAL_FOLDER>
```

| File | Content |
|---|---|
| `M17_color.png` | the final color mosaic, 3600 × 3600 px (K = red, H = green, J = blue) |
| `M17_color_small.png` | the same, 1200 × 1200 px preview |
| `M17_color_nobg*.png` | the same **without** background correction — for the before/after comparison |
| `M17_j/h/k.fits` | single-band science mosaics (open with SAOImage DS9 or astropy) |
| `report.html` | Nextflow run report: CPU, memory and duration of every task |
| `timeline.html` | Gantt chart of all tasks — shows the parallel stages visually |
| `dag.html` | the workflow graph |
| `trace.txt` | one line per task (SLURM job id, status, times, work dir) |

### 7.2 How tasks were distributed over the workers

From the SLURM controller log (counts every job the cluster has ever run, including the hello test):

`[HEAD]`
```bash
sudo grep -E "Started JobId|Allocate JobId" /var/log/slurm/slurmctld.log | grep -oE "worker[0-9]+" | sort | uniq -c
```

Exactly for the last pipeline run — every task writes the host it ran on to `.command.host` in its work directory, and the last column of `trace.txt` is that directory:

`[HEAD]`
```bash
cd /shared/montage-nf
awk -F'\t' 'NR>1 {print $NF}' results/trace.txt | while read d; do cat "$d/.command.host"; done | sort | uniq -c
```

Example from our clean 1° run (54 tasks):

```
     28 worker1
     26 worker2
```

A roughly even split between `worker1` and `worker2` shows that SLURM balanced the load.

---

## 9. Step 8 — Scaling experiments (optional)

Two classic distributed-systems questions, answered with four runs of the same pipeline:

| Run | Workers | `--nchunks` | Question |
|---|---|---|---|
| `w2_c4` | 2 | 4 | baseline (the default configuration) |
| `w1_c4` | **1** | 4 | **Scaling** — how much faster is a second machine? |
| `w2_c1` | 2 | **1** | **Granularity** — what if the stages are hardly split? |
| `w2_c12` | 2 | **12** | **Granularity** — what if the stages are split very finely? |

For the 1-worker run, `worker2` is temporarily set to `drain` (SLURM sends it no new jobs; it stays in the GlusterFS volume) and is resumed afterwards — also if the script stops on an error.

### 8.1 Run all four

The two scripts live in `montage-nf/experiments/` ([Appendix](#13-appendix--full-source-of-every-project-file), or copy the folder). The whole series takes about 15–20 minutes and runs in the background:

`[HEAD]`
```bash
cd /shared/montage-nf && chmod +x experiments/*
nohup experiments/run_all.sh > experiments/run_all.log 2>&1 &
tail -f experiments/run_all.log
```

The log shows a `start` / `done` pair for each run, then the comparison table. Each run's `trace.txt` and `timeline.html` are kept in `experiments/<run>/`.

### ✅ Check

`[HEAD]`
```bash
cat experiments/summary.txt
```

| Column | Meaning |
|---|---|
| `total` | end-to-end: first task submitted → last task finished |
| `compute` | without the download: first `PROJECT` started → last task finished (IRSA download speed varies, so compare this one) |
| `cpu_sum` | sum of all task run times (≈ time on a single CPU) |
| `parallel` | average number of tasks running at the same time = `cpu_sum / total` |

### 8.2 Our results

```
experiment   tasks  total(s)  compute(s)  cpu_sum(s)  parallel   hosts
w2_c4           54       187         145         364      1.95   worker1=30 worker2=24
w1_c4           54       272         235         332      1.22   worker1=54
w2_c1           27       167         130         309      1.84   worker1=16 worker2=11
w2_c12         126       237         195         374      1.58   worker1=63 worker2=63
```

![Scaling experiments](docs/experiments.svg)

**Scaling.** Two workers instead of one: compute time 235 s → 145 s, a **1.62× speedup (81 % parallel efficiency)**; end-to-end 1.45×. It stays below 2× because the co-add (`ADD`) and color (`COLOR`) steps run as single tasks and the download is limited by the network — Amdahl's law. With one worker the average parallelism is only 1.22 on its 2 CPUs, which shows the size of the serial part.

**Granularity.** Splitting finely (12 chunks, 126 tasks) is clearly the slowest: every SLURM job costs a few seconds of submission, scheduling and file staging, and with 126 jobs that overhead outweighs the extra parallelism. At this data size (40 images per band, a few seconds of work per image) even 1 chunk is slightly faster than 4 — the three bands already give 3 parallel tasks, and coarse tasks pay the least overhead. The best chunk size depends on *work per task* versus *overhead per task*; for a larger mosaic (more images per band) finer chunks would pay off. This is why workflow systems such as Pegasus cluster small tasks together.

> Each configuration ran once; the 15 s difference between 1 and 4 chunks may be within run-to-run variation. Run `run_all.sh` two or three times and average for firmer numbers.

For the report, compare `experiments/w1_c4/timeline.html` with `experiments/w2_c4/timeline.html`: the grey part of each bar is time spent waiting in the SLURM queue, and with one worker the `PROJECT` tasks form a much longer staircase.

### 8.3 Download the experiment data

Traces, timelines, logs and the summary together are only 1–2 MB:

`[LOCAL]`
```powershell
scp -i $HOME\.ssh\labsuser.pem -r ubuntu@<HEAD_PUBLIC_IP>:/shared/montage-nf/experiments <LOCAL_FOLDER>
```

---

## 10. Daily operations

**Starting a new Lab session**

1. *Start Lab* → wait for the green dot. All three instances start together.
2. Look up the **new public IPs** in the EC2 console.
3. SSH to `head` and run the health check:

`[HEAD]`
```bash
ls /shared; df -h /shared; sinfo
```

Healthy = files listed, `df` shows `localhost:/gv0`, both workers `idle`. Nothing else needs to be restarted.

**Keep all three nodes running together.** The volume is replica 3; it needs at least 2 of 3 nodes online to accept writes.

**Ending a session** — nothing to do; Learner Lab stops the instances. A running pipeline is interrupted. Next time: run `scancel -u ubuntu` on `head` to clear leftover SLURM jobs, then continue with `nextflow run main.nf -resume -bg > run.log`.

---

## 11. Troubleshooting and known behaviors

| Symptom | Meaning / fix |
|---|---|
| `squeue` shows jobs `PD` with reason **`InvalidAccount`**, and `slurmctld.log` says `has invalid account` | **Harmless.** SLURM 23.11 without an accounting database rejects jobs in its main scheduler pass, but the backfill scheduler starts them anyway. With `bf_interval=5` they start within ~5 s. |
| Nextflow output shows only some of the `view()` lines | The live (ANSI) display redraws the screen. Add `-ansi-log false` to see every line. |
| `df -h /shared` starts with `/dev/root` | `/shared` is not mounted. Run `ls /shared` (triggers the automount), then check `sudo gluster volume status gv0` — all bricks must be `Online Y`. Check the `/etc/fstab` line from Step 3.3. |
| `sinfo` shows a node `down` or `drain` | `sudo tail -20 /var/log/slurm/slurmd.log` on that worker; check that munge is `active` and the munge key matches. Then on `head`: `sudo scontrol update nodename=worker1 state=resume`. |
| A pipeline task fails | Nextflow prints the task's *Work dir*. Look at `<work dir>/.command.err` and `.command.out`, fix the cause, rerun with `-resume`. |
| SSH times out | The public IP changed after a Lab restart — check the EC2 console. If the IP is right, *your own* IP may have changed (other network, VPN): in `ds-cluster-sg`, edit the SSH rule and pick **My IP** again. |
| SSH asks *"The authenticity of host … can't be established"* after a Lab restart | Normal: same machine, new public IP. Type `yes`. |
| `scp` says `No such file or directory` for a pattern like `*.{png,html}` | Windows OpenSSH does not expand `{…}`. Give each pattern as its own source (see Step 7.1). |

---

## 12. Design notes

Short explanations of choices that differ from a "textbook" Montage setup:

- **Data download uses the IRSA SIA service directly** (`curl` + `grep`) instead of Montage's `mArchiveList`. `mArchiveList` relies on an older IPAC listing service that currently returns no results for 2MASS.
- **The canvas header is generated by `make_hdr.sh`** instead of `mHdr`, so no online name-resolution service is needed. All three bands share the same canvas, which keeps them pixel-aligned for the color composite.
- **Background correction uses `bg_chunk.sh` (one `mBackground` call per image)** instead of `mBgExec`. `mBgExec` expects the complete image table and crashes when given one chunk of it; per-image `mBackground` is also how the reference Pegasus Montage workflow does this step.
- **Chunking (`--nchunks`)**: a single `mProjectPP` call takes seconds, while scheduling a SLURM job also costs seconds. Grouping images into chunks keeps the scheduling overhead small while still giving both workers enough parallel work. Varying `--nchunks` is a simple granularity-vs-overhead experiment.
- **The color image is made with `mViewer`** using a `gaussian-log` stretch per channel, which brings out both the faint nebula and the dense star field. The preview is made by shrinking each band 3× with `mShrink` before calling `mViewer` again — no extra software needed.
- **GlusterFS replica 3** keeps a full copy on every node: the volume survives the loss of any single node. A replica-2 volume on the two workers only would risk split-brain.

---

## 13. Appendix — Full source of every project file

Paste each block on `head`. They are written with a quoted heredoc (`<<'END_OF_FILE'`), so nothing inside is expanded by the shell.

`[HEAD]`
```bash
mkdir -p /shared/montage-nf/bin /shared/montage-nf/experiments && cd /shared/montage-nf
```

### nextflow.config

```bash
cat > nextflow.config <<'END_OF_FILE'
// All tasks are scheduled by SLURM
process {
    executor = 'slurm'
    queue    = 'main'
    cpus     = 1
    // Each task records which host it ran on (trace's hostname field is not filled under SLURM)
    beforeScript = 'hostname > .command.host'
}

executor {
    queueSize    = 50
    pollInterval = '5 sec'
}

// Run records — used in the report to show how tasks were distributed
trace {
    enabled   = true
    overwrite = true
    file      = 'results/trace.txt'
    fields    = 'task_id,name,native_id,status,submit,start,complete,realtime,%cpu,peak_rss,workdir'
}

report {
    enabled   = true
    overwrite = true
    file      = 'results/report.html'
}

timeline {
    enabled   = true
    overwrite = true
    file      = 'results/timeline.html'
}

dag {
    enabled   = true
    overwrite = true
    file      = 'results/dag.html'
}
END_OF_FILE
```

### main.nf

```bash
cat > main.nf <<'END_OF_FILE'
// =====================================================================
//  Montage mosaic workflow (Nextflow + SLURM + GlusterFS)
//  Per band: download -> reproject* -> overlaps -> fit diffs* -> bg model -> bg correct* -> co-add
//  * = split into nchunks chunks, distributed by SLURM over the workers
// =====================================================================

params.name    = 'M17'        // output file prefix
params.ra      = 275.108      // region center, right ascension (deg)
params.dec     = -16.177      // region center, declination (deg)
params.size    = 1.0          // region side length (deg)
params.bands   = 'j,h,k'      // 2MASS bands
params.nchunks = 4            // chunks per band in each * stage
params.outdir  = 'results'

// Turn a single file or a list of files into a list
def asList(x) {
    if (x instanceof List) {
        return x
    }
    return [x]
}


process MAKE_HDR {                       // build the canvas
    output:
    path 'region.hdr'

    script:
    """
    make_hdr.sh ${params.ra} ${params.dec} ${params.size} > region.hdr
    """
}

process FETCH {                          // download one band, split the file list into N chunks
    tag "${band}"

    input:
    val band

    output:
    tuple val(band), path('raw'), path('chunk_*')

    script:
    """
    fetch_2mass.sh ${band} ${params.ra} ${params.dec} ${params.size} raw
    ls raw > all.lst
    split -e -d -n r/${params.nchunks} all.lst chunk_
    """
}

process PROJECT {                        // * reproject each image onto the canvas
    tag "${band}-${chunk.name}"

    input:
    tuple val(band), path(raw), path(chunk)
    path hdr

    output:
    tuple val(band), path('proj/*')

    script:
    """
    mkdir -p proj
    while read f; do
        mProjectPP ${raw}/\$f proj/p_\$f ${hdr} || echo "skip \$f"
    done < ${chunk}
    """
}

process OVERLAPS {                       // find overlapping pairs, split the tables into chunks
    tag "${band}"

    input:
    tuple val(band), path('proj/*')

    output:
    tuple val(band), path('pimages.tbl'), path('dchunk_*.tbl'), path('ichunk_*.tbl')

    script:
    """
    mImgtbl proj pimages.tbl
    mOverlaps pimages.tbl diffs.tbl
    split_table.sh diffs.tbl   ${params.nchunks} dchunk_
    split_table.sh pimages.tbl ${params.nchunks} ichunk_
    """
}

process DIFFFIT {                        // * fit the brightness difference of each overlap
    tag "${band}-${dchunk.baseName}"

    input:
    tuple val(band), path('proj/*'), path(dchunk)
    path hdr

    output:
    tuple val(band), path("fits_${dchunk.baseName}.tbl")

    script:
    """
    mkdir -p diffs
    mDiffFitExec -p proj ${dchunk} ${hdr} diffs fits_${dchunk.baseName}.tbl
    rm -rf diffs
    """
}

process BGMODEL {                        // combine all fits, solve one correction per image
    tag "${band}"

    input:
    tuple val(band), path(pimages), path(fits)

    output:
    tuple val(band), path('corrections.tbl')

    script:
    """
    concat_tables.sh fits.tbl ${fits}
    mBgModel ${pimages} fits.tbl corrections.tbl
    """
}

process BGCORR {                         // * apply the corrections
    tag "${band}-${ichunk.baseName}"

    input:
    tuple val(band), path('proj/*'), path(corrections), path(ichunk)

    output:
    tuple val(band), path('corr/*')

    script:
    """
    bg_chunk.sh ${ichunk} ${corrections} proj corr
    """
}

process ADD {                            // co-add one mosaic (suffix '' = corrected, '_nobg' = comparison)
    tag "${band}${suffix}"
    publishDir params.outdir, mode: 'copy'

    input:
    tuple val(band), path('img/*'), val(suffix)
    path hdr

    output:
    tuple val(band), val(suffix), path("${params.name}_${band}${suffix}.fits")

    script:
    """
    mImgtbl img images.tbl
    mAdd -p img images.tbl ${hdr} ${params.name}_${band}${suffix}.fits
    """
}

process COLOR {                          // mViewer color composite: K=red H=green J=blue
    tag "${suffix}"
    publishDir params.outdir, mode: 'copy'

    input:
    tuple val(suffix), path(mosaics)

    output:
    path "${params.name}_color${suffix}*.png"

    script:
    def n = params.name
    """
    # full-size color image
    mViewer -blue  ${n}_j${suffix}.fits -1s 99.999% gaussian-log \
            -green ${n}_h${suffix}.fits -1s 99.999% gaussian-log \
            -red   ${n}_k${suffix}.fits -1s 99.999% gaussian-log \
            -out   ${n}_color${suffix}.png

    # 3x smaller preview (easy to download)
    for b in j h k; do mShrink ${n}_\${b}${suffix}.fits small_\${b}.fits 3; done
    mViewer -blue  small_j.fits -1s 99.999% gaussian-log \
            -green small_h.fits -1s 99.999% gaussian-log \
            -red   small_k.fits -1s 99.999% gaussian-log \
            -out   ${n}_color${suffix}_small.png
    """
}


workflow {
    hdr = MAKE_HDR()
    raw = FETCH(channel.fromList(params.bands.tokenize(',')))

    // *1 reproject: one task per chunk, then regroup by band
    proj_tasks = raw.flatMap { band, dir, chunks -> asList(chunks).collect { c -> [band, dir, c] } }
    proj = PROJECT(proj_tasks, hdr)
        .groupTuple()
        .map { band, lists -> [band, lists.flatten()] }

    ov = OVERLAPS(proj)

    // *2 difference fitting
    diff_tasks = proj.join(ov)
        .flatMap { band, files, pimg, dchunks, ichunks -> asList(dchunks).collect { d -> [band, files, d] } }
    fits = DIFFFIT(diff_tasks, hdr).groupTuple()

    corrections = BGMODEL(ov.map { band, pimg, d, i -> [band, pimg] }.join(fits))

    // *3 background correction
    bg_tasks = proj.join(corrections)
        .join(ov.map { band, pimg, d, i -> [band, i] })
        .flatMap { band, files, ctbl, ichunks -> asList(ichunks).collect { i -> [band, files, ctbl, i] } }
    corrected = BGCORR(bg_tasks)
        .groupTuple()
        .map { band, lists -> [band, lists.flatten()] }

    // co-add: corrected version + uncorrected comparison
    to_add = corrected.map { band, files -> [band, files, ''] }
        .mix(proj.map { band, files -> [band, files, '_nobg'] })
    mosaics = ADD(to_add, hdr)

    // once all three bands are done, build the color image
    by_version = mosaics
        .map { band, suffix, f -> [suffix, f] }
        .groupTuple(size: params.bands.tokenize(',').size())
    COLOR(by_version)
}
END_OF_FILE
```

### bin/make_hdr.sh

```bash
cat > bin/make_hdr.sh <<'END_OF_FILE'
#!/bin/bash
# Build the Montage canvas header (region.hdr)
# Usage: make_hdr.sh <RA> <Dec> <size_deg>
# Canvas centered on (RA, Dec), TAN projection, 1 arcsec/pixel (same as 2MASS)
ra=$1; dec=$2; size=$3
npix=$(awk -v s="$size" 'BEGIN{printf "%d", s*3600}')
crpix=$(awk -v n="$npix" 'BEGIN{printf "%.1f", n/2+0.5}')
cat <<EOF
SIMPLE  = T
BITPIX  = -64
NAXIS   = 2
NAXIS1  = $npix
NAXIS2  = $npix
CTYPE1  = 'RA---TAN'
CTYPE2  = 'DEC--TAN'
EQUINOX = 2000
CRVAL1  = $ra
CRVAL2  = $dec
CRPIX1  = $crpix
CRPIX2  = $crpix
CDELT1  = -0.000277778
CDELT2  = 0.000277778
CROTA2  = 0.000000
END
EOF
END_OF_FILE
```

### bin/fetch_2mass.sh

```bash
cat > bin/fetch_2mass.sh <<'END_OF_FILE'
#!/bin/bash
# Download all 2MASS images of one band from IRSA
# Usage: fetch_2mass.sh <band j|h|k> <RA> <Dec> <size_deg> <out_dir>
set -euo pipefail
band=$1; ra=$2; dec=$3; size=$4; out=$5

# 1) ask the SIA service which images cover the region
curl -sf --retry 3 "https://irsa.ipac.caltech.edu/cgi-bin/2MASS/IM/nph-im_sia?POS=${ra},${dec}&SIZE=${size}" > sia.xml

# 2) keep the direct download links of this band (ji=J, hi=H, ki=K)
grep -o "https://[^]]*nph-im?[^]]*name=${band}i[^]]*\.fits" sia.xml | sort -u > urls.txt
echo "band ${band}: $(wc -l < urls.txt) images"

# 3) download 3 at a time; files are gzip — verify, retry up to 5 times, then unzip
dl() {
    local u=$1 f="${1##*name=}.gz"
    for i in 1 2 3 4 5; do
        curl -sf --max-time 300 -o "$f" "$u" && gzip -t "$f" 2>/dev/null && return 0
        echo "retry $f ($i)" >&2; sleep 3
    done
    return 1
}
export -f dl
mkdir -p "$out" && cd "$out"
xargs -P 3 -n 1 bash -c 'dl "$1"' _ < ../urls.txt
gunzip -f ./*.gz
END_OF_FILE
```

### bin/split_table.sh

```bash
cat > bin/split_table.sh <<'END_OF_FILE'
#!/bin/bash
# Split a Montage (IPAC) table into N chunks, each keeping the header
# Usage: split_table.sh <table> <n> <out_prefix>
set -euo pipefail
tbl=$1; n=$2; prefix=$3
grep -E  '^[|\\]' "$tbl" > _head.txt || true   # header lines start with | or \
grep -vE '^[|\\]' "$tbl" > _body.txt || true   # data lines
split -e -d -n r/"$n" _body.txt _part_         # round-robin into N parts
for p in _part_*; do
    cat _head.txt "$p" > "${prefix}${p#_part_}.tbl"
done
rm -f _head.txt _body.txt _part_*
END_OF_FILE
```

### bin/concat_tables.sh

```bash
cat > bin/concat_tables.sh <<'END_OF_FILE'
#!/bin/bash
# Merge several Montage tables with the same columns (keeps the first header)
# Usage: concat_tables.sh <out_table> <table1> [table2 ...]
set -euo pipefail
out=$1; shift
grep -E '^[|\\]' "$1" > "$out"
for t in "$@"; do
    grep -vE '^[|\\]' "$t" >> "$out" || true
done
END_OF_FILE
```

### bin/bg_chunk.sh

```bash
cat > bin/bg_chunk.sh <<'END_OF_FILE'
#!/bin/bash
# Background-correct one chunk of images (replaces mBgExec, which crashes on chunked tables)
# Usage: bg_chunk.sh <image_table_chunk> <corrections.tbl> <in_dir> <out_dir>
# For each image, look up its A B C coefficients by id and call mBackground
#   image table (mImgtbl):       column 1 = cntr (id), last column = fname
#   corrections table (mBgModel): columns 1-4 = id, a, b, c
set -euo pipefail
itbl=$1; ctbl=$2; indir=$3; outdir=$4
mkdir -p "$outdir"

# debug info to stderr (visible in the task's .command.err)
echo "== $itbl (first 4 lines)" >&2;  head -4 "$itbl" >&2
echo "== $ctbl (first 4 lines)" >&2;  head -4 "$ctbl" >&2

data() { grep -vE '^[|\\]' "$1" | awk 'NF'; }   # data lines only

data "$ctbl" | awk '{ print $1, $2, $3, $4 }' > coef.txt
data "$itbl" | awk '{ print $1, $NF }'        > imgs.txt

# pair each image with its coefficients (no entry -> 0 0 0), then correct one by one
awk 'NR == FNR { a[$1] = $2 " " $3 " " $4; next } { print $2, ($1 in a ? a[$1] : "0 0 0") }' coef.txt imgs.txt |
while read -r f a b c; do
    if [ ! -e "$indir/$f" ]; then
        echo "ERROR: $indir/$f not found (table parsing problem, see header above)" >&2
        exit 1
    fi
    # POSIXLY_CORRECT: negative coefficients (e.g. -2.0e-04) must not be parsed as options
    POSIXLY_CORRECT=1 mBackground "$indir/$f" "$outdir/$f" "$a" "$b" "$c"
    area_in="$indir/${f%.fits}_area.fits"
    area_out="$outdir/${f%.fits}_area.fits"
    [ -e "$area_out" ] || cp "$area_in" "$area_out"    # mAdd needs the area files
done
END_OF_FILE
```

### experiments/run_all.sh *(optional, Step 8)*

```bash
cat > experiments/run_all.sh <<'END_OF_FILE'
#!/bin/bash
# Scaling experiments: run the full pipeline 4 times, keep each trace and timeline, print a comparison table
# Usage (on head, in the background): nohup experiments/run_all.sh > experiments/run_all.log 2>&1 &
#
#   run      workers   nchunks   compares
#   w2_c4      2          4      baseline
#   w2_c1      2          1      granularity: coarse (hardly split)
#   w2_c12     2          12     granularity: fine (split into many small tasks)
#   w1_c4      1          4      scaling: worker1 only
set -euo pipefail
cd /shared/montage-nf

# whatever happens, make worker2 available again at the end
trap 'sudo scontrol update nodename=worker2 state=resume 2>/dev/null || true' EXIT

run() {                                   # run <name> <nchunks>
    local name=$1 chunks=$2
    echo "=== $(date +%T) start $name (nchunks=$chunks)"
    nextflow run main.nf -ansi-log false --nchunks "$chunks" > "experiments/$name.log" 2>&1
    mkdir -p "experiments/$name"
    cp results/trace.txt results/timeline.html "experiments/$name/"
    echo "=== $(date +%T) done  $name"
}

run w2_c4  4
run w2_c1  1
run w2_c12 12

sudo scontrol update nodename=worker2 state=drain reason=scaling-test   # worker1 only
run w1_c4  4
sudo scontrol update nodename=worker2 state=resume

python3 experiments/analyze.py experiments/w2_c4/trace.txt experiments/w1_c4/trace.txt \
        experiments/w2_c1/trace.txt experiments/w2_c12/trace.txt | tee experiments/summary.txt
END_OF_FILE
```

### experiments/analyze.py *(optional, Step 8)*

```bash
cat > experiments/analyze.py <<'END_OF_FILE'
#!/usr/bin/env python3
"""
Summarize the trace.txt of one or more runs into a comparison table.
Usage: python3 experiments/analyze.py experiments/*/trace.txt

Columns
  tasks     number of tasks
  total     end-to-end: first task submitted -> last task finished
  compute   without the download (FETCH): first PROJECT started -> last task finished
  cpu_sum   sum of all task run times (the time it would take on a single CPU)
  parallel  average parallelism = cpu_sum / total
  hosts     tasks executed per worker
"""
import csv
import os
import re
import sys
from collections import Counter
from datetime import datetime

UNIT = {"ms": 0.001, "s": 1, "m": 60, "h": 3600}


def seconds(text):
    return sum(float(v) * UNIT[u] for v, u in re.findall(r"([\d.]+)(ms|s|m|h)", text))


def when(text):
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S.%f")


def host_of(workdir):
    try:
        with open(os.path.join(workdir, ".command.host")) as f:
            return f.read().strip()
    except OSError:
        return "?"


def analyze(path):
    rows = [r for r in csv.DictReader(open(path), delimiter="\t") if r["status"] == "COMPLETED"]
    first_submit = min(when(r["submit"]) for r in rows)
    last_done = max(when(r["complete"]) for r in rows)
    compute_start = min(when(r["start"]) for r in rows if r["name"].startswith("PROJECT"))
    cpu_sum = sum(seconds(r["realtime"]) for r in rows)
    total = (last_done - first_submit).total_seconds()
    hosts = Counter(host_of(r["workdir"]) for r in rows)
    return {
        "name": os.path.basename(os.path.dirname(os.path.abspath(path))),
        "tasks": len(rows),
        "total": total,
        "compute": (last_done - compute_start).total_seconds(),
        "cpu_sum": cpu_sum,
        "parallel": cpu_sum / total,
        "hosts": " ".join(f"{h}={n}" for h, n in sorted(hosts.items())),
    }


results = [analyze(p) for p in sys.argv[1:]]
print(f"{'experiment':<12}{'tasks':>6}{'total(s)':>10}{'compute(s)':>12}{'cpu_sum(s)':>12}{'parallel':>10}   hosts")
for r in results:
    print(f"{r['name']:<12}{r['tasks']:>6}{r['total']:>10.0f}{r['compute']:>12.0f}"
          f"{r['cpu_sum']:>12.0f}{r['parallel']:>10.2f}   {r['hosts']}")
END_OF_FILE
```

Finally:

`[HEAD]`
```bash
chmod +x bin/* experiments/*
```
