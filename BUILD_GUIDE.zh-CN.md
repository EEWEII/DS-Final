# 在 AWS 上搭建分布式 Montage 天文图像拼接系统 — 搭建指南

[English](BUILD_GUIDE.md) | **中文**

**技术栈：** SLURM（作业调度）· Nextflow（工作流编排）· GlusterFS（共享存储）· Montage（天文图像拼接）
**平台：** AWS Learner Lab，3 台 EC2（Ubuntu 24.04）
**成果：** 用 2 台 worker 组成的集群，计算出一张无缝的 M17（天鹅星云）三色红外拼接图。

> 本指南只包含**最终可用、已经验证过**的配置。请按顺序操作；每一步最后都有 **✅ 检查**，没通过就不要继续往下做。

---

## 目录

0. [概览](#0-概览)
1. [准备工作](#1-准备工作)
2. [第 1 步 — 创建 AWS 资源](#2-第-1-步--创建-aws-资源)
3. [第 2 步 — 所有节点的基础配置](#3-第-2-步--所有节点的基础配置)
4. [第 3 步 — GlusterFS 共享存储](#4-第-3-步--glusterfs-共享存储)
5. [第 4 步 — SLURM 集群](#5-第-4-步--slurm-集群)
6. [第 5 步 — Nextflow 冒烟测试与重启测试](#6-第-5-步--nextflow-冒烟测试与重启测试)
7. [第 6 步 — Montage 工作流](#7-第-6-步--montage-工作流)
8. [第 7 步 — 收集结果与证据](#8-第-7-步--收集结果与证据)
9. [第 8 步 — 扩展性实验（可选）](#9-第-8-步--扩展性实验可选)
10. [日常操作](#10-日常操作)
11. [排错与已知现象](#11-排错与已知现象)
12. [设计说明](#12-设计说明)
13. [附录 — 全部项目文件源码](#13-附录--全部项目文件源码)

---

## 0. 概览

### 系统架构

![集群架构](docs/architecture.svg)

| 组件 | 在本项目中的作用 |
|---|---|
| **SLURM** | 决定每个任务在哪台 worker 上运行。`head` 只负责调度，`worker1` 和 `worker2` 负责计算。 |
| **Nextflow** | 把 Montage 工作流拆成一个个任务，管理任务之间的依赖关系，并用 `sbatch` 把每个任务提交给 SLURM。 |
| **GlusterFS** | 三个节点共用的文件系统（`/shared`）。`worker1` 生成的文件，下一步在 `worker2` 上可以直接读到。Replica 3 表示每个文件在三个节点上各存一份。 |
| **Montage** | 科学计算应用：把 2MASS 图像重投影、做背景校正，再合成一张拼接图。 |

### Montage 工作流

![Montage 工作流](docs/workflow.svg)

每个波段都经过同样的 7 个阶段。三个 ★ 阶段会被拆成多块，作为独立的 SLURM 作业**并行**执行；灰色阶段需要用到该波段的全部数据，只能作为一个作业执行。J、H、K 三个波段同时运行，最后用 `mViewer` 合成一张彩色图（全尺寸，外加一张小尺寸预览图）。

| 阶段 | 做什么 | Montage 工具 |
|---|---|---|
| 下载 | 从 IRSA 下载覆盖该天区的 2MASS 图像 | （`curl` + IRSA SIA 接口） |
| 重投影 ★ | 把每张图摆正到同一个像素网格（"画布"）上 | `mProjectPP` |
| 找重叠 | 列出所有两两重叠的图像对 | `mImgtbl`、`mOverlaps` |
| 比较亮度差 ★ | 测量每对重叠区域的亮度差 | `mDiffFitExec` |
| 背景模型 | 为每张图算出一个亮度校正量 | `mBgModel` |
| 背景校正 ★ | 把校正量应用到每张图上 | `mBackground` |
| 合成 | 把所有校正后的图叠成一张拼接图 | `mImgtbl`、`mAdd` |

流程还会把**未经背景校正**的图也合成一份（`*_nobg`），方便并排对比背景校正的效果：不做校正的话，2MASS 的扫描条带（在不同夜晚、不同天空亮度下拍摄）会显示成一条条颜色不同的竖条纹。

### 本指南的约定

每个命令块都标明了**在哪里运行**：

| 标签 | 在哪里运行 |
|---|---|
| `[LOCAL]` | 你自己的电脑（Windows 上用 PowerShell） |
| `[HEAD]` | `head` 节点 |
| `[WORKERS]` | `worker1` **和** `worker2` |
| `[ALL]` | 全部三个节点 |

`<尖括号>` 里的值要换成你自己的，例如 `<HEAD_PUBLIC_IP>`。

---

## 1. 准备工作

- 能使用 **AWS Academy Learner Lab** 课程。
- 一个 SSH 客户端。Windows 10/11 已经自带 OpenSSH（PowerShell 里可以直接用 `ssh` 和 `scp`）。
- 完整搭建大约需要 **2 小时**（一次 Learner Lab 会话是 4 小时）。
- 费用：3 台 t3.medium 运行时约每小时 0.13 美元。Lab 会话结束时实例会自动停机。

> **需要了解的 Learner Lab 特性**
> - 会话结束时实例会被**停机**（不是删除），下次点 *Start Lab* 会恢复。
> - 停机再启动后，**私有 IP 不变**，**公网 IP 会变**。每次 SSH 之前都要先到控制台查看当前的公网 IP。
> - 不能创建 IAM 角色。本项目不需要。

---

## 2. 第 1 步 — 创建 AWS 资源

### 1.1 打开控制台

在 Learner Lab 点 **Start Lab**，等绿灯亮后点 **AWS**。区域保持 **us-east-1**。

### 1.2 安全组

**EC2 → Security Groups → Create security group**

- Name 填 `ds-cluster-sg`，VPC 用默认的
- Inbound 规则：**SSH**，端口 22，来源 **My IP**
- 点 **Create**

创建后打开这个安全组 → **Edit inbound rules** → **Add rule**：

- Type 选 **All traffic**，Source 选 **Custom**，再选这个安全组自己（`sg-...`）
- **Save**

> 这条"指向自己"的规则让三个节点之间可以完全互通，SLURM、GlusterFS 和 munge 的端口就不用一个个单独开了。

### 1.3 启动三台实例

**EC2 → Launch instances**

| 设置项 | 值 |
|---|---|
| Name | `node`（之后再改名） |
| AMI | **Ubuntu Server 24.04 LTS**（x86_64） |
| Instance type | **t3.medium** |
| Key pair | **vockey** |
| Network settings → Edit | 选一个固定的子网（例如 `us-east-1a`）；*Select existing security group* → `ds-cluster-sg` |
| Storage | **30 GiB** gp3 |
| Number of instances（右侧面板） | **3** |

点 **Launch**。在实例列表里把三台实例分别改名为 `head`、`worker1`、`worker2`（点名字旁边的铅笔图标）。

记下每台实例的 **Private IPv4**，第 2 步会用到：

| 节点 | 私有 IPv4 |
|---|---|
| head | `<HEAD_PRIVATE_IP>` |
| worker1 | `<WORKER1_PRIVATE_IP>` |
| worker2 | `<WORKER2_PRIVATE_IP>` |

### 1.4 SSH 密钥

在 Learner Lab 点 **AWS Details → Download PEM**，保存为 `~\.ssh\labsuser.pem`。然后收紧它的权限，否则 SSH 会拒绝使用：

`[LOCAL]`
```powershell
icacls $HOME\.ssh\labsuser.pem /inheritance:r
icacls $HOME\.ssh\labsuser.pem /grant:r "$($env:USERNAME):R"
```

### 1.5 连接

开 **三个 PowerShell 窗口**，每个节点一个：

`[LOCAL]`
```powershell
ssh -i $HOME\.ssh\labsuser.pem ubuntu@<NODE_PUBLIC_IP>
```

### ✅ 检查

在 `head` 上 ping 两台 worker，都要有回应：

`[HEAD]`
```bash
ping -c 2 <WORKER1_PRIVATE_IP>
ping -c 2 <WORKER2_PRIVATE_IP>
```

预期：两条都显示 `2 packets transmitted, 2 received, 0% packet loss`。

---

## 3. 第 2 步 — 所有节点的基础配置

### 2.1 主机名

在对应的节点上运行**其中一条**：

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

然后防止 cloud-init 在重启后把主机名改回默认值：

`[ALL]`
```bash
echo "preserve_hostname: true" | sudo tee /etc/cloud/cloud.cfg.d/99-hostname.cfg
```

> 重新登录之前，命令提示符还会显示 `ip-172-...`，这只是显示问题，不影响使用。

### 2.2 /etc/hosts

`[ALL]` — 每个节点的内容完全一样：
```bash
sudo tee -a /etc/hosts <<EOF
<HEAD_PRIVATE_IP> head
<WORKER1_PRIVATE_IP> worker1
<WORKER2_PRIVATE_IP> worker2
EOF
```

### 2.3 安装软件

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

> - 如果出现紫色的 *"Which services should be restarted?"* 对话框，直接按 **回车**。
> - `slurmctld` / `slurmd` 可能显示启动失败，这是正常的：它们还没有配置文件（第 4 步才配置）。

Ubuntu 24.04 上的版本：SLURM 23.11、GlusterFS 11.1、Montage 6.0、OpenJDK 17。

### ✅ 检查

`[ALL]`
```bash
hostname; getent hosts head worker1 worker2; systemctl is-active glusterd munge; which mProjectPP
```

预期：本节点的名字、三行 `IP 主机名`、两个 `active`，以及 `/usr/bin/mProjectPP`。

`[HEAD]`
```bash
java -version
```

预期：`openjdk version "17..."`。

---

## 4. 第 3 步 — GlusterFS 共享存储

### 3.1 Brick 目录

*brick* 是 GlusterFS 在每个节点上实际存放数据的目录。

`[ALL]`
```bash
sudo mkdir -p /data/brick1/gv0
```

### 3.2 组建集群并创建卷

`[HEAD]`
```bash
sudo gluster peer probe worker1
sudo gluster peer probe worker2
sudo gluster volume create gv0 replica 3 head:/data/brick1/gv0 worker1:/data/brick1/gv0 worker2:/data/brick1/gv0 force
sudo gluster volume start gv0
sudo gluster volume info
```

> 必须加 `force`，因为 brick 放在系统盘上，GlusterFS 默认会拒绝。

### 3.3 挂载到 /shared

每个节点都从本机挂载这个卷。挂载方式是**按需挂载**（`x-systemd.automount`）：第一次访问 `/shared` 时才挂载。这样可以避免开机时 `glusterd` 还没准备好、挂载就抢先执行而失败的问题。

`[ALL]`
```bash
sudo mkdir -p /shared
echo "localhost:/gv0 /shared glusterfs defaults,_netdev,noauto,x-systemd.automount,x-systemd.requires=glusterd.service 0 0" | sudo tee -a /etc/fstab
sudo systemctl daemon-reload
sudo systemctl restart remote-fs.target
ls /shared
```

### 3.4 目录权限

权限信息保存在卷里，所以只需要在一台机器上做一次：

`[HEAD]`
```bash
sudo chown ubuntu:ubuntu /shared
```

### ✅ 检查

`[HEAD]`
```bash
echo "hello from head" > /shared/test.txt
```

`worker2`
```bash
cat /shared/test.txt; df -h /shared
```

预期：输出 `hello from head`，并且 `df` 那一行开头是 **`localhost:/gv0`**。如果开头是 `/dev/root`，说明 `/shared` **没有**挂载上，请看[排错与已知现象](#11-排错与已知现象)。

`[HEAD]` — `sudo gluster volume info` 必须显示 `Type: Replicate`、`Status: Started`、`Number of Bricks: 1 x 3 = 3`。

---

## 5. 第 4 步 — SLURM 集群

### 4.1 共享 munge 密钥

SLURM 各节点之间用 munge 认证身份，所以所有节点必须使用**同一把**密钥。我们以 head 的密钥为准，通过 `/shared` 分发。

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

`[HEAD]` — 两台 worker 都复制完后，删掉共享目录里的副本，并生成一个测试凭证：
```bash
sudo rm /shared/munge.key
munge -n > /shared/cred
```

`worker1` — 解开测试凭证（5 分钟内有效）：
```bash
unmunge < /shared/cred
```

预期：`STATUS: Success (0)` 和 `ENCODE_HOST: head`。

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

| 配置 | 原因 |
|---|---|
| `ProctrackType=proctrack/linuxproc`、`TaskPlugin=task/none` | 不使用 cgroup 插件，避开 Ubuntu 24.04 上 cgroup v2 的配置问题 |
| `SelectTypeParameters=CR_CPU` | 按 CPU 分配；每台 worker 同时运行 2 个单 CPU 任务 |
| `ReturnToService=2` | Lab 重启后，节点自动恢复为可用 |
| `SchedulerParameters=bf_interval=5` | 回填调度器每 5 秒运行一次，而不是默认的 30 秒（见[排错与已知现象](#11-排错与已知现象)里的 `InvalidAccount`） |
| `NodeName=worker[1-2]` | 只有 worker 负责计算，`head` 只负责调度 |

### 4.3 安装配置并启动服务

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

> 以后要修改 `slurm.conf` 时：先改 `/shared/slurm.conf`，复制到**所有**节点的 `/etc/slurm/`，再在 `head` 上运行 `sudo scontrol reconfigure`。

### ✅ 检查

`[HEAD]`
```bash
sinfo
srun -N2 hostname
```

预期：`main*  up  infinite  2  idle  worker[1-2]`，接着输出 `worker1` 和 `worker2`（顺序不限）。

---

## 6. 第 5 步 — Nextflow 冒烟测试与重启测试

Nextflow **只在 `head` 上运行**。它把每个任务包装成一个 `sbatch` 作业；worker 上只需要有 `bash` 和任务要调用的工具。

### 5.1 安装 Nextflow

`[HEAD]`
```bash
cd ~ && curl -s https://get.nextflow.io | bash
sudo mv nextflow /usr/local/bin/
nextflow -version
```

（测试使用的版本是 Nextflow 26.10.8。）

### 5.2 Hello 测试流程

项目目录**必须放在 `/shared` 下面**：Nextflow 会在项目目录里创建 `work/` 文件夹，worker 必须能读写它。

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

运行期间，可以在另一个 `head` 窗口用 `watch -n 2 squeue` 观察作业。

### ✅ 检查

预期：显示 `8 of 8 ✔`（或者 8 行 `Submitted process`），并且输出里**同时**出现 `worker1` 和 `worker2`。

### 5.3 重启测试

确认集群重启后能自己恢复。每次开启新的 Lab 会话时，发生的就是这个过程。

1. EC2 控制台 → 选中三台实例 → **Instance state → Reboot**。
2. 等 1–2 分钟后重新 SSH 登录 `head`（重启不会改变公网 IP）。

`[HEAD]`
```bash
ls /shared; df -h /shared; sinfo; srun -N2 hostname
sudo gluster volume status gv0 | head -8
```

### ✅ 检查

- `ls` 能看到 `hello`、`slurm.conf`、`test.txt` 等
- `df` 开头是 **`localhost:/gv0`**
- 两台节点都是 `idle`，`srun` 输出两台 worker 的名字
- 每一行 `Brick` 都显示 `Online Y`

---

## 7. 第 6 步 — Montage 工作流

### 6.1 数据源测试

图像来自 IRSA 的 2MASS 档案（*Simple Image Access* 接口）。先用 M17 周围 0.2° 的小天区快速测试：

`[HEAD]`
```bash
mkdir -p /shared/test && cd /shared/test
curl -s "https://irsa.ipac.caltech.edu/cgi-bin/2MASS/IM/nph-im_sia?POS=275.108,-16.177&SIZE=0.2" > sia.xml
grep -o 'https://[^]]*nph-im?[^]]*name=ji[^]]*\.fits' sia.xml > urls.txt
wc -l urls.txt
```

预期：`6 urls.txt`。（`name=ji` 筛选 J 波段；`hi` 是 H 波段，`ki` 是 K 波段。）

### 6.2 创建项目

项目放在 `/shared/montage-nf`：

```
montage-nf/
├── main.nf               工作流主体（9 个 process）
├── nextflow.config       SLURM 执行器 + trace/report/timeline/dag 记录
├── bin/                  辅助脚本，Nextflow 会把这个文件夹加进每个任务的 PATH
│   ├── make_hdr.sh       生成画布模板（中心、边长、每像素 1 角秒）
│   ├── fetch_2mass.sh    从 IRSA 下载一个波段（并发、校验、失败重试）
│   ├── split_table.sh    把 Montage 表格拆成 N 块（每块保留表头）
│   ├── concat_tables.sh  把分块表格合并回一个
│   └── bg_chunk.sh       用 mBackground 对一块图像做背景校正
└── experiments/          可选的扩展性实验（第 8 步）
    ├── run_all.sh        用不同配置把流程跑 4 次
    └── analyze.py        把 trace 文件整理成对比表
```

以下两种方式**任选一种**：

**方式 A：复制整个文件夹**（如果你手上已经有，例如从团队仓库获取）：

`[LOCAL]`
```powershell
scp -i $HOME\.ssh\labsuser.pem -r <PATH_TO>\montage-nf ubuntu@<HEAD_PUBLIC_IP>:/shared/
```

**方式 B：在 `head` 上逐个创建文件**，把[附录](#13-附录--全部项目文件源码)里的代码块依次粘贴运行。

两种方式之后都要运行：

`[HEAD]`
```bash
cd /shared/montage-nf && chmod +x bin/*
```

### 6.3 试跑：0.2°（约 1 分钟）

先跑一个小天区，结果写到单独的 `results-test/` 文件夹：

`[HEAD]`
```bash
cd /shared/montage-nf
nextflow run main.nf --size 0.2 --outdir results-test
```

运行期间，在另一个窗口运行 `watch -n 2 squeue`，可以看到作业分布到两台 worker 上。

### ✅ 检查

所有 process 都以 ✔ 结束，然后：

`[HEAD]`
```bash
ls results-test
```

预期（`report.html`、`timeline.html`、`dag.html` 和 `trace.txt` 固定写在 `results/` 里）：
```
M17_color.png   M17_color_nobg.png   M17_color_nobg_small.png   M17_color_small.png
M17_h.fits      M17_h_nobg.fits      M17_j.fits                 M17_j_nobg.fits
M17_k.fits      M17_k_nobg.fits
```

### 6.4 正式运行：1°

默认参数就是正式版：M17 周围 1° × 1° 的天区，每个波段 40 张图（共 120 张，下载约 180 MB），输出 3600 × 3600 像素的拼接图。在我们的集群上，完整运行一次**约 3–4 分钟**（包含下载）。

用**后台模式**（`-bg`）运行，这样关掉 SSH 窗口或断线都不会中断它：

`[HEAD]`
```bash
cd /shared/montage-nf
nextflow run main.nf -bg > run.log
tail -f run.log
```

按 `Ctrl+C` 只是停止 `tail` 查看，流程会继续运行。查看是否完成：

`[HEAD]`
```bash
nextflow log | tail -1
```

`STATUS` 列显示 `OK` 时表示运行完成。

### ✅ 检查

`[HEAD]`
```bash
ls -lh results
```

预期：文件名与试跑相同，`M17_*.fits` 每个约 **99 MB**，另外还有 `report.html`、`timeline.html`、`dag.html` 和 `trace.txt`。

### 6.5 参数

任何参数都可以在命令行用 `--参数名 值` 覆盖：

| 参数 | 默认值 | 含义 |
|---|---|---|
| `--name` | `M17` | 输出文件名前缀 |
| `--ra` / `--dec` | `275.108` / `-16.177` | 天区中心（度） |
| `--size` | `1.0` | 天区边长（度） |
| `--bands` | `j,h,k` | 2MASS 波段（合成彩色图需要三个都有） |
| `--nchunks` | `4` | 每个 ★ 阶段、每个波段拆成几块并行 |
| `--outdir` | `results` | 最终文件复制到哪里 |

### 6.6 断点续跑

如果运行中途停止（某个任务失败，或者 Lab 会话结束），解决问题后加上 `-resume`：已经完成的任务会直接复用（显示为 `Cached`），只重跑剩下的部分。

`[HEAD]`
```bash
nextflow run main.nf -resume -bg > run.log
```

> 续跑会把 `report.html`、`timeline.html` 和 `trace.txt` **覆盖**成续跑这一次的记录（大部分是复用的缓存任务）。报告里要用的最终证据，请不加 `-resume` 干净地跑一次。

---

## 8. 第 7 步 — 收集结果与证据

### 7.1 下载结果

全尺寸文件很大（`.fits` 约 99 MB，全尺寸 PNG 约 23 MB，预览 PNG 约 3 MB）。先下载**小尺寸预览图和报告**；网速快的话再下载全尺寸 PNG。`scp` 可以在一条命令里写多个来源（但**不支持** `*.{png,html}` 这种写法）：

`[LOCAL]`
```powershell
mkdir <LOCAL_FOLDER> -Force
scp -i $HOME\.ssh\labsuser.pem "ubuntu@<HEAD_PUBLIC_IP>:/shared/montage-nf/results/*_small.png" "ubuntu@<HEAD_PUBLIC_IP>:/shared/montage-nf/results/*.html" "ubuntu@<HEAD_PUBLIC_IP>:/shared/montage-nf/results/*.txt" <LOCAL_FOLDER>
```

| 文件 | 内容 |
|---|---|
| `M17_color.png` | 最终的彩色拼接图，3600 × 3600 像素（K = 红，H = 绿，J = 蓝） |
| `M17_color_small.png` | 同一张图的 1200 × 1200 像素预览版 |
| `M17_color_nobg*.png` | **未做**背景校正的版本，用来做前后对比 |
| `M17_j/h/k.fits` | 单波段的科学数据拼接图（可以用 SAOImage DS9 或 astropy 打开） |
| `report.html` | Nextflow 运行报告：每个任务的 CPU、内存和耗时 |
| `timeline.html` | 所有任务的甘特图，能直观看到并行阶段 |
| `dag.html` | 工作流结构图 |
| `trace.txt` | 每个任务一行（SLURM 作业号、状态、时间、工作目录） |

### 7.2 任务在两台 worker 上的分布

从 SLURM 调度器日志统计（会把集群运行过的所有作业都算进去，包括 hello 测试）：

`[HEAD]`
```bash
sudo grep -E "Started JobId|Allocate JobId" /var/log/slurm/slurmctld.log | grep -oE "worker[0-9]+" | sort | uniq -c
```

只精确统计最近一次运行：每个任务都会把自己所在的主机名写进工作目录的 `.command.host` 文件，而 `trace.txt` 的最后一列就是工作目录：

`[HEAD]`
```bash
cd /shared/montage-nf
awk -F'\t' 'NR>1 {print $NF}' results/trace.txt | while read d; do cat "$d/.command.host"; done | sort | uniq -c
```

我们一次干净的 1° 运行（54 个任务）的结果：

```
     28 worker1
     26 worker2
```

`worker1` 和 `worker2` 分到的任务数大致相当，说明 SLURM 做到了负载均衡。

---

## 9. 第 8 步 — 扩展性实验（可选）

用同一条流程跑 4 次，回答两个经典的分布式系统问题：

| 运行名 | worker 数 | `--nchunks` | 要回答的问题 |
|---|---|---|---|
| `w2_c4` | 2 | 4 | 基准（默认配置） |
| `w1_c4` | **1** | 4 | **扩展性**：多一台机器能快多少？ |
| `w2_c1` | 2 | **1** | **任务粒度**：几乎不拆分会怎样？ |
| `w2_c12` | 2 | **12** | **任务粒度**：拆得很碎会怎样？ |

跑 1 台 worker 的实验时，脚本会暂时把 `worker2` 设为 `drain`（SLURM 不再给它分配新作业，但它仍然是 GlusterFS 卷的一部分），跑完后恢复。即使脚本中途出错，也会自动恢复。

### 8.1 一次跑完四组

两个脚本放在 `montage-nf/experiments/`（见[附录](#13-附录--全部项目文件源码)，或者直接复制文件夹）。整组实验约 15–20 分钟，在后台运行：

`[HEAD]`
```bash
cd /shared/montage-nf && chmod +x experiments/*
nohup experiments/run_all.sh > experiments/run_all.log 2>&1 &
tail -f experiments/run_all.log
```

日志里每组实验会出现一对 `start` / `done`，最后输出对比表。每次运行的 `trace.txt` 和 `timeline.html` 都另存在 `experiments/<运行名>/` 里。

### ✅ 检查

`[HEAD]`
```bash
cat experiments/summary.txt
```

| 列 | 含义 |
|---|---|
| `total` | 端到端耗时：第一个任务提交 → 最后一个任务完成 |
| `compute` | 去掉下载的计算耗时：第一个 `PROJECT` 开始 → 最后一个任务完成（IRSA 下载速度每次不同，比较时看这一列） |
| `cpu_sum` | 所有任务运行时间之和（约等于只有 1 个 CPU 时需要的时间） |
| `parallel` | 平均同时运行的任务数 = `cpu_sum / total` |

### 8.2 我们的实验结果

```
experiment   tasks  total(s)  compute(s)  cpu_sum(s)  parallel   hosts
w2_c4           54       187         145         364      1.95   worker1=30 worker2=24
w1_c4           54       272         235         332      1.22   worker1=54
w2_c1           27       167         130         309      1.84   worker1=16 worker2=11
w2_c12         126       237         195         374      1.58   worker1=63 worker2=63
```

![扩展性实验](docs/experiments.svg)

**扩展性。** 从 1 台 worker 增加到 2 台：计算耗时从 235 秒降到 145 秒，**加速比 1.62×（并行效率 81%）**；端到端加速比 1.45×。达不到 2 倍，是因为合成（`ADD`）和彩色图（`COLOR`）都是单任务执行，下载又受网络速度限制，这就是阿姆达尔定律。只有 1 台 worker 时，它有 2 个 CPU，平均并行度却只有 1.22，也说明流程里串行部分的占比不小。

**任务粒度。** 拆得很碎（12 块，126 个任务）明显最慢：每个 SLURM 作业都要花几秒钟在提交、调度和准备文件上，126 个作业累积起来的开销超过了多出来的并行收益。在这个数据规模下（每个波段 40 张图，每张图只需几秒钟处理），1 块甚至比 4 块还略快：三个波段本身就能提供 3 个并行任务，而粗粒度的任务开销最小。最佳的分块大小取决于"每个任务的计算量"和"每个任务的调度开销"之比；拼接更大的天区（每个波段图像更多）时，细粒度的优势才会显现。这也是 Pegasus 等工作流系统要把小任务聚类合并（task clustering）的原因。

> 每个配置只跑了一次，1 块和 4 块之间 15 秒的差距可能在正常波动范围内。把 `run_all.sh` 跑 2–3 次取平均，结论会更可靠。

写报告时，可以对比 `experiments/w1_c4/timeline.html` 和 `experiments/w2_c4/timeline.html`：每根横条的灰色部分是在 SLURM 队列里排队等待的时间。只有 1 台 worker 时，`PROJECT` 任务会排成一个长得多的"阶梯"。

### 8.3 下载实验数据

trace、timeline、日志和汇总表加起来只有 1–2 MB：

`[LOCAL]`
```powershell
scp -i $HOME\.ssh\labsuser.pem -r ubuntu@<HEAD_PUBLIC_IP>:/shared/montage-nf/experiments <LOCAL_FOLDER>
```

---

## 10. 日常操作

**开启新的 Lab 会话**

1. 点 *Start Lab*，等绿灯亮。三台实例会一起启动。
2. 到 EC2 控制台查看**新的公网 IP**。
3. SSH 登录 `head`，做健康检查：

`[HEAD]`
```bash
ls /shared; df -h /shared; sinfo
```

健康的标准：能列出文件，`df` 显示 `localhost:/gv0`，两台 worker 都是 `idle`。不需要手动重启任何服务。

**三台节点要一起开着。** 卷是三副本的，至少要有 2 台在线才能写入。

**结束会话**：什么都不用做，Learner Lab 会自动停机。正在运行的流程会被中断。下次开启后，先在 `head` 上运行 `scancel -u ubuntu` 清掉残留的 SLURM 作业，再用 `nextflow run main.nf -resume -bg > run.log` 续跑。

---

## 11. 排错与已知现象

| 现象 | 含义 / 解决办法 |
|---|---|
| `squeue` 里作业是 `PD`，原因显示 **`InvalidAccount`**，`slurmctld.log` 里有 `has invalid account` | **无害。** SLURM 23.11 在没有账户数据库时，主调度器会跳过这些作业，但回填调度器仍然会启动它们。设置了 `bf_interval=5` 后，作业最多等约 5 秒就会开始。 |
| Nextflow 输出里只显示了部分 `view()` 结果 | 动态（ANSI）显示会刷新屏幕，覆盖掉前面的行。加上 `-ansi-log false` 就能看到每一行。 |
| `df -h /shared` 开头是 `/dev/root` | `/shared` 没有挂载上。运行 `ls /shared`（会触发按需挂载），再用 `sudo gluster volume status gv0` 检查，所有 brick 都必须是 `Online Y`。另外检查第 3.3 步写进 `/etc/fstab` 的那一行。 |
| `sinfo` 显示某个节点是 `down` 或 `drain` | 在那台 worker 上运行 `sudo tail -20 /var/log/slurm/slurmd.log`，检查 munge 是否 `active`、munge 密钥是否一致。然后在 `head` 上运行 `sudo scontrol update nodename=worker1 state=resume`。 |
| 流程里某个任务失败 | Nextflow 会输出该任务的 *Work dir*。查看 `<工作目录>/.command.err` 和 `.command.out`，解决问题后加 `-resume` 续跑。 |
| SSH 连接超时 | Lab 重启后公网 IP 变了，去 EC2 控制台查看新 IP。如果 IP 没错，可能是**你自己的** IP 变了（换了网络或开了 VPN）：在 `ds-cluster-sg` 里编辑 SSH 规则，重新选择 **My IP**。 |
| Lab 重启后 SSH 提示 *"The authenticity of host … can't be established"* | 正常现象：同一台机器换了新的公网 IP。输入 `yes` 即可。 |
| `scp` 对 `*.{png,html}` 这类写法报 `No such file or directory` | Windows 的 OpenSSH 不支持 `{…}` 展开。把每种文件分别写成一个来源（见第 7.1 步）。 |

---

## 12. 设计说明

以下几点和"教科书式"的 Montage 用法不同，这里简单说明原因：

- **数据下载直接调用 IRSA 的 SIA 接口**（`curl` + `grep`），而不用 Montage 的 `mArchiveList`。`mArchiveList` 依赖 IPAC 一个较老的查询服务，这个服务目前已经查不到 2MASS 的数据。
- **画布模板由 `make_hdr.sh` 生成**，而不用 `mHdr`，这样就不依赖在线的天体名称解析服务。三个波段共用同一张画布，保证合成彩色图时像素完全对齐。
- **背景校正用 `bg_chunk.sh`（每张图调用一次 `mBackground`）**，而不用 `mBgExec`。`mBgExec` 要求输入完整的图像表，给它分块后的表格时会崩溃；而逐张调用 `mBackground` 也正是 Pegasus Montage 基准工作流在这一步的做法。
- **分块（`--nchunks`）**：一次 `mProjectPP` 调用只要几秒，而调度一个 SLURM 作业也要几秒。把图像分块打包，可以在控制调度开销的同时，仍然让两台 worker 都有足够的并行工作。调整 `--nchunks` 就是一个简单的"粒度 vs. 开销"实验。
- **彩色图用 `mViewer` 生成**，每个通道使用 `gaussian-log` 拉伸，能同时呈现暗淡的星云和密集的星场。预览图是先用 `mShrink` 把每个波段缩小 3 倍，再调用一次 `mViewer` 生成的，不需要额外的软件。
- **GlusterFS 使用三副本**，每个节点都有一份完整数据，任意一台机器故障都不会丢数据。如果只在两台 worker 上做双副本，会有"脑裂"（split-brain）的风险。

---

## 13. 附录 — 全部项目文件源码

在 `head` 上依次粘贴运行每个代码块。它们使用带引号的 heredoc（`<<'END_OF_FILE'`），所以内容不会被 shell 展开或改动。

`[HEAD]`
```bash
mkdir -p /shared/montage-nf/bin /shared/montage-nf/experiments && cd /shared/montage-nf
```

### nextflow.config

```bash
cat > nextflow.config <<'END_OF_FILE'
// 所有任务都交给 SLURM 调度
process {
    executor = 'slurm'
    queue    = 'main'
    cpus     = 1
    // 每个任务记下自己在哪台机器上运行（trace 的 hostname 字段在 SLURM 下不会填）
    beforeScript = 'hostname > .command.host'
}

executor {
    queueSize    = 50
    pollInterval = '5 sec'
}

// 运行记录：报告里用来证明任务分布在不同节点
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
//  Montage 天文图像拼接工作流（Nextflow + SLURM + GlusterFS）
//  每个波段：下载 → 重投影★ → 找重叠 → 比较亮度差★ → 背景模型 → 背景校正★ → 合成
//  ★ = 拆成 nchunks 块，由 SLURM 分发到各 worker 并行执行
// =====================================================================

params.name    = 'M17'        // 输出文件名前缀
params.ra      = 275.108      // 天区中心 赤经（度）
params.dec     = -16.177      // 天区中心 赤纬（度）
params.size    = 1.0          // 天区边长（度）
params.bands   = 'j,h,k'      // 2MASS 三个波段
params.nchunks = 4            // ★ 阶段每个波段拆成几块
params.outdir  = 'results'

// 单个文件和文件列表统一成列表
def asList(x) {
    if (x instanceof List) {
        return x
    }
    return [x]
}


process MAKE_HDR {                       // 建画布
    output:
    path 'region.hdr'

    script:
    """
    make_hdr.sh ${params.ra} ${params.dec} ${params.size} > region.hdr
    """
}

process FETCH {                          // 下载原图，并把文件名单拆成 N 块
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

process PROJECT {                        // ★ 重投影：把每张图摆正到画布上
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

process OVERLAPS {                       // 找出两两重叠的图，并把表格拆块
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

process DIFFFIT {                        // ★ 比较每对重叠图的亮度差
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

process BGMODEL {                        // 汇总所有亮度差，算出每张图的校正量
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

process BGCORR {                         // ★ 按校正量调整每张图的亮度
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

process ADD {                            // 合成一张大图（suffix='' 校正版 / '_nobg' 对比版）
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

process COLOR {                          // mViewer 三色合成：K=红 H=绿 J=蓝
    tag "${suffix}"
    publishDir params.outdir, mode: 'copy'

    input:
    tuple val(suffix), path(mosaics)

    output:
    path "${params.name}_color${suffix}*.png"

    script:
    def n = params.name
    """
    # 全尺寸彩图
    mViewer -blue  ${n}_j${suffix}.fits -1s 99.999% gaussian-log \
            -green ${n}_h${suffix}.fits -1s 99.999% gaussian-log \
            -red   ${n}_k${suffix}.fits -1s 99.999% gaussian-log \
            -out   ${n}_color${suffix}.png

    # 缩小 3 倍的预览图（方便下载）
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

    // ★1 重投影：每块一个任务，完成后按波段汇总
    proj_tasks = raw.flatMap { band, dir, chunks -> asList(chunks).collect { c -> [band, dir, c] } }
    proj = PROJECT(proj_tasks, hdr)
        .groupTuple()
        .map { band, lists -> [band, lists.flatten()] }

    ov = OVERLAPS(proj)

    // ★2 亮度差拟合
    diff_tasks = proj.join(ov)
        .flatMap { band, files, pimg, dchunks, ichunks -> asList(dchunks).collect { d -> [band, files, d] } }
    fits = DIFFFIT(diff_tasks, hdr).groupTuple()

    corrections = BGMODEL(ov.map { band, pimg, d, i -> [band, pimg] }.join(fits))

    // ★3 背景校正
    bg_tasks = proj.join(corrections)
        .join(ov.map { band, pimg, d, i -> [band, i] })
        .flatMap { band, files, ctbl, ichunks -> asList(ichunks).collect { i -> [band, files, ctbl, i] } }
    corrected = BGCORR(bg_tasks)
        .groupTuple()
        .map { band, lists -> [band, lists.flatten()] }

    // 合成：校正版 + 不做背景校正的对比版
    to_add = corrected.map { band, files -> [band, files, ''] }
        .mix(proj.map { band, files -> [band, files, '_nobg'] })
    mosaics = ADD(to_add, hdr)

    // 三个波段到齐后合成彩色图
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
# 生成 Montage 画布模板（region.hdr）
# 用法: make_hdr.sh <RA> <Dec> <边长(度)>
# 画布中心 = (RA, Dec)，TAN 投影，像素 1 角秒（与 2MASS 原图一致）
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
# 从 IRSA 下载某个波段的 2MASS 图像
# 用法: fetch_2mass.sh <波段 j|h|k> <RA> <Dec> <边长(度)> <输出目录>
set -euo pipefail
band=$1; ra=$2; dec=$3; size=$4; out=$5

# 1) 用 SIA 接口查询这个天区有哪些图像
curl -sf --retry 3 "https://irsa.ipac.caltech.edu/cgi-bin/2MASS/IM/nph-im_sia?POS=${ra},${dec}&SIZE=${size}" > sia.xml

# 2) 只保留该波段的直接下载链接（ji=J, hi=H, ki=K）
grep -o "https://[^]]*nph-im?[^]]*name=${band}i[^]]*\.fits" sia.xml | sort -u > urls.txt
echo "band ${band}: $(wc -l < urls.txt) images"

# 3) 3 路并发下载；文件实际是 gzip，校验不完整就重下（最多 5 次），最后解压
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
# 把一个 Montage 表格（IPAC 格式）平均拆成 N 份，每份都带表头
# 用法: split_table.sh <表格> <份数> <输出前缀>
set -euo pipefail
tbl=$1; n=$2; prefix=$3
grep -E  '^[|\\]' "$tbl" > _head.txt || true   # 表头行以 | 或 \ 开头
grep -vE '^[|\\]' "$tbl" > _body.txt || true   # 数据行
split -e -d -n r/"$n" _body.txt _part_         # 轮流分配到 N 份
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
# 把多个同结构的 Montage 表格合并成一个（只保留第一份的表头）
# 用法: concat_tables.sh <输出表格> <表格1> [表格2 ...]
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
# 对一块图像做背景校正（替代 mBgExec：它在分块表上会崩溃）
# 用法: bg_chunk.sh <图像表块> <corrections.tbl> <输入目录> <输出目录>
# 做法: 按 id 把每张图在 corrections.tbl 里的 A B C 系数找出来，逐张调用 mBackground
#   图像表（mImgtbl 输出）:      第 1 列 = cntr（编号），最后一列 = fname（文件名）
#   校正表（mBgModel 输出）:     第 1~4 列 = id, a, b, c
set -euo pipefail
itbl=$1; ctbl=$2; indir=$3; outdir=$4
mkdir -p "$outdir"

# 调试信息写到 stderr（在任务目录的 .command.err 里能看到）
echo "== $itbl (前 4 行)" >&2;  head -4 "$itbl" >&2
echo "== $ctbl (前 4 行)" >&2;  head -4 "$ctbl" >&2

data() { grep -vE '^[|\\]' "$1" | awk 'NF'; }   # 只取数据行

data "$ctbl" | awk '{ print $1, $2, $3, $4 }' > coef.txt
data "$itbl" | awk '{ print $1, $NF }'        > imgs.txt

# 给每张图配上系数（没有系数的图不校正，用 0 0 0），再逐张校正
awk 'NR == FNR { a[$1] = $2 " " $3 " " $4; next } { print $2, ($1 in a ? a[$1] : "0 0 0") }' coef.txt imgs.txt |
while read -r f a b c; do
    if [ ! -e "$indir/$f" ]; then
        echo "ERROR: 找不到 $indir/$f（表格解析可能有误，见上方表头）" >&2
        exit 1
    fi
    # POSIXLY_CORRECT: 让负数系数（如 -2.0e-04）不被当成命令选项
    POSIXLY_CORRECT=1 mBackground "$indir/$f" "$outdir/$f" "$a" "$b" "$c"
    area_in="$indir/${f%.fits}_area.fits"
    area_out="$outdir/${f%.fits}_area.fits"
    [ -e "$area_out" ] || cp "$area_in" "$area_out"    # mAdd 需要面积文件
done
END_OF_FILE
```

### experiments/run_all.sh *（可选，第 8 步）*

```bash
cat > experiments/run_all.sh <<'END_OF_FILE'
#!/bin/bash
# 扩展性实验：依次跑 4 次完整流程，每次保存 trace 和 timeline，最后输出对比表
# 用法（在 head 上，后台运行）: nohup experiments/run_all.sh > experiments/run_all.log 2>&1 &
#
#   名称     worker 数   nchunks   比较什么
#   w2_c4      2          4        基准
#   w2_c1      2          1        任务粒度：粗（几乎不拆分）
#   w2_c12     2          12       任务粒度：细（拆得很碎）
#   w1_c4      1          4        节点数：只用 worker1
set -euo pipefail
cd /shared/montage-nf

# 无论中途是否出错，最后都把 worker2 恢复为可用
trap 'sudo scontrol update nodename=worker2 state=resume 2>/dev/null || true' EXIT

run() {                                   # run <实验名> <nchunks>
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

sudo scontrol update nodename=worker2 state=drain reason=scaling-test   # 只留 worker1
run w1_c4  4
sudo scontrol update nodename=worker2 state=resume

python3 experiments/analyze.py experiments/w2_c4/trace.txt experiments/w1_c4/trace.txt \
        experiments/w2_c1/trace.txt experiments/w2_c12/trace.txt | tee experiments/summary.txt
END_OF_FILE
```

### experiments/analyze.py *（可选，第 8 步）*

```bash
cat > experiments/analyze.py <<'END_OF_FILE'
#!/usr/bin/env python3
"""
汇总一个或多个实验的 trace.txt，输出对比表。
用法: python3 experiments/analyze.py experiments/*/trace.txt

指标说明
  tasks     任务总数
  total     端到端耗时：第一个任务提交 → 最后一个任务完成
  compute   计算耗时：去掉下载（FETCH），第一个 PROJECT 开始 → 最后一个任务完成
  cpu_sum   所有任务运行时间之和（相当于只有 1 个 CPU 时要花的时间）
  parallel  平均并行度 = cpu_sum / total
  hosts     每台 worker 执行的任务数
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

最后：

`[HEAD]`
```bash
chmod +x bin/* experiments/*
```
