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
