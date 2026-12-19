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
