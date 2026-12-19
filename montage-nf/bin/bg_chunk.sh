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
