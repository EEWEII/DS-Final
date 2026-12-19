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
