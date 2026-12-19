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
