BEGIN {
    FS = "\t"
    OFS = "\t"
}

{
    jumlah[$1] += $2
}

END {
    for (jenis in jumlah) {
        print jenis, jumlah[jenis]
    }
}