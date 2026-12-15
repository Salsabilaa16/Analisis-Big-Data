BEGIN {
    FS = ","
    OFS = "\t"
}

$1 != "Invoice ID" && NF == 19 {
    print $17, 1
}