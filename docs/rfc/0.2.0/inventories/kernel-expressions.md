# Expression profile comparison

[0.2.0 guide](../README.md) · 211 rows · source snapshot `3d247510ee7d`

[Rust examples](../../../../engine/core/src/expressions/catalog.rs) and [TS authoring](../../../../sdk/typescript/packages/authoring/src/generated/expression-operators.json).
The original full Core run evaluated every example. Replaying the probe with the local SDK build
matched all recorded rows, including TS membership. This does not attest the release binary.
The Wasm column reports evaluation only. In 17B compare values, numeric representation and errors,
not just successful completion. Local means scoped iteration binding only. Never resolve a secret in
the host-free kernel. Keep decimal availability explicitly feature dependent.
See the [reproduction procedure](../investigations/README.md).

| Name | Core line | TS listed | Wasm | 17B assertion |
| --- | --- | --- | --- | --- |
| $abs | 237 | True | ok | compare value |
| $add | 244 | True | ok | compare value |
| $addBusinessDays | 251 | True | ok | compare value |
| $all | 258 | True | ok | compare value |
| $any | 265 | True | ok | compare value |
| $avg | 272 | True | ok | compare value |
| $avgBy | 279 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $base64Decode | 285 | True | ok | compare value |
| $base64Encode | 292 | True | ok | compare value |
| $between | 299 | True | ok | compare value |
| $bitAnd | 306 | True | ok | compare value |
| $bitNot | 312 | True | ok | compare value |
| $bitOr | 318 | True | ok | compare value |
| $bitXor | 324 | True | ok | compare value |
| $blake3 | 330 | True | ok | compare value |
| $call | 337 | True | ok | compare value |
| $capitalize | 344 | True | ok | compare value |
| $ceil | 350 | True | ok | compare value |
| $chunk | 357 | True | ok | compare value |
| $clamp | 363 | True | ok | compare value |
| $coalesce | 370 | True | ok | compare value |
| $concat | 377 | True | ok | compare value |
| $concatArrays | 384 | True | ok | compare value |
| $constantTimeEq | 391 | True | ok | compare value |
| $contains | 397 | True | ok | compare value |
| $count | 404 | True | ok | compare value |
| $countBy | 411 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $crc32 | 418 | True | ok | compare value |
| $csvFormat | 424 | True | ok | compare value |
| $csvParse | 430 | True | ok | compare value |
| $dateAddDays | 436 | True | ok | compare value |
| $dateAddMonths | 443 | True | ok | compare value |
| $dateAddYears | 450 | True | ok | compare value |
| $dateCompare | 457 | True | ok | compare value |
| $dateDiff | 464 | True | ok | compare value |
| $dateFormat | 471 | True | ok | compare value |
| $dateParse | 478 | True | ok | compare value |
| $dayOfWeek | 485 | True | ok | compare value |
| $daysInMonth | 492 | True | ok | compare value |
| $decimal | 500 | False | ok | compare value |
| $default | 509 | True | ok | compare value |
| $diff | 515 | True | ok | compare value |
| $difference | 521 | True | ok | compare value |
| $distinct | 527 | True | ok | compare value |
| $div | 534 | True | ok | compare value |
| $drop | 541 | True | ok | compare value |
| $endOfMonth | 549 | True | ok | compare value |
| $endsWith | 556 | True | ok | compare value |
| $entries | 564 | True | ok | compare value |
| $epochToTime | 571 | True | ok | compare value |
| $eq | 578 | True | ok | compare value |
| $every | 585 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $filter | 592 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $find | 599 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $first | 606 | True | ok | compare value |
| $flatMap | 613 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $flatten | 620 | True | ok | compare value |
| $flattenObject | 627 | True | ok | compare value |
| $floor | 633 | True | ok | compare value |
| $formatNumber | 640 | True | ok | compare value |
| $fromEntries | 646 | True | ok | compare value |
| $gcd | 653 | True | ok | compare value |
| $get | 659 | True | ok | compare value |
| $groupBy | 666 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $gt | 673 | True | ok | compare value |
| $gte | 680 | True | ok | compare value |
| $has | 687 | True | ok | compare value |
| $hashBucket | 694 | True | ok | compare value |
| $hexDecode | 701 | True | ok | compare value |
| $hexEncode | 708 | True | ok | compare value |
| $hmac | 715 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | deny secret access |
| $if | 722 | True | ok | compare value |
| $in | 729 | True | ok | compare value |
| $includes | 736 | True | ok | compare value |
| $indexOf | 743 | True | ok | compare value |
| $intersect | 750 | True | ok | compare value |
| $isArray | 756 | True | ok | compare value |
| $isBool | 763 | True | ok | compare value |
| $isEmpty | 770 | True | ok | compare value |
| $isLeapYear | 777 | True | ok | compare value |
| $isNull | 785 | True | ok | compare value |
| $isNumber | 792 | True | ok | compare value |
| $isObject | 799 | True | ok | compare value |
| $isoWeek | 806 | True | ok | compare value |
| $isString | 813 | True | ok | compare value |
| $join | 820 | True | ok | compare value |
| $jsonParse | 827 | True | ok | compare value |
| $jsonStringify | 834 | True | ok | compare value |
| $keyBy | 841 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $keys | 848 | True | ok | compare value |
| $last | 855 | True | ok | compare value |
| $lcm | 862 | True | ok | compare value |
| $left | 868 | True | ok | compare value |
| $leftBytes | 875 | True | ok | compare value |
| $length | 882 | True | ok | compare value |
| $lengthBytes | 889 | True | ok | compare value |
| $lengthGraphemes | 895 | True | ok | compare value |
| $lower | 901 | True | ok | compare value |
| $lt | 908 | True | ok | compare value |
| $lte | 915 | True | ok | compare value |
| $map | 922 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $mapKeys | 929 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $mapValues | 935 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $mask | 941 | True | ok | compare value |
| $math | 947 | True | ok | compare value |
| $max | 954 | True | ok | compare value |
| $max2 | 961 | True | ok | compare value |
| $maxBy | 968 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $median | 974 | True | ok | compare value |
| $merge | 980 | True | ok | compare value |
| $mergeDeep | 987 | True | ok | compare value |
| $min | 993 | True | ok | compare value |
| $min2 | 1000 | True | ok | compare value |
| $minBy | 1007 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $mod | 1013 | True | ok | compare value |
| $mode | 1020 | True | ok | compare value |
| $mul | 1026 | True | ok | compare value |
| $neg | 1033 | True | ok | compare value |
| $neq | 1040 | True | ok | compare value |
| $normalize | 1047 | True | ok | compare value |
| $not | 1053 | True | ok | compare value |
| $now | 1060 | True | ok | compare value |
| $nth | 1067 | True | ok | compare value |
| $omit | 1074 | True | ok | compare value |
| $padEnd | 1080 | True | ok | compare value |
| $padStart | 1086 | True | ok | compare value |
| $parseNumber | 1092 | True | ok | compare value |
| $partition | 1098 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $percent | 1104 | True | ok | compare value |
| $percentile | 1110 | True | ok | compare value |
| $pick | 1116 | True | ok | compare value |
| $pow | 1123 | True | ok | compare value |
| $queryBuild | 1129 | True | ok | compare value |
| $queryParse | 1135 | True | ok | compare value |
| $range | 1141 | True | ok | compare value |
| $ratio | 1147 | True | ok | compare value |
| $reduce | 1153 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $regexMatch | 1159 | True | ok | compare value |
| $regexMatchAll | 1166 | True | ok | compare value |
| $regexReplace | 1172 | True | ok | compare value |
| $regexSplit | 1178 | True | ok | compare value |
| $regexTest | 1184 | True | ok | compare value |
| $rename | 1191 | True | ok | compare value |
| $repeat | 1197 | True | ok | compare value |
| $replace | 1203 | True | ok | compare value |
| $reverse | 1210 | True | ok | compare value |
| $right | 1217 | True | ok | compare value |
| $rightBytes | 1224 | True | ok | compare value |
| $round | 1231 | True | ok | compare value |
| $set | 1238 | True | ok | compare value |
| $sha256 | 1244 | True | ok | compare value |
| $sha3_256 | 1251 | True | ok | compare value |
| $sha512 | 1258 | True | ok | compare value |
| $shiftLeft | 1265 | True | ok | compare value |
| $shiftRight | 1271 | True | ok | compare value |
| $sign | 1277 | True | ok | compare value |
| $slice | 1284 | True | ok | compare value |
| $slugify | 1291 | True | ok | compare value |
| $some | 1297 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $sort | 1304 | True | ok | compare value |
| $sortBy | 1311 | True | ok | compare value |
| $split | 1319 | True | ok | compare value |
| $sqrt | 1326 | True | ok | compare value |
| $startOfMonth | 1332 | True | ok | compare value |
| $startsWith | 1339 | True | ok | compare value |
| $stddev | 1347 | True | ok | compare value |
| $sub | 1353 | True | ok | compare value |
| $substring | 1360 | True | ok | compare value |
| $substringBytes | 1367 | True | ok | compare value |
| $sum | 1374 | True | ok | compare value |
| $sumBy | 1381 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $switch | 1387 | True | ok | compare value |
| $take | 1393 | True | ok | compare value |
| $template | 1400 | True | ok | compare value |
| $timeAdd | 1406 | True | ok | compare value |
| $timeBetween | 1413 | True | ok | compare value |
| $timeCompare | 1420 | True | ok | compare value |
| $timeDiff | 1427 | True | ok | compare value |
| $timeFormat | 1434 | True | ok | compare value |
| $timeParse | 1441 | True | ok | compare value |
| $timeToEpoch | 1448 | True | ok | compare value |
| $timeTruncate | 1455 | True | ok | compare value |
| $toDecimal | 1463 | True | ok | compare value |
| $toInt | 1470 | True | ok | compare value |
| $toNumber | 1477 | True | ok | compare value |
| $toString | 1484 | True | ok | compare value |
| $toZone | 1491 | True | ok | compare value |
| $trim | 1498 | True | ok | compare value |
| $trimEnd | 1505 | True | ok | compare value |
| $trimStart | 1512 | True | ok | compare value |
| $trunc | 1519 | True | ok | compare value |
| $truncate | 1527 | True | ok | compare value |
| $typeOf | 1533 | True | ok | compare value |
| $unflatten | 1540 | True | ok | compare value |
| $union | 1546 | True | ok | compare value |
| $uniqueBy | 1552 | True | FLEKTOR.KERNEL.REFERENCE_UNAVAILABLE | bind local, reject escaped reference |
| $upper | 1558 | True | ok | compare value |
| $uriParse | 1565 | True | ok | compare value |
| $urlDecode | 1571 | True | ok | compare value |
| $urlDecodePath | 1578 | True | ok | compare value |
| $urlEncode | 1585 | True | ok | compare value |
| $urlEncodePath | 1592 | True | ok | compare value |
| $uuid | 1599 | True | ok | compare value |
| $uuidV5 | 1606 | True | ok | compare value |
| $values | 1612 | True | ok | compare value |
| $variance | 1618 | True | ok | compare value |
| $weightedPick | 1624 | True | ok | compare value |
| $xmlParse | 1630 | True | ok | compare value |
| $xor | 1636 | True | ok | compare value |
| $xxhash | 1642 | True | ok | compare value |
| $zip | 1648 | True | ok | compare value |
