# ClickBench 43 queries anydbd vs tidb-server

- rows: `600000`
- warm repetitions: `3`
- generated_unix_s: `1797659977`
- assertions: `89/89`

## Latency

| query | highlight | anydbd cold us | tidb cold us | ratio | anydbd p50 | tidb p50 | ratio | anydbd p99 | tidb p99 | ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 |  | 233137.414 | 83000.88799999999 | 2.808854454665594 | 167378.943 | 1468.415 | 113.98612994282952 | 188874.751 | 2336.767 | 80.82737859615443 |
| Q2 |  | 163089.718 | 186417.327 | 0.8748635152353622 | 157679.615 | 1262.591 | 124.88574288902741 | 164626.431 | 1668.095 | 98.69128017289184 |
| Q3 |  | 203009.26 | 204371.917 | 0.9933324645577407 | 187957.247 | 1348.607 | 139.37140100859628 | 196083.711 | 2105.343 | 93.13623053345702 |
| Q4 |  | 182728.93600000002 | 111227.968 | 1.6428326372014639 | 175112.191 | 2240.511 | 78.15725564391337 | 214171.647 | 77201.407 | 2.7741935713684596 |
| Q5 |  | 210292.339 | 99691.02 | 2.109441141238198 | 228065.279 | 12525.567 | 18.207980445116778 | 232521.727 | 12533.759 | 18.551635387276875 |
| Q6 |  | 303401.035 | 210522.802 | 1.4411789702476028 | 247201.791 | 20742.143 | 11.917852027150714 | 266469.375 | 21184.511 | 12.578500159857361 |
| Q7 |  | 219059.249 | 80030.39300000001 | 2.737200715733084 | 171311.103 | 1328.127 | 128.98698919606335 | 180355.071 | 1540.095 | 117.10645836782795 |
| Q8 |  | 163046.529 | 148450.796 | 1.0983203417784302 | 165019.647 | 3299.327 | 50.01615390047728 | 169607.167 | 3993.599 | 42.469753973796564 |
| Q9 |  | 271743.87799999997 | 178125.90899999999 | 1.525571880730725 | 247726.079 | 13443.071 | 18.427789230600656 | 268304.383 | 15040.511 | 17.838781075988706 |
| Q10 |  | 382310.89400000003 | 194217.684 | 1.9684659302187952 | 384565.247 | 24264.703 | 15.848751455972899 | 389021.695 | 24838.143 | 15.662269719600214 |
| Q11 |  | 444432.451 | 251114.695 | 1.7698384835662444 | 448528.383 | 17465.343 | 25.681052069804753 | 467664.895 | 17711.103 | 26.405181822950272 |
| Q12 |  | 647744.164 | 256307.70400000003 | 2.5272130095629115 | 538443.775 | 19005.439 | 28.33103592082246 | 542638.079 | 22151.167 | 24.497042480876967 |
| Q13 |  | 182852.593 | 184839.19400000002 | 0.9892522740604461 | 196345.855 | 2269.183 | 86.5271135029656 | 218365.951 | 3500.031 | 62.389719119630655 |
| Q14 |  | 476800.169 | 196582.23799999998 | 2.4254488800763374 | 463208.447 | 15925.247 | 29.086421516727494 | 480247.807 | 16719.871 | 28.723176572355133 |
| Q15 |  | 229515.043 | 208902.631 | 1.0986699492549714 | 201981.951 | 3317.759 | 60.879030393708526 | 202375.167 | 3586.047 | 56.43405315100443 |
| Q16 |  | 186660.793 | 80970.436 | 2.305295639015702 | 157417.471 | 3592.191 | 43.82213278748262 | 162267.135 | 4747.263 | 34.18119767116337 |
| Q17 |  | 179550.10900000003 | 191413.07299999997 | 0.9380242748623552 | 193069.055 | 2424.831 | 79.6216540451685 | 208797.695 | 4329.471 | 48.22706861877583 |
| Q18 |  | 214790.043 | 3522.076 | 60.98393191969736 | 182714.367 | 2516.991 | 72.5923799489152 | 207880.191 | 2533.375 | 82.05662051610993 |
| Q19 |  | 704504.4029999999 | 226697.279 | 3.1076879533256325 | 715128.831 | 24887.295 | 28.73469499196277 | 745537.535 | 33308.671 | 22.382686328133595 |
| Q20 |  | 196765.915 | 80253.772 | 2.451796471323491 | 171442.175 | 1497.087 | 114.51717568852044 | 181272.575 | 1919.999 | 94.41284865252534 |
| Q21 |  | 194737.527 | 200232.139 | 0.9725587908742263 | 201981.951 | 2293.759 | 88.05718081106167 | 202768.383 | 2488.319 | 81.48809818998288 |
| Q22 |  | 293037.277 | 219962.855 | 1.3322125547061117 | 254017.535 | 2295.807 | 110.64411555500965 | 272629.759 | 3770.367 | 72.308546886815 |
| Q23 |  | 682825.936 | 253466.70500000002 | 2.6939472622252296 | 671612.927 | 16359.423 | 41.05358281890504 | 678428.671 | 16809.983 | 40.35867680532455 |
| Q24 | yes | 673964.683 | 651137.0109999999 | 1.0350581699617134 | 640679.935 | 2541.567 | 252.0806789669523 | 650641.407 | 2955.263 | 220.16362232396915 |
| Q25 |  | 196699.163 | 195332.888 | 1.006994597857991 | 194772.991 | 2054.143 | 94.81958704919765 | 209453.055 | 2566.143 | 81.6217393185025 |
| Q26 |  | 181727.65 | 166445.418 | 1.0918152760444266 | 195821.567 | 1790.975 | 109.33796786666481 | 201719.807 | 2627.583 | 76.770098984504 |
| Q27 |  | 209655.05000000002 | 196776.023 | 1.0654501844465067 | 184287.231 | 1561.599 | 118.0118782094507 | 184549.375 | 2459.647 | 75.03083775842632 |
| Q28 |  | 199870.556 | 190711.838 | 1.0480238568095601 | 204734.463 | 1849.343 | 110.70659309819757 | 217317.375 | 3168.255 | 68.59213510276162 |
| Q29 | yes | 4220405.309 | 360748.80799999996 | 11.699013871724285 | 4353687.551 | 1918.975 | 2268.7567847418545 | 4487905.279 | 3102.719 | 1446.442710087507 |
| Q30 |  | 1444248.622 | 1464394.7889999999 | 0.9862426668331993 | 1462763.519 | 4149.247 | 352.5371034792578 | 1485832.191 | 5279.743 | 281.42130990087963 |
| Q31 |  | 235257.07700000002 | 232583.596 | 1.011494710056852 | 240254.975 | 2453.503 | 97.92324484624636 | 255852.543 | 3461.119 | 73.92191456000212 |
| Q32 |  | 240524.712 | 242463.816 | 0.9920025015196494 | 230162.431 | 3284.991 | 70.06485892959829 | 240386.047 | 3317.759 | 72.45434252457758 |
| Q33 |  | 264361.183 | 198982.597 | 1.3285643417348705 | 212860.927 | 2248.703 | 94.65942234256813 | 218234.879 | 3315.711 | 65.81842597258928 |
| Q34 |  | 173940.956 | 162898.557 | 1.0677869663388118 | 169738.239 | 2529.279 | 67.10933787850213 | 191496.191 | 3360.767 | 56.979906967665414 |
| Q35 |  | 186524.943 | 3453.841 | 54.00507521915456 | 176291.839 | 2160.639 | 81.59245436188091 | 181010.431 | 2957.311 | 61.207776591640176 |
| Q36 |  | 533390.995 | 167182.299 | 3.190475296670014 | 538443.775 | 3448.831 | 156.1235604180083 | 576192.511 | 3876.863 | 148.62338725923513 |
| Q37 |  | 225999.10700000002 | 204417.199 | 1.1055777503340118 | 213778.431 | 3145.727 | 67.95835461882103 | 221904.895 | 4673.535 | 47.48116682553998 |
| Q38 |  | 243956.693 | 202523.477 | 1.2045847553762865 | 214958.079 | 3192.831 | 67.32522924013203 | 214958.079 | 3368.959 | 63.80548976701706 |
| Q39 |  | 218225.769 | 198946.99099999998 | 1.0969040944177941 | 204734.463 | 3735.551 | 54.80703194789738 | 213909.503 | 3977.215 | 53.783741386874986 |
| Q40 |  | 251014.389 | 234061.706 | 1.0724282638527807 | 246022.143 | 3745.791 | 65.67962360953935 | 252444.671 | 4669.439 | 54.06316925866255 |
| Q41 |  | 205293.61500000002 | 180591.196 | 1.136786396829666 | 197132.287 | 2385.919 | 82.623210176037 | 207224.831 | 2846.719 | 72.79426982431353 |
| Q42 |  | 204868.48599999998 | 210316.49099999998 | 0.9740961587268019 | 188874.751 | 2220.031 | 85.07752864712249 | 219021.311 | 3999.743 | 54.75884600585587 |
| Q43 |  | 1157645.0359999998 | 348522.016 | 3.3215836671850303 | 1191182.335 | 12066.815 | 98.71555460160779 | 1203765.247 | 12140.543 | 99.15250471086837 |

## Result checksums

| query | anydbd rows | tidb rows | anydbd checksum | tidb checksum | match |
|---|---:|---:|---|---|---|
| Q1 | 1 | 1 | 805aaadc7de407c976807bc76f5e3d49fa83b8366dde0d491b45d420abcd01e6/1 | 805aaadc7de407c976807bc76f5e3d49fa83b8366dde0d491b45d420abcd01e6/1 | yes |
| Q2 | 1 | 1 | 90dff51f664f3b5509505e1156d1fb53a932c63c46110cbd7573d4bcf7f136fc/1 | 90dff51f664f3b5509505e1156d1fb53a932c63c46110cbd7573d4bcf7f136fc/1 | yes |
| Q3 | 1 | 1 | 3393d0953d8b1107146b1a17fd5b00de1103fa9e816986995efb3ee0b86b52c9/1 | 3393d0953d8b1107146b1a17fd5b00de1103fa9e816986995efb3ee0b86b52c9/1 | yes |
| Q4 | 1 | 1 | dae60a60970bdcd309fb15c5740dfbc1660d210b0522ac29e6b76581d8d82724/1 | dae60a60970bdcd309fb15c5740dfbc1660d210b0522ac29e6b76581d8d82724/1 | yes |
| Q5 | 1 | 1 | cfad3b00ca11dc2c93e616b93fe6563725f7714dc03deacea6645e093394f022/1 | cfad3b00ca11dc2c93e616b93fe6563725f7714dc03deacea6645e093394f022/1 | yes |
| Q6 | 1 | 1 | cfad3b00ca11dc2c93e616b93fe6563725f7714dc03deacea6645e093394f022/1 | cfad3b00ca11dc2c93e616b93fe6563725f7714dc03deacea6645e093394f022/1 | yes |
| Q7 | 1 | 1 | bc1e999be7e0adbbf4937e0d886cecc878bf871ae29e8c576e7cefb3a88048a1/1 | bc1e999be7e0adbbf4937e0d886cecc878bf871ae29e8c576e7cefb3a88048a1/1 | yes |
| Q8 | 1094 | 1094 | f89f0cfee45e00ea9abc6c633519a48ecc7de849f248f338f5b5c742ecc0bd32/1094 | f89f0cfee45e00ea9abc6c633519a48ecc7de849f248f338f5b5c742ecc0bd32/1094 | yes |
| Q9 | 10 | 10 | 3d6da325d126d521e34bda290005fd734c0b014464f5d3c2fe60a3113eb57432/10 | 3d6da325d126d521e34bda290005fd734c0b014464f5d3c2fe60a3113eb57432/10 | yes |
| Q10 | 10 | 10 | 8e98666eaf2ad8a9759e7dc3c6126f7d119ca3259eb6e701bf1f7d533eed33e9/10 | 8e98666eaf2ad8a9759e7dc3c6126f7d119ca3259eb6e701bf1f7d533eed33e9/10 | yes |
| Q11 | 10 | 10 | 7a8e251adfe6155abce772962e6e5de9c1abc4e1a9e50a3962a085a317df1cc4/10 | 7a8e251adfe6155abce772962e6e5de9c1abc4e1a9e50a3962a085a317df1cc4/10 | yes |
| Q12 | 10 | 10 | 5539f4e2cd95dc51060d6601169d971484cb759275061bd1f6a44596e9e7082d/10 | 5539f4e2cd95dc51060d6601169d971484cb759275061bd1f6a44596e9e7082d/10 | yes |
| Q13 | 10 | 10 | ae9b404b48c056627a54422b85cd39dbe45d7d8c09eb29a6959f3aee61f8c1ec/10 | ae9b404b48c056627a54422b85cd39dbe45d7d8c09eb29a6959f3aee61f8c1ec/10 | yes |
| Q14 | 10 | 10 | 20b7e8121402fa5856f140efdf5cd92f713018c062569614ebf824bb234ff608/10 | 20b7e8121402fa5856f140efdf5cd92f713018c062569614ebf824bb234ff608/10 | yes |
| Q15 | 10 | 10 | aad73c43ab1deecb17bbea61d6dfaf98d9f4694c4080f7c6c76e37e814aae817/10 | aad73c43ab1deecb17bbea61d6dfaf98d9f4694c4080f7c6c76e37e814aae817/10 | yes |
| Q16 | 10 | 10 | 7218722d0aefb8d51be168227d707862bff1e6839ab4b5d30f2be8898f5fed15/10 | 7218722d0aefb8d51be168227d707862bff1e6839ab4b5d30f2be8898f5fed15/10 | yes |
| Q17 | 10 | 10 | 7f95f73eba5cb2aaf2478b9ffce8ba5ef2975fbd19ccf60dcddb954acdfaaeaa/10 | 7f95f73eba5cb2aaf2478b9ffce8ba5ef2975fbd19ccf60dcddb954acdfaaeaa/10 | yes |
| Q18 | 10 | 10 | b863db91e8369e0beb901eb4e39f0bb9e3bf6f86446ead7902bb50b98fba93a4/10 | 7a0e584c6e8010c9f1b0115a4ac695f6a78cdff3ad28d925693e591b1fd12637/10 | no |
| Q19 | 10 | 10 | cac1792ed9ae5f82e98462ed6ebdb0b6d60ef84d23cff7feefcce7fe9b60139c/10 | c64bd5a442e1243f251c46ba2faab28ec43a81cba855f9b946477de64b2ee324/10 | no |
| Q20 | 1 | 1 | cc0647197223899687bf6e9182aff586afe0b0a75c675f3d6875961018fd37ab/1 | cc0647197223899687bf6e9182aff586afe0b0a75c675f3d6875961018fd37ab/1 | yes |
| Q21 | 1 | 1 | 805aaadc7de407c976807bc76f5e3d49fa83b8366dde0d491b45d420abcd01e6/1 | 805aaadc7de407c976807bc76f5e3d49fa83b8366dde0d491b45d420abcd01e6/1 | yes |
| Q22 | 10 | 10 | f4cb276e0f98b8a944722c3b0126b0c5ab1cab9828b92e7acc46c26129ce5f2e/10 | f4cb276e0f98b8a944722c3b0126b0c5ab1cab9828b92e7acc46c26129ce5f2e/10 | yes |
| Q23 | 10 | 10 | 9c053fc4d2f33479c942fe4b7a4d0f20e39569abd110b8e37d37f530f4086313/10 | 9c053fc4d2f33479c942fe4b7a4d0f20e39569abd110b8e37d37f530f4086313/10 | yes |
| Q24 | 10 | 10 | 4ed685e405b045a5e6aaefad384616690e8840483f95ed9ed7217f95333e6359/10 | 4ed685e405b045a5e6aaefad384616690e8840483f95ed9ed7217f95333e6359/10 | yes |
| Q25 | 10 | 10 | d0f4ee533a72938f8c99b904a161c938270c6681d1f7b8c112116614161625af/10 | d0f4ee533a72938f8c99b904a161c938270c6681d1f7b8c112116614161625af/10 | yes |
| Q26 | 10 | 10 | 7a851cb7b264f5ad3664853ccf5044ad9283212658a499c4226b1802a6266d2f/10 | 7a851cb7b264f5ad3664853ccf5044ad9283212658a499c4226b1802a6266d2f/10 | yes |
| Q27 | 10 | 10 | d0f4ee533a72938f8c99b904a161c938270c6681d1f7b8c112116614161625af/10 | d0f4ee533a72938f8c99b904a161c938270c6681d1f7b8c112116614161625af/10 | yes |
| Q28 | 1 | 1 | e4b782af28376b2139a66a7592be45e15d6f387b0d0990a89b59b44370ac6deb/1 | e4b782af28376b2139a66a7592be45e15d6f387b0d0990a89b59b44370ac6deb/1 | yes |
| Q29 | 1 | 1 | 61ab0f6d7bb78f45f112b44ba25a81b0628abcc3af610a65ccc997d771385114/1 | 61ab0f6d7bb78f45f112b44ba25a81b0628abcc3af610a65ccc997d771385114/1 | yes |
| Q30 | 1 | 1 | 5bfcd01aa05ae90fbdb0ac8fb55f277c86c4479aa59c1858a830f97f657f45f7/1 | 5bfcd01aa05ae90fbdb0ac8fb55f277c86c4479aa59c1858a830f97f657f45f7/1 | yes |
| Q31 | 10 | 10 | a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 | a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 | yes |
| Q32 | 10 | 10 | a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 | a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 | yes |
| Q33 | 10 | 10 | a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 | a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 | yes |
| Q34 | 10 | 10 | b84130f8a887c01489e6e5edce80cecb85d62149a81686d5d7ccb3422b2bf9ed/10 | b84130f8a887c01489e6e5edce80cecb85d62149a81686d5d7ccb3422b2bf9ed/10 | yes |
| Q35 | 10 | 10 | 5c84ce127a6ec5b9d54f621d71716c6d7fd749f2113c9c00e008618b63edf49a/10 | 5c84ce127a6ec5b9d54f621d71716c6d7fd749f2113c9c00e008618b63edf49a/10 | yes |
| Q36 | 10 | 10 | 2d10358c574b9a6c0b7eba81f269e66efbf1e7a6368e613b215da53a7e44351d/10 | 2d10358c574b9a6c0b7eba81f269e66efbf1e7a6368e613b215da53a7e44351d/10 | yes |
| Q37 | 10 | 10 | b84130f8a887c01489e6e5edce80cecb85d62149a81686d5d7ccb3422b2bf9ed/10 | b84130f8a887c01489e6e5edce80cecb85d62149a81686d5d7ccb3422b2bf9ed/10 | yes |
| Q38 | 10 | 10 | 7411606e3914c5df1ea96d242bb3ad35a2a3a34a567fbec9d07f4e01d93ef960/10 | 7411606e3914c5df1ea96d242bb3ad35a2a3a34a567fbec9d07f4e01d93ef960/10 | yes |
| Q39 | 10 | 10 | 2da0ba4376600be20b7980699af745147d8ae273aa330b3050f6eae71f402024/10 | 2da0ba4376600be20b7980699af745147d8ae273aa330b3050f6eae71f402024/10 | yes |
| Q40 | 10 | 10 | eda2193d3313066732afd01effb5cb55aeddc45e5e7e3d8b3e3757d32bf4b8e2/10 | eda2193d3313066732afd01effb5cb55aeddc45e5e7e3d8b3e3757d32bf4b8e2/10 | yes |
| Q41 | 10 | 10 | 62ff0043d6e14613c9cb9ddd60c5d9e96c056d590fe2c18d2044b229ce90086c/10 | c56c1f80a55a8c24401cb9a3ac1684ac1e802785f27d9b3d4b821ecbfc7ddd1b/10 | no |
| Q42 | 0 | 0 | 0000000000000000000000000000000000000000000000000000000000000000/0 | 0000000000000000000000000000000000000000000000000000000000000000/0 | yes |
| Q43 | 10 | 10 | 36ebff7c47e8ec2a74c258c45f4f8e12ff171e9d411c015526fd22013277294b/10 | 36ebff7c47e8ec2a74c258c45f4f8e12ff171e9d411c015526fd22013277294b/10 | yes |

## Assertions

| assertion | status | detail |
|---|---|---|
| result_checksum | PASS | Q1: anydbd 1 rows 805aaadc7de407c976807bc76f5e3d49fa83b8366dde0d491b45d420abcd01e6/1, tidb-server 1 rows 805aaadc7de407c976807bc76f5e3d49fa83b8366dde0d491b45d420abcd01e6/1 |
| warm_samples | PASS | Q1: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q2: anydbd 1 rows 90dff51f664f3b5509505e1156d1fb53a932c63c46110cbd7573d4bcf7f136fc/1, tidb-server 1 rows 90dff51f664f3b5509505e1156d1fb53a932c63c46110cbd7573d4bcf7f136fc/1 |
| warm_samples | PASS | Q2: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q3: anydbd 1 rows 3393d0953d8b1107146b1a17fd5b00de1103fa9e816986995efb3ee0b86b52c9/1, tidb-server 1 rows 3393d0953d8b1107146b1a17fd5b00de1103fa9e816986995efb3ee0b86b52c9/1 |
| warm_samples | PASS | Q3: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q4: anydbd 1 rows dae60a60970bdcd309fb15c5740dfbc1660d210b0522ac29e6b76581d8d82724/1, tidb-server 1 rows dae60a60970bdcd309fb15c5740dfbc1660d210b0522ac29e6b76581d8d82724/1 |
| warm_samples | PASS | Q4: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q5: anydbd 1 rows cfad3b00ca11dc2c93e616b93fe6563725f7714dc03deacea6645e093394f022/1, tidb-server 1 rows cfad3b00ca11dc2c93e616b93fe6563725f7714dc03deacea6645e093394f022/1 |
| warm_samples | PASS | Q5: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q6: anydbd 1 rows cfad3b00ca11dc2c93e616b93fe6563725f7714dc03deacea6645e093394f022/1, tidb-server 1 rows cfad3b00ca11dc2c93e616b93fe6563725f7714dc03deacea6645e093394f022/1 |
| warm_samples | PASS | Q6: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q7: anydbd 1 rows bc1e999be7e0adbbf4937e0d886cecc878bf871ae29e8c576e7cefb3a88048a1/1, tidb-server 1 rows bc1e999be7e0adbbf4937e0d886cecc878bf871ae29e8c576e7cefb3a88048a1/1 |
| warm_samples | PASS | Q7: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q8: anydbd 1094 rows f89f0cfee45e00ea9abc6c633519a48ecc7de849f248f338f5b5c742ecc0bd32/1094, tidb-server 1094 rows f89f0cfee45e00ea9abc6c633519a48ecc7de849f248f338f5b5c742ecc0bd32/1094 |
| warm_samples | PASS | Q8: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q9: anydbd 10 rows 3d6da325d126d521e34bda290005fd734c0b014464f5d3c2fe60a3113eb57432/10, tidb-server 10 rows 3d6da325d126d521e34bda290005fd734c0b014464f5d3c2fe60a3113eb57432/10 |
| warm_samples | PASS | Q9: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q10: anydbd 10 rows 8e98666eaf2ad8a9759e7dc3c6126f7d119ca3259eb6e701bf1f7d533eed33e9/10, tidb-server 10 rows 8e98666eaf2ad8a9759e7dc3c6126f7d119ca3259eb6e701bf1f7d533eed33e9/10 |
| warm_samples | PASS | Q10: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q11: anydbd 10 rows 7a8e251adfe6155abce772962e6e5de9c1abc4e1a9e50a3962a085a317df1cc4/10, tidb-server 10 rows 7a8e251adfe6155abce772962e6e5de9c1abc4e1a9e50a3962a085a317df1cc4/10 |
| warm_samples | PASS | Q11: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q12: anydbd 10 rows 5539f4e2cd95dc51060d6601169d971484cb759275061bd1f6a44596e9e7082d/10, tidb-server 10 rows 5539f4e2cd95dc51060d6601169d971484cb759275061bd1f6a44596e9e7082d/10 |
| warm_samples | PASS | Q12: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q13: anydbd 10 rows ae9b404b48c056627a54422b85cd39dbe45d7d8c09eb29a6959f3aee61f8c1ec/10, tidb-server 10 rows ae9b404b48c056627a54422b85cd39dbe45d7d8c09eb29a6959f3aee61f8c1ec/10 |
| warm_samples | PASS | Q13: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q14: anydbd 10 rows 20b7e8121402fa5856f140efdf5cd92f713018c062569614ebf824bb234ff608/10, tidb-server 10 rows 20b7e8121402fa5856f140efdf5cd92f713018c062569614ebf824bb234ff608/10 |
| warm_samples | PASS | Q14: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q15: anydbd 10 rows aad73c43ab1deecb17bbea61d6dfaf98d9f4694c4080f7c6c76e37e814aae817/10, tidb-server 10 rows aad73c43ab1deecb17bbea61d6dfaf98d9f4694c4080f7c6c76e37e814aae817/10 |
| warm_samples | PASS | Q15: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q16: anydbd 10 rows 7218722d0aefb8d51be168227d707862bff1e6839ab4b5d30f2be8898f5fed15/10, tidb-server 10 rows 7218722d0aefb8d51be168227d707862bff1e6839ab4b5d30f2be8898f5fed15/10 |
| warm_samples | PASS | Q16: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q17: anydbd 10 rows 7f95f73eba5cb2aaf2478b9ffce8ba5ef2975fbd19ccf60dcddb954acdfaaeaa/10, tidb-server 10 rows 7f95f73eba5cb2aaf2478b9ffce8ba5ef2975fbd19ccf60dcddb954acdfaaeaa/10 |
| warm_samples | PASS | Q17: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q18 (row count only): anydbd 10 rows b863db91e8369e0beb901eb4e39f0bb9e3bf6f86446ead7902bb50b98fba93a4/10, tidb-server 10 rows 7a0e584c6e8010c9f1b0115a4ac695f6a78cdff3ad28d925693e591b1fd12637/10 |
| warm_samples | PASS | Q18: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q19 (row count only): anydbd 10 rows cac1792ed9ae5f82e98462ed6ebdb0b6d60ef84d23cff7feefcce7fe9b60139c/10, tidb-server 10 rows c64bd5a442e1243f251c46ba2faab28ec43a81cba855f9b946477de64b2ee324/10 |
| warm_samples | PASS | Q19: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q20: anydbd 1 rows cc0647197223899687bf6e9182aff586afe0b0a75c675f3d6875961018fd37ab/1, tidb-server 1 rows cc0647197223899687bf6e9182aff586afe0b0a75c675f3d6875961018fd37ab/1 |
| warm_samples | PASS | Q20: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q21: anydbd 1 rows 805aaadc7de407c976807bc76f5e3d49fa83b8366dde0d491b45d420abcd01e6/1, tidb-server 1 rows 805aaadc7de407c976807bc76f5e3d49fa83b8366dde0d491b45d420abcd01e6/1 |
| warm_samples | PASS | Q21: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q22: anydbd 10 rows f4cb276e0f98b8a944722c3b0126b0c5ab1cab9828b92e7acc46c26129ce5f2e/10, tidb-server 10 rows f4cb276e0f98b8a944722c3b0126b0c5ab1cab9828b92e7acc46c26129ce5f2e/10 |
| warm_samples | PASS | Q22: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q23: anydbd 10 rows 9c053fc4d2f33479c942fe4b7a4d0f20e39569abd110b8e37d37f530f4086313/10, tidb-server 10 rows 9c053fc4d2f33479c942fe4b7a4d0f20e39569abd110b8e37d37f530f4086313/10 |
| warm_samples | PASS | Q23: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q24: anydbd 10 rows 4ed685e405b045a5e6aaefad384616690e8840483f95ed9ed7217f95333e6359/10, tidb-server 10 rows 4ed685e405b045a5e6aaefad384616690e8840483f95ed9ed7217f95333e6359/10 |
| warm_samples | PASS | Q24: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q25: anydbd 10 rows d0f4ee533a72938f8c99b904a161c938270c6681d1f7b8c112116614161625af/10, tidb-server 10 rows d0f4ee533a72938f8c99b904a161c938270c6681d1f7b8c112116614161625af/10 |
| warm_samples | PASS | Q25: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q26 (row count only): anydbd 10 rows 7a851cb7b264f5ad3664853ccf5044ad9283212658a499c4226b1802a6266d2f/10, tidb-server 10 rows 7a851cb7b264f5ad3664853ccf5044ad9283212658a499c4226b1802a6266d2f/10 |
| warm_samples | PASS | Q26: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q27: anydbd 10 rows d0f4ee533a72938f8c99b904a161c938270c6681d1f7b8c112116614161625af/10, tidb-server 10 rows d0f4ee533a72938f8c99b904a161c938270c6681d1f7b8c112116614161625af/10 |
| warm_samples | PASS | Q27: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q28: anydbd 1 rows e4b782af28376b2139a66a7592be45e15d6f387b0d0990a89b59b44370ac6deb/1, tidb-server 1 rows e4b782af28376b2139a66a7592be45e15d6f387b0d0990a89b59b44370ac6deb/1 |
| warm_samples | PASS | Q28: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q29: anydbd 1 rows 61ab0f6d7bb78f45f112b44ba25a81b0628abcc3af610a65ccc997d771385114/1, tidb-server 1 rows 61ab0f6d7bb78f45f112b44ba25a81b0628abcc3af610a65ccc997d771385114/1 |
| warm_samples | PASS | Q29: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q30: anydbd 1 rows 5bfcd01aa05ae90fbdb0ac8fb55f277c86c4479aa59c1858a830f97f657f45f7/1, tidb-server 1 rows 5bfcd01aa05ae90fbdb0ac8fb55f277c86c4479aa59c1858a830f97f657f45f7/1 |
| warm_samples | PASS | Q30: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q31: anydbd 10 rows a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10, tidb-server 10 rows a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 |
| warm_samples | PASS | Q31: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q32: anydbd 10 rows a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10, tidb-server 10 rows a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 |
| warm_samples | PASS | Q32: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q33: anydbd 10 rows a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10, tidb-server 10 rows a42c90edaf96f33bd1a2321803fca9ec44cd96192e3481879d1b96e4fbed5270/10 |
| warm_samples | PASS | Q33: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q34: anydbd 10 rows b84130f8a887c01489e6e5edce80cecb85d62149a81686d5d7ccb3422b2bf9ed/10, tidb-server 10 rows b84130f8a887c01489e6e5edce80cecb85d62149a81686d5d7ccb3422b2bf9ed/10 |
| warm_samples | PASS | Q34: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q35: anydbd 10 rows 5c84ce127a6ec5b9d54f621d71716c6d7fd749f2113c9c00e008618b63edf49a/10, tidb-server 10 rows 5c84ce127a6ec5b9d54f621d71716c6d7fd749f2113c9c00e008618b63edf49a/10 |
| warm_samples | PASS | Q35: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q36: anydbd 10 rows 2d10358c574b9a6c0b7eba81f269e66efbf1e7a6368e613b215da53a7e44351d/10, tidb-server 10 rows 2d10358c574b9a6c0b7eba81f269e66efbf1e7a6368e613b215da53a7e44351d/10 |
| warm_samples | PASS | Q36: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q37: anydbd 10 rows b84130f8a887c01489e6e5edce80cecb85d62149a81686d5d7ccb3422b2bf9ed/10, tidb-server 10 rows b84130f8a887c01489e6e5edce80cecb85d62149a81686d5d7ccb3422b2bf9ed/10 |
| warm_samples | PASS | Q37: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q38: anydbd 10 rows 7411606e3914c5df1ea96d242bb3ad35a2a3a34a567fbec9d07f4e01d93ef960/10, tidb-server 10 rows 7411606e3914c5df1ea96d242bb3ad35a2a3a34a567fbec9d07f4e01d93ef960/10 |
| warm_samples | PASS | Q38: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q39: anydbd 10 rows 2da0ba4376600be20b7980699af745147d8ae273aa330b3050f6eae71f402024/10, tidb-server 10 rows 2da0ba4376600be20b7980699af745147d8ae273aa330b3050f6eae71f402024/10 |
| warm_samples | PASS | Q39: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q40: anydbd 10 rows eda2193d3313066732afd01effb5cb55aeddc45e5e7e3d8b3e3757d32bf4b8e2/10, tidb-server 10 rows eda2193d3313066732afd01effb5cb55aeddc45e5e7e3d8b3e3757d32bf4b8e2/10 |
| warm_samples | PASS | Q40: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q41 (row count only): anydbd 10 rows 62ff0043d6e14613c9cb9ddd60c5d9e96c056d590fe2c18d2044b229ce90086c/10, tidb-server 10 rows c56c1f80a55a8c24401cb9a3ac1684ac1e802785f27d9b3d4b821ecbfc7ddd1b/10 |
| warm_samples | PASS | Q41: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q42 (row count only): anydbd 0 rows 0000000000000000000000000000000000000000000000000000000000000000/0, tidb-server 0 rows 0000000000000000000000000000000000000000000000000000000000000000/0 |
| warm_samples | PASS | Q42: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q43: anydbd 10 rows 36ebff7c47e8ec2a74c258c45f4f8e12ff171e9d411c015526fd22013277294b/10, tidb-server 10 rows 36ebff7c47e8ec2a74c258c45f4f8e12ff171e9d411c015526fd22013277294b/10 |
| warm_samples | PASS | Q43: anydbd 3 and tidb-server 3 of 3 |
| query_coverage | PASS | 43 of 43 queries |
| checksum_coverage | PASS | 38 of 38 strict checksums |
| highlight_coverage | PASS | 2 highlighted queries |

## 运行环境与复现元数据

- 报告时间：`generated_unix_s=1797659977`（`2026-12-19T13:59:37+08:00`）。
- 宿主机：AMD RYZEN AI MAX+ 395（x86_64），117.5 GiB 内存，Linux 主机。
- 被测端 anydbd：`anydb@9b077a63`（内嵌 `db/pg@e6a7134`）的 release 构建 `anydb-perf/target/release/anydbd`，配置 `/home/winix/.jcode/scratch/e2e/perf2.nt`，`keyspace_prefix: dbgcount`、`auto_create_keyspace: true`、`worker_core_cnt: 8`、PG 监听 `127.0.0.1:5432`、`tikv.pd_endpoint_li: 127.0.0.1:12379`、`grpc_max_decode_byte: 536870912`，未启用 MariaDB、Oracle、Valkey 监听。
- 对照端 tidb-server：镜像 `anydb/tidb:master-832275027ff7-nextgen`，摘要 `sha256:4cc48b5634da66a2b40720bb828a709af868512d4e725042b68c3d6636a9658b`，提交 `832275027ff7`；配置 `bench/docker/tidb.toml` 的 `max-procs = 8`，容器 CPU 配额 `cpus: '8.0'`，监听 `127.0.0.1:14000`（MySQL 协议）与状态端口 `127.0.0.1:10080`。
- 集群镜像：PD `anydb/pd:master-9bb55e9acb1e-nextgen`，摘要 `sha256:a0bcbfa881336508706c58f69fd4194ba7c432cd0f61a4963578f8f67e0266bc`，提交 `9bb55e9acb1e`；TiKV `anydb/tikv:master-f259d419080a`，摘要 `sha256:d234f9a12a05585f6c2c71e44beba2a3f5c604da3aa5b5d292253f024eb8d5a5`，提交 `f259d419080a`。三者均使用主机网络，PD 端口 `12379/12380`，TiKV 端口 `12060/12080`。
- 资源限制：三个容器均未设置内存上限，只有 TiDB 容器设置 CPU 配额 `8.0`；anydbd 为宿主机进程，`worker_core_cnt = 8` 与 TiDB 对齐。为让 ClickBench 1000 行批量 INSERT 完整跑完，anydbd 控制面组 1 的 `cpu_group` 限额临时设为 `600000 ms`；查询时延按实际墙钟计时。
- 压测代码与提交：ClickBench 报告由 `bench@d9f2b26` 构建的 `bench-perf/target/release/analytic` 生成并写入 `bench/baseline/analytic-pg-clickbench.{json,md}`；性能工作树仅做路径重写以指向独立依赖目录，未修改 ClickBench 基准逻辑。
- 运行命令：

```bash
cd bench-perf
./target/release/analytic --skip-tpch --clickbench-keep-data \
  --out target/iter3-clickbench
```

- 运行参数：`hits` 每端 600000 行，每 1000 行一条 INSERT，每条查询 1 次冷执行与 3 次热执行。本次原始输出为 `bench-perf/target/iter3-clickbench-clickbench.{json,md}`。

## 环境告警与口径说明

- 本次记录的 PD `master-9bb55e9acb1e-nextgen` 未出现缺少 `SetGCBarrier` 等接口的告警；ClickBench 流程不调用 PD DDL/GC 屏障接口，该接口是否存在不影响本报告的 600000 行查询结果。
- 报告 5 个不稳定查询按行数比较：Q18、Q19、Q26、Q41、Q42（见 `suite/src/clickbench/report.rs` 的 `UNSTABLE_QUERY_LI`），其余 38 条执行严格 checksum 比对，结果为 38/38 一致，`diag_li` 为空。
- `dbgcount` keyspace 保留本轮 ClickBench 的 `hits` 表数据与 TPC-H 表；压测前后未重建 TiKV 集群，TiDB 与 anydbd 使用同一集群镜像。
- 本报告由 `anydb@9b077a63`（内嵌 `db/pg@e6a7134`）测量。计划缓存最终方案为：`normalize_sql` 只参数化字符串并保留数值字面量，`normalize_sql_key` 仅在无字符串语句上生成隐藏比较数值的缓存键；PG 共享缓存命中时比较原始语句文本，文本不同则重新绑定，避免跨字面量复用错误常量计划。43 条查询均通过断言与校验。
- 压测期间宿主机存在 Android 模拟器 qemu 与 PD 的持续 CPU 占用；最终轮相对上一轮 ClickBench 总时延略高，已按实测记录，未做重测或插值。
- 报告未记录内存占用、TiKV 在飞 `Region` 请求数或下推命中率，本补充不编造这些指标。

## 性能差距记录

- 时延比值均为 anydbd 除以 tidb-server。冷执行比值中位数 `1.20`，范围 `0.87`（Q2，AnyDB 略快）到 `60.98`（Q18）；热执行 p50 比值中位数 `81.59`，范围 `11.92`（Q6）到 `2268.76`（Q29）；热执行 p99 比值中位数 `63.81`，范围 `2.77`（Q4）到 `1446.44`（Q29）。
- 冷执行总时延 AnyDB `18.23 s` 对 TiDB `9.66 s`，总比值约 `1.89`；上一轮为 `17.61 s` 对 `10.51 s`（约 `1.68`），首轮基线为 `283.67 s` 对 `10.53 s`（约 `26.94`）。本轮总时延略高于上一轮，但相对首轮仍降低约 `15.6` 倍，计划下推修复效果保持。
- Q24 冷执行 `0.674 s` 对 `0.651 s`（`1.04x`），Q30 冷执行 `1.444 s` 对 `1.464 s`（`0.99x`），数值字面量保留在绑定计划后未恢复首轮的百秒级退化。
- 剩余最大绝对差距为 Q29 冷执行 `4.220 s` 对 `0.361 s`（`11.70x`），热 p50 为 `4353.7 ms` 对 `1.919 ms`（`2268.76x`）；该项分组键为 `REGEXP_REPLACE` 计算表达式，当前投影仍位于本地聚合上方，需作为后续优化。其余绝对时延较高的 Q43 `1.158 s` 对 `0.349 s`（`3.32x`）、Q19 `0.705 s` 对 `0.227 s`（`3.11x`）、Q24 `0.674 s` 对 `0.651 s`（`1.04x`）已处于 3.5 倍以内。
- Q18、Q35 冷执行比值分别为 `60.98`、`54.01`，TiDB 绝对时延为 `3.52 ms`、`3.45 ms`；上述差距为本次实测，未做任何重测或插值。

## 门禁与复审记录

- anydb `./test.sh`：4202 passed，6 skipped；db/pg `./test.sh`：2049 passed，3 skipped。
- anydb `./sh/clippy.sh`：退出码 0；db/pg `./sh/clippy.sh`：退出码 0。改动包定向 `cargo clippy --all-targets --no-deps -- -D warnings` 通过；全量脚本自动格式化的改动已还原，未改动的旧测试代码仍有 `type_complexity` 与 `await_holding_refcell_ref` 提示。
- 相关提交：anydb `9b077a63`（共享缓存键与字面量计划分离）、db/pg `e6a7134`（共享键命中按原始文本重新绑定），以及前置修复 `14ee58ce`、`aea8f3f`、`2f162f6` 等。
- 复审核对：逐项检查 `normalize_sql`、`normalize_sql_key` 与 PG `bind_planned` 的缓存键和重新绑定分支；新增与更新测试覆盖字符串参数化、比较数值键、LIMIT/算术字面量保留与 PG 跨连接共享计划缓存，报告断言 89/89、严格 checksum 38/38。
