# ClickBench 43 queries anydbd vs tidb-server

- rows: `600000`
- warm repetitions: `3`
- generated_unix_s: `1797543982`
- assertions: `89/89`

## Latency

| query | highlight | anydbd cold us | tidb cold us | ratio | anydbd p50 | tidb p50 | ratio | anydbd p99 | tidb p99 | ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 |  | 1201886.326 | 87287.73700000001 | 13.769246028225016 | 943194.111 | 1379.327 | 683.8074734997575 | 952107.007 | 2081.791 | 457.3499486740023 |
| Q2 |  | 285395.364 | 187636.233 | 1.5210034833730646 | 303562.751 | 1683.455 | 180.3212744029392 | 335020.031 | 2396.159 | 139.81544254784427 |
| Q3 |  | 275917.809 | 183126.241 | 1.5067082002737118 | 283901.951 | 1788.927 | 158.69957298425257 | 304087.039 | 2267.135 | 134.12833333700902 |
| Q4 |  | 242545.179 | 97750.067 | 2.481278902857427 | 222429.183 | 1785.855 | 124.5505278984016 | 244973.567 | 2062.335 | 118.78456555312304 |
| Q5 |  | 230515.272 | 108037.529 | 2.1336592398369274 | 231079.935 | 11788.287 | 19.602503315367194 | 234749.951 | 13361.151 | 17.56959044920606 |
| Q6 |  | 4326649.492 | 216504.53399999999 | 19.984105700068156 | 4353687.551 | 25542.655 | 170.4477295332063 | 4366270.463 | 26050.559 | 167.60755356535728 |
| Q7 |  | 292043.19 | 85522.276 | 3.4148201341133624 | 276824.063 | 1837.055 | 150.689044693817 | 293339.135 | 2083.839 | 140.76861744117468 |
| Q8 |  | 319426.70499999996 | 171266.08500000002 | 1.8650902483115668 | 335020.031 | 8036.351 | 41.68807845749894 | 347602.943 | 8077.311 | 43.03448796264005 |
| Q9 |  | 305121.298 | 180636.262 | 1.6891475422581543 | 304349.183 | 14852.095 | 20.492003518695512 | 304611.327 | 14950.399 | 20.374795816486234 |
| Q10 |  | 440042.594 | 230027.384 | 1.9130009060138684 | 492568.575 | 26279.935 | 18.74314281979769 | 519569.407 | 27754.495 | 18.720189540469033 |
| Q11 |  | 517464.92 | 216744.81 | 2.38743857350033 | 519569.407 | 16875.519 | 30.788351279744344 | 524812.287 | 17399.807 | 30.16196024473145 |
| Q12 |  | 617952.2760000001 | 269607.88899999997 | 2.2920407792666637 | 619184.127 | 17088.511 | 36.23394261793786 | 623902.719 | 17203.199 | 36.26666871667299 |
| Q13 |  | 485894.335 | 196276.585 | 2.475559349068561 | 458227.711 | 3330.047 | 137.60397706098442 | 472907.775 | 4071.423 | 116.15294578824162 |
| Q14 |  | 579410.046 | 258661.76299999998 | 2.2400297565434903 | 580386.815 | 19709.951 | 29.446385483150106 | 586678.271 | 28540.927 | 20.555683808027677 |
| Q15 |  | 582641.454 | 195344.646 | 2.982633340255458 | 541589.503 | 4460.543 | 121.41784150494684 | 564133.887 | 5812.223 | 97.05991786619336 |
| Q16 |  | 216043.459 | 99604.11 | 2.169021529332474 | 194641.919 | 2850.815 | 68.27588566778272 | 207486.975 | 3926.015 | 52.84925681639016 |
| Q17 |  | 336512.583 | 188761.67599999998 | 1.7827378423997466 | 354942.975 | 3164.159 | 112.17608691598619 | 362545.151 | 4927.487 | 73.5760745791922 |
| Q18 |  | 342824.721 | 3554.5170000000003 | 96.44762452957744 | 353894.399 | 2211.839 | 160.0000718858832 | 366739.455 | 2424.831 | 151.2433052035379 |
| Q19 |  | 811701.495 | 220062.429 | 3.688505569480922 | 829947.903 | 26017.791 | 31.899245520113524 | 842530.815 | 26492.927 | 31.80210382189933 |
| Q20 |  | 201367.57799999998 | 112144.856 | 1.795602448319163 | 124059.647 | 1857.535 | 66.7872460007483 | 130744.319 | 1911.807 | 68.38782314323569 |
| Q21 |  | 634645.277 | 182811.516 | 3.47158259439192 | 630194.175 | 2361.343 | 266.8795575229859 | 645922.815 | 2813.951 | 229.54302153804383 |
| Q22 |  | 919207.889 | 296907.905 | 3.0959360580177204 | 967311.359 | 3526.655 | 274.285791777194 | 968359.935 | 4452.351 | 217.49406886384298 |
| Q23 |  | 731717.839 | 265637.077 | 2.7545772121261525 | 702545.919 | 15736.831 | 44.64341766140845 | 740294.655 | 16261.119 | 45.52544354419889 |
| Q24 | yes | 130899930.56 | 760050.374 | 172.22533536967907 | 130862284.799 | 4960.255 | 26382.168819748178 | 131063611.391 | 4988.927 | 26270.90181736474 |
| Q25 |  | 658436.055 | 273893.415 | 2.4039864375709805 | 632291.327 | 1666.047 | 379.51590021169875 | 648019.967 | 1959.935 | 330.63339702592174 |
| Q26 |  | 499523.837 | 238546.009 | 2.0940356080323275 | 521142.271 | 1851.391 | 281.4868771642511 | 529268.735 | 2525.183 | 209.59618966229377 |
| Q27 |  | 610541.3520000001 | 221363.28699999998 | 2.758096702819561 | 637534.207 | 1737.727 | 366.87823058512646 | 652214.271 | 1813.503 | 359.6433372318656 |
| Q28 |  | 713183.738 | 191988.725 | 3.7147167782899753 | 736624.639 | 2521.087 | 292.1853307720043 | 748158.975 | 2549.759 | 293.423407859331 |
| Q29 | yes | 4421374.158 | 368553.15 | 11.996571343916067 | 4496293.887 | 2238.463 | 2008.652315003643 | 4546625.535 | 2643.967 | 1719.6226484672463 |
| Q30 |  | 120723419.22600001 | 1491994.7040000001 | 80.91410706910928 | 120326193.151 | 4435.967 | 27125.13261505327 | 120930172.927 | 5586.943 | 21645.141703969417 |
| Q31 |  | 779338.71 | 278758.747 | 2.7957462084588864 | 808452.095 | 3186.687 | 253.69673739529486 | 817889.279 | 4505.599 | 181.52731279459178 |
| Q32 |  | 805924.612 | 241858.644 | 3.33221338990059 | 813170.687 | 3213.311 | 253.0631759577582 | 873463.807 | 4163.583 | 209.7865725265955 |
| Q33 |  | 430997.836 | 212034.70299999998 | 2.0326759247518082 | 452460.543 | 3719.167 | 121.65642010697557 | 454819.839 | 4358.143 | 104.36092597236942 |
| Q34 |  | 374496.931 | 214448.965 | 1.746321932586618 | 355467.263 | 2838.527 | 125.22948099489629 | 358088.703 | 3921.919 | 91.30446166787227 |
| Q35 |  | 486449.501 | 4474.6050000000005 | 108.71339503710382 | 492830.719 | 3065.855 | 160.74821509823522 | 497025.023 | 3833.855 | 129.6410591949878 |
| Q36 |  | 620689.646 | 214855.80000000002 | 2.8888661418495563 | 588775.423 | 3096.575 | 190.13762721716736 | 605552.639 | 4235.263 | 142.97875692725574 |
| Q37 |  | 1092038.97 | 234239.593 | 4.662059714217485 | 1129316.351 | 3026.943 | 373.0880796235674 | 1151336.447 | 3411.967 | 337.44067483653856 |
| Q38 |  | 1023434.1179999999 | 224053.722 | 4.5678068137604955 | 1069023.231 | 2590.719 | 412.6357320110749 | 1097859.071 | 3586.047 | 306.1474294676004 |
| Q39 |  | 1116610.111 | 252358.11000000002 | 4.424704682563996 | 1156579.327 | 4284.415 | 269.9503495809813 | 1191182.335 | 4710.399 | 252.88353173478507 |
| Q40 |  | 1798637.942 | 262275.733 | 6.857813040598765 | 1803550.719 | 4980.735 | 362.10533565829144 | 1815085.055 | 5373.951 | 337.7561602255026 |
| Q41 |  | 194115.62900000002 | 198198.122 | 0.9794019592173533 | 163708.927 | 2918.399 | 56.09545747514305 | 188743.679 | 3698.687 | 51.029913858620645 |
| Q42 |  | 175212.03499999997 | 198789.818 | 0.8813934071814482 | 166985.727 | 2652.159 | 62.96218552507599 | 171442.175 | 3024.895 | 56.677066476687614 |
| Q43 |  | 1352015.771 | 393403.076 | 3.4367188603273653 | 1337982.975 | 12509.183 | 106.96006086088916 | 1410334.719 | 12525.567 | 112.59647718941586 |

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
| Q18 | 10 | 10 | 71a036903b45de3c5941bbb3790b50af9766df8f20e5cf9fa129da4328edbbff/10 | 67cf6c5e58292f54c9701dbf264167ced9c191a2c9ad9050b0589cf09f1c7dcd/10 | no |
| Q19 | 10 | 10 | cac1792ed9ae5f82e98462ed6ebdb0b6d60ef84d23cff7feefcce7fe9b60139c/10 | 7521d484f20dc5680052bde34b9730970e145b437d3dc7d26096d37e64f59ecb/10 | no |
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
| Q41 | 10 | 10 | ae545a4375c18380840951f9cf278e8df59c5a102f6a3028136743de5dba2aaa/10 | 6e62de656c429e2e35b376232203bc603ce34ee5f3369ba3666a0eebd804b1d5/10 | no |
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
| result_checksum | PASS | Q18 (row count only): anydbd 10 rows 71a036903b45de3c5941bbb3790b50af9766df8f20e5cf9fa129da4328edbbff/10, tidb-server 10 rows 67cf6c5e58292f54c9701dbf264167ced9c191a2c9ad9050b0589cf09f1c7dcd/10 |
| warm_samples | PASS | Q18: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q19 (row count only): anydbd 10 rows cac1792ed9ae5f82e98462ed6ebdb0b6d60ef84d23cff7feefcce7fe9b60139c/10, tidb-server 10 rows 7521d484f20dc5680052bde34b9730970e145b437d3dc7d26096d37e64f59ecb/10 |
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
| result_checksum | PASS | Q41 (row count only): anydbd 10 rows ae545a4375c18380840951f9cf278e8df59c5a102f6a3028136743de5dba2aaa/10, tidb-server 10 rows 6e62de656c429e2e35b376232203bc603ce34ee5f3369ba3666a0eebd804b1d5/10 |
| warm_samples | PASS | Q41: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q42 (row count only): anydbd 0 rows 0000000000000000000000000000000000000000000000000000000000000000/0, tidb-server 0 rows 0000000000000000000000000000000000000000000000000000000000000000/0 |
| warm_samples | PASS | Q42: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q43: anydbd 10 rows 36ebff7c47e8ec2a74c258c45f4f8e12ff171e9d411c015526fd22013277294b/10, tidb-server 10 rows 36ebff7c47e8ec2a74c258c45f4f8e12ff171e9d411c015526fd22013277294b/10 |
| warm_samples | PASS | Q43: anydbd 3 and tidb-server 3 of 3 |
| query_coverage | PASS | 43 of 43 queries |
| checksum_coverage | PASS | 38 of 38 strict checksums |
| highlight_coverage | PASS | 2 highlighted queries |

## 运行环境与复现元数据

- 报告时间：`generated_unix_s=1797543982`（2026-12-18 05:46:22 CST）。
- 宿主机：AMD RYZEN AI MAX+ 395（x86_64），117.5 GiB 内存，Linux 主机。
- 被测端 anydbd：`anydb@442740d7` 的 release 构建 `target/release/anydbd`，配置 `/home/winix/.jcode/scratch/e2e/cb.nt`，`keyspace_prefix: bench08c2b`、`auto_create_keyspace: true`、`node_id: 7`、`worker_core_cnt: 8`、PG 监听 `127.0.0.1:5432`、`tikv.pd_endpoint_li: 127.0.0.1:12379`、`grpc_max_decode_byte: 536870912`，未启用 MariaDB、Oracle、Valkey 监听。
- 对照端 tidb-server：镜像 `anydb/tidb:master-832275027ff7-nextgen`，摘要 `sha256:4cc48b5634da66a2b40720bb828a709af868512d4e725042b68c3d6636a9658b`，提交 `832275027ff7`；配置 `bench/docker/tidb.toml` 的 `max-procs = 8`，容器 CPU 配额 `cpus: '8.0'`，监听 `127.0.0.1:14000`（MySQL 协议）与状态端口 `127.0.0.1:10080`。
- 集群镜像：PD `anydb/pd:master-9bb55e9acb1e-nextgen`，摘要 `sha256:a0bcbfa881336508706c58f69fd4194ba7c432cd0f61a4963578f8f67e0266bc`，提交 `9bb55e9acb1e`；TiKV `anydb/tikv:master-f259d419080a`，摘要 `sha256:d234f9a12a05585f6c2c71e44beba2a3f5c604da3aa5b5d292253f024eb8d5a5`，提交 `f259d419080a`。三者均使用主机网络，PD 端口 `12379/12380`，TiKV 端口 `12060/12080`。
- 资源限制：三个容器均未设置内存上限，只有 TiDB 容器设置 CPU 配额 `8.0`；anydbd 为宿主机进程，未设置 cgroup CPU 配额与内存上限，通过 `worker_core_cnt = 8` 与 TiDB 的 8 核配额对齐。
- 压测代码与提交：ClickBench 报告由 `bench@0b8be52` 构建的 `./target/debug/analytic` 生成，经 `bench@a10099d` 覆写 `bench/baseline/analytic-pg-clickbench.{json,md}`；`0b8be52..a10099d` 之间仅 `b4a85d8` 改动 `suite/src/idle_pool.rs`，未改动 ClickBench 逻辑。
- 运行命令：

```bash
cd bench
./target/debug/analytic --skip-tpch --clickbench-rows 600000 --clickbench-warm 3 \
  --clickbench-keep-data --out /home/winix/.jcode/scratch/bench/cb600-final3 \
  --timeout 900
```

- 运行参数：`hits` 每端 600000 行，每 1000 行一条 INSERT，每条查询 1 次冷执行与 3 次热执行，清洁 keyspace `bench08c2b`。本次原始输出为 `/home/winix/.jcode/scratch/bench/cb600-final3-clickbench.{json,md}`。

## 环境告警与口径说明

- 本次记录的 PD `master-9bb55e9acb1e-nextgen` 未出现缺少 `SetGCBarrier` 等接口的告警；ClickBench 流程不调用 PD DDL/GC 屏障接口，该接口是否存在不影响本报告的 600000 行查询结果。后续若依赖 `SetGCBarrier`，需在重建集群时确认该镜像接口。
- 报告 5 个不稳定查询按行数比较：Q18、Q19、Q26、Q41、Q42（见 `suite/src/clickbench/report.rs` 的 `UNSTABLE_QUERY_LI`），其余 38 条执行严格 checksum 比对，结果为 38/38 一致，`diag_li` 为空。任务卡现状仅点名 Q18/Q19/Q41，遗漏了 Q26/Q42，以报告 JSON/Markdown 与代码常量为准。
- 报告未记录内存占用、TiKV 在飞 `Region` 请求数或下推命中率，本补充不编造这些指标。

## 性能差距记录

- 时延比值均为 anydbd 除以 tidb-server。冷执行比值中位数 `2.76`，范围 `0.88`（Q42，AnyDB 略快）到 `172.23`（Q24）；热执行 p50 比值中位数 `158.70`，范围 `18.74`（Q5）到 `27125.13`（Q30）；热执行 p99 比值中位数 `134.13`，范围 `17.57`（Q5）到 `26270.90`（Q30）。
- 最突出差距：Q24 冷执行 `130.90 s` 对 `0.76 s`（`172.23x`），热 p50 `130.86 s` 对 `4.96 ms`；Q30 冷执行 `120.72 s` 对 `1.49 s`（`80.91x`），热 p50 `120.33 s` 对 `4.44 ms`。Q35 冷执行 `486.45 ms` 对 `4.47 ms`（`108.71x`），Q18 冷执行 `342.82 ms` 对 `3.55 ms`（`96.45x`），Q6 冷执行 `4.33 s` 对 `216.50 ms`（`19.98x`），Q29 冷执行 `4.42 s` 对 `368.55 ms`（`12.00x`）。
- Q41/Q42 冷执行比值小于 1（`0.98`、`0.88`），但热 p50 比值仍为 `56.10`、`62.96`。上述差距为本次基线实测，未做任何重测或插值。

## 门禁与复审记录

- 2026-12-19 在 `bench/` 当前 `bench@576bb9b`、`anydb@28cd4e0b` 执行门禁：
  - `./test.sh`：首次运行 `idle_rss::idle_slot_and_metering_stay_within_budget` 因宿主机负载（当时 load average 约 6.12，外部 `rustc` 与 `qemu` 占用 CPU）导致 metering 中位开销 `0.01040` 超过阈值 `0.01`，失败 1 项；随后复跑 65/65 通过，0 跳过。
  - `cargo +nightly clippy -p anydb_bench --tests --all-targets --all-features -- -D warnings -W clippy::absolute_paths`：通过，零警告。
  - `cargo +nightly fmt -- --check`（仅 bench 包）：通过，零差异。`cargo +nightly fmt --all -- --check` 退出非零，346 处差异片段全部位于允许路径外 `anydb/` 既有文件，`bench/` 受控文件无差异。
  - `cargo test -p anydb_bench --all-features`：前 39 项测试通过后进入 `idle_dehydration` 二进制的 `idle_dehydration_sequence`；该测试在 `--all-features` 启用 `idle-mock` 的百万连接用例上运行 58 分 11 秒仍占满单核、RSS 约 1.45 GiB 且无失败输出，按协调者要求终止以避免长时间阻塞。随后以 `cargo test -p anydb_bench --all-features -- --skip idle_dehydration_sequence` 验证其余 64 项全部通过、1 项过滤、0 失败。该慢测属基线既有用例，不在本卡允许路径内。
  - 压测残留核对：`docker ps -a` 无容器；进程列表发现遗留 `anydbd`（PID 1605300，`--config /home/winix/.jcode/scratch/e2e/cb.nt`，keyspace `bench08c2b`，2026-12-18 19:55 启动），已发送 SIGTERM 终止，复核进程列表与 `5432/14000/12060/12379/19188` 端口无监听，当前零残留。
- 复审信息：本轮改动仅位于 `bench/baseline/` 的四个报告文件，未修改源码、`issue/`、Cargo 清单与锁文件，未提交；报告仅补齐元数据、告警、性能差距与门禁记录，未修改测量数值、校验结果与断言。允许路径内格式无差异，允许路径外 `anydb/` 既有差异及 all-features 百万连接慢测已如实记录，待主控按共用门禁独立复审后归档。
