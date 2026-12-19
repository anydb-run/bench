# ClickBench 43 queries anydbd vs tidb-server

- rows: `600000`
- warm repetitions: `3`
- generated_unix_s: `1797650519`
- assertions: `89/89`

## Latency

| query | highlight | anydbd cold us | tidb cold us | ratio | anydbd p50 | tidb p50 | ratio | anydbd p99 | tidb p99 | ratio |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Q1 |  | 161330.222 | 83625.557 | 1.929197577721366 | 129236.991 | 1061.887 | 121.70503170299665 | 130482.175 | 2050.047 | 63.64838220782255 |
| Q2 |  | 137514.199 | 155554.048 | 0.8840284182125558 | 139198.463 | 2273.279 | 61.23245892827057 | 150470.655 | 2332.671 | 64.5057339847754 |
| Q3 |  | 181119.182 | 179261.715 | 1.010361760736251 | 171835.391 | 2127.871 | 80.75460918448533 | 189399.039 | 2981.887 | 63.516504481893506 |
| Q4 |  | 139771.84100000001 | 92396.902 | 1.512732981025706 | 149815.295 | 1544.191 | 97.01862981975675 | 157286.399 | 2344.959 | 67.07426398499932 |
| Q5 |  | 184393.56300000002 | 138983.66 | 1.3267283578515634 | 182583.295 | 10895.359 | 16.757896183136324 | 183238.655 | 11337.727 | 16.16185104827449 |
| Q6 |  | 267969.462 | 222335.62000000002 | 1.205247553226064 | 250478.591 | 19791.871 | 12.655629727982767 | 256114.687 | 26755.071 | 9.572566150170188 |
| Q7 |  | 137532.367 | 80993.385 | 1.6980691324359392 | 136708.095 | 1579.007 | 86.57852371775425 | 148635.647 | 2201.599 | 67.51258835055793 |
| Q8 |  | 147545.424 | 159677.077 | 0.9240238284171497 | 149422.079 | 3600.383 | 41.501717733918866 | 152043.519 | 4993.023 | 30.45119539805845 |
| Q9 |  | 236913.982 | 237949.87900000002 | 0.9956465747982162 | 242221.055 | 13295.615 | 18.218115897609852 | 257687.551 | 19283.967 | 13.362787387055786 |
| Q10 |  | 401156.593 | 248031.49399999998 | 1.6173615153888483 | 392691.711 | 27295.743 | 14.3865551122752 | 402128.895 | 33587.199 | 11.972683253521677 |
| Q11 |  | 455943.37899999996 | 252581.23100000003 | 1.8051356278329322 | 449576.959 | 13058.047 | 34.42911171938652 | 485752.831 | 15687.679 | 30.963970578439298 |
| Q12 |  | 503534.90499999997 | 294622.05000000005 | 1.709087642964944 | 544735.231 | 23248.895 | 23.430585883759207 | 546832.383 | 23265.279 | 23.504226319400686 |
| Q13 |  | 162913.337 | 189009.35499999998 | 0.8619326646556729 | 158990.335 | 2576.383 | 61.71067539259497 | 182845.439 | 3457.023 | 52.891010270975926 |
| Q14 |  | 475297.73600000003 | 281509.321 | 1.6883907584715465 | 468189.183 | 15777.791 | 29.673937435221447 | 494141.439 | 21659.647 | 22.813919312720103 |
| Q15 |  | 189954.11800000002 | 197687.185 | 0.9608823050416749 | 186253.311 | 2910.207 | 64.00002164794464 | 212598.783 | 3796.991 | 55.991384493668804 |
| Q16 |  | 170647.39 | 95114.536 | 1.794125242854573 | 140640.255 | 3184.639 | 44.1620714310162 | 150470.655 | 3352.575 | 44.882114494082906 |
| Q17 |  | 166250.34699999998 | 190656.636 | 0.8719882532701352 | 160169.983 | 2009.087 | 79.72277108955461 | 172752.895 | 3436.543 | 50.269382632488515 |
| Q18 |  | 232782.959 | 3613.53 | 64.41982189161291 | 177209.343 | 2705.407 | 65.50191634752183 | 191627.263 | 2961.407 | 64.7081819554016 |
| Q19 |  | 811083.676 | 269274.49399999995 | 3.0121073256942044 | 857210.879 | 30752.767 | 27.87426832193669 | 870318.079 | 31883.263 | 27.297020352026077 |
| Q20 |  | 161439.874 | 101540.947 | 1.5898992354286396 | 163839.999 | 1009.151 | 162.35429484784737 | 190185.471 | 1573.887 | 120.83807223771466 |
| Q21 |  | 222963.045 | 225067.315 | 0.9906504860556941 | 176160.767 | 2072.575 | 84.99608795821624 | 181796.863 | 3264.511 | 55.688849876750304 |
| Q22 |  | 218870.99099999998 | 224597.79799999998 | 0.9745019450279739 | 233570.303 | 2842.623 | 82.16717552767287 | 240648.191 | 4984.831 | 48.276098226800464 |
| Q23 |  | 664755.775 | 316449.038 | 2.100672446980231 | 677904.383 | 21577.727 | 31.4168579016687 | 692584.447 | 28229.631 | 24.533953242251023 |
| Q24 | yes | 703634.486 | 660483.2880000001 | 1.0653327628177627 | 619184.127 | 2543.615 | 243.42682638685494 | 646971.391 | 2766.847 | 233.8298398863399 |
| Q25 |  | 208099.597 | 268698.061 | 0.774473757739547 | 183631.871 | 1716.223 | 106.9976751272999 | 186646.527 | 2332.671 | 80.01408128278699 |
| Q26 |  | 194195.83200000002 | 213541.88700000002 | 0.9094039334774634 | 186908.671 | 1787.903 | 104.54072228750665 | 223477.759 | 2073.599 | 107.77289099772905 |
| Q27 |  | 171950.307 | 227477.313 | 0.7559009060389245 | 180879.359 | 2016.255 | 89.71055694840186 | 224788.479 | 2240.511 | 100.32911197490215 |
| Q28 |  | 212571.403 | 189134.697 | 1.1239154230913009 | 182190.079 | 2205.695 | 82.59985129403657 | 204734.463 | 2742.271 | 74.65872738325278 |
| Q29 | yes | 4239087.092 | 286674.18 | 14.787125551383806 | 4269801.471 | 2303.999 | 1853.2132483564446 | 4320133.119 | 3694.591 | 1169.312954803387 |
| Q30 |  | 1379923.084 | 1631241.358 | 0.8459343414955275 | 1382023.167 | 4845.567 | 285.2139217144247 | 1568669.695 | 6320.127 | 248.20224261316267 |
| Q31 |  | 262296.034 | 256450.249 | 1.0227950061378182 | 266338.303 | 3651.583 | 72.9377650733942 | 278396.927 | 4141.055 | 67.22850264002773 |
| Q32 |  | 241304.488 | 252698.60700000002 | 0.9549102421447064 | 241303.551 | 3391.487 | 71.14977913817744 | 264765.439 | 3979.263 | 66.53630056621039 |
| Q33 |  | 213523.168 | 208461.088 | 1.0242830930633924 | 192151.551 | 3602.431 | 53.33941191378822 | 235143.167 | 4190.207 | 56.11731520662344 |
| Q34 |  | 162132.782 | 169674.03100000002 | 0.9555544890661553 | 171311.103 | 3002.367 | 57.058681700138585 | 188612.607 | 3948.543 | 47.76764669904823 |
| Q35 |  | 203663.15099999998 | 3842.26 | 53.0060826180425 | 173932.543 | 2770.943 | 62.770162720777726 | 180092.927 | 3371.007 | 53.42407387466119 |
| Q36 |  | 523005.90400000004 | 220594.014 | 2.3708979881929166 | 520093.695 | 3115.007 | 166.96389285802567 | 547880.959 | 4227.071 | 129.6124335266666 |
| Q37 |  | 197785.31 | 238769.772 | 0.8283515469453981 | 212598.783 | 3317.759 | 64.07903135821499 | 216006.655 | 4155.391 | 51.9822695385344 |
| Q38 |  | 233447.194 | 208994.07200000001 | 1.1170039023881977 | 194772.991 | 3387.391 | 57.4994120844036 | 199753.727 | 3670.015 | 54.428585986705784 |
| Q39 |  | 246016.563 | 210168.993 | 1.170565455390463 | 240648.191 | 2842.623 | 84.65708994826257 | 241434.623 | 3225.599 | 74.84954670434855 |
| Q40 |  | 257077.02300000002 | 241943.124 | 1.0625514738744963 | 252968.959 | 4018.175 | 62.95618259533246 | 259915.775 | 5189.631 | 50.083671652184904 |
| Q41 |  | 197210.747 | 190528.369 | 1.0350728767325983 | 179830.783 | 2222.079 | 80.92906822844732 | 180617.215 | 3422.207 | 52.77799238912199 |
| Q42 |  | 183747.192 | 196497.19199999998 | 0.9351135765848503 | 197787.647 | 2985.983 | 66.23870497588231 | 212467.711 | 4481.023 | 47.41500121735595 |
| Q43 |  | 1152360.318 | 389387.58 | 2.9594172418134135 | 1203765.247 | 12943.359 | 93.00253875365738 | 1239416.831 | 12992.511 | 95.39471092231517 |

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
| Q18 | 10 | 10 | 3ae8f9f42d54a61d241976cb1a13d8b0c1b24f5699e09a005cc07d2578a098c0/10 | 1e6ce9b243cf734619df93196ee0ae5517e418b790c79d46e38c3042c92fa2ab/10 | no |
| Q19 | 10 | 10 | cac1792ed9ae5f82e98462ed6ebdb0b6d60ef84d23cff7feefcce7fe9b60139c/10 | c5b01b5161184b0d88bf9f1e12db5aa573cd260088cc6a713d008bdd7d248331/10 | no |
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
| Q41 | 10 | 10 | 543087135dfc1ee5592a5ba9ea473db804e82b770c48c2f87e9e59a5eae26926/10 | eff53ad031f78c450da334f4a27804e13d9c895dd67aba8ebcea27a315ba37a8/10 | no |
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
| result_checksum | PASS | Q18 (row count only): anydbd 10 rows 3ae8f9f42d54a61d241976cb1a13d8b0c1b24f5699e09a005cc07d2578a098c0/10, tidb-server 10 rows 1e6ce9b243cf734619df93196ee0ae5517e418b790c79d46e38c3042c92fa2ab/10 |
| warm_samples | PASS | Q18: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q19 (row count only): anydbd 10 rows cac1792ed9ae5f82e98462ed6ebdb0b6d60ef84d23cff7feefcce7fe9b60139c/10, tidb-server 10 rows c5b01b5161184b0d88bf9f1e12db5aa573cd260088cc6a713d008bdd7d248331/10 |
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
| result_checksum | PASS | Q41 (row count only): anydbd 10 rows 543087135dfc1ee5592a5ba9ea473db804e82b770c48c2f87e9e59a5eae26926/10, tidb-server 10 rows eff53ad031f78c450da334f4a27804e13d9c895dd67aba8ebcea27a315ba37a8/10 |
| warm_samples | PASS | Q41: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q42 (row count only): anydbd 0 rows 0000000000000000000000000000000000000000000000000000000000000000/0, tidb-server 0 rows 0000000000000000000000000000000000000000000000000000000000000000/0 |
| warm_samples | PASS | Q42: anydbd 3 and tidb-server 3 of 3 |
| result_checksum | PASS | Q43: anydbd 10 rows 36ebff7c47e8ec2a74c258c45f4f8e12ff171e9d411c015526fd22013277294b/10, tidb-server 10 rows 36ebff7c47e8ec2a74c258c45f4f8e12ff171e9d411c015526fd22013277294b/10 |
| warm_samples | PASS | Q43: anydbd 3 and tidb-server 3 of 3 |
| query_coverage | PASS | 43 of 43 queries |
| checksum_coverage | PASS | 38 of 38 strict checksums |
| highlight_coverage | PASS | 2 highlighted queries |

## 运行环境与复现元数据

- 报告时间：`generated_unix_s=%d`（%s）。
- 宿主机：AMD RYZEN AI MAX+ 395（x86_64），117.5 GiB 内存，Linux 主机。
- 被测端 anydbd：`anydb@fbac1993`（内嵌 `db/pg@ccecb64`）的 release 构建 `anydb-perf/target/release/anydbd`，配置 `/home/winix/.jcode/scratch/e2e/perf2.nt`，`keyspace_prefix: dbgcount`、`auto_create_keyspace: true`、`worker_core_cnt: 8`、PG 监听 `127.0.0.1:5432`、`tikv.pd_endpoint_li: 127.0.0.1:12379`、`grpc_max_decode_byte: 536870912`，未启用 MariaDB、Oracle、Valkey 监听。
- 对照端 tidb-server：镜像 `anydb/tidb:master-832275027ff7-nextgen`，摘要 `sha256:4cc48b5634da66a2b40720bb828a709af868512d4e725042b68c3d6636a9658b`，提交 `832275027ff7`；配置 `bench/docker/tidb.toml` 的 `max-procs = 8`，容器 CPU 配额 `cpus: '8.0'`，监听 `127.0.0.1:14000`（MySQL 协议）与状态端口 `127.0.0.1:10080`。
- 集群镜像：PD `anydb/pd:master-9bb55e9acb1e-nextgen`，摘要 `sha256:a0bcbfa881336508706c58f69fd4194ba7c432cd0f61a4963578f8f67e0266bc`，提交 `9bb55e9acb1e`；TiKV `anydb/tikv:master-f259d419080a`，摘要 `sha256:d234f9a12a05585f6c2c71e44beba2a3f5c604da3aa5b5d292253f024eb8d5a5`，提交 `f259d419080a`。三者均使用主机网络，PD 端口 `12379/12380`，TiKV 端口 `12060/12080`。
- 资源限制：三个容器均未设置内存上限，只有 TiDB 容器设置 CPU 配额 `8.0`；anydbd 为宿主机进程，`worker_core_cnt = 8` 与 TiDB 对齐。为让 ClickBench 1000 行批量 INSERT 完整跑完，anydbd 控制面组 1 的 `cpu_group` 限额临时设为 `600000 ms`；查询时延按实际墙钟计时。
- 压测代码与提交：ClickBench 报告由 `bench@d9f2b26` 构建的 `bench-perf/target/release/analytic` 生成并写入 `bench/baseline/analytic-pg-clickbench.{json,md}`；性能工作树仅做路径重写以指向独立依赖目录，未修改 ClickBench 基准逻辑。
- 运行命令：

```bash
cd bench-perf
./target/release/analytic --skip-tpch --clickbench-rows 600000 --clickbench-warm 3 \
  --clickbench-keep-data --out target/iter2-clickbench --timeout 900
```

- 运行参数：`hits` 每端 600000 行，每 1000 行一条 INSERT，每条查询 1 次冷执行与 3 次热执行。本次原始输出为 `bench-perf/target/iter2-clickbench-clickbench.{json,md}`。

## 环境告警与口径说明

- 本次记录的 PD `master-9bb55e9acb1e-nextgen` 未出现缺少 `SetGCBarrier` 等接口的告警；ClickBench 流程不调用 PD DDL/GC 屏障接口，该接口是否存在不影响本报告的 600000 行查询结果。后续若依赖 `SetGCBarrier`，需在重建集群时确认该镜像接口。
- 报告 5 个不稳定查询按行数比较：Q18、Q19、Q26、Q41、Q42（见 `suite/src/clickbench/report.rs` 的 `UNSTABLE_QUERY_LI`），其余 38 条执行严格 checksum 比对，结果为 38/38 一致，`diag_li` 为空。
- `dbgcount` keyspace 保留本轮 ClickBench 的 `hits` 表数据，供第二轮复测对比；压测前后未重建 TiKV 集群，TiDB 与 anydbd 使用同一集群镜像。
- 本报告由 `anydb@fbac1993` 测量；其后针对 `char(n)` 空白填充语义的修复仅影响多字符 `bpchar`，ClickBench `hits` 表没有此类列，不改变本报告结果。
- 报告未记录内存占用、TiKV 在飞 `Region` 请求数或下推命中率，本补充不编造这些指标。

## 性能差距记录

- 时延比值均为 anydbd 除以 tidb-server。冷执行比值中位数 `1.07`，范围 `0.76`（Q27，AnyDB 略快）到 `64.42`（Q18）；热执行 p50 比值中位数 `66.24`，范围 `12.66`（Q6）到 `1853.21`（Q29）；热执行 p99 比值中位数 `55.69`，范围 `9.57`（Q6）到 `1169.31`（Q29）。
- 冷执行总时延 AnyDB `17.61 s` 对 TiDB `10.51 s`，总比值约 `1.68`；相对第一轮 `283.67 s` 对 `10.53 s`（约 `26.94`）显著下降。Q24 冷执行从 `112.14 s` 降到 `0.704 s` 对 `0.660 s`（`1.07x`），Q30 从 `120.41 s` 降到 `1.380 s` 对 `1.631 s`（`0.85x`），均源于计划缓存数值字面量不再被自动参数化，恢复整数范围证明、TopN 与常量 Limit 下推。
- 剩余最大绝对差距为 Q29 冷执行 `4.239 s` 对 `0.287 s`（`14.79x`），该项分组键为 `REGEXP_REPLACE` 计算表达式，当前投影仍位于本地聚合上方，需作为后续优化；其余绝对时延较高的 Q30 `1.380 s`、Q43 `1.152 s`、Q19 `0.811 s`、Q24 `0.704 s` 已接近 TiDB 或处于 3 倍以内。热执行差距主要来自 TiDB CoprocessorCache 命中，本报告按冷执行为主要指标。
- Q18、Q35 冷执行比值分别为 `64.42`、`53.01`，但 TiDB 绝对时延仅 `3.61 ms`、`4.47 ms`；上述差距为本次实测，未做任何重测或插值。

## 门禁与复审记录

- 待最终门禁完成后补充。
