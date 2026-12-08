# Fastest recorded binary and split plans

Inventory of our chat and the saved experiments through 2026-11-30. All times are in seconds unless marked ms. This document records the tested winners and the original fastest binary comparators. The `5cycle+1edge` two-case follow-up adds fresh measurements; other entries retain their linked historical campaigns. No global optimum is claimed.

The main sections cover the five full-TopCats chorded five-cycles, then robustness 4cycle/Q2/Q3/Q4. The original eight-query Amazon/BerkStan campaign follows with complete producer definitions.

- [Query names](#query-names)
- [Full TopCats overview](#full-topcats-overview)
- [Full TopCats chorded plans](#full-topcats-chorded-plans)
- [5cycle+1edge](#5cycle1edge) · [5cycle+2edges_disjoint](#5cycle2edges_disjoint) · [5cycle+3edges](#5cycle3edges) · [5cycle+4edges](#5cycle4edges)
- [5cycle+1edge: LPBound-selected plan](#automatically-selected-lpbound-plan-original-input-norms-only)
- [5cycle+2edges_shared: original base and three local splits](#5cycle2edges_shared-three-triangles)
- [Four-cycle and robustness queries 2, 3, 4](#four-cycle-and-robustness-queries-2-3-4)
- [Original eight-query campaign and complete historical plan library](#original-eight-query-upstream-campaign-all-historical-winners)

## Reading the plans and measurements

`Binary/no-split` follows the terminology used in our discussion: no degree-based split, with ordinary JOIN and any SEMI JOIN drawn explicitly. In particular original b2 and translated base plans may already contain extra semijoins. A pure-binary control, when available, is identified separately. A split plan includes all routing and branch-completion work.

Trees use the requested centered ASCII layout. Left/right positions preserve the supplied operator order; JOIN labels give the equality keys. M means an explicitly materialized tuple producer, NM means NOT MATERIALIZED. Named producers are defined with their complete branches and positional variable mappings. Reusing an exact tuple producer does not imply sharing a hash index. Distinct split cases merge only at a common complete output; intermediate states with different constraints remain separate.

Main TopCats winner rows prefer completed repeated measurements. Means, medians, single screens and instrumented profiles remain labeled. An earlier faster record remains included even if a newer LP plan is slower. Sharing policies and input layouts changed across campaigns, so the overview is a historical inventory, not a new paired speedup experiment. Original queries are set-valued directed-graph match counts; there is no extra distinct-vertex restriction.

### Query names

All five queries contain the directed cycle `a -> b -> c -> d -> e -> a`. Names give the number of additional original query edges. For the two seven-edge queries, `disjoint` means the extra edges have no common endpoint; `shared` means they share endpoint c. These are different undirected topologies: their degree sequences are (3,3,3,3,2) and (4,3,3,2,2), respectively. Source file paths retain the original experiment IDs shown below.

| Query name | Original experiment ID | Additional edges |
|---|---|---|
| 5cycle+1edge | `5cycle_1` | R6(a,c) |
| 5cycle+2edges_disjoint | `5cycle_2` | R6(a,c), R7(b,d) |
| 5cycle+2edges_shared | `5cycle_3` | R6(a,c), R7(c,e) |
| 5cycle+3edges | `5cycle_4` | R6(a,c), R7(b,d), R8(c,e) |
| 5cycle+4edges | `5cycle_5` | R6(a,c), R7(b,d), R8(c,e), R9(d,a) |

## Full TopCats overview

Full 28,511,807-edge TopCats; DuckDB 1.3.0, 32 threads, 220GB. Each entry below has three successful runs. The original-binary column gives its campaign mean; the following two columns show mean and median. No CPU binding or NUMA changes were introduced in these campaigns.

| Query | Original fastest binary label / mean | Best later no-split mean / median | Best split mean / median |
|---|---|---:|---:|
| 5cycle+1edge | b2: 521.194143 | 70.275469 / 70.218707 | 38.263555 / 39.416735 |
| 5cycle+2edges_disjoint | base: 78.659828 | 61.393444 / 62.806018 | 65.982719 / 66.281294 |
| 5cycle+2edges_shared | base: 32.836516 | 27.670950 / 27.452614 | 18.723647 / 18.875017 |
| 5cycle+3edges | b6: 42.198317 | 30.571737 / 30.546796 | 35.758832 / 35.044332 |
| 5cycle+4edges | b5: 31.867075 | 31.249295 / 30.903906 | 25.350616 / 25.620424 |

For `5cycle+1edge`, the 70.275469s no-split winner allows extra semijoins; its pure-binary control is 88.450232s mean. Its new inner two-case split is 39.416735s median; the old 155.48s b2 split is retained below as historical evidence. For `5cycle+2edges_disjoint`, a root-side swap also completed an instrumented single run at 40.940180s, separately drawn below; it has not received three fresh timing repetitions. For `5cycle+3edges`, the new composite split is 38.622227s median and does not displace the earlier 35.758832s-mean/35.044332s-median split. The new fixed R1-first plan is the faster no-split plan at 30.546796s median.

The old `5cycle+2edges_shared` three-local implementation uses the historical shared physical Arc producer. The later implementation keeping R1…R7 logically distinct measured 19.92s median with exact-producer sharing; its tree and producer policy are discussed in the `5cycle+2edges_shared` section. These two implementations are not assigned the same measurement.

## Full TopCats chorded plans

Scope: full TopCats, 28,511,807 directed edges, DuckDB1.3.0,32threads,220GB,no spill, no CPU binding or NUMA changes. These are cross-campaign observed winners, not a controlled ranking under one sharing/build policy. All complete three-run samples, exact directed edges, SEMI operators, materialized producer boundaries and source paths are retained. Single profiling diagnostics remain separate.

Input database: [topcats.duckdb](/data/wcoj_by_sql/datasets/topcats/topcats.duckdb) (83,374,080 bytes; saved mtime_ns1791805716677527395). Original native/shared producers and newer independent-occurrence policies use this same full graph.

`E(x,y)` means the directed physical edge set. The numbered Ri mapping is given separately for each query. In old native plans, canonical triangles/diamonds may be reused with positional variable renaming because all Ri alias E; that policy differs from later sharing based on distinct logical-R provenance. Producer references show the actual argument mapping. Every local split below has both complementary branches; nested producer splits merge before their caller.

| Query | Original native (mean3 / RSS max) | Best confirmed no-split (mean3 / RSS max) | Best confirmed split (mean3 / RSS max) |
|---|---|---|---|
| 5cycle+1edge | b2: 521.194143s / 52.979378GiB | integrated_dp: 70.275469s / 133.743515GiB | inner_two_case: 38.263555s / 34.558586GiB |
| 5cycle+2edges_disjoint | base: 78.659828s / 155.334484GiB | binary: 61.393444s / 134.117294GiB | base__single_000: 65.982719s / 138.440144GiB |
| 5cycle+3edges | b6: 42.198317s / 12.880222GiB | unsplit_r1_first: 30.571737s / 13.464157GiB | b6__single_000: 35.758832s / 13.921730GiB |
| 5cycle+4edges | b5: 31.867075s / 73.440624GiB | b5__no_split: 31.249295s / 67.499439GiB | b5__single_000: 25.350616s / 68.512447GiB |

“No split” can contain SEMI JOIN. It does not mean semijoin-free pure binary, and it does not mean no sharing. `5cycle+1edge`’s 70.275469s winner contains an additional R6 constraint; its88.450232s pure-binary control is shown separately. `5cycle+2edges_disjoint`’s 40.940180s swapped-root diagnostic is faster but is n=1 with profiling, so it is listed separately rather than replacing the confirmed61.393444s no-split result.

### 5cycle+1edge

```datalog
q(a,b,c,d,e) :- R1(a,b), R2(b,c), R3(c,d), R4(d,e), R5(e,a), R6(a,c).
```

#### Original fastest supplied native plan

Mean **521.194143s**; median **505.765424s**; n=3; max process peak RSS **52.979378GiB**.

Raw seconds: `501.969845, 555.847160, 505.765424`. Counts: `9985967236, 9985967236, 9985967236`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_1/b2.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_1/b2.sql).

```text
           COUNT
             |
     ____JOIN(a,c)_______________________________________
    /                                                    \
P1(a,b,c)                                  __________SEMI(a,c)___
                                          /                      \
                             __________JOIN(e)___             P2(a,c)
                            /                    \
                      ___JOIN(d)___           R5(e,a)
                     /             \
                  R3(c,d)       R4(d,e)
```

P1 = R1__R2__R6_join(a,b,c) **MATERIALIZED**.

```text
                      P1 [M]
                         |
           __________SEMI(a,c)___
          /                      \
    ___JOIN(b)___             R6(a,c)
   /             \
R1(a,b)       R2(b,c)
```

P2 = R6f(a,c) **NOT MATERIALIZED**.

```text
       P2 [NM]
          |
DISTINCT PROJECT(a,c)
          |
      P1(a,_,c)
```

`_` denotes an existential witness. In particular, R6f(a,c) = DISTINCT PROJECT(a,c)[P1(a,b,c)]; its b witness is removed at this set-projection boundary.

This is the original supplied b2, including its projected triangle semijoin from the earliest generated version. The triangle P1 is shared/materialized; it is not a semijoin-free or independently recomputed pure tree.

#### Best confirmed no-split plan

Mean **70.275469s**; median **70.218707s**; n=3; max process peak RSS **133.743515GiB**.

Raw seconds: `72.487896, 70.218707, 68.119804`. Counts: `9985967236, 9985967236, 9985967236`.

Result source: [/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/summary.json](/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/sql/integrated_dp.sql](/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/sql/integrated_dp.sql).

```text
                                                     COUNT
                                                       |
                          _________________________JOIN(a,c)_________________________
                         /                                                           \
           __________JOIN(c,e)__________                               __________SEMI(b,c)___
          /                             \                             /                      \
    ___JOIN(a)___                 ___JOIN(d)___                 ___JOIN(a)___             R2(b,c)
   /             \               /             \               /             \
R6(a,c)       R5(e,a)         R3(c,d)       R4(d,e)         R1(a,b)       R6(a,c)
```

Execution policy: `{"affinity": "inherited; no CPU binding or NUMA operations", "duckdb": "1.3.0", "memory_limit": "220GB", "sharing": false, "spill": false, "threads": 32}`.

This plan uses independent occurrences with all CTEs NOT MATERIALIZED. The final build/probe directions were fixed using saved actual subtree cardinalities; it is a profile-informed physical correction, not an automatic LP direction decision. The root builds the filtered R1/R6/R2 triangle and probes the diamond. The R6 condition appears independently in both halves.

##### Pure-binary no-extra-semijoin control

Mean **88.450232s**; median **88.257099s**; n=3; max process peak RSS **155.025661GiB**.

Raw seconds: `89.604226, 88.257099, 87.489370`. Counts: `9985967236, 9985967236, 9985967236`.

Result source: [/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/summary.json](/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/sql/binary_dp.sql](/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/sql/binary_dp.sql).

```text
                       COUNT
                         |
           __________JOIN(a,c)_________________________
          /                                            \
    ___JOIN(b)___                        __________JOIN(c,e)__________
   /             \                      /                             \
R1(a,b)       R2(b,c)             ___JOIN(a)___                 ___JOIN(d)___
                                 /             \               /             \
                              R6(a,c)       R5(e,a)         R3(c,d)       R4(d,e)
```

#### Automatically selected LPBound plan (original-input norms only)

This plan was selected by the integrated LPBound DP using original-input norms only. Both the logical tree and ordinary-JOIN build directions come from those bounds; explicit SEMI retains its left payload/right support. No profile rows, widths, timing, or EXPLAIN numbers entered selection. This is the automatic no-split comparator; the hand-written two-case rewrite is recorded in the following section.

```text
                         JOIN(a,c)
                  /                       \
            JOIN(c,e)                  SEMI(b,c)
          /           \                /       \
      JOIN(d)       JOIN(a)        JOIN(a)    R2(b,c)
      /    \        /    \          /    \
 R3(c,d) R4(d,e) R6(a,c) R5(e,a) R1(a,b) R6(a,c)
```

Left/right positions preserve the executed SQL. The diamond probes `R3 JOIN R4` and builds `R6 JOIN R5`. The root builds `(R1 JOIN R6) SEMI R2`. This is the LP orientation, distinct from the ~70s profile-corrected orientation that builds `R3 JOIN R4` inside the diamond.

| Implementation | Three-run mean s | Median s | Median RSS GiB | Maximum RSS GiB |
|---|---:|---:|---:|---:|
| lp_only_independent | 83.458736 | 84.363615 | 143.705967 | 143.844658 |
| lp_only_exact_source_sharing | 92.257865 | 90.599599 | 155.850349 | 155.863205 |

The older no-sharing SQL has seven independent syntactic input DISTINCT occurrences, all NOT MATERIALIZED. The later implementation preserves the identical selected AST but uses six distinct logical source sets, MATERIALIZED, reusing the exact R6 source. These are separate historical campaigns, not a fresh paired runtime comparison. Both use DuckDB 1.3.0, 32 threads, 220GB, no spill, inherited affinity and no CPU binding/NUMA operations; both disable join_order and build_side_probe_side. All six completed run counts are 9,985,967,236.

The saved full-output cardinality upper bound is `1082020676198223.8`; the fixed abstract work score is `1084243842704234.8`. The work score is not seconds or a runtime guarantee. The archived backend records guarded canonical-state LpBound upper bounds, solver-source hashes, and maximum dual residual repair `8.179562750463855e-12`. The existing independent audit records 245 passed checks, including fresh LP replay and LP-only direction checks. This inventory did not rerun LP or generate a new standalone dual certificate.

The diamond input upper bounds are 16,380,190,269.923903 (R3/R4) and 16,380,190,269.858717 (R6/R5). Their ~0.065 difference is a near tie; the LP-only rule uses the smaller bound and does not know the profile-projected payload width.

The separate LP pure-binary control in the older campaign OOMed on its first attempt. Its 68.5135s failure latency is not a completed runtime. The successful LP semijoin-enabled plan above is therefore the appropriate existing independently LP-selected comparator.

Artifacts:

* [selected](/data/wcoj_by_sql/experiments/lpbound_c1_lp_only_20261129/selected.json)
* [audit](/data/wcoj_by_sql/experiments/lpbound_c1_lp_only_20261129/final_audit.json)
* [provenance](/data/wcoj_by_sql/experiments/lpbound_c1_lp_only_20261129/final_provenance.json)
* [statistics](/data/wcoj_by_sql/experiments/lpbound_c1_lp_only_20261129/statistics.json)
* [setup](/data/wcoj_by_sql/experiments/lpbound_c1_lp_only_20261129/setup.py)
* [latest_baseline_generation_provenance](/data/wcoj_by_sql/experiments/topcats_other_subtrees_20261130_0548/queries/5cycle_1/baseline_generation/provenance.json)
* [latest_baseline_generation_status](/data/wcoj_by_sql/experiments/topcats_other_subtrees_20261130_0548/queries/5cycle_1/baseline_generation/status.json)

* [Archived LP-only SQL](/data/wcoj_by_sql/experiments/lpbound_c1_lp_only_20261129/sql/integrated_dp.sql)
* [Latest same-AST shared SQL](/data/wcoj_by_sql/experiments/topcats_other_subtrees_20261130_0548/queries/5cycle_1/sql/baseline.sql)

Read-only inventory verification: all recorded checks passed; zero SQL queries, zero LP calls, zero tests; existing source/data/experiment files unchanged.

#### New best confirmed split: two cases on the newer no-split tree

This replaces the earlier 155.48s split winner, which rewrote the old b2 tree. It applies the known inner-four-cycle split to the newer ~70s no-split tree while preserving the root triangle and final JOIN(a,c). These are hand-written fixed rewrites, not plans automatically selected by LPBound.

| Fresh paired confirmation | Mean s | Median s | Median peak RSS GiB | Raw seconds |
|---|---:|---:|---:|---|
| Exact old ~70s SQL | 73.531927 | 72.773016 | 133.734558 | 72.773016, 72.308360, 75.514404 |
| Same six-source layout, no split | 73.648157 | 72.626637 | 135.618374 | 72.146117, 72.626637, 76.171718 |
| Two-case inner four-cycle | 38.263555 | 39.416735 | 34.556782 | 34.894839, 39.416735, 40.479092 |

Each row contains three new successful runs. Full TopCats, DuckDB 1.3.0, 32 threads, 220GB, no spill, no CPU binding/NUMA changes. All COUNTs are 9,985,967,236. Four-case screening (48.513415s) is retained as a single observation; the chosen two-case plan alone received confirmation. Screening/profile runs are excluded from the table.

The outer root remains:

```text
          _________JOIN(a,c)_______________
         /                                 \
L = UNION ALL cases               _____SEMI(b,c)_
                                 /               \
                              JOIN(a)_          R2
                             /        \
                            R1       R6
```

`U(a,b,c)=(R1 JOIN_a R6) SEMI_bc R2`. The inner four-cycle is `L(a,c,d,e)=R6 JOIN R5 JOIN R3 JOIN R4`. Route the complete R4(d,e) tuple by:

```text
R4_3: deg_R3(cd|d) <  deg_R5(ea|e)
R4_5: deg_R3(cd|d) >= deg_R5(ea|e)   // includes ties
```

Case 1: `(R6 JOIN_a R5) JOIN_ce (R4_3 JOIN_d R3)`.

```text
      _____JOIN(c,e)_______
     /                     \
  JOIN(a)_             _JOIN(d)_
 /        \           /         \
R6       R5         R4_3       R3
```

Case 2: `(R6 JOIN_c R3) JOIN_ad (R4_5 JOIN_e R5)`.

```text
      _____JOIN(a,d)_______
     /                     \
  JOIN(c)_             _JOIN(e)_
 /        \           /         \
R6       R3         R4_5       R5
```

Each case produces the same complete L(a,c,d,e) schema and all four inner constraints. The retained R4(d,e) key makes their guards contradictory, so `L=L1 UNION ALL L2` is disjoint. Only then is U joined. The six original logical source producers are separately materialized; R6 reuses its exact source, and degree_r3/degree_r5/r4_route are MATERIALIZED. The two complete L outputs, their union, and U are NOT MATERIALIZED. Source sharing and routing overhead are timed; the matching no-split layout is reported explicitly.

Missing degrees are zero. Input DISTINCTs preserve set semantics even with duplicate source rows. The small-fixture preflight compared complete tuples and multiplicities on 172 independent-relation fixtures, including ties, empty supports and self-loops.

[Full campaign report](/data/wcoj_by_sql/experiments/topcats_c1_inner_cycle_split_20261130_203948/analysis.md) · [two-case SQL](/data/wcoj_by_sql/experiments/topcats_c1_inner_cycle_split_20261130_203948/sql/inner_two_case.sql) · [raw summary](/data/wcoj_by_sql/experiments/topcats_c1_inner_cycle_split_20261130_203948/summary.json) · [fixture and provenance audit](/data/wcoj_by_sql/experiments/topcats_c1_inner_cycle_split_20261130_203948/summary_audit.json).

The separate profile confirms a single root U build of 81,440,577 rows. The two inner branch builds contain 282,336,094 and 246,176,670 rows, totaling 528,512,764, versus the old diamond's 2,662,974,839-row build. Their complete L outputs are 436,015,989 and 607,429,157 rows; the disjoint sum remains 1,043,445,146. The split reduces build rows by 80.15%, while each branch still scans a full probe path. These are actual profile cardinalities, not LP bounds or an isolated attribution of the elapsed-time improvement.

#### Previous split on the original b2 tree

Mean **155.481805s**; median **153.161455s**; n=3; max process peak RSS **147.358349GiB**.

Raw seconds: `153.161455, 151.398636, 161.885322`. Counts: `9985967236, 9985967236, 9985967236`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_1/b2__greedy_all.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_1/b2__greedy_all.sql).

```text
           COUNT
             |
     ____JOIN(a,c)______________________________________________________________
    /                                                                           \
P1(a,b,c)                                                 ___________UNION ALL [root:right]_______________________________________
                                                         /                                                                        \
                                           __________SEMI(a,c)___                                                   __________SEMI(a,e)___
                                          /                      \                                                 /                      \
                             __________JOIN(e)___             P2(a,c)                                 __________JOIN(c)___             R5(e,a)
                            /                    \                                                   /                    \
                      FILTER first            R5(e,a)                                          FILTER second           P2(a,c)
                            |                                                                        |
                      ___JOIN(d)___                                                            ___JOIN(d)___
                     /             \                                                          /             \
                  R3(c,d)       R4(d,e)                                                    R3(c,d)       R4(d,e)
```

P1 = R1__R2__R6_join(a,b,c) **MATERIALIZED**.

```text
                                                       P1 [M]
                                                          |
                               ___________UNION ALL [R1__R2__R6_join:root]_______________________________
                              /                                                                          \
                __________SEMI(a,c)___                                                     __________SEMI(b,c)___
               /                      \                                                   /                      \
       _____JOIN(b)___             R6(a,c)                                       ______JOIN(a)___             R2(b,c)
      /               \                                                         /                \
FILTER first       R2(b,c)                                                FILTER second       R6(a,c)
      |                                                                         |
   R1(a,b)                                                                   R1(a,b)
```

P2 = R6f(a,c) **MATERIALIZED**.

```text
       P2 [M]
          |
DISTINCT PROJECT(a,c)
          |
      P1(a,_,c)
```

`_` denotes an existential witness. In particular, R6f(a,c) = DISTINCT PROJECT(a,c)[P1(a,b,c)]; its b witness is removed at this set-projection boundary.

Split predicates (exact conditional extension degrees, not optimizer estimates):

- Window `R1__R2__R6_join:root`: keep every pivot variable `a,b`; first branch when `deg_{R2(b,c)}(all vars | b) <= deg_{R6(a,c)}(all vars | a)`; second branch uses the strict complementary comparison.
- Window `root:right`: keep every pivot variable `c,d,e`; first branch when `deg_{R5(e,a)}(all vars | e) <= deg_{R6f(a,c)}(all vars | c)`; second branch uses the strict complementary comparison.

Missing keys have degree0 and ties choose the first branch. Both ordered joins/closures are drawn above. Case-dependent intermediates are distinct until their complete local equal-schema union; named complete producers can then be reused.

Actual materialized CTEs from the saved compilation metadata: `p000_source`, `p004_degree_first`, `p005_degree_second`, `p006_route`, `p014_native_R1__R2__R6_join`, `p021_native_R6f`, `p023_degree_first`, `p024_degree_second`, `p025_route`.

There are two local windows: the canonical triangle producer P1 and the outer four-cycle/path window. P1 is materialized, and its DISTINCT(a,c) projection P2 is also materialized after splitting because degree setup/branches reuse it. The second split compares the R5 extension degree at e against the projection P2 extension degree at c; it does not substitute the base R6 degree.

### 5cycle+2edges_disjoint

```datalog
q(a,b,c,d,e) :- R1(a,b), R2(b,c), R3(c,d), R4(d,e), R5(e,a), R6(a,c), R7(b,d).
```

#### Original fastest supplied native plan

Mean **78.659828s**; median **78.420110s**; n=3; max process peak RSS **155.334484GiB**.

Raw seconds: `78.420110, 76.967634, 80.591739`. Counts: `2938929781, 2938929781, 2938929781`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_2/base.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_2/base.sql).

```text
                                                                                     COUNT
                                                                                       |
                                          _________________________________________JOIN(a,d)__________
                                         /                                                            \
                          ___________JOIN(b,c)_________________________                         ___JOIN(e)___
                         /                                             \                       /             \
           __________SEMI(a,c)___                        __________SEMI(c,d)___             R4(d,e)       R5(e,a)
          /                      \                      /                      \
    ___JOIN(b)___             R6(a,c)             ___JOIN(b)___             R3(c,d)
   /             \                               /             \
R1(a,b)       R2(b,c)                         R7(b,d)       R2(b,c)
```

No b1–b3 completed the original TopCats screen (all OOM); b4/b5 exceeded screening budgets. The translated `base`, itself a binary decomposition with SEMI closures, was the fastest successful supplied baseline. Budget stops have no completed runtime.

#### Best confirmed no-split plan

Mean **61.393444s**; median **62.806018s**; n=3; max process peak RSS **134.117294GiB**.

Raw seconds: `62.806018, 63.645220, 57.729093`. Counts: `2938929781, 2938929781, 2938929781`.

Result source: [/data/wcoj_by_sql/experiments/lpbound_semijoin_no_sharing_20261129_000145/summary.json](/data/wcoj_by_sql/experiments/lpbound_semijoin_no_sharing_20261129_000145/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/lpbound_semijoin_no_sharing_20261129_000145/topcats/5cycle_2/binary.sql](/data/wcoj_by_sql/experiments/lpbound_semijoin_no_sharing_20261129_000145/topcats/5cycle_2/binary.sql).

```text
                                                                     COUNT
                                                                       |
                          _________________________________________JOIN(a,d)__________
                         /                                                            \
           __________JOIN(b,c)_________________________                         ___JOIN(e)___
          /                                            \                       /             \
    ___JOIN(a)___                        __________SEMI(c,d)___             R4(d,e)       R5(e,a)
   /             \                      /                      \
R1(a,b)       R6(a,c)             ___JOIN(b)___             R3(c,d)
                                 /             \
                              R2(b,c)       R7(b,d)
```

Execution policy: `{"duckdb": "1.3.0", "memory_limit": "220GB", "scale": 1, "sharing": false, "spill": false, "threads": 32}`.

##### Faster root-swap diagnostic, n=1 only

Mean **40.940180s**; median **40.940180s**; n=1; max process peak RSS **39.376057GiB**.

Raw seconds: `40.940180`. Counts: `2938929781`.

Result source: [/data/wcoj_by_sql/experiments/topcats_c2_c4_direction_20261130_192627/followup_c2_root_swap/summary.json](/data/wcoj_by_sql/experiments/topcats_c2_c4_direction_20261130_192627/followup_c2_root_swap/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/topcats_c2_c4_direction_20261130_192627/followup_c2_root_swap/sql/5cycle_2_root_swapped.sql](/data/wcoj_by_sql/experiments/topcats_c2_c4_direction_20261130_192627/followup_c2_root_swap/sql/5cycle_2_root_swapped.sql).

```text
                       COUNT
                         |
           __________JOIN(a,d)_________________________
          /                                            \
    ___JOIN(e)___                        __________JOIN(b,c)_________________________
   /             \                      /                                            \
R4(d,e)       R5(e,a)             ___JOIN(a)___                        __________SEMI(c,d)___
                                 /             \                      /                      \
                              R1(a,b)       R6(a,c)             ___JOIN(b)___             R3(c,d)
                                                               /             \
                                                            R2(b,c)       R7(b,d)
```

This instrumented run returned2,938,929,781, with40.940180s wall time and39.376057GiB RSS. Its matched original diagnostic was68.510465s/136.714989GiB under the later frozen baseline SQL. It swaps only the root FROM operands; the root actual build shrinks from2,662,974,839 to782,842,874 rows. This is not pooled with the earlier three-run independent-input LP comparison. [Direction profile report](/data/wcoj_by_sql/experiments/topcats_c2_c4_direction_20261130_192627/analysis.md).

#### Best confirmed split plan: all local branches

Mean **65.982719s**; median **66.281294s**; n=3; max process peak RSS **138.440144GiB**.

Raw seconds: `67.074352, 66.281294, 64.592512`. Counts: `2938929781, 2938929781, 2938929781`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_2/base__single_000.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_2/base__single_000.sql).

```text
                                                                                                                                                               COUNT
                                                                                                                                                                 |
                                                                                                                    _________________________________________JOIN(a,d)__________
                                                                                                                   /                                                            \
                                                        _______________________________________________________JOIN(b,c)_________________________                         ___JOIN(e)___
                                                       /                                                                                         \                       /             \
                               ___________UNION ALL [root:left.left]_______________________________                                __________SEMI(c,d)___             R4(d,e)       R5(e,a)
                              /                                                                    \                              /                      \
                __________SEMI(a,c)___                                               __________SEMI(b,c)___                 ___JOIN(b)___             R3(c,d)
               /                      \                                             /                      \               /             \
       _____JOIN(b)___             R6(a,c)                                 ______JOIN(a)___             R2(b,c)         R7(b,d)       R2(b,c)
      /               \                                                   /                \
FILTER first       R2(b,c)                                          FILTER second       R6(a,c)
      |                                                                   |
   R1(a,b)                                                             R1(a,b)
```

Split predicates (exact conditional extension degrees, not optimizer estimates):

- Window `root:left.left`: keep every pivot variable `a,b`; first branch when `deg_{R2(b,c)}(all vars | b) <= deg_{R6(a,c)}(all vars | a)`; second branch uses the strict complementary comparison.

Missing keys have degree0 and ties choose the first branch. Both ordered joins/closures are drawn above. Case-dependent intermediates are distinct until their complete local equal-schema union; named complete producers can then be reused.

Actual materialized CTEs from the saved compilation metadata: `p000_source`, `p004_degree_first`, `p005_degree_second`, `p006_route`.

### 5cycle+3edges

```datalog
q(a,b,c,d,e) :- R1(a,b), R2(b,c), R3(c,d), R4(d,e), R5(e,a), R6(a,c), R7(b,d), R8(c,e).
```

#### Original fastest supplied native plan

Mean **42.198317s**; median **42.917063s**; n=3; max process peak RSS **12.880222GiB**.

Raw seconds: `40.578623, 43.099266, 42.917063`. Counts: `1105701864, 1105701864, 1105701864`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_4/b6.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_4/b6.sql).

```text
                                               COUNT
                                                 |
                                _____________SEMI(a,e)___
                               /                         \
              _____________JOIN(c,d)____              R5(e,a)
             /                          \
     ____JOIN(b,c)____              P1(c,d,e)
    /                 \
P1(a,b,c)         P1(b,c,d)
```

P1 = R1__R2__R6_join(a,b,c) **MATERIALIZED**.

```text
                      P1 [M]
                         |
           __________SEMI(a,c)___
          /                      \
    ___JOIN(b)___             R6(a,c)
   /             \
R1(a,b)       R2(b,c)
```

Among all supplied b* candidates, b6 won; within b1–b3 only b3 completed,49.724134s in one screen. Native b6 builds the canonical triangle once and reuses it at(a,b,c),(b,c,d),(c,d,e).

#### Best confirmed no-split plan

Mean **30.571737s**; median **30.546796s**; n=3; max process peak RSS **13.464157GiB**.

Raw seconds: `30.890266, 30.278148, 30.546796`. Counts: `1105701864, 1105701864, 1105701864`.

Result source: [/data/wcoj_by_sql/experiments/topcats_c4_composite_split_20261130_195229/summary.json](/data/wcoj_by_sql/experiments/topcats_c4_composite_split_20261130_195229/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/topcats_c4_composite_split_20261130_195229/sql/unsplit_r1_first.sql](/data/wcoj_by_sql/experiments/topcats_c4_composite_split_20261130_195229/sql/unsplit_r1_first.sql).

```text
                                          COUNT
                                            |
                        ________________SEMI(d,e)___
                       /                            \
         __________JOIN(b,c)______               R4(d,e)
        /                         \
   __JOIN(a)___                 B [M]
  /            \
T [M]       R1(a,b)
```

T = `t_closed` **MATERIALIZED**.

```text
                     T(a,c,e)
                         |
           __________SEMI(c,e)___
          /                      \
    ___JOIN(a)___             R8(c,e)
   /             \
R6(a,c)       R5(e,a)
```

B = `b_closed` **MATERIALIZED**.

```text
                   B(b,c,d) [M]
                         |
           __________SEMI(c,d)___
          /                      \
    ___JOIN(b)___             R3(c,d)
   /             \
R2(b,c)       R7(b,d)
```

Execution policy: `{"duckdb": "1.3.0", "memory_limit": "220GB", "scale": 1, "sharing": "exact B and T/route producer boundaries", "spill": false, "threads": 32}`.

Here T=(R6 JOIN R5) SEMI R8 and B=(R2 JOIN R7) SEMI R3. Both complete tuple producers are materialized once; all eight original inputs remain independent. The complete plan is `((T JOIN_a R1) JOIN_bc B) SEMI_de R4`, not the later LP-selected root tree that expands B through R4 first.

#### Best confirmed split plan: all local branches

Mean **35.758832s**; median **35.044332s**; n=3; max process peak RSS **13.921730GiB**.

Raw seconds: `35.044332, 34.880203, 37.351962`. Counts: `1105701864, 1105701864, 1105701864`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_4/b6__single_000.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_4/b6__single_000.sql).

```text
                                               COUNT
                                                 |
                                _____________SEMI(a,e)___
                               /                         \
              _____________JOIN(c,d)____              R5(e,a)
             /                          \
     ____JOIN(b,c)____              P1(c,d,e)
    /                 \
P1(a,b,c)         P1(b,c,d)
```

P1 = R1__R2__R6_join(a,b,c) **MATERIALIZED**.

```text
                                                       P1 [M]
                                                          |
                               ___________UNION ALL [R1__R2__R6_join:root]_______________________________
                              /                                                                          \
                __________SEMI(a,c)___                                                     __________SEMI(b,c)___
               /                      \                                                   /                      \
       _____JOIN(b)___             R6(a,c)                                       ______JOIN(a)___             R2(b,c)
      /               \                                                         /                \
FILTER first       R2(b,c)                                                FILTER second       R6(a,c)
      |                                                                         |
   R1(a,b)                                                                   R1(a,b)
```

Split predicates (exact conditional extension degrees, not optimizer estimates):

- Window `R1__R2__R6_join:root`: keep every pivot variable `a,b`; first branch when `deg_{R2(b,c)}(all vars | b) <= deg_{R6(a,c)}(all vars | a)`; second branch uses the strict complementary comparison.

Missing keys have degree0 and ties choose the first branch. Both ordered joins/closures are drawn above. Case-dependent intermediates are distinct until their complete local equal-schema union; named complete producers can then be reused.

Actual materialized CTEs from the saved compilation metadata: `p000_source`, `p004_degree_first`, `p005_degree_second`, `p006_route`, `p014_native_R1__R2__R6_join`.

Only the canonical triangle producer is split. Its complete union is materialized before renamed uses; each use is not independently split again. This old physical-self-join reuse is legitimate for E but is not interchangeable with merging different logical-R computations by schema alone.

##### Later composite-pivot split: runner-up

T(a,c,e) is split by `deg_R1(ab|a) <= deg_R4(de|e)`. First case: `((T1 JOIN_a R1) JOIN_bc B) SEMI_de R4`. Complementary case: `((T4 JOIN_e R4) JOIN_cd B) SEMI_ab R1`. T_route and B are materialized once, while the branch-specific results and B hash builds remain separate.

Mean 37.005660s; median 38.622227s; peak RSS max 22.640270GiB. This loses to the earlier b6 local-triangle split35.758832s mean/35.044332s median, and to its own fixed R1-first control30.546796s median. It remains a hand-written experiment rather than automatic optimizer success. [Complete composite report](/data/wcoj_by_sql/experiments/topcats_c4_composite_split_20261130_195229/analysis.md).

### 5cycle+4edges

```datalog
q(a,b,c,d,e) :- R1(a,b), R2(b,c), R3(c,d), R4(d,e), R5(e,a), R6(a,c), R7(b,d), R8(c,e), R9(d,a).
```

#### Original fastest supplied native plan

Mean **31.867075s**; median **32.287861s**; n=3; max process peak RSS **73.440624GiB**.

Raw seconds: `32.941984, 30.371380, 32.287861`. Counts: `598380926, 598380926, 598380926`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_5/b5.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_5/b5.sql).

```text
              COUNT
                |
      _____JOIN(a,c,d)_____
     /                     \
P2(a,b,c,d)           P2(c,d,e,a)
```

P1 = R1__R2__R6_join(a,b,c) **MATERIALIZED**.

```text
                      P1 [M]
                         |
           __________SEMI(a,c)___
          /                      \
    ___JOIN(b)___             R6(a,c)
   /             \
R1(a,b)       R2(b,c)
```

P2 = R1__R2__R3__R6__R7_join(a,b,c,d) **MATERIALIZED**.

```text
          P2 [M]
             |
     ____JOIN(b,c)____
    /                 \
P1(a,b,c)         P1(b,c,d)
```

Among all supplied b* candidates, b5 won. It shares a canonical triangle P1 and diamond P2, rather than independently recomputing each renamed call.

#### Best confirmed no-split plan

Mean **31.249295s**; median **30.903906s**; n=3; max process peak RSS **67.499439GiB**.

Raw seconds: `32.043286, 30.800692, 30.903906`. Counts: `598380926, 598380926, 598380926`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_5/b5__no_split.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_5/b5__no_split.sql).

```text
              COUNT
                |
      _____JOIN(a,c,d)_____
     /                     \
P2(a,b,c,d)           P2(c,d,e,a)
```

P1 = R1__R2__R6_join(a,b,c) **MATERIALIZED**.

```text
                      P1 [M]
                         |
           __________SEMI(a,c)___
          /                      \
    ___JOIN(b)___             R6(a,c)
   /             \
R1(a,b)       R2(b,c)
```

P2 = R1__R2__R3__R6__R7_join(a,b,c,d) **MATERIALIZED**.

```text
          P2 [M]
             |
     ____JOIN(b,c)____
    /                 \
P1(a,b,c)         P1(b,c,d)
```

Execution policy: `{"build_policy": "fixed ordered WITH; join_order and build_side_probe_side disabled", "duckdb": "1.3.0", "input_rows": 28511807, "memory_limit": "220GB", "scale": 1, "sharing": "shared physical Arc and exact native producers", "spill": false, "threads": 32}`.

#### Best confirmed split plan: all local branches

Mean **25.350616s**; median **25.620424s**; n=3; max process peak RSS **68.512447GiB**.

Raw seconds: `24.010012, 25.620424, 26.421411`. Counts: `598380926, 598380926, 598380926`.

Result source: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json). Exact timed SQL: [/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_5/b5__single_000.sql](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/sql/5cycle_5/b5__single_000.sql).

```text
              COUNT
                |
      _____JOIN(a,c,d)_____
     /                     \
P2(a,b,c,d)           P2(c,d,e,a)
```

P1 = R1__R2__R6_join(a,b,c) **MATERIALIZED**.

```text
                                                       P1 [M]
                                                          |
                               ___________UNION ALL [R1__R2__R6_join:root]_______________________________
                              /                                                                          \
                __________SEMI(a,c)___                                                     __________SEMI(b,c)___
               /                      \                                                   /                      \
       _____JOIN(b)___             R6(a,c)                                       ______JOIN(a)___             R2(b,c)
      /               \                                                         /                \
FILTER first       R2(b,c)                                                FILTER second       R6(a,c)
      |                                                                         |
   R1(a,b)                                                                   R1(a,b)
```

P2 = R1__R2__R3__R6__R7_join(a,b,c,d) **MATERIALIZED**.

```text
          P2 [M]
             |
     ____JOIN(b,c)____
    /                 \
P1(a,b,c)         P1(b,c,d)
```

Split predicates (exact conditional extension degrees, not optimizer estimates):

- Window `R1__R2__R6_join:root`: keep every pivot variable `a,b`; first branch when `deg_{R2(b,c)}(all vars | b) <= deg_{R6(a,c)}(all vars | a)`; second branch uses the strict complementary comparison.

Missing keys have degree0 and ties choose the first branch. Both ordered joins/closures are drawn above. Case-dependent intermediates are distinct until their complete local equal-schema union; named complete producers can then be reused.

Actual materialized CTEs from the saved compilation metadata: `p000_source`, `p004_degree_first`, `p005_degree_second`, `p006_route`, `p014_native_R1__R2__R6_join`, `p018_native_R1__R2__R3__R6__R7_join`.

Only the canonical triangle producer is split. Its complete union is materialized before renamed uses; each use is not independently split again. This old physical-self-join reuse is legitimate for E but is not interchangeable with merging different logical-R computations by schema alone.

### Evidence and interpretation limits

- Original native and earlier pipeline confirmations: [summary.json](/data/wcoj_by_sql/experiments/chorded_fivecycles_pipeline_split_20261128_050450/summary.json), saved SQL/documents/metadata under the same folder.
- `5cycle+1edge` fixed smaller-build campaign: [summary.json](/data/wcoj_by_sql/experiments/lpbound_c1_fixed_small_build_20261129/summary.json); directions explicitly use earlier profile facts.
- Independent-input LP comparisons: [summary.json](/data/wcoj_by_sql/experiments/lpbound_semijoin_no_sharing_20261129_000145/summary.json).
- Latest automatic subtree experiments: [analysis.md](/data/wcoj_by_sql/experiments/topcats_other_subtrees_20261130_0548/analysis.md). Slower later results do not replace older faster winners.
- Exact original measurements and plan sources are linked next to each winner; the historical native producer library follows below.
- Cross-campaign sharing policies differ; do not form an unqualified same-run speedup from this historical winner table. No SQL, LP, benchmark, or tests were executed to produce this inventory.

## 5cycle+2edges_shared: three triangles

```datalog
Q(a,b,c,d,e) :- R1(a,b), R2(b,c), R3(c,d), R4(d,e), R5(e,a), R6(a,c), R7(c,e).
```

### Full TopCats: original binary, later no-split winner, and split winner

| Plan | Recorded seconds | Statistic | Peak RSS GiB |
|---|---:|---|---:|
| Original translated `base` | 32.836516 | mean, 3 fresh interleaved runs | 10.216 |
| Later LP semijoin-enabled, no split | 27.4526 | median, 3 runs | 12.990 |
| **Three local splits, original outer tree** | **18.723647** | **mean, 3 runs** | **19.484** |
| Cross-parent R7 two-case | 27.492395 | mean, 3 runs; same campaign as 32.836516/18.723647 | 21.241 |

The original base and three-local-split numbers above are from one common confirmation campaign. The LP no-split winner is from a later campaign. They are recorded plan winners, not a new paired comparison. DuckDB 1.3.0, 32 threads, 220GB, full 28,511,807-edge TopCats; every completed run returns 3,504,467,937.

Original translated `base` (no split; ordinary triangle-closing semijoins):

```text
                                          _________________________________________JOIN(c,e)_________________________
                                         /                                                                           \
                          ___________JOIN(a,c)_________________________                                __________SEMI(c,e)___
                         /                                             \                              /                      \
           __________SEMI(a,c)___                        __________SEMI(a,e)___                 ___JOIN(d)___             R7(c,e)
          /                      \                      /                      \               /             \
    ___JOIN(b)___             R6(a,c)             ___JOIN(c)___             R5(e,a)         R3(c,d)       R4(d,e)
   /             \                               /             \
R1(a,b)       R2(b,c)                         R6(a,c)       R7(c,e)
```

Later fastest confirmed no-split tree. Both appearances of R6 refer to the same logical input producer; the consumers have separate hash indexes:

```text
                          _________________________________________JOIN(a,c)_________________________
                         /                                                                           \
           __________JOIN(c,e)_________________________                                __________SEMI(b,c)___
          /                                            \                              /                      \
    ___JOIN(a)___                        __________SEMI(d,e)___                 ___JOIN(a)___             R2(b,c)
   /             \                      /                      \               /             \
R6(a,c)       R5(e,a)             ___JOIN(c)___             R4(d,e)         R1(a,b)       R6(a,c)
                                 /             \
                              R3(c,d)       R7(c,e)
```

The LP pure-binary control, without the repeated R6 semijoin constraint, completed one screen at 64.8935s (136.140 GiB RSS). This is separate from the 27.4526s semijoin-enabled winner:

```text
                          _________________________________________JOIN(a,c)__________
                         /                                                            \
           __________JOIN(c,e)_________________________                         ___JOIN(b)___
          /                                            \                       /             \
    ___JOIN(a)___                        __________SEMI(d,e)___             R1(a,b)       R2(b,c)
   /             \                      /                      \
R6(a,c)       R5(e,a)             ___JOIN(c)___             R4(d,e)
                                 /             \
                              R3(c,d)       R7(c,e)
```

Best confirmed split: keep the original outer tree, and replace all three triangle producers:

```text
              _____________JOIN(c,e)____
             /                          \
     ____JOIN(a,c)____              CDE_split
    /                 \
ABC_split         ACE_split
```

Every F/S pair is complementary. Missing degrees are zero; ties go to F. Each pair merges only after producing its complete triangle payload.

| Producer | Pivot | F predicate | S predicate |
|---|---|---|---|
| ABC_split | R1(a,b) | deg_R2(bc given b) <= deg_R6(ac given a) | > |
| ACE_split | R6(a,c) | deg_R7(ce given c) <= deg_R5(ea given a) | > |
| CDE_split | R3(c,d) | deg_R4(de given d) <= deg_R7(ce given c) | > |

ABC_split:

```text
                       ___________UNION ALL______________________
                      /                                          \
        __________SEMI(a,c)___                     __________SEMI(b,c)___
       /                      \                   /                      \
   _JOIN(b)___             R6(a,c)            _JOIN(a)___             R2(b,c)
  /           \                              /           \
R1_F       R2(b,c)                         R1_S       R6(a,c)
```

ACE_split:

```text
                       ___________UNION ALL______________________
                      /                                          \
        __________SEMI(a,e)___                     __________SEMI(c,e)___
       /                      \                   /                      \
   _JOIN(c)___             R5(e,a)            _JOIN(a)___             R7(c,e)
  /           \                              /           \
R6_F       R7(c,e)                         R6_S       R5(e,a)
```

CDE_split:

```text
                       ___________UNION ALL______________________
                      /                                          \
        __________SEMI(c,e)___                     __________SEMI(d,e)___
       /                      \                   /                      \
   _JOIN(d)___             R7(c,e)            _JOIN(c)___             R4(d,e)
  /           \                              /           \
R3_F       R4(d,e)                         R3_S       R7(c,e)
```

The historical fast three-local SQL materializes its Arc source, degree producers, and each tagged pivot route. Complete triangles and the final result stream through NOT MATERIALIZED expressions. This historical SQL reads one physical edge producer; the later distinct-R1…R7 sharing retest is a separate measurement (19.92s median with sharing, 22.47s without). The 18.72s record must not be relabeled as that later distinct-source implementation.

Sources: [paired original/split results](/data/wcoj_by_sql/experiments/fivecycle3_topcats_binary_outer_split_20261127_211921/findings.md); [three-local SQL](/data/wcoj_by_sql/experiments/fivecycle3_topcats_binary_outer_split_20261127_211921/sql/three_local_splits.sql); [LP no-split tree and records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/topcats.md); [distinct-input sharing retest](/data/wcoj_by_sql/experiments/pipeline_sharing_topcats_20261129_073625/report.md).

### Amazon and sampled BerkStan: the materialized P/B/D plan

This is a different successful binary plan on smaller inputs. Its full-TopCats attempt OOMed; its subsecond sample times do not apply to full BerkStan or TopCats.

```datalog
P(a,c,e) :- R5(e,a), R7(c,e).
B(a,b,c) :- R2(b,c), R1(a,b), R6(a,c).
D(c,d,e) :- R3(c,d), R4(d,e).
```

```text
          _________JOIN(c,e)__
         /                    \
   __JOIN(a,c)__            D [M]
  /             \
P [M]         B [M]
```

P, B and D preserve their exact producers:

```text
          P
          |
    ___JOIN(e)___
   /             \
R5(e,a)       R7(c,e)
```


```text
                         B
                         |
           __________JOIN(a,c)___
          /                      \
    ___JOIN(b)___             R6(a,c)
   /             \
R2(b,c)       R1(a,b)
```


```text
          D
          |
    ___JOIN(d)___
   /             \
R3(c,d)       R4(d,e)
```

The associated two-case plan uses `dB(a,c)=deg_B(abc given ac)` and `dD(c,e)=deg_D(cde given ce)`, with F when dB<dD and S otherwise. It materializes B, D, their degree tables, and P_tag; no incomplete branch results are merged:

```text
                      _________UNION ALL_____________________
                     /                                       \
        _________JOIN(c,e)__                    _________JOIN(a,c)__
       /                    \                  /                    \
  _JOIN(a,c)__            D [M]           _JOIN(c,e)__            B [M]
 /            \                          /            \
P_F         B [M]                       P_S         D [M]
```

| Input / setting | Old base | P/B/D fixed binary | P/B/D two-case | Statistic |
|---|---:|---:|---:|---|
| Full Amazon, original campaign, 64 threads | 1.145782 | 0.944941 | 2.546067 | mean of 3 |
| BerkStan 30% vertices, original campaign, 64 threads | 0.981110 | 0.605049 | 1.034579 | mean of 3 |
| Same BerkStan sample, row-group 16384, 32 threads | 0.781861 | 0.525076 | 0.785467 | mean of 3 |
| Same edges shuffled, row-group 16384, 32 threads | 1.029069 | 0.683893 | 0.969425 | mean of 3 |

The initial 64-thread historical h3 on Amazon (1.652005s) is faster than this particular P/B/D split; neither beats the P/B/D fixed binary in the later repeated campaign. No cross-setting speedup is inferred. The preceding shuffle campaign measured the same fixed P/B/D SQL at 0.511557s mean on the ordered sample and 0.689991s mean on shuffled edges; the table above retains the subsequent matched split comparison instead of mixing the two campaigns.

Sources: [original materialized-plan campaign](/data/wcoj_by_sql/experiments/fivecycle3_binary_split_20261127_053309/report.txt); [sample/shuffle retest](/data/wcoj_by_sql/experiments/fivecycle3_twocase_retest_20261127_080457/report.md).

### Full-input nine-dataset LP comparison

This table records the later LP semijoin-enabled binary and its best measured input-degree split candidate in that campaign. It is not a claim that these replace every faster historical plan above. All successful durations are three-run medians, 32 threads. Exact centered trees and every split branch for each dataset are preserved in the linked plan reports.

| Dataset | No split, seconds | Best tested split, seconds | Plan details |
|---|---:|---:|---|
| epinions | 1.4448 | 1.4829 | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/epinions.md) |
| amazon | 1.0290 | 1.0837 | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/amazon.md) |
| google | 1.9374 | 2.3369 | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/google.md) |
| berkstan | 101.1081 | 100.8102 | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/berkstan.md) |
| skitters | 5.4571 | 4.7460 | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/skitters.md) |
| gplus | OOM | OOM | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/gplus.md) |
| uspatent | 4.5483 | 4.1151 | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/uspatent.md) |
| topcats | 27.4526 | 22.4233 | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/topcats.md) |
| livejournal | OOM | OOM | [trees / records](/data/wcoj_by_sql/experiments/lpbound_shared_split_all_20261129_0802/plans_view/livejournal.md) |

On full BerkStan, a later forced R6-by-R5/T split was slower: 104.29s versus 97.11s (both three-run medians). This does not contradict the subsecond 30%-vertex sample experiments. The final join enumerates 377,755,976,854 results and dominates its profile. [split and control](/data/wcoj_by_sql/experiments/berkstan_expensive_first_split_20261129_2155/report.md); [full-BerkStan profile](/data/wcoj_by_sql/experiments/berkstan_original_profile_20261130_0427/report.md).

## Four-cycle and robustness queries 2, 3, 4

The robustness workload uses its own query IDs. The `5cycle_2`, `5cycle_3`, and `5cycle_4` families belong to the [hand-selected FlowLog benchmark](../benchmarks/test_5cycle/README.md). Robustness `4` is a five-edge four-variable query. The original atom numbers below follow the aliases in each query's SQL.

```datalog
// 4cycle
q(a,b,c,d) :- R1(a,b), R2(b,c), R3(c,d), R4(d,a).
// 2
q(a,b,c,d) :- R1(a,b), R2(b,c), R3(a,d), R4(d,c).
// 3
q(a,b,c,d) :- R1(c,d), R2(a,d), R3(a,b), R4(b,c).
// 4
q(a,b,c,d) :- R1(a,b), R2(b,c), R3(a,c), R4(b,d), R5(c,d).
```

All detailed TopCats results below use the full **28,511,807-edge directed set**, with complete-match COUNT semantics (repeated vertices and self-loops allowed). Each physical edge is `col0 → col1`; each numbered atom is a separate logical relation view. Historical robustness SQL shares the source table R; it does not assert modern per-atom MATERIALIZED source identities. Controlled SQL disables `join_order,build_side_probe_side`.

Fresh November retests use DuckDB **1.3.0**, **32 threads**, **220GB**; input loading is excluded, while degree computation, partition routing and intermediate construction are included. Materialization details vary by plan and are stated separately. Peak DuckDB **buffer** memory is not process RSS; missing RSS is left missing.

| TopCats query | Original historical binary selection | Reliable later binary evidence | Fastest fresh measured split evidence |
|---|---|---|---|
| 4cycle | `binary/4cycle/43.sql`, 50.643s historical process wall | Same43: **56.541s median/3**. Default after ANALYZE:48.971s median/3, a separate optimizer experiment | `wcoj/4cycle/3.sql`: **20.727s median/3**. Older TSV winner `1.sql`17.134s has a different timing scope |
| 2 | `binary/2/48.sql`,68.215s historical process wall | Same48: **74.081s median/3** | `wcoj/2/22.sql`: **37.147s single**. Binary-derived two-case:42.733s median/3 |
| 3 | Old `binary/3/32.sql`,7.377s was invalidated; rerun442.766s | Full50-binary rerun winner `37.sql`: **41.176s single**. Later same37:39.309s single; one2-run comparison median40.593s | Full50-WCOJ rerun winner `18.sql`: **23.851s single**. Best binary-derived R2-bushy split:31.2895s median/2 |
| 4 | `binary/4/44.sql`,3.985s historical process wall, **not reliably revalidated** | No complete verified modern binary comparison found. Deleted cardinality campaign reported29.11s, chat-only | `wcoj/4/22.sql`: **9.499s single**, COUNT782,842,874 but `count_matches:null`; old3.116s is not a reliable modern result |

“Fastest” here means among the recorded sampled plans or explicitly retested variants. A single screening winner, a two-run median, a three-run median and a historical whole-process measurement are distinct evidence classes; the table is not a paired cross-campaign speedup calculation.

### Original binary trees

JOIN labels show equality keys. The left/right order and JOIN versus SEMI labels follow the timed SQL: SEMI is shown only where the source explicitly uses SEMI JOIN. Tags are displayed as the corresponding filtered relation leaves. A materialized prejoin is sometimes expanded below its consumers to show the complete case; that does not imply repeated execution or a changed materialization boundary. Q4 explicitly expands the logical provenance of its shared H union; its timed SQL has two final branches. Joining fully bound R1 on `(a,b)` in the Q4 binary remains its literal JOIN; no equivalent SEMI simplification or extra helper is claimed.

Query 4cycle; [/users/yp_wei/wcoj_by_sql/robustness-test/binary/4cycle/43.sql](/users/yp_wei/wcoj_by_sql/robustness-test/binary/4cycle/43.sql)

```text
           __________JOIN(a,c)__________
          /                             \
    ___JOIN(b)___                 ___JOIN(d)___
   /             \               /             \
R1(a,b)       R2(b,c)         R3(c,d)       R4(d,a)
```

Query 2; [/users/yp_wei/wcoj_by_sql/robustness-test/binary/2/48.sql](/users/yp_wei/wcoj_by_sql/robustness-test/binary/2/48.sql)

```text
           __________JOIN(a,c)__________
          /                             \
    ___JOIN(d)___                 ___JOIN(b)___
   /             \               /             \
R3(a,d)       R4(d,c)         R2(b,c)       R1(a,b)
```

Query 3; [/users/yp_wei/wcoj_by_sql/robustness-test/binary/3/37.sql](/users/yp_wei/wcoj_by_sql/robustness-test/binary/3/37.sql)

```text
           __________JOIN(b,d)__________
          /                             \
    ___JOIN(c)___                 ___JOIN(a)___
   /             \               /             \
R4(b,c)       R1(c,d)         R3(a,b)       R2(a,d)
```

Query 4; [/users/yp_wei/wcoj_by_sql/robustness-test/binary/4/44.sql](/users/yp_wei/wcoj_by_sql/robustness-test/binary/4/44.sql)

```text
           __________JOIN(b,c)_________________________
          /                                            \
    ___JOIN(d)___                        __________JOIN(a,b)___
   /             \                      /                      \
R5(c,d)       R4(b,d)             ___JOIN(c)___             R1(a,b)
                                 /             \
                              R3(a,c)       R2(b,c)
```

### Directed 4cycle: all cases of the reliable fresh split winner

The fresh three-run comparison retested binary43 and WCOJ2/3, rather than exhaustively rerunning all50 split plans. Winner3 reports21.356,20.537,20.727s (median20.727s). Peak buffer reported by that campaign is47.9076GB decimal; process RSS was not recorded in its summary. COUNT is1,043,445,146. Its single-WITH equivalent `cte_3.sql` is21.931s median/3, with the same ordered branches.

Routing for `wcoj/4cycle/3.sql`:

```text
R1_4: deg_R4(da|a) < deg_R2(bc|b); R1_2: otherwise (ties → R2).
E14 = R4 JOIN[a] R1_4                   [M; schema a,b,d]
E12 = R2 JOIN[b] R1_2                   [M; schema a,b,c]
Within E14 parent, split R2:
  R2_3: deg_R3(cd|c) < deg_E14(abd|b); R2_E: otherwise.
Within E12 parent, split R3:
  R3_4: deg_R4(da|d) < deg_E12(abc|c); R3_E: otherwise.
```

Five temporary tables hold the root tags, E14, E12 and the two independent child tag tables. The four outputs remain separate until UNION ALL. Counts are computed independently within the corresponding parent; neither E14 and E12 nor their tags are merged. SQL uses inner joins to degree supports: unsupported tuples cannot complete the original query. Strict `<` gives ties to the second candidate.

Case 1 (E14/E12 subtrees shown expanded; actual producer is reused [M]):

```text
           ____________JOIN(b,d)__________
          /                               \
    ___JOIN(c)____                  ___JOIN(a)____
   /              \                /              \
R3(c,d)       R2_3(b,c)         R4(d,a)       R1_4(a,b)
```

Case 2 (E14/E12 subtrees shown expanded; actual producer is reused [M]):

```text
                           ____________SEMI(c,d)___
                          /                        \
           ____________JOIN(b)____              R3(c,d)
          /                       \
    ___JOIN(a)____            R2_E(b,c)
   /              \
R4(d,a)       R1_4(a,b)
```

Case 3 (E14/E12 subtrees shown expanded; actual producer is reused [M]):

```text
           ____________JOIN(a,c)__________
          /                               \
    ___JOIN(d)____                  ___JOIN(b)____
   /              \                /              \
R4(d,a)       R3_4(c,d)         R2(b,c)       R1_2(a,b)
```

Case 4 (E14/E12 subtrees shown expanded; actual producer is reused [M]):

```text
                           ____________SEMI(a,d)___
                          /                        \
           ____________JOIN(c)____              R4(d,a)
          /                       \
    ___JOIN(b)____            R3_E(c,d)
   /              \
R2(b,c)       R1_2(a,b)
```

Evidence: [/data/wcoj_by_sql/experiments/c4_plans_2_3_cte_20261126/report.txt](/data/wcoj_by_sql/experiments/c4_plans_2_3_cte_20261126/report.txt); [/data/wcoj_by_sql/experiments/c4_plans_2_3_cte_20261126/summary.json](/data/wcoj_by_sql/experiments/c4_plans_2_3_cte_20261126/summary.json); [/data/wcoj_by_sql/experiments/c4_plans_2_3_cte_20261126/original_3.sql](/data/wcoj_by_sql/experiments/c4_plans_2_3_cte_20261126/original_3.sql); [/data/wcoj_by_sql/experiments/c4_plans_2_3_cte_20261126/cte_3.sql](/data/wcoj_by_sql/experiments/c4_plans_2_3_cte_20261126/cte_3.sql).

The historical TSV winner `wcoj/4cycle/1.sql` (17.134s process wall, single) was not in that fresh paired comparison. Its separate four-case recipe is retained here to avoid silently discarding the recorded winner:

```text
R4_1: deg_R1(ab|a) < deg_R3(cd|d); R4_3: otherwise.
F14 = R1 JOIN[a] R4_1 [M]; F34 = R3 JOIN[d] R4_3 [M].
Within F14, R2_F if deg_F14(abd|b) < deg_R3(cd|c); otherwise R2_3.
Within F34, R2_1 if deg_R1(ab|b) < deg_F34(acd|c); otherwise R2_F.
```

Historical1.sql, case 1:

```text
                           ____________SEMI(c,d)___
                          /                        \
           ____________JOIN(b)____              R3(c,d)
          /                       \
    ___JOIN(a)____            R2_F(b,c)
   /              \
R1(a,b)       R4_1(d,a)
```

Historical1.sql, case 2:

```text
           ____________JOIN(b,d)__________
          /                               \
    ___JOIN(c)____                  ___JOIN(a)____
   /              \                /              \
R3(c,d)       R2_3(b,c)         R1(a,b)       R4_1(d,a)
```

Historical1.sql, case 3:

```text
           ____________JOIN(a,c)__________
          /                               \
    ___JOIN(b)____                  ___JOIN(d)____
   /              \                /              \
R1(a,b)       R2_1(b,c)         R3(c,d)       R4_3(d,a)
```

Historical1.sql, case 4:

```text
                           ____________SEMI(a,b)___
                          /                        \
           ____________JOIN(c)____              R1(a,b)
          /                       \
    ___JOIN(d)____            R2_F(b,c)
   /              \
R3(c,d)       R4_3(d,a)
```

A later default-optimizer ANALYZE experiment measured54.418s before and48.971s after ANALYZE (three-run medians), same structural tree, different estimates; this is not a new exhaustive binary search. [/data/wcoj_by_sql/experiments/c4_analyze_topcats_20261129_063819/summary.json](/data/wcoj_by_sql/experiments/c4_analyze_topcats_20261129_063819/summary.json).

### Robustness Q2: recursive WCOJ22 and binary-derived two-case

The historical WCOJ22 winner29.930s was re-executed once at37.147s; COUNT6,769,577,665 matched. The final-SELECT profile buffer peak is61,791,318,016 bytes, not process RSS and not necessarily the whole multi-statement peak. The separate binary-derived two-case has a stronger repetition count:42.733s median/3 versus binary48 at74.081s median/3.

WCOJ22 routing:

```text
R2_1: deg_R1(ab|b) < deg_R4(dc|c); R2_4: otherwise.
E12 = R1 JOIN[b] R2_1 [M]; E24 = R4 JOIN[c] R2_4 [M].
Within E12, R4_E if deg_E12(abc|c) < deg_R3(ad|d); R4_3 otherwise.
Within E24, R1_E if deg_E24(bcd|b) < deg_R3(ad|a); R1_3 otherwise.
```

WCOJ22, case 1:

```text
                           ____________SEMI(a,d)___
                          /                        \
           ____________JOIN(c)____              R3(a,d)
          /                       \
    ___JOIN(b)____            R4_E(d,c)
   /              \
R1(a,b)       R2_1(b,c)
```

WCOJ22, case 2:

```text
           ____________JOIN(a,c)__________
          /                               \
    ___JOIN(d)____                  ___JOIN(b)____
   /              \                /              \
R3(a,d)       R4_3(d,c)         R1(a,b)       R2_1(b,c)
```

WCOJ22, case 3:

```text
                           ____________SEMI(a,d)___
                          /                        \
           ____________JOIN(b)____              R3(a,d)
          /                       \
    ___JOIN(c)____            R1_E(a,b)
   /              \
R4(d,c)       R2_4(b,c)
```

WCOJ22, case 4:

```text
           ____________JOIN(b,d)__________
          /                               \
    ___JOIN(a)____                  ___JOIN(c)____
   /              \                /              \
R3(a,d)       R1_3(a,b)         R4(d,c)       R2_4(b,c)
```

Five temporary producers: root tags, E12, E24 and the two child tags. Joins inside each complete case stream; no cross-parent producer merge. Ties consistently choose the second candidate.

The two-case rewrite of binary48 instead splits **R2(b,c)** using `deg_R4(dc|c) < deg_R1(ab|b)`. Ties choose R1. Only the two degree supports and R2 tag are MATERIALIZED; branch views and joins are NOT MATERIALIZED:

Two-case, branch 1:

```text
           __________JOIN(b,d)____________
          /                               \
    ___JOIN(a)___                  ____JOIN(c)___
   /             \                /              \
R3(a,d)       R1(a,b)         R2_4(b,c)       R4(d,c)
```

Two-case, branch 2:

```text
           __________JOIN(a,c)____________
          /                               \
    ___JOIN(d)___                  ____JOIN(b)___
   /             \                /              \
R3(a,d)       R4(d,c)         R2_1(b,c)       R1(a,b)
```

Evidence: [/data/wcoj_by_sql/experiments/q2_q3_fastest_wcoj_recheck_20261125_221554/report.txt](/data/wcoj_by_sql/experiments/q2_q3_fastest_wcoj_recheck_20261125_221554/report.txt); [/data/wcoj_by_sql/experiments/q2_q3_best_binary_split_20261126/report.txt](/data/wcoj_by_sql/experiments/q2_q3_best_binary_split_20261126/report.txt); [/users/yp_wei/wcoj_by_sql/robustness-test/wcoj/2/22.sql](/users/yp_wei/wcoj_by_sql/robustness-test/wcoj/2/22.sql).

### Robustness Q3: reliable full rerun, WCOJ18 and R2-bushy

The exhaustive *sampled-plan rerun* covered50 binary and50 WCOJ SQL files, serial fresh processes,900s cap each,32threads/220GB, no CPU pinning/NUMA. Binary37 and22 have identical SQL hashes;37 won the recorded run at41.176s. WCOJ18 won at23.851s. These are one observation per plan, not medians. Counts were4,670,767,160. RSS is unavailable in that runner’s metadata.

WCOJ18 routing:

```text
R4_1: deg_R1(cd|c) < deg_R3(ab|b); R4_3: otherwise.
E14 = R1 JOIN[c] R4_1 [M]; E34 = R3 JOIN[b] R4_3 [M].
Within E14, R3_E if deg_E14(bcd|b) < deg_R2(ad|a); R3_2 otherwise.
Within E34, R1_2 if deg_R2(ad|d) < deg_E34(abc|c); R1_E otherwise.
```

WCOJ18, case 1:

```text
                           ____________SEMI(a,d)___
                          /                        \
           ____________JOIN(b)____              R2(a,d)
          /                       \
    ___JOIN(c)____            R3_E(a,b)
   /              \
R1(c,d)       R4_1(b,c)
```

WCOJ18, case 2:

```text
           ____________JOIN(b,d)__________
          /                               \
    ___JOIN(a)____                  ___JOIN(c)____
   /              \                /              \
R2(a,d)       R3_2(a,b)         R1(c,d)       R4_1(b,c)
```

WCOJ18, case 3:

```text
           ____________JOIN(a,c)__________
          /                               \
    ___JOIN(d)____                  ___JOIN(b)____
   /              \                /              \
R2(a,d)       R1_2(c,d)         R3(a,b)       R4_3(b,c)
```

WCOJ18, case 4:

```text
                           ____________SEMI(a,d)___
                          /                        \
           ____________JOIN(c)____              R2(a,d)
          /                       \
    ___JOIN(b)____            R1_E(c,d)
   /              \
R3(a,b)       R4_3(b,c)
```

The root tag, E14/E34 and the independent child tags are temporary materialized producers; each complete output retains its parent case. All four combine only through UNION ALL.

The fastest binary-derived two-case variant keeps the original numbering but splits **R2(a,d)**: `deg_R1(cd|d) < deg_R3(ab|a)` chooses R2_1; ties choose R2_3. Its first branch deliberately swaps the original grouping. Only degree supports and the R2 tag are MATERIALIZED:

R2-bushy branch 1:

```text
           __________JOIN(a,c)__________
          /                             \
    ___JOIN(b)___                 ___JOIN(d)____
   /             \               /              \
R4(b,c)       R3(a,b)         R1(c,d)       R2_1(a,d)
```

R2-bushy branch 2:

```text
           __________JOIN(b,d)__________
          /                             \
    ___JOIN(c)___                 ___JOIN(a)____
   /             \               /              \
R4(b,c)       R1(c,d)         R3(a,b)       R2_3(a,d)
```

The two-run comparison reports binary42.8595s and R2-bushy31.2895s (31.570,31.009), with median process RSS37.072GiB for the split. Its earlier single observation33.680s is separate evidence. No full JOIN producer is intentionally shared between its two cases; sharing degree/tag information does not share hash indexes.

**Invalidated historical evidence:** old binary32 at7.377s reran at442.766s; old WCOJ22 at5.077s reran at32.498s; old WCOJ33 at5.097s reran at24.525s. The repository TopCats Q3 rows were replaced by the full unpinned rerun. Do not reintroduce those old minima from archived plots as reliable values. Later plan37 single39.309s is its smallest located successful query-time observation, but its paired split was slower; a separate two-run binary median40.593s is not a new tree.

Evidence: [/data/wcoj_by_sql/experiments/topcats_q3_full_unpinned_20261126_071801/manifest.json](/data/wcoj_by_sql/experiments/topcats_q3_full_unpinned_20261126_071801/manifest.json); [/users/yp_wei/wcoj_by_sql/robustness-test/results-topcats-15min.provenance.json](/users/yp_wei/wcoj_by_sql/robustness-test/results-topcats-15min.provenance.json); [/data/wcoj_by_sql/experiments/q3_plan37_R2_then_R4_split_20261127_043858/report.txt](/data/wcoj_by_sql/experiments/q3_plan37_R2_then_R4_split_20261127_043858/report.txt); [/users/yp_wei/wcoj_by_sql/robustness-test/wcoj/3/18.sql](/users/yp_wei/wcoj_by_sql/robustness-test/wcoj/3/18.sql).

### Robustness Q4: historical winner remains incompletely revalidated

Q4 has COUNT782,842,874 in one fresh WCOJ22 retest. That result’s `count_matches` is explicitly null, so this inventory does **not** upgrade it to independently verified correctness. The planned binary44 suspicious-record retest was stopped by the user; no successful replacement result was found. The older TSV binary3.985s and WCOJ3.116s are historical whole-process observations, not a reliable new paired comparison.

WCOJ22 first evaluates the complete triangle H(a,b,c), with an R3(a,c) degree split:

```text
R3_1: deg_R1(ab|a) < deg_R2(bc|c); R3_2: otherwise.
H1 = (R1 JOIN[a] R3_1) SEMI[b,c] R2
H2 = (R2 JOIN[c] R3_2) SEMI[a,b] R1
H = H1 UNION ALL H2                      [M; complete triangle]
R4_H: deg_H(abc|b) < deg_R5(cd|d); R4_5: otherwise.
```

H1/H2 partition by the full R3 key and each is a complete triangle result. Their materialized union H is valid reusable output, rather than merging unequal partial operators. The timed SQL has two final branches over H; expanding H’s provenance gives the following four complete logical cases. H is built once, not rebuilt four times in execution. Root tags, H and the subsequent R4 tags are the three temporary materialized producers.

Complete logical case 1 (expanded from shared H):

```text
                                           ____________SEMI(c,d)___
                                          /                        \
                            ___________JOIN(b)____              R5(c,d)
                           /                      \
           ____________SEMI(b,c)___           R4_H(b,d)
          /                        \
    ___JOIN(a)____              R2(b,c)
   /              \
R1(a,b)       R3_1(a,c)
```

Complete logical case 2 (expanded from shared H):

```text
                                           ____________SEMI(c,d)___
                                          /                        \
                            ___________JOIN(b)____              R5(c,d)
                           /                      \
           ____________SEMI(a,b)___           R4_H(b,d)
          /                        \
    ___JOIN(c)____              R1(a,b)
   /              \
R2(b,c)       R3_2(a,c)
```

Complete logical case 3 (expanded from shared H):

```text
           ____________JOIN(b,c)___________________________
          /                                                \
    ___JOIN(d)____                         ____________SEMI(b,c)___
   /              \                       /                        \
R5(c,d)       R4_5(b,d)             ___JOIN(a)____              R2(b,c)
                                   /              \
                                R1(a,b)       R3_1(a,c)
```

Complete logical case 4 (expanded from shared H):

```text
           ____________JOIN(b,c)___________________________
          /                                                \
    ___JOIN(d)____                         ____________SEMI(a,b)___
   /              \                       /                        \
R5(c,d)       R4_5(b,d)             ___JOIN(c)____              R1(a,b)
                                   /              \
                                R2(b,c)       R3_2(a,c)
```

A deleted October cardinality-only campaign additionally reported TopCats Q4 automatic hybrid25.36s and cardinality binary29.11s versus default OOM. Its SQL/tree and measured artifacts did not survive; these are chat-only records, not substitutes for the missing verified binary44 comparison. the saved chat (2026-10-12T12:13:12.055Z).

Fresh partial-retest evidence: [/data/wcoj_by_sql/experiments/topcats_q3_q4_suspicious_sample_20261125_224213/report.txt](/data/wcoj_by_sql/experiments/topcats_q3_q4_suspicious_sample_20261125_224213/report.txt); [/users/yp_wei/wcoj_by_sql/robustness-test/wcoj/4/22.sql](/users/yp_wei/wcoj_by_sql/robustness-test/wcoj/4/22.sql).

### Other datasets: existing historical minima

The following table lists the minimum NORMAL row per query/family in each existing repository result table, not a new benchmark. Except updated TopCats Q3, these are one-shot **historical whole-process wall times**, including loading/startup. No RSS is recorded in these TSVs; their original settings/data provenance should not be silently borrowed from newer campaigns. `none` means no successful plan, not a measured zero.

| Dataset | Query | Binary: SQL id / seconds | WCOJ: SQL id / seconds |
|---|---|---|---|
| amazon | 4cycle | `4cycle/43.sql` / 0.927 | `4cycle/41.sql` / 1.859 |
| amazon | 2 | `2/48.sql` / 1.152 | `2/1.sql` / 1.886 |
| amazon | 3 | `3/26.sql` / 1.100 | `3/32.sql` / 1.921 |
| amazon | 4 | `4/13.sql` / 0.993 | `4/42.sql` / 1.367 |
| berkstan | 4cycle | `4cycle/43.sql` / 11.431 | `4cycle/33.sql` / 10.767 |
| berkstan | 2 | `2/48.sql` / 16.766 | `2/5.sql` / 16.056 |
| berkstan | 3 | `3/24.sql` / 16.581 | `3/25.sql` / 15.990 |
| berkstan | 4 | `4/13.sql` / 47.367 | `4/1.sql` / 7.093 |
| epinions | 4cycle | `4cycle/43.sql` / 4.617 | `4cycle/48.sql` / 4.403 |
| epinions | 2 | `2/48.sql` / 4.983 | `2/43.sql` / 5.560 |
| epinions | 3 | `3/1.sql` / 5.038 | `3/8.sql` / 5.683 |
| epinions | 4 | `4/49.sql` / 3.465 | `4/22.sql` / 2.300 |
| google | 4cycle | `4cycle/29.sql` / 1.446 | `4cycle/12.sql` / 2.096 |
| google | 2 | `2/48.sql` / 2.267 | `2/1.sql` / 2.337 |
| google | 3 | `3/26.sql` / 1.645 | `3/20.sql` / 2.350 |
| google | 4 | `4/13.sql` / 1.643 | `4/29.sql` / 1.760 |
| livejournal | 4cycle | none | `4cycle/5.sql` / 245.786 |
| livejournal | 2 | none | `2/17.sql` / 272.454 |
| livejournal | 3 | none | `3/12.sql` / 307.723 |
| livejournal | 4 | `4/49.sql` / 241.202 | `4/22.sql` / 223.373 |
| skitters | 4cycle | `4cycle/6.sql` / 6.501 | `4cycle/4.sql` / 3.222 |
| skitters | 2 | `2/48.sql` / 11.964 | `2/20.sql` / 8.346 |
| skitters | 3 | `3/32.sql` / 7.245 | `3/33.sql` / 5.128 |
| skitters | 4 | `4/44.sql` / 4.003 | `4/22.sql` / 3.273 |
| topcats | 4cycle | `4cycle/43.sql` / 50.643 | `4cycle/1.sql` / 17.134 |
| topcats | 2 | `2/48.sql` / 68.215 | `2/22.sql` / 29.930 |
| topcats | 3 | `3/37.sql` / 41.176 | `3/18.sql` / 23.851 |
| topcats | 4 | `4/44.sql` / 3.985 | `4/22.sql` / 3.116 |
| uspatent | 4cycle | `4cycle/48.sql` / 1.231 | `4cycle/33.sql` / 1.840 |
| uspatent | 2 | `2/20.sql` / 2.064 | `2/42.sql` / 3.309 |
| uspatent | 3 | `3/28.sql` / 1.954 | `3/18.sql` / 2.610 |
| uspatent | 4 | `4/2.sql` / 1.591 | `4/11.sql` / 2.019 |

Historical table evidence: [results-amazon-15min.tsv](/users/yp_wei/wcoj_by_sql/robustness-test/results-amazon-15min.tsv), [results-berkstan-15min.tsv](/users/yp_wei/wcoj_by_sql/robustness-test/results-berkstan-15min.tsv), [results-epinions-15min.tsv](/users/yp_wei/wcoj_by_sql/robustness-test/results-epinions-15min.tsv), [results-google-15min.tsv](/users/yp_wei/wcoj_by_sql/robustness-test/results-google-15min.tsv), [results-livejournal-15min.tsv](/users/yp_wei/wcoj_by_sql/robustness-test/results-livejournal-15min.tsv), [results-skitters-15min.tsv](/users/yp_wei/wcoj_by_sql/robustness-test/results-skitters-15min.tsv), [results-topcats-15min.tsv](/users/yp_wei/wcoj_by_sql/robustness-test/results-topcats-15min.tsv), [results-uspatent-15min.tsv](/users/yp_wei/wcoj_by_sql/robustness-test/results-uspatent-15min.tsv).

TopCats Q3’s pre-update binary32/WCOJ22 minima survive only in the archived pre-update file [/data/wcoj_by_sql/experiments/topcats_q3_full_unpinned_20261126_071801/repository_before_q3_update/robustness-test/results-topcats-15min.tsv](/data/wcoj_by_sql/experiments/topcats_q3_full_unpinned_20261126_071801/repository_before_q3_update/robustness-test/results-topcats-15min.tsv). They are retained as invalidated historical evidence, not selected as current fastest.

### Controlled 4cycle retests across every recorded dataset

Three serial repeats per successful plan, query-time medians,32threads/220GB/DuckDB1.3.0; complete directed sets, no percentage sampling. The initial all-dataset campaign allowed256GB spill but all completed measurements report zero spill;180s timeout. Four-case follow-up uses900s and skips LiveJournal/Google+/Twitter. Memory below is the two-case median DuckDB buffer peak, **not RSS**.

| Dataset | Set edges | Default | Bushy | Two-case | Four-case | Two-case buffer GiB |
|---|---:|---:|---:|---:|---:|---:|
| skitters | 11,095,298 | 4.716 | 5.037 | 3.360 | 2.851 | 5.536 |
| topcats | 28,511,807 | 55.543 | 56.887 | 22.730 | 22.671 | 27.145 |
| gplus | 13,548,655 | timeout | timeout | timeout | — | — |
| uspatent | 16,518,948 | 0.860 | 0.842 | 1.307 | 1.789 | 2.712 |
| epinions | 508,837 | 2.979 | 2.915 | 1.607 | 0.791 | 0.967 |
| livejournal | 68,993,773 | timeout | timeout | timeout | — | — |
| berkstan | 7,600,595 | 8.943 | 8.889 | 7.399 | 9.195 | 4.247 |
| google | 5,105,039 | 1.245 | 1.160 | 1.071 | 1.551 | 1.802 |
| amazon | 3,387,388 | 0.670 | 0.649 | 0.630 | 0.998 | 1.558 |

The two-case SQL is the literal C split by B/D rewrite: with A=R1(ab),B=R2(bc),C=R3(cd),D=R4(da), choose C_B if `deg_B(bc|c)<deg_D(da|d)`, otherwise C_D. Complete branches are `(A⋈[a]D)⋈[b,d](C_B⋈[c]B)` and `(A⋈[b]B)⋈[a,c](C_D⋈[d]D)`. Degree supports and tags are MATERIALIZED; the prejoins themselves are NOT MATERIALIZED.

The four-case follow-up first materializes X=(C_B⋈B) and Y=(C_D⋈D), then independently splits A within each parent. For X, compare `deg_X(bcd|b)<deg_D(da|a)`; for Y, compare `deg_B(bc|b)<deg_Y(acd|a)`. Cases are `(X⋈[b]A_X)⋉[a,d]D`, `(A_D⋈[a]D)⋈[b,d]X`, `(A_B⋈[b]B)⋈[a,c]Y`, `(Y⋈[a]A_Y)⋉[b,c]B`. Each parent has its own tag; partial cases are not merged.

LiveJournal completed a separate900s one-run two-case attempt at **245.797s**, COUNT85,975,144,698, buffer151,354,671,104 bytes, zero spill. Its old WCOJ5 row245.786s includes loading/startup, so those similar numbers do not establish equal performance. Initial180s default/bushy/split runs all timed out; Google+ has no completed retest in this campaign. Twitter was explicitly excluded and not downloaded.

Evidence: [/data/wcoj_by_sql/experiments/c4_bushy_split_all_20261125/report.txt](/data/wcoj_by_sql/experiments/c4_bushy_split_all_20261125/report.txt); [/data/wcoj_by_sql/experiments/c4_fourcase_split_20261126/manifest.json](/data/wcoj_by_sql/experiments/c4_fourcase_split_20261126/manifest.json); [/data/wcoj_by_sql/experiments/c4_livejournal_split_900s_20261125/completion.json](/data/wcoj_by_sql/experiments/c4_livejournal_split_900s_20261125/completion.json).

Dataset names preserve existing result-table spellings: `skitters` means as-skitter; Google+ uses HUGEINT keys. Other inputs use BIGINT. The distinct-edge counts show these were complete configured files, not the later30% shuffled BerkStan sampling experiments.

---

## Original eight-query upstream campaign: all historical winners

These are the original 64-thread, one-run SQL records discussed earlier in the chat. Amazon is the full graph. BerkStan is a 30%-vertex induced subgraph, except starfish at 15%; it is not full BerkStan. DuckDB 1.3.0, 220GB, no spilling. Times include SQL preprocessing and execution but exclude loading. `b*` means the original hand-selected binary label; `base` is also a binary execution and can contain shared producers or semijoins. Neither is assumed to be pure binary without extra semijoins.

Every family contains the directed cycle `R1(a,b), R2(b,c), R3(c,d), R4(d,e), R5(e,a)`. The additional atoms are:

| Query | Additional atoms |
|---|---|
| 5cycle | none |
| 5cycle+1edge | R6(a,c) |
| 5cycle+2edges_disjoint | R6(a,c), R7(b,d) |
| 5cycle+2edges_shared | R6(a,c), R7(c,e) |
| 5cycle+3edges | R6(a,c), R7(b,d), R8(c,e) |
| 5cycle+4edges | R6(a,c), R7(b,d), R8(c,e), R9(d,a) |
| 5clique | R6(a,c), R7(b,d), R8(c,e), R9(d,a), R10(e,b) |
| 5starfish | R6(a,f), R7(b,f), R8(c,f), R9(d,f), R10(e,f) |

| Query | Dataset | Original fastest b* | b* seconds | base seconds | Fastest historical split | Split seconds |
|---|---|---|---:|---:|---|---:|
| 5cycle | amazon (1) | [b1](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle/b1.sql) | 7.186346 | 1.683068 | [h3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle/h3.sql) | 2.636632 |
| 5cycle+1edge | amazon (1) | [b3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_1/b3.sql) | 1.636023 | 1.523286 | [h3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_1/h3.sql) | 1.161913 |
| 5cycle+2edges_disjoint | amazon (1) | [b2](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/b2.sql) | 1.872217 | 1.271390 | [h9r](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/h9r.sql) | 1.261763 |
| 5cycle+2edges_shared | amazon (1) | [b3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/b3.sql) | 2.472249 | 1.051185 | [h3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/h3.sql) | 1.652005 |
| 5cycle+3edges | amazon (1) | [b5](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_4/b5.sql) | 1.312002 | 2.569069 | [h2](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_4/h2.sql) | 1.521449 |
| 5cycle+4edges | amazon (1) | [b5](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_5/b5.sql) | 1.193477 | 1.359951 | [h4](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_5/h4.sql) | 1.025263 |
| 5clique | amazon (1) | [b4](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5clique/b4.sql) | 2.273239 | 1.553217 | [h4](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5clique/h4.sql) | 2.569721 |
| 5starfish | amazon (1) | [b3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5starfish/b3.sql) | 3.709582 | no base | [h1](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5starfish/h1.sql) | 3.862831 |
| 5cycle | berkstan (0.3) | [b1](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle/b1.sql) | 3.205517 | 0.871603 | [h3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle/h3.sql) | 1.687536 |
| 5cycle+1edge | berkstan (0.3) | [b3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_1/b3.sql) | 1.343509 | 1.629425 | [h3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_1/h3.sql) | 1.239924 |
| 5cycle+2edges_disjoint | berkstan (0.3) | [b4](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/b4.sql) | 3.605545 | 1.234750 | [h9](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/h9.sql) | 0.912690 |
| 5cycle+2edges_shared | berkstan (0.3) | [b2](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/b2.sql) | 2.263199 | 1.313224 | [h2](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/h2.sql) | 2.295660 |
| 5cycle+3edges | berkstan (0.3) | [b5](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_4/b5.sql) | 1.855047 | 4.719862 | [h2](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_4/h2.sql) | 2.515578 |
| 5cycle+4edges | berkstan (0.3) | [b2](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_5/b2.sql) | 2.755842 | 2.548785 | [h4](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_5/h4.sql) | 1.749873 |
| 5clique | berkstan (0.3) | [b4](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5clique/b4.sql) | 16.784703 | 3.657433 | [h4](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5clique/h4.sql) | 5.443285 |
| 5starfish | berkstan (0.15) | [b3](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5starfish/b3.sql) | 1.049514 | no base | [h1](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5starfish/h1.sql) | 1.200458 |

Sources: [summary.json](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/summary.json) and [results.jsonl](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/results.jsonl). The old process RSS field is a cumulative high-water mark; it is not treated as an isolated per-plan memory measurement.

The detailed TopCats sections above cover the five chorded families. The library below also preserves the different historical Amazon/BerkStan winners for all eight queries, including their base plans and every split branch. The three unchorded/clique/starfish families were not extended to full TopCats in that campaign. Each source and executed SQL hash has been checked against its original run record.

### 5cycle

#### 5cycle/base

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [5cycle_baseline.dl](/data/Partitioned-Join-Flowlog/robustness/baseline/5cycle_baseline.dl); executed SQL [base.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle/base.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `TwoEdge` | MATERIALIZED |
| P2 | `Result` | streamed final expression |

**P1(u,x,y)**


```text
    __JOIN(x)___
   /            \
E(u,x)       E(x,y)
```


**P2(u,x,y,z,w)**


```text
             _________JOIN(u,z)____
            /                      \
     ____JOIN(y)___            P1(z,w,u)
    /              \
P1(u,x,y)       E(y,z)
```


Final: COUNT consumes `P2`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle/b1

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b1.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle/b1.dl); executed SQL [b1.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle/b1.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2_join` | MATERIALIZED |
| P2 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
    __JOIN(b)___
   /            \
E(a,b)       E(b,c)
```


**P2(a,b,c,d,e)**


```text
             ____________SEMI(a,e)___
            /                        \
     ____JOIN(c)____              E(e,a)
    /               \
P1(a,b,c)       P1(c,d,e)
```


Final: COUNT consumes `P2`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle/h3

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [h3.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle/h3.dl); executed SQL [h3.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle/h3.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `InDeg` | MATERIALIZED |
| P3 | `Arc_o1_i0_L` | NOT MATERIALIZED |
| P4 | `R1__R2_by_R1` | MATERIALIZED |
| P5 | `Arc_o1_i0_H` | NOT MATERIALIZED |
| P6 | `R3__R4_by_R4` | MATERIALIZED |
| P7 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(x,k)**

Degree preprocessing: `GROUP BY y; COUNT { E(x,y) }`.

**P3(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(x)_____
         /                         \
    __JOIN(y)_____            P2(x,deg1)
   /              \
E(x,y)       P1(y,deg0)
```


**P4(a,b,c)**


```text
    ___JOIN(b)___
   /             \
P3(a,b)       E(b,c)
```


**P5(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(x)_____
         /                         \
    __JOIN(y)_____            P2(x,deg1)
   /              \
E(x,y)       P1(y,deg0)
```


**P6(c,d,e)**


```text
    ___JOIN(d)___
   /             \
P5(d,e)       E(c,d)
```


**P7(a,b,c,d,e)**


```text
                                                                                              ____________________________________________UNION ALL__________________________
                                                                                             /                                                                               \
                                             ____________________________________________UNION ALL_____________________________                                 _________JOIN(c,e)____
                                            /                                                                                  \                               /                      \
                              __________UNION ALL__________________________                                    ____________SEMI(d,e)___                 ____JOIN(b)___            P4(c,d,e)
                             /                                             \                                  /                        \               /              \
             ____________SEMI(a,e)___                         _________JOIN(a,d)____                   ____JOIN(b)____              E(d,e)         P6(e,a,b)       E(b,c)
            /                        \                       /                      \                 /               \
     ____JOIN(c)____              E(e,a)              ____JOIN(c)___            P4(d,e,a)         P6(e,a,b)       P6(b,c,d)
    /               \                                /              \
P4(a,b,c)       P6(c,d,e)                        P4(a,b,c)       E(c,d)
```


Final: COUNT consumes `P7`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

### 5cycle+1edge

#### 5cycle+1edge/base

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [5cycle_1_baseline.dl](/data/Partitioned-Join-Flowlog/robustness/baseline/5cycle_1_baseline.dl); executed SQL [base.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_1/base.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `FourCycle` | NOT MATERIALIZED |
| P2 | `Tri` | NOT MATERIALIZED |
| P3 | `Result` | streamed final expression |

**P1(a,c,d,e)**


```text
                       _________SEMI(a,e)___
                      /                     \
          _________JOIN(d)___            E(e,a)
         /                   \
    __JOIN(c)___          E(d,e)
   /            \
E(a,c)       E(c,d)
```


**P2(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P3(a,b,c,d,e)**


```text
      _____JOIN(a,c)____
     /                  \
P1(a,c,d,e)         P2(a,b,c)
```


Final: COUNT consumes `P3`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+1edge/b3

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b3.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_1/b3.dl); executed SQL [b3.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_1/b3.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | NOT MATERIALIZED |
| P2 | `R3__R6_join` | MATERIALIZED |
| P3 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(c,d,a)**


```text
    __JOIN(c)___
   /            \
E(c,d)       E(a,c)
```


**P3(a,b,c,d,e)**


```text
              _____________JOIN(a,d)____
             /                          \
     ____JOIN(a,c)____              P2(e,a,d)
    /                 \
P1(a,b,c)         P2(c,d,a)
```


Final: COUNT consumes `P3`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+1edge/h3

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [h3.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_1/h3.dl); executed SQL [h3.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_1/h3.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `Arc_o0_o1_H` | NOT MATERIALIZED |
| P3 | `Arc_o0_o1_L` | NOT MATERIALIZED |
| P4 | `R1__R2__R6_by_R1` | NOT MATERIALIZED |
| P5 | `R4__R5_join` | NOT MATERIALIZED |
| P6 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P3(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P4(a,b,c)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(a,c)___                       _________SEMI(b,c)___
          /                     \                     /                     \
    ___JOIN(b)___            E(a,c)             ___JOIN(a)___            E(b,c)
   /             \                             /             \
P2(a,b)       E(b,c)                        P3(a,b)       E(a,c)
```


**P5(d,e,a)**


```text
    __JOIN(e)___
   /            \
E(d,e)       E(e,a)
```


**P6(a,b,c,d,e)**


```text
             _________JOIN(a,d)____
            /                      \
     ____JOIN(c)___            P5(d,e,a)
    /              \
P4(a,b,c)       E(c,d)
```


Final: COUNT consumes `P6`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

### 5cycle+2edges_disjoint

#### 5cycle+2edges_disjoint/base

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [5cycle_2_baseline.dl](/data/Partitioned-Join-Flowlog/robustness/baseline/5cycle_2_baseline.dl); executed SQL [base.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/base.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `TriABC` | NOT MATERIALIZED |
| P2 | `TriBDC` | NOT MATERIALIZED |
| P3 | `Diamond` | NOT MATERIALIZED |
| P4 | `PathDEA` | NOT MATERIALIZED |
| P5 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(b,d,c)**


```text
          _________SEMI(c,d)___
         /                     \
    __JOIN(b)___            E(c,d)
   /            \
E(b,d)       E(b,c)
```


**P3(a,b,c,d)**


```text
     ____JOIN(b,c)____
    /                 \
P1(a,b,c)         P2(b,d,c)
```


**P4(d,e,a)**


```text
    __JOIN(e)___
   /            \
E(d,e)       E(e,a)
```


**P5(a,b,c,d,e)**


```text
      _____JOIN(a,d)____
     /                  \
P3(a,b,c,d)         P4(d,e,a)
```


Final: COUNT consumes `P5`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+2edges_disjoint/b2

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b2.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_2/b2.dl); executed SQL [b2.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/b2.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | NOT MATERIALIZED |
| P2 | `R3__R7_join` | NOT MATERIALIZED |
| P3 | `R1__R2__R3__R6__R7_join` | NOT MATERIALIZED |
| P4 | `R4__R5_join` | NOT MATERIALIZED |
| P5 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(c,d,b)**


```text
    __JOIN(d)___
   /            \
E(c,d)       E(b,d)
```


**P3(a,b,c,d)**


```text
     ____JOIN(b,c)____
    /                 \
P1(a,b,c)         P2(c,d,b)
```


**P4(d,e,a)**


```text
    __JOIN(e)___
   /            \
E(d,e)       E(e,a)
```


**P5(a,b,c,d,e)**


```text
      _____JOIN(a,d)____
     /                  \
P3(a,b,c,d)         P4(d,e,a)
```


Final: COUNT consumes `P5`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+2edges_disjoint/h9r

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [9r.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_2/9r.dl); executed SQL [h9r.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/h9r.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `RL_oo` | NOT MATERIALIZED |
| P3 | `RH_oo` | NOT MATERIALIZED |
| P4 | `R1__R2__R6_by_R1` | NOT MATERIALIZED |
| P5 | `R2f__R3__R7_by_R2f` | NOT MATERIALIZED |
| P6 | `R4__R5_join` | NOT MATERIALIZED |
| P7 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(a,b)**


```text
                    PROJECT(a,b)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(a)_____
         /                         \
    __JOIN(b)_____            P1(a,deg1)
   /              \
E(a,b)       P1(b,deg0)
```


**P3(a,b)**


```text
                    PROJECT(a,b)
                          |
                 FILTER deg0 > deg1
                          |
          _____________JOIN(a)_____
         /                         \
    __JOIN(b)_____            P1(a,deg1)
   /              \
E(a,b)       P1(b,deg0)
```


**P4(a,b,c)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(a,c)___                       _________SEMI(b,c)___
          /                     \                     /                     \
    ___JOIN(b)___            E(a,c)             ___JOIN(a)___            E(b,c)
   /             \                             /             \
P2(a,b)       E(b,c)                        P3(a,b)       E(a,c)
```


**P5(b,c,d)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(b,d)___                       _________SEMI(c,d)___
          /                     \                     /                     \
    ___JOIN(c)___            E(b,d)             ___JOIN(b)___            E(c,d)
   /             \                             /             \
P2(b,c)       E(c,d)                        P3(b,c)       E(b,d)
```


**P6(d,e,a)**


```text
    __JOIN(e)___
   /            \
E(d,e)       E(e,a)
```


**P7(a,b,c,d,e)**


```text
              _____________JOIN(a,d)____
             /                          \
     ____JOIN(b,c)____              P6(d,e,a)
    /                 \
P4(a,b,c)         P5(b,c,d)
```


Final: COUNT consumes `P7`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+2edges_disjoint/b4

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b4.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_2/b4.dl); executed SQL [b4.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/b4.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | MATERIALIZED |
| P2 | `R6f` | NOT MATERIALIZED |
| P3 | `R3__R4__R5__R6f_join` | NOT MATERIALIZED |
| P4 | `R1__R2__R3__R4__R5__R6__R6f_join` | NOT MATERIALIZED |
| P5 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(a,c)**


```text
DISTINCT
    |
P1(a,_,c)
```


**P3(c,d,e,a)**


```text
                       _________SEMI(a,c)___
                      /                     \
          _________JOIN(e)___            P2(a,c)
         /                   \
    __JOIN(d)___          E(e,a)
   /            \
E(c,d)       E(d,e)
```


**P4(a,b,c,d,e)**


```text
     ____JOIN(a,c)_____
    /                  \
P1(a,b,c)         P3(c,d,e,a)
```


**P5(a,b,c,d,e)**


```text
       ______SEMI(b,d)___
      /                  \
P4(a,b,c,d,e)         E(b,d)
```


Final: COUNT consumes `P5`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+2edges_disjoint/h9

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [9.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_2/9.dl); executed SQL [h9.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_2/h9.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `R1__R2__R6_by_R1` | MATERIALIZED |
| P3 | `R2f` | MATERIALIZED |
| P4 | `R2f__R3__R7_by_R2f` | NOT MATERIALIZED |
| P5 | `R4__R5_join` | NOT MATERIALIZED |
| P6 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(a,b,c)**


```text
                                                          __________UNION ALL_________________________________________________________
                                                         /                                                                            \
                                                  PROJECT(a,b,c)                                                               PROJECT(a,b,c)
                                                         |                                                                            |
                                                FILTER deg0 <= deg1                                                          FILTER deg1 < deg0
                                                         |                                                                            |
                                            _________SEMI(a,c)___                                                        _________SEMI(b,c)___
                                           /                     \                                                      /                     \
                           _____________JOIN(b)___            E(a,c)                                    _____________JOIN(a)___            E(b,c)
                          /                       \                                                    /                       \
          _____________JOIN(a)_____            E(b,c)                                  _____________JOIN(a)_____            E(a,c)
         /                         \                                                  /                         \
    __JOIN(b)_____            P1(a,deg1)                                         __JOIN(b)_____            P1(a,deg1)
   /              \                                                             /              \
E(a,b)       P1(b,deg0)                                                      E(a,b)       P1(b,deg0)
```


**P3(b,c)**


```text
DISTINCT
    |
P2(_,b,c)
```


**P4(b,c,d)**


```text
                                                           __________UNION ALL__________________________________________________________
                                                          /                                                                             \
                                                   PROJECT(b,c,d)                                                                PROJECT(b,c,d)
                                                          |                                                                             |
                                                 FILTER deg0 <= deg1                                                           FILTER deg1 < deg0
                                                          |                                                                             |
                                             _________SEMI(b,d)___                                                         _________SEMI(c,d)___
                                            /                     \                                                       /                     \
                            _____________JOIN(c)___            E(b,d)                                     _____________JOIN(b)___            E(c,d)
                           /                       \                                                     /                       \
           _____________JOIN(b)_____            E(c,d)                                   _____________JOIN(b)_____            E(b,d)
          /                         \                                                   /                         \
    ___JOIN(c)_____            P1(b,deg1)                                         ___JOIN(c)_____            P1(b,deg1)
   /               \                                                             /               \
P3(b,c)       P1(c,deg0)                                                      P3(b,c)       P1(c,deg0)
```


**P5(d,e,a)**


```text
    __JOIN(e)___
   /            \
E(d,e)       E(e,a)
```


**P6(a,b,c,d,e)**


```text
              _____________JOIN(a,d)____
             /                          \
     ____JOIN(b,c)____              P5(d,e,a)
    /                 \
P2(a,b,c)         P4(b,c,d)
```


Final: COUNT consumes `P6`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

### 5cycle+2edges_shared

#### 5cycle+2edges_shared/base

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [5cycle_3_baseline.dl](/data/Partitioned-Join-Flowlog/robustness/baseline/5cycle_3_baseline.dl); executed SQL [base.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/base.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `TriABC` | NOT MATERIALIZED |
| P2 | `TriACE` | NOT MATERIALIZED |
| P3 | `TriCDE` | NOT MATERIALIZED |
| P4 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(a,c,e)**


```text
          _________SEMI(a,e)___
         /                     \
    __JOIN(c)___            E(e,a)
   /            \
E(a,c)       E(c,e)
```


**P3(c,d,e)**


```text
          _________SEMI(c,e)___
         /                     \
    __JOIN(d)___            E(c,e)
   /            \
E(c,d)       E(d,e)
```


**P4(a,b,c,d,e)**


```text
              _____________JOIN(c,e)____
             /                          \
     ____JOIN(a,c)____              P3(c,d,e)
    /                 \
P1(a,b,c)         P2(a,c,e)
```


Final: COUNT consumes `P4`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+2edges_shared/b3

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b3.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_3/b3.dl); executed SQL [b3.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/b3.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | MATERIALIZED |
| P2 | `R6f` | NOT MATERIALIZED |
| P3 | `R5__R6f__R7_join` | MATERIALIZED |
| P4 | `R7f` | NOT MATERIALIZED |
| P5 | `R3__R4__R7f_join` | NOT MATERIALIZED |
| P6 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(a,c)**


```text
DISTINCT
    |
P1(a,_,c)
```


**P3(e,a,c)**


```text
          __________SEMI(c,e)___
         /                      \
    __JOIN(a)___             E(c,e)
   /            \
E(e,a)       P2(a,c)
```


**P4(c,e)**


```text
DISTINCT
    |
P3(e,_,c)
```


**P5(c,d,e)**


```text
          _________SEMI(c,e)___
         /                     \
    __JOIN(d)___            P4(c,e)
   /            \
E(c,d)       E(d,e)
```


**P6(a,b,c,d,e)**


```text
             ____________SEMI(a,c,e)____
            /                           \
     ____JOIN(c)____                P3(e,a,c)
    /               \
P1(a,b,c)       P5(c,d,e)
```


Final: COUNT consumes `P6`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+2edges_shared/h3

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [h3.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_3/h3.dl); executed SQL [h3.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/h3.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `InDeg` | MATERIALIZED |
| P3 | `Arc_o0_i1_L` | NOT MATERIALIZED |
| P4 | `Arc_o0_i1_H` | NOT MATERIALIZED |
| P5 | `R1__R2__R6_by_R6` | MATERIALIZED |
| P6 | `Arc_o1_i0_H` | NOT MATERIALIZED |
| P7 | `Arc_o1_i0_L` | NOT MATERIALIZED |
| P8 | `R5__R6__R7_by_R6` | NOT MATERIALIZED |
| P9 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(x,k)**

Degree preprocessing: `GROUP BY y; COUNT { E(x,y) }`.

**P3(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P2(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P4(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P2(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P5(a,b,c)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(b,c)___                       _________SEMI(a,b)___
          /                     \                     /                     \
    ___JOIN(a)___            E(b,c)             ___JOIN(c)___            E(a,b)
   /             \                             /             \
P3(a,c)       E(a,b)                        P4(a,c)       E(b,c)
```


**P6(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(x)_____
         /                         \
    __JOIN(y)_____            P2(x,deg1)
   /              \
E(x,y)       P1(y,deg0)
```


**P7(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(x)_____
         /                         \
    __JOIN(y)_____            P2(x,deg1)
   /              \
E(x,y)       P1(y,deg0)
```


**P8(e,a,c)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(c,e)___                       _________SEMI(a,e)___
          /                     \                     /                     \
    ___JOIN(a)___            E(c,e)             ___JOIN(c)___            E(e,a)
   /             \                             /             \
P6(a,c)       E(e,a)                        P7(a,c)       E(c,e)
```


**P9(a,b,c,d,e)**


```text
             ____________SEMI(a,c,e)____
            /                           \
     ____JOIN(c)____                P8(e,a,c)
    /               \
P5(a,b,c)       P5(c,d,e)
```


Final: COUNT consumes `P9`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+2edges_shared/b2

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b2.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_3/b2.dl); executed SQL [b2.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/b2.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | MATERIALIZED |
| P2 | `R1__R5__R6_join` | NOT MATERIALIZED |
| P3 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(a,b,e,c)**


```text
          _________JOIN(a)___
         /                   \
    __JOIN(a)___          E(a,c)
   /            \
E(a,b)       E(e,a)
```


**P3(a,b,c,d,e)**


```text
               ________________JOIN(c,e)____
              /                             \
     ____JOIN(a,b,c)_____               P1(c,d,e)
    /                    \
P1(a,b,c)           P2(a,b,e,c)
```


Final: COUNT consumes `P3`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+2edges_shared/h2

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [h2.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_3/h2.dl); executed SQL [h2.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_3/h2.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `Arc_o0_o1_H` | NOT MATERIALIZED |
| P3 | `Arc_o0_o1_L` | NOT MATERIALIZED |
| P4 | `R1__R2__R6_by_R1` | MATERIALIZED |
| P5 | `InDeg` | MATERIALIZED |
| P6 | `Arc_o0_i1_L` | NOT MATERIALIZED |
| P7 | `Arc_o1_i0_H` | NOT MATERIALIZED |
| P8 | `R6f` | MATERIALIZED |
| P9 | `Arc_o1_i0_L` | NOT MATERIALIZED |
| P10 | `R5__R6f__R7_by_R6f` | MATERIALIZED |
| P11 | `R7f` | MATERIALIZED |
| P12 | `Arc_o0_i1_H` | NOT MATERIALIZED |
| P13 | `R3__R4__R7f_by_R7f` | NOT MATERIALIZED |
| P14 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P3(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P4(a,b,c)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(a,c)___                       _________SEMI(b,c)___
          /                     \                     /                     \
    ___JOIN(b)___            E(a,c)             ___JOIN(a)___            E(b,c)
   /             \                             /             \
P2(a,b)       E(b,c)                        P3(a,b)       E(a,c)
```


**P5(x,k)**

Degree preprocessing: `GROUP BY y; COUNT { E(x,y) }`.

**P6(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P5(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P7(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(x)_____
         /                         \
    __JOIN(y)_____            P5(x,deg1)
   /              \
E(x,y)       P1(y,deg0)
```


**P8(a,c)**


```text
DISTINCT
    |
P4(a,_,c)
```


**P9(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(x)_____
         /                         \
    __JOIN(y)_____            P5(x,deg1)
   /              \
E(x,y)       P1(y,deg0)
```


**P10(e,a,c)**


```text
                                         __________UNION ALL________________________________________
                                        /                                                           \
                           _________SEMI(c,e)___                                       _________SEMI(a,e)___
                          /                     \                                     /                     \
            ___________JOIN(a)___            E(c,e)                     ___________JOIN(c)___            E(e,a)
           /                     \                                     /                     \
    ___SEMI(a,c)___           E(e,a)                            ___SEMI(a,c)___           E(c,e)
   /               \                                           /               \
P7(a,c)         P8(a,c)                                     P9(a,c)         P8(a,c)
```


**P11(c,e)**


```text
 DISTINCT
     |
P10(e,_,c)
```


**P12(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P5(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P13(c,d,e)**


```text
                                          __________UNION ALL__________________________________________
                                         /                                                             \
                            _________SEMI(d,e)___                                         _________SEMI(c,d)___
                           /                     \                                       /                     \
            ____________JOIN(c)___            E(d,e)                      ____________JOIN(e)___            E(c,d)
           /                      \                                      /                      \
    ___SEMI(c,e)____           E(c,d)                             ___SEMI(c,e)____           E(d,e)
   /                \                                            /                \
P6(c,e)         P11(c,e)                                     P12(c,e)         P11(c,e)
```


**P14(a,b,c,d,e)**


```text
             _____________SEMI(a,c,e)_____
            /                             \
     ____JOIN(c)_____                P10(e,a,c)
    /                \
P4(a,b,c)       P13(c,d,e)
```


Final: COUNT consumes `P14`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

### 5cycle+3edges

#### 5cycle+3edges/base

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [5cycle_4_baseline.dl](/data/Partitioned-Join-Flowlog/robustness/baseline/5cycle_4_baseline.dl); executed SQL [base.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_4/base.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `TriABC` | NOT MATERIALIZED |
| P2 | `TriBCD` | NOT MATERIALIZED |
| P3 | `TriCDE` | NOT MATERIALIZED |
| P4 | `TriACE` | NOT MATERIALIZED |
| P5 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(b,c,d)**


```text
          _________SEMI(b,d)___
         /                     \
    __JOIN(c)___            E(b,d)
   /            \
E(b,c)       E(c,d)
```


**P3(c,d,e)**


```text
          _________SEMI(c,e)___
         /                     \
    __JOIN(d)___            E(c,e)
   /            \
E(c,d)       E(d,e)
```


**P4(a,c,e)**


```text
          _________SEMI(a,e)___
         /                     \
    __JOIN(c)___            E(e,a)
   /            \
E(a,c)       E(c,e)
```


**P5(a,b,c,d,e)**


```text
                                _____________SEMI(a,c,e)____
                               /                            \
              _____________JOIN(c,d)____                P4(a,c,e)
             /                          \
     ____JOIN(b,c)____              P3(c,d,e)
    /                 \
P1(a,b,c)         P2(b,c,d)
```


Final: COUNT consumes `P5`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+3edges/b5

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b5.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_4/b5.dl); executed SQL [b5.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_4/b5.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | MATERIALIZED |
| P2 | `R4__R5_join` | NOT MATERIALIZED |
| P3 | `R1__R2__R3__R4__R5__R6__R7_join` | NOT MATERIALIZED |
| P4 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(d,e,a)**


```text
    __JOIN(e)___
   /            \
E(d,e)       E(e,a)
```


**P3(a,b,c,d,e)**


```text
              _____________JOIN(a,d)____
             /                          \
     ____JOIN(b,c)____              P2(d,e,a)
    /                 \
P1(a,b,c)         P1(b,c,d)
```


**P4(a,b,c,d,e)**


```text
       ______SEMI(c,e)___
      /                  \
P3(a,b,c,d,e)         E(c,e)
```


Final: COUNT consumes `P4`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+3edges/h2

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [h2.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_4/h2.dl); executed SQL [h2.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_4/h2.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `Arc_o0_o1_H` | NOT MATERIALIZED |
| P3 | `Arc_o0_o1_L` | NOT MATERIALIZED |
| P4 | `R2__R3__R7_by_R2` | MATERIALIZED |
| P5 | `R1__R2__R3__R4__R6__R7__R8_join` | NOT MATERIALIZED |
| P6 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P3(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P4(b,c,d)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(b,d)___                       _________SEMI(c,d)___
          /                     \                     /                     \
    ___JOIN(c)___            E(b,d)             ___JOIN(b)___            E(c,d)
   /             \                             /             \
P2(b,c)       E(c,d)                        P3(b,c)       E(b,d)
```


**P5(a,b,c,d,e)**


```text
              _____________JOIN(c,d)____
             /                          \
     ____JOIN(b,c)____              P4(c,d,e)
    /                 \
P4(a,b,c)         P4(b,c,d)
```


**P6(a,b,c,d,e)**


```text
       ______SEMI(a,e)___
      /                  \
P5(a,b,c,d,e)         E(e,a)
```


Final: COUNT consumes `P6`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

### 5cycle+4edges

#### 5cycle+4edges/base

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [5cycle_5_baseline.dl](/data/Partitioned-Join-Flowlog/robustness/baseline/5cycle_5_baseline.dl); executed SQL [base.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_5/base.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `T` | MATERIALIZED |
| P2 | `TriABC` | NOT MATERIALIZED |
| P3 | `TriADC` | NOT MATERIALIZED |
| P4 | `TriADE` | NOT MATERIALIZED |
| P5 | `ThreeTri` | NOT MATERIALIZED |
| P6 | `Result` | streamed final expression |

**P1(x,y,z)**


```text
    __JOIN(y)___
   /            \
E(x,y)       E(y,z)
```


**P2(a,b,c)**


```text
     ____SEMI(a,c)___
    /                \
P1(a,b,c)         E(a,c)
```


**P3(a,c,d)**


```text
     ____SEMI(a,d)___
    /                \
P1(a,c,d)         E(d,a)
```


**P4(a,d,e)**


```text
     ____SEMI(a,d)___
    /                \
P1(d,e,a)         E(d,a)
```


**P5(a,b,c,d,e)**


```text
              _____________JOIN(a,d)____
             /                          \
     ____JOIN(a,c)____              P4(a,d,e)
    /                 \
P2(a,b,c)         P3(a,c,d)
```


**P6(a,b,c,d,e)**


```text
                  __________SEMI(b,d)___
                 /                      \
       ______SEMI(c,e)___            E(b,d)
      /                  \
P5(a,b,c,d,e)         E(c,e)
```


Final: COUNT consumes `P6`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+4edges/b5

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b5.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_5/b5.dl); executed SQL [b5.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_5/b5.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | MATERIALIZED |
| P2 | `R1__R2__R3__R6__R7_join` | MATERIALIZED |
| P3 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(a,b,c,d)**


```text
     ____JOIN(b,c)____
    /                 \
P1(a,b,c)         P1(b,c,d)
```


**P3(a,b,c,d,e)**


```text
      _____JOIN(a,c,d)_____
     /                     \
P2(a,b,c,d)           P2(c,d,e,a)
```


Final: COUNT consumes `P3`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+4edges/h4

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [h4.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_5/h4.dl); executed SQL [h4.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_5/h4.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `Arc_o0_o1_H` | NOT MATERIALIZED |
| P3 | `Arc_o0_o1_L` | NOT MATERIALIZED |
| P4 | `R1__R2__R6_by_R1` | MATERIALIZED |
| P5 | `R1__R2__R3__R4__R5__R6__R7__R9_join` | NOT MATERIALIZED |
| P6 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P3(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P4(a,b,c)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(a,c)___                       _________SEMI(b,c)___
          /                     \                     /                     \
    ___JOIN(b)___            E(a,c)             ___JOIN(a)___            E(b,c)
   /             \                             /             \
P2(a,b)       E(b,c)                        P3(a,b)       E(a,c)
```


**P5(a,b,c,d,e)**


```text
              _____________JOIN(a,d)____
             /                          \
     ____JOIN(b,c)____              P4(d,e,a)
    /                 \
P4(a,b,c)         P4(b,c,d)
```


**P6(a,b,c,d,e)**


```text
       ______SEMI(c,e)___
      /                  \
P5(a,b,c,d,e)         E(c,e)
```


Final: COUNT consumes `P6`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5cycle+4edges/b2

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b2.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5cycle_5/b2.dl); executed SQL [b2.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5cycle_5/b2.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | MATERIALIZED |
| P2 | `R6f` | NOT MATERIALIZED |
| P3 | `R3__R6f__R9_join` | MATERIALIZED |
| P4 | `R9f` | NOT MATERIALIZED |
| P5 | `R4__R5__R9f_join` | NOT MATERIALIZED |
| P6 | `R1__R2__R3__R4__R5__R6__R6f__R9__R9f_join` | NOT MATERIALIZED |
| P7 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(a,c)**


```text
DISTINCT
    |
P1(a,_,c)
```


**P3(c,d,a)**


```text
          __________SEMI(a,d)___
         /                      \
    __JOIN(c)___             E(d,a)
   /            \
E(c,d)       P2(a,c)
```


**P4(d,a)**


```text
DISTINCT
    |
P3(_,d,a)
```


**P5(d,e,a)**


```text
          _________SEMI(a,d)___
         /                     \
    __JOIN(e)___            P4(d,a)
   /            \
E(d,e)       E(e,a)
```


**P6(a,b,c,d,e)**


```text
              _____________JOIN(a,d)____
             /                          \
     ____JOIN(a,c)____              P5(d,e,a)
    /                 \
P1(a,b,c)         P3(c,d,a)
```


**P7(a,b,c,d,e)**


```text
                  __________SEMI(c,e)___
                 /                      \
       ______SEMI(b,d)___            E(c,e)
      /                  \
P6(a,b,c,d,e)         E(b,d)
```


Final: COUNT consumes `P7`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

### 5clique

#### 5clique/base

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [5clique_baseline.dl](/data/Partitioned-Join-Flowlog/robustness/baseline/5clique_baseline.dl); executed SQL [base.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5clique/base.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `T` | MATERIALIZED |
| P2 | `TriABC` | NOT MATERIALIZED |
| P3 | `TriADC` | NOT MATERIALIZED |
| P4 | `TriADE` | NOT MATERIALIZED |
| P5 | `ThreeTri` | NOT MATERIALIZED |
| P6 | `Result` | streamed final expression |

**P1(x,y,z)**


```text
    __JOIN(y)___
   /            \
E(x,y)       E(y,z)
```


**P2(a,b,c)**


```text
     ____SEMI(a,c)___
    /                \
P1(a,b,c)         E(a,c)
```


**P3(a,c,d)**


```text
     ____SEMI(a,d)___
    /                \
P1(a,c,d)         E(d,a)
```


**P4(a,d,e)**


```text
     ____SEMI(a,d)___
    /                \
P1(d,e,a)         E(d,a)
```


**P5(a,b,c,d,e)**


```text
              _____________JOIN(a,d)____
             /                          \
     ____JOIN(a,c)____              P4(a,d,e)
    /                 \
P2(a,b,c)         P3(a,c,d)
```


**P6(a,b,c,d,e)**


```text
                                 __________SEMI(b,d)___
                                /                      \
                  __________SEMI(c,e)___            E(b,d)
                 /                      \
       ______SEMI(b,e)___            E(c,e)
      /                  \
P5(a,b,c,d,e)         E(e,b)
```


Final: COUNT consumes `P6`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5clique/b4

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b4.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5clique/b4.dl); executed SQL [b4.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5clique/b4.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R2__R6_join` | MATERIALIZED |
| P2 | `R1__R2__R3__R6__R7_join` | NOT MATERIALIZED |
| P3 | `R1__R2__R3__R6__R7__R9_join` | MATERIALIZED |
| P4 | `R1__R2__R3__R4__R5__R6__R7__R8__R9_join` | NOT MATERIALIZED |
| P5 | `Result` | streamed final expression |

**P1(a,b,c)**


```text
          _________SEMI(a,c)___
         /                     \
    __JOIN(b)___            E(a,c)
   /            \
E(a,b)       E(b,c)
```


**P2(a,b,c,d)**


```text
     ____JOIN(b,c)____
    /                 \
P1(a,b,c)         P1(b,c,d)
```


**P3(a,b,c,d)**


```text
      _____SEMI(a,d)___
     /                 \
P2(a,b,c,d)         E(d,a)
```


**P4(a,b,c,d,e)**


```text
      _____JOIN(a,c,d)_____
     /                     \
P3(a,b,c,d)           P3(c,d,e,a)
```


**P5(a,b,e,c,d)**


```text
    __JOIN(b,e)______
   /                 \
E(e,b)         P4(a,b,c,d,e)
```


Final: COUNT consumes `P5`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5clique/h4

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [h4.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5clique/h4.dl); executed SQL [h4.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5clique/h4.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `Arc_o0_o1_H` | NOT MATERIALIZED |
| P3 | `Arc_o0_o1_L` | NOT MATERIALIZED |
| P4 | `R1__R2__R6_by_R1` | MATERIALIZED |
| P5 | `InDeg` | MATERIALIZED |
| P6 | `R1__R2__R3__R6__R7_by_R1__R2__R6` | NOT MATERIALIZED |
| P7 | `R1__R2__R3__R4__R5__R6__R7__R9_join` | NOT MATERIALIZED |
| P8 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P3(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P4(a,b,c)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(a,c)___                       _________SEMI(b,c)___
          /                     \                     /                     \
    ___JOIN(b)___            E(a,c)             ___JOIN(a)___            E(b,c)
   /             \                             /             \
P2(a,b)       E(b,c)                        P3(a,b)       E(a,c)
```


**P5(x,k)**

Degree preprocessing: `GROUP BY y; COUNT { E(x,y) }`.

**P6(a,b,c,d)**


```text
                                       PROJECT(a,b,c,d)
                                               |
                                      FILTER deg0 <= deg1
                                               |
                              _____________JOIN(b,c)____
                             /                          \
             _____________JOIN(a)_____              P4(b,c,d)
            /                         \
     ____JOIN(b)_____            P5(a,deg1)
    /                \
P4(a,b,c)       P1(b,deg0)
```


**P7(a,b,c,d,e)**


```text
      _____JOIN(a,d)____
     /                  \
P6(a,b,c,d)         P4(d,e,a)
```


**P8(a,b,e,c,d)**


```text
                                 __________UNION ALL__________________________________________________________________________________________________
                                /                                                                                                                     \
           _________________SEMI(c,e)___                                                                                                     PROJECT(a,b,e,c,d)
          /                             \                                                                                                             |
    __JOIN(b,e)______                E(c,e)                                                                                                  FILTER deg1 < deg0
   /                 \                                                                                                                                |
E(e,b)         P7(a,b,c,d,e)                                                                                                        ______________SEMI(c,e)___
                                                                                                                                   /                          \
                                                                                                                    __________SEMI(b,c,d)____              E(c,e)
                                                                                                                   /                         \
                                                                                                   ____________SEMI(b,e)___              P4(b,c,d)
                                                                                                  /                        \
                                                                                  _____________JOIN(a)____              E(e,b)
                                                                                 /                        \
                                                                 _____________JOIN(a)_____            P4(d,e,a)
                                                                /                         \
                                                         ____JOIN(b)_____            P5(a,deg1)
                                                        /                \
                                                    P4(a,b,c)       P1(b,deg0)
```


Final: COUNT consumes `P8`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

### 5starfish

#### 5starfish/b3

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [b3.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5starfish/b3.dl); executed SQL [b3.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5starfish/b3.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `R1__R6__R7_join` | MATERIALIZED |
| P2 | `R1__R2__R6__R7__R8_join` | MATERIALIZED |
| P3 | `Result` | streamed final expression |

**P1(a,b,f)**


```text
          _________SEMI(b,f)___
         /                     \
    __JOIN(a)___            E(b,f)
   /            \
E(a,b)       E(a,f)
```


**P2(a,b,c,f)**


```text
     ____JOIN(b,f)____
    /                 \
P1(a,b,f)         P1(b,c,f)
```


**P3(a,b,e,f,c,d)**


```text
                _____________JOIN(a,c,f)_____
               /                             \
      _____JOIN(e,f)____                P2(a,b,c,f)
     /                  \
P2(c,d,e,f)         P1(e,a,f)
```


Final: COUNT consumes `P3`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

#### 5starfish/h1

Named definitions below use native predicate-local variables. A call such as P2(d,e,a) retains that exact argument permutation; it is not an unrestricted table merge. `E(x,y)` is the historical physical Arc edge set. Each complete multi-rule producer shows all of its branches; named definitions make the actual producer DAG finite.

Source [h1.dl](/data/Partitioned-Join-Flowlog/robustness/hand_selected_split/5starfish/h1.dl); executed SQL [h1.sql](/users/yp_wei/wcoj_by_sql/benchmarks/test_5cycle/upstream_results/sql/5starfish/h1.sql).

| Name | Original predicate | Hint |
|---|---|---|
| P1 | `OutDeg` | MATERIALIZED |
| P2 | `InDeg` | MATERIALIZED |
| P3 | `Arc_o0_i1_L` | NOT MATERIALIZED |
| P4 | `Arc_o0_i1_H` | NOT MATERIALIZED |
| P5 | `R3__R8__R9_by_R8` | MATERIALIZED |
| P6 | `R10__R3__R4__R8__R9_join` | NOT MATERIALIZED |
| P7 | `Arc_o0_o1_L` | NOT MATERIALIZED |
| P8 | `Arc_o0_o1_H` | NOT MATERIALIZED |
| P9 | `R1__R6__R7_by_R1` | MATERIALIZED |
| P10 | `R1__R2__R6__R7__R8_join` | NOT MATERIALIZED |
| P11 | `Result` | streamed final expression |

**P1(x,k)**

Degree preprocessing: `GROUP BY x; COUNT { E(x,y) }`.

**P2(x,k)**

Degree preprocessing: `GROUP BY y; COUNT { E(x,y) }`.

**P3(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P2(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P4(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P2(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P5(c,d,f)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(d,f)___                       _________SEMI(c,d)___
          /                     \                     /                     \
    ___JOIN(c)___            E(d,f)             ___JOIN(f)___            E(c,d)
   /             \                             /             \
P3(c,f)       E(c,d)                        P4(c,f)       E(d,f)
```


**P6(e,f,c,d)**


```text
     ____JOIN(d,f)____
    /                 \
P5(d,e,f)         P5(c,d,f)
```


**P7(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg0 <= deg1
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P8(x,y)**


```text
                    PROJECT(x,y)
                          |
                 FILTER deg1 < deg0
                          |
          _____________JOIN(y)_____
         /                         \
    __JOIN(x)_____            P1(y,deg1)
   /              \
E(x,y)       P1(x,deg0)
```


**P9(a,b,f)**


```text
                         __________UNION ALL________________________
                        /                                           \
           _________SEMI(b,f)___                       _________SEMI(a,f)___
          /                     \                     /                     \
    ___JOIN(a)___            E(b,f)             ___JOIN(b)___            E(a,f)
   /             \                             /             \
P7(a,b)       E(a,f)                        P8(a,b)       E(b,f)
```


**P10(a,b,c,f)**


```text
     ____JOIN(b,f)____
    /                 \
P9(a,b,f)         P9(b,c,f)
```


**P11(a,b,e,f,c,d)**


```text
                _____________JOIN(a,c,f)______
               /                              \
      _____JOIN(e,f)____                P10(a,b,c,f)
     /                  \
P6(e,f,c,d)         P5(e,a,f)
```


Final: COUNT consumes `P11`. Degree-attachment joins are shown in the routing definitions; tagged routing can share only an identical complete positive body while retaining the complementary guards. Physical MATERIALIZED route CTE names remain available in the linked SQL.

## Evidence and audit scope

The current conversation was scanned for original claims, later corrections and deleted experiment references. Saved SQL, plan documents, run summaries, source hashes and report metadata were then used to recover plan identities and ordering. The historical native library independently checked all 28 selected source/SQL pairs and all 176 reachable rule branches against the original records. The five-cycle and robustness sections retain their explicit uncertainties rather than filling missing measurements with estimates.

The original inventory was read-only. Its `5cycle+1edge` two-case correction appends a new, separately recorded benchmark campaign and fixture validation; the `5cycle+1edge` section also includes the previously selected automatic LPBound plan. Report generation itself reads saved artifacts and changes no frozen SQL, plan, or result records. OOM, timeout, incomplete and unverified measurements remain failures or qualified observations. Performance is not inferred from an LP work score.
