# Exercise 9: The dashboard, on demand

## 1. My design

### What was wrong with the example

First I ran the example and looked at *SCALES* to see where each panel spends its work:

| Panel | What it mostly does | Values checked to find the rows | Records read |
|---|---|---|---|
| Crash report | **finding** a few rows (runs **REGEXP_LIKE** on every **content**) | 2,172,949 | 10,725 |
| Error rate | **counting** every record (no **WHERE** at all) | 0 | 2,120,000 |

The example failed **FAST** and **SCALES**. Fresh, correct and new questions were fine.

- The crash report checked about 2.17 million values just to find 10,725 rows, so around 0.5 % of what it
  looked at was actually useful.
- The error rate read every single record, every time.
- Alone, the crash report took 1,298 ms and the error rate 76 ms. With 50 screens asking at once, they fought
  over Pinot's 2 cores, the queries piled up, almost all answers took over 5 s, and **check_all** had to stop the
  screens after 8 s.

So the two panels have different problems: one is a **search** problem, the other is a **counting** problem.

### Where I put the work

I moved the work of **both panels from "when a screen asks" to "when a record arrives"**, inside the table
**logs** (Hint 3, option B):

- **Ingestion transforms** add two columns to each record, once, when Pinot reads it from Kafka:
  - **interval_start**: which 10-second interval the record belongs to;
  - **severe_crash**: 1 if the record mentions a crash and is High or Critical, otherwise 0.
- A **star-tree index** on **interval_start, status, severe_crash, user_id** stores **COUNT(*)** already added up
  for every combination of those columns. Pinot builds it when it finishes (seals) a segment.

What that does for each panel:

- **Crash report:** the expensive part was *finding* the rows, because the regex ran on every record on every
  refresh. Now the regex runs only once per record, when it arrives. The query just asks for
  **severe_crash = 1** and groups by **interval_start, user_id**, and Pinot gets the counts from the star-tree.
- **Error rate:** the expensive part was *counting* everything. About 2,000 records per second end up in only
  3 groups per interval (one per status), so it's much cheaper to keep the counts ready than to count millions
  of records again on every refresh.

The raw records are still in **logs**, so new questions still work.

```sql
-- crash report
SELECT interval_start, user_id, COUNT(*) AS crash_count
FROM logs
WHERE severe_crash = 1
GROUP BY interval_start, user_id
HAVING COUNT(*) > 2
LIMIT 100000

-- error rate
SELECT interval_start, status, COUNT(*) AS records
FROM logs
GROUP BY interval_start, status
LIMIT 100000
```

### What it got me

| | Example | Mine |
|---|---|---|
| Crash report, p95 with 50 screens | 5,000 ms (gave up) | **18 ms** |
| Error rate, p95 with 50 screens | 5,000 ms (gave up) | **10 ms** |
| Crash report alone | 1,298 ms | 17 ms |
| Error rate alone | 76 ms | 9 ms |
| Crash report, records touched per query | 2,183,674 | **154,049** |
| Error rate, records touched per query | 2,120,000 | **140,264** |

Both panels went from over 2 million records per query to around 150,000, well under the 1,000,000 limit. The
crash report got about 76× faster on its own, and nothing piles up anymore: all 450 refreshes were answered.

### The alternative I didn't pick: indexes on the raw records (option A)

I could have put an inverted index on **severity** and a text index on **content** and used
**TEXT_MATCH(content, 'crash')**. That would fix the crash report, because an index is great at *finding* rows.
But it does nothing for the error rate. That panel has no **WHERE**, so it would still read and count every
record. An index finds rows, it doesn't count them. The error rate would keep touching the whole log and fail
*SCALES* more and more as the log grows.

I also skipped a separate rollup table (option C). It would fix the counting just as well, but Pinot would
read the topic twice and I'd have two tables to keep in sync. The star-tree gives me the same ready-made counts
inside the one table I need anyway.

### What it costs

- **Space:** **logs** keeps every raw record plus the two new columns, and each finished segment also has its
  star-tree. Mine: 2,360,000 rows and 475 MB of finished segments. The example: 2,240,000 rows and 450 MB.
  (Mine had read more records by then, because the check ran after the example's live records.) So the extra
  cost is small.
- **Work when records arrive:** every record runs the two transforms, including one regex.
- **The newest data isn't counted ahead of time:** the star-tree only exists for finished segments. The
  segments Pinot is still filling get read record by record. That's most of the ~150,000 records each query
  still touches.
- **The rule is baked in:** **severe_crash** is computed when a record arrives. If the rule changes later,
  records that were already read keep the old value.

### If they want a new panel next month (crashes of *any* severity)

**severe_crash** only marks *severe* crashes, so the star-tree can't answer that. I'd have to:

1. add a new column, e.g. **any_crash** (just **regexp_like(content, '(?i)crash')**), to the schema and the
   transforms;
2. add it to the star-tree's **dimensionsSplitOrder**;
3. recreate the table so Pinot reads the whole topic again and fills the new column for old records too.
   Otherwise only new records would have it.

Until then, the panel could run on the raw records with **REGEXP_LIKE**, like the example's crash report. It
would be correct, just slow.

## 2. Inside Pinot

### How much less work my faster panel does (**ui-stats.png**)

![Query stats](ui-stats.png)

The crash report gained the most (1,298 ms → 17 ms alone), so that's the one I looked at. I ran it in the
Query Console right after **check_all**, once in my version and once in the example's version:

| | Example | Mine |
|---|---|---|
| **timeUsedMs** (how long it took) | 1,366 ms | **22 ms** |
| **numDocsScanned** (records it read) | 18,787 | 18,080 |

So in the console my version was about 62× faster (1,366 ms → 22 ms), even though both read about the same number of records (around 18,000). Both queries went through the same 25 segments, 4 of them still being filled. The big difference is in *finding* the rows. In **check_all**, the example checked 2,172,949 values to find
them, and mine only 140,000, about 15× fewer. Most of what mine still checks comes from the newest segments,
the ones Pinot is still filling. Those don't have a star-tree yet, so Pinot has to go through them record by
record.

### Which part of the plan does the work (**ui-plan.png**)

![Query plan](ui-plan.png)

You read the plan from the bottom up. In my query, the step at the bottom is **FILTER_STARTREE_INDEX**. That
means Pinot doesn't go through the records to find the crashes: it goes into the star-tree and picks up counts
that were already added up. Above it, **PROJECT(count__*, user_id, interval_start)** shows it reads the
ready-made **count__*** values, and **GROUP_BY** just adds them up per interval and user. At the top,
**BROKER_REDUCE** applies the **HAVING count(*) > 2**.

**PLAN_START(numSegmentsForThisPlan:21)** says this plan was used for 21 of the 25 segments: the finished ones.
The other 4 are the segments Pinot is still filling. They don't have a star-tree yet, so Pinot reads those
record by record. That's where most of the work my query still does comes from.

The example's crash report has no star-tree to use, so it has to check **content** with the regex in every
record of every segment.

### Where Pinot remembers how far it has read (**ui-segment.png**)

![Segment metadata](ui-segment.png)

Each finished segment writes down which Kafka records it holds. The segment **logs__0__0__20261216T1415Z** is
from partition **0** (the first number in the name) and is the first segment of that partition (the second
number). Its metadata says **segment.realtime.startOffset = 0** and **segment.realtime.endOffset = 100000**:
it holds the records at offsets 0 to 99,999 of partition 0, exactly 100,000 records (**Total Docs: 100,000**,
21.12 MB). The next segment of partition 0 starts at offset 100,000. Pinot doesn't keep a separate
bookmark file and doesn't use a Kafka consumer group. The "where did I stop" info is stored right next to the
data. If Pinot restarts, it just looks at the last finished segment, continues after it, and reads the
unfinished part again.

That's the **lake** idea from Exercise 7: the progress is saved together with the records. (Spark's
checkpoint in Exercise 8 was more like the **state file**: progress saved somewhere else.) Since the data and
the offsets are saved together, they can't get out of sync, so nothing gets lost or counted twice.

### Why late records just work, and what that costs

Pinot doesn't compute anything ahead of time. Every time a screen asks, it counts over everything it has read
so far. So a late record is just one more row: the next time someone asks, it gets counted in the right
interval. Pinot never has to decide "this interval is finished", so it doesn't need a watermark.

How that compares to Exercise 8:

- **Exercise 8** computed the crash report ahead of time and sent each alert once. To do that it had to
  *wait* (the watermark) until an interval was done, and anything that came later than that was thrown away.
- **Exercise 9** never waits and never throws anything away. In my run, 6,019 of the 120,000 live records
  were late (by up to 30 s), and both panels were still 100 % right. The catch: Pinot does the work **again on
  every refresh**. 50 screens every 5 s is 10 queries per second for each panel, even if nothing changed.
  That's why every query has to be cheap, and why I let Pinot count ahead of time with the star-tree.
- Pinot also only answers when it's asked. It never sends alerts on its own, so if no screen is open, nobody
  finds out about a new crash.

## 3. Output of **check_all**

```
tables logs created; Pinot reads the topic `logs` (2,240,000 records) into them
  ...   0 s  records read: logs: starting
  ...  15 s  records read: logs: 877,435
  ...  31 s  records read: logs: 2,000,000
  ... all of the topic read after 40 s
   44 s  writing 2,000 live records/s into `logs` for 60 s; from 5 s on, 50 screens refresh the dashboard every 5 s (10 refreshes/s, both panels)
   94 s  450 dashboard refreshes done; waiting for the last answers
  104 s  120,000 live records written (6,019 late); waiting until Pinot has read them

THE CHECK: Pinot read the topic (2,240,000 records before the check) into logs in 40 s;
           then 120,000 live records in 60 s, 6,019 of them late (by up to 30 s),
           while 50 screens refreshed the dashboard every 5 s (10 refreshes/s, both panels).
THE TRUTH: counted over every live record written, late ones included, in 5 complete 10-second intervals:
           154 problems (crash report) and 15 rows (error rate).

FAST: each panel answers in at most 100 ms (p95), at 10 refreshes/s
  crash report: time per answer, 50 screens refreshing      p50 12 ms · p95 18 ms             MET
    time per answer alone (one query, nothing else running) 17 ms
  error rate: time per answer, 50 screens refreshing        p50 6 ms · p95 10 ms              MET
    time per answer alone (one query, nothing else running) 9 ms

SCALES: each panel touches at most 1,000,000 records per query (scanned to find the rows + read),
        so that it stays fast when the log grows
  crash report: records touched per query                   154,049                           MET
    values scanned to find the rows (filter)                140,000
    records read (the rows found)                           14,049
    values read to count them (aggregate)                   37,421
  error rate: records touched per query                     140,264                           MET
    values scanned to find the rows (filter)                0
    records read (the rows found)                           140,264
    values read to count them (aggregate)                   280,792

FRESH: a record counts on the dashboard at most 5 s after it was written (p95)
  delay until a live record counts (error rate)             p50 0.1 s · p95 0.1 s             MET

CORRECT: at least 99 % of the rows of each panel right, late records included
  crash report: rows right                                  154 of 154 (100.0 %)              MET
  error rate: rows right                                    15 of 15 (100.0 %)                MET

NEW QUESTIONS: answered from the table `logs` within 5 s, without changing any table
  what happened to one user? (their last 20 failures)       8 ms                              MET
  which IP addresses caused the most vulnerability alerts?  804 ms                            MET

COST: what the tables store
  logs: rows                                                2,360,000
  logs: size of its sealed segments                         475 MB

RESULT: fast · scales · fresh · correct · new questions answered
```

**Result:** all five requirements met. Crash report p95 18 ms and error rate p95 10 ms (limit 100 ms), about
150,000 records touched per query (limit 1,000,000), fresh after 0.1 s (limit 5 s), 100 % correct on both
panels, and both new questions answered (8 ms and 804 ms, limit 5 s).
