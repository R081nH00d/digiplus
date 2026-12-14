DGP1.eyJ2IjoxLCJyIjoiMjMyMDE3IiwibiI6Ikphc3dpbiBKYWltb24gQ2hlcml5YW1wYXJtYmlsIiwicyI6MTc5NzIyNzY3NDg0NCwiYSI6eyJhMiI6IjczMDQwLjI3IiwiYTEiOiIyNzM1MTciLCJhMyI6IjE4IiwiYTQiOiI0Mi4wOCIsImE1IjoiTUg4ODU0LTMsTUg0MzYwLTMgLE1IODM1NS0xLCBNSDIyOTItMSAsTUg3NDE0LTMsIE1INjg3NS0xIiwiYTciOiIxNSIsImE2IjoiNzMsMDQzLjMwIn0sInQiOnsiYTIiOls2OTA5MTk4LDY5MDkxOThdLCJhMSI6WzY5MTczMDAsNjkxNzMwMF0sImEzIjpbNjkyMjE2Myw2OTIyMjk5XSwiYTQiOls2OTI2NzM1LDY5Mjg3NzhdLCJhNSI6WzY5MzYzMTAsNjk1NDE5OF0sImE3IjpbOTQwNjE2MSw5NDA2MjQ2XSwiYTYiOls5NzA4ODkxLDk3MDg4OTFdfSwiY3IiOjY5NjgyNTksImciOjk4MjAzNDN9.ao40wn

# Network Shift Console

Offline replay and browser console for the supplied 5-minute network counter feed. The feed is streamed into a temporary SQLite database, duplicate readings are resolved, and work is split across four processes. The pipeline detects outage windows and sleeping-cell candidates, then creates a self-contained HTML console.

## Run

Requires Python 3.11 or newer. No extra packages or network access are needed.

    python pipeline.py
    python -m unittest -v
    python verify.py

Open index.html directly in a browser. The generated index.html embeds the report and runs in a browser without a backend. report.json contains the machine-readable output. Both files are recreated on each run.

## How to check the dashboard

The four unit tests exercise small examples with known answers. The separate verify.py script reads the three supplied CSVs and checks report.json without calling the pipeline. It uses SQLite window functions to rank duplicates and calculate traffic. It compares each of the 576 traffic values, then groups consecutive down readings by shared site and overlapping slots and checks the affected cells, times and tickets. It also checks the mean PRB using the same vendor conversion assumption. The verifier expects the supplied feed, where all rows fall within the two-hour limit.

Try searching for MH1144 in index.html. On December 9, 2026, two cells went down at 03:40 IST and the third at 03:45. All three outage periods ended at 04:10. Their overlap produces one incident, fully covered by CHG-51925 from 02:00 to 04:30 IST.

Search for MH8854-3 to see a different case. On December 8 from 10:35 to 15:25 IST, all 57 observed readings showed full availability, zero connections and zero traffic. One slot was missing. The same 57 slots a day earlier carried 44.36 GB. The verifier checks the evidence for each reported suspect. It cannot establish whether the six alerts exactly match the planted cases.

## Findings in the supplied data

- 279,029 raw rows, 273,517 winning cell/interval readings, and 5,512 duplicate rows resolved by greatest ingest_seq.
- The winning feed covers 576 five-minute slots from December 7, 2026 00:00 UTC through December 8, 2026 23:55 UTC. In Asia/Kolkata, that is December 7 05:30 through December 9 05:25 IST.
- Total traffic is 73,040,268,378,979 bytes, about 73.04 decimal TB.
- The data dictionary defines PRB as a percentage from 0 to 100. Observed CHARLIE values top out at 0.995, whereas ALPHA and BRAVO top out at 99.5. Based on the observed vendor distributions, CHARLIE values are multiplied by 100 before averaging. The overall mean is approximately 42.08% across non-empty values. This discrepancy and correction are documented because the vendor/PRB dictionary descriptions conflict with observed values.
- 26 grouped site incident windows were found. 8 fit entirely inside a listed maintenance window, leaving 18 unplanned by that rule. 6 cells meet the sleeping-cell review heuristic.

## Method and assumptions

- Input is streamed once into a temporary SQLite table keyed by cell and UTC interval. A duplicate replaces the current record only if its ingest_seq is greater. The CSV has no arrival timestamp, so the 2-hour late-row limit is applied using the file's ingest order and latest interval seen as a proxy. No rows exceeded this limit in the supplied file.
- Counter deltas follow R3. The first reading contributes zero. If a counter falls below its prior value, it is treated as a restart and the new reading contributes its full value.
- Outages are 2 or more consecutive winning intervals with avail_sec = 0. Same-site outage spans are grouped when their time ranges overlap. A grouped event is planned only when it falls fully inside one maintenance window for the same site. Maintenance timestamps are interpreted as IST; timestamps ending in Z are UTC.
- A sleeping-cell candidate has at least 12 consecutive or near-consecutive fully available unchanged-counter readings with zero RRC connections, and positive traffic in at least 80% of the same slots on the previous day. A one-interval gap is allowed. At least 80% of quiet slots also need a valid previous-day reading. This is a review heuristic, not a definitive fault diagnosis. The 48-hour feed contains one complete prior day for comparison.
- Missing readings are not outages. At and after a decommission timestamp, a cell is marked decommissioned and its readings are excluded from traffic and missing-row counts.
- No geographic coordinates were provided, so the console map is a cell-by-time heatmap rather than a geographic map.

## Files

- pipeline.py — streaming ingestion, processing, parallel analysis, and report generation
- console.html — dashboard template
- index.html — generated self-contained dashboard
- report.json — generated report data
- cells.csv, kpi_5min.csv, maintenance.csv — supplied inputs

## Using the console

Filter cells by cell, site, cluster, or vendor, and click a heatmap row for cell details. Incident rows filter to their site. Traffic is shown per five-minute interval. Suspect details show the prior-day readings that support each flag. Times are shown in IST.
