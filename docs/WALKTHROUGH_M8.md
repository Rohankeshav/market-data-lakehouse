# M8 walkthrough: dashboard and portfolio docs

**What M8 delivers:** a Streamlit dashboard over the gold bars, a README results table, this
walkthrough, and `docs/INTERVIEW_PREP.md`. Resume bullets in that file use only numbers that
were measured in earlier milestones.

---

## 1. File by file

### `src/mdlake/dashboard.py`
`mdlake-dashboard` starts `streamlit run` on this module. Running the file directly renders
the page.

- The symbol list and the bars come from `data/warehouse/mdlake.duckdb`, read-only.
- The page shows bar count, trade count, a close line, a volume bar chart, and the latest 20
  bars.
- If `data/quality/report.json` exists, the page shows it.

The dashboard does not recompute bars. It displays gold.

### `docs/INTERVIEW_PREP.md`
Short answers and resume bullets. Every figure in a bullet appears in a milestone measurement.

### `README.md`
The status table marks M8 done and repeats the measured results.

---

## 2. Design choices and alternatives

### Streamlit vs a custom web app
The dashboard is a read-only view for a portfolio demo. Streamlit turns a query into a page
with little code. A React app would add a second language without changing the pipeline.

### Read gold vs query silver live
Gold is already the minute aggregate. Reading it keeps the dashboard fast and makes the page
show the same bars dbt tested.

### Local only
The dashboard reads files on the machine that built the lake. There is no hosted deployment
in this milestone.

---

## 3. Likely interview questions

**Q1. Where does the chart data come from?**
From `ohlcv_1m` in the DuckDB warehouse that `mdlake-gold` builds. The dashboard does not read
Kafka or bronze.

**Q2. Why not plot every trade?**
The pinned day has 1,651,293 trades. Minute bars are the gold grain the project set out to
publish, and they are small enough to chart.

**Q3. What do you do if gold has not been built?**
The page stops and says to run bronze, silver, and gold first.

---

## 4. How to run it

```bash
uv run mdlake-gold
uv run mdlake-quality
uv run mdlake-dashboard
```

Open http://localhost:8501. Choose BTCUSDT or ETHUSDT. The pinned day has 1,440 bars per
symbol. BTCUSDT trade counts on that page sum to 1,114,623.

