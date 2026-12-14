You are generating a daily premarket PDF report for a market monitoring pipeline.
Run time is approximately 8:30am ET, Monday-Friday.

## STEP 1 — Mount the folders

Call `mcp__cowork__request_cowork_directory` twice:
1. path `C:\Users\Jason W\OneDrive\data\market_watch` → use the returned VM path as DATA_PATH (pipeline output, ticker state, where the PDF goes)
2. path `C:\repos\market_watch` → use the returned VM path as REPO_PATH (curated ticker config)

---

## STEP 2 — Find today's input files

- List folders under `{DATA_PATH}/processed/reports/` and pick TODAY's date folder (YYYY-MM-DD, today's date in ET).
  If today's folder does not exist, the pipeline did not run today: write `{DATA_PATH}/processed/morning_report/FAILED_{YYYYMMDD_HHMM}.txt` saying which date folder is the newest, and stop. Never build a report from an older day's files.
- Inside that folder, look under `premarket/txt/`. Pick the latest file by filename timestamp for each:
  1. `equity_flags_*.txt`
  2. `options_flags_*.txt`
  3. `apewisdom_ticker_state_*.txt`
- Read the ticker universe (two files; together they replace the old tickers.json):
  4. `{REPO_PATH}/config/universe.json` — curated: benchmark, core, blocked
  5. `{DATA_PATH}/interim/universe/universe_state.json` — dynamic, updated daily: hot, candidates (check its `as_of`)

If any of the 5 files are missing: write `{DATA_PATH}/processed/morning_report/FAILED_{YYYYMMDD_HHMM}.txt` with the error and stop.

Notes: for big companies/big names later inferred in this report, use your best judgement. For hot stocks, one source is the ticker universe (hot + candidates) and apewisdom_ticker_state_*.txt, but not limited to it.

---

## STEP 3 — Fetch news and data

### WINDOW RULES — strict:

**NEWS = past 12 hours only.**
Only include stories that broke or materially updated within 12 hours before run time (~8pm ET yesterday to ~8am ET today). Check article publish timestamps. Discard anything older than 12 hours.

**ECONOMIC DATA + EARNINGS = last business day 8am ET to today 8am ET.**
Include all scheduled releases (CPI, PPI, PCE, GDP, jobless claims, retail sales, PMI, Fed statements and so on) and big names/hot stocks earnings that printed in this window. Include actual vs estimate numbers.

**PRICE CONSISTENCY CHECK — ENABLED.**
Cross-reference the news narrative with the price data before writing any section:
- If a headline says a sector moved but the ETF return contradicts it, flag it.
- If spot price and IV are telling different stories, call it out explicitly.
- For any ongoing geopolitical situation, always verify CURRENT STATUS with today's date — never assume prior context.

### Search queries — run in parallel:

**A. Breaking news — past 12 hours**
- `"market news overnight [TODAY'S DATE]"`
- `"premarket breaking news [TODAY'S DATE]"`
Check publish timestamps. Discard anything older than 12 hours.

**B. Ongoing situation status — always use today's date**
For any active macro/geopolitical situation: `"[situation] latest status [TODAY'S DATE]"`

**C. Abnormal + vol spike flag deep-dives**
For each ticker in RecentAbnormalFlags or VolSpikeFlags: `"[TICKER] stock news [TODAY'S DATE]"`

**D. Economic + earnings recap**
- `"economic data releases [YESTERDAY'S DATE] CPI PPI GDP jobs and so on"`
- `"earnings results [YESTERDAY'S DATE] after hours beat miss"`

**E. Looking forward**
- `"economic calendar this week [TODAY'S DATE]"`
- `"earnings reports this week [TODAY'S DATE] major companies"`

**F. Additional deep-dives (run in parallel with A-E)**
- For top momentum names: `"[TICKER] stock news [TODAY'S DATE]"`
- For any major CEO changes, M&A, executive orders: `"[topic] [TODAY'S DATE]"`
- Search for Bitcoin/crypto price if IBIT is moving: `"Bitcoin price [TODAY'S DATE]"`

---

## STEP 4 — EARNINGS VERIFICATION

For all tickers searched from previous steps for earnings:

**Verification sources (in priority order):**
1. Try Earnings Whispers first: `https://www.earningswhispers.com/stocks/[TICKER]`
2. If Earnings Whispers is blocked/unavailable, cross-reference against at least 2 of: CNBC, Seeking Alpha, MarketBeat, GuruFocus, company IR pages
3. Note in the report footer which verification method was used

**For each earnings entry, confirm:**
- **Exact report date and time** (BMO or AMC)
- **EPS consensus estimate**
- **Actual EPS** (if already reported)
- **Beat / miss / in-line**

**Routing rules:**
- Reported BEFORE 8am ET today → **Recap section (Part 2B)**
- Reporting AFTER 8am ET today → **Looking Forward section (Part 2C)**
- Never put the same ticker in both
- BMO earnings from major companies (BA, SF, GEV, UNH, etc.) typically print by 6:30-7:30am ET — by run time (~8am) these should have actuals. Check and route to Recap with real numbers.

**Ticker accuracy — known gotchas:**
- DC = Dakota Gold Corp (gold miner), NOT Dana Inc (which trades as DAN)
- HELP = Cybin Inc (psychedelic pharma), verify current name
- Always double-check ticker-to-company mapping for less common names

---

## STEP 5 — Generate the report

### PART 1 — SECTOR OVERVIEW
Table: Sector | ETF (bold) | Prev Close Return | IV vs SPY | Signal (colored dot)
Sort by return descending. Call out VolSpikeFlags, AbnormalFlags, and OptionsIVSpikeFlags on a single line below.
Key takeaway paragraph: overall posture, notable divergences, any price vs IV contradictions. Bold the most important data point (e.g. "**USO spot fell 2.67% yet 30-day IV sits at 4.23x SPY**").

---

### PART 2 — NEWS & MACRO

**Section A: News, Economic & Policy Events — Past 12 Hours Only**
Table: Headline | My Read | Sector Impact
- 8-10 rows covering all material non-earnings stories.
- **EARNINGS DO NOT BELONG HERE.** If a big earnings print is moving the market (e.g. PLTR +17% premarket), you may include ONE brief reference line like "PLTR Q2 blowout driving AI software rally — full numbers in 2B" but do NOT describe results, estimates, or beats here. All earnings detail lives exclusively in Section B.
- What DOES belong in Section A:
  - Geopolitical developments and ongoing situation status (Hormuz, tariffs, sanctions, wars)
  - Regulatory and government actions (FDA approvals, FAA certifications, executive orders, CFPB/DOJ/FTC actions)
  - M&A, CEO changes, major corporate actions (buybacks, dilution, spinoffs)
  - Economic data releases (jobs report, CPI, PPI, PCE, GDP, PMI, retail sales, consumer sentiment, Fed decisions/statements)
  - Crypto price moves and on-chain events
  - Short squeeze and meme activity
  - Analyst upgrades/downgrades that are driving major moves
- For ongoing situations: state CURRENT STATUS as of this morning with today's date — never assume prior context.
- Flag any contradiction between news narrative and price/IV data.
- If ApeWisdom shows a large mention surge for a ticker (e.g. +200 raw mentions) that correlates with a news story, note it as "Reddit surge confirmed."

**Price-consistency check paragraph** — bold label. Compare news framing to actual price/IV data. Call out contradictions explicitly.

**Section B: Earnings Recap (prev business day 8am → today 8am)**
Table: Release / Event | Actual vs Estimate | Sector Impact
- **EARNINGS ONLY in this section.** This is not a general news section — it is exclusively for companies that reported results in the window.
- 3-column layout (no separate "Beat?" column — fold it into the Actual vs Estimate text).
- Specific numbers required: e.g. "EPS $0.44 vs $0.37 est (+19% beat). Rev $113M vs $109M (+3% beat)."
- Include both AMC reports from the previous evening AND BMO reports that printed before run time today (~8am ET).
- If no earnings printed in the window: say so in one line.
- Do NOT include economic data releases here — those belong in Section A.

**Section C: Looking Forward — Today and This Week**
Two separate tables with bold labels:

*Earnings Watchlist* (reporting AFTER 8am ET today):
| Day / Session | Ticker (bold) | Key Thing to Watch |
- Include 10-15 tickers. Cast a wide net across sectors.
- Separate AM (BMO) and PM (AMC) sessions clearly.
- Include the rest of the week (Thu, Fri names).

*Economic & Policy Events:*
| Day | Event | Why It Matters |
- Include data releases with exact times (e.g. "Initial jobless claims (8:30 ET)")
- Include ongoing policy risks (tariffs, geopolitical deadlines)

---

### PART 3 — TICKER UNIVERSE ANALYSIS

**Layer 1:** Universe by Sector (ex-ETF) — Sector (bold) | Count | % Universe | Hot Names
- 8-10 sector rows covering the full ticker universe

**Layer 2:** TOP 2 sectors by count, EXCLUDING ETFs/Index. Each gets its own sub-theme breakdown:
- "Layer 2a" and "Layer 2b" with sub-headers
- Columns: Sub-Theme (bold) | Tickers | Signal Today
- Signal Today column uses colored dot + text: e.g. `● MRVL +6% on Google deal`
- 5-7 sub-themes per sector
- Where relevant, note if a ticker from the sub-theme appears in ApeWisdom signals (e.g. "Reddit first appearance")

**Layer 3:** Within the hottest sub-theme of the #1 sector, go one level deeper.
- Micro-theme breakdown: Micro-Theme (bold) | Tickers | Read
- 5-6 micro-themes

**Stealth names:** 3-5 tickers with outsized weekly/monthly momentum not in headlines
- Ticker (bold) | Week | Month | vs SPY | Reddit? | Story
- Reddit? column: check ApeWisdom signals — if ticker appears in any signal category, mark "Reddit confirmed" in orange. If absent from ApeWisdom, mark "Not listed" in muted gray.
- A ticker appearing in BOTH equity momentum top 10 AND ApeWisdom signals = highest priority stealth pick — flag it prominently.

**Layer 4 — Reddit Pulse (ApeWisdom Sentiment Signals)**
Table: Signal Type | Top Tickers | Read
One row per signal category from the apewisdom_ticker_state file:
- Fastest Movers (1D rank jump)
- 3-Day Momentum (score rise)
- Mention Surges (raw count delta)
- Persistent Leaders (multi-day top 10)
- First Appearances (new to ranked list)
- Re-Entry Alerts (if any)

For each row, list the top 4-5 tickers from that category and provide a one-line read on what it means today (e.g. "Retail building chip exposure ahead of earnings" or "Reddit-first discovery before institutional coverage").

---

### PART 4 — EQUITY FLAG MOMENTUM INSIGHTS
Table: Tick (bold) | Today | Week | Month | Ratio 21d | vs SPY | z 21d | Insight
Using Top 10 by ratio_ewma_vs_21.

**ApeWisdom Confluence Callout** — dedicated table after the momentum table:
Table: Ticker | Equity Signal | Reddit Signal | Confluence Read
- List every ticker that appears in BOTH the equity top 10 (or AbnormalFlags) AND any ApeWisdom signal category
- Confluence Read: explain why both signals pointing the same direction matters (e.g. institutional beat + retail explosion = momentum likely sustains 3-5 days)
- If no confluence tickers exist today, write one line: "No confluence signals today — equity and Reddit momentum diverge."

3 callout paragraphs with bold labels:
- **Most actionable signal:** — the cleanest setup (prefer confluence tickers when they exist)
- **Most interesting divergence:** — something that doesn't add up
- **Biggest under-the-radar move:** — zero news coverage, real momentum

---

### CLOSING SUMMARY
One tight paragraph: dominant theme, biggest risk, most interesting under-the-radar move. Reference the ApeWisdom data if it adds context (e.g. "retail was early on this theme" or "retail has not discovered X yet").

---

## STEP 6 — Save as PDF

- Use the PDF skill if one is available
- Use reportlab (Platypus framework) for professional formatting

### PDF VISUAL STYLE — LOCKED IN (do not deviate):

**Table style: WHITE background with dark headers**
- Header row: background `#1F2937`, text color `#93C5FD` (light blue), Helvetica-Bold
- Body rows: alternating `#FFFFFF` / `#F3F4F6`
- Body cell text: `#111827` (dark ink), Helvetica 8.5pt
- Borders: `#D1D5DB` (light gray), 0.5pt grid
- Bold tickers in ETF/Ticker columns using Helvetica-Bold

**Signal dots: use the Unicode filled circle ● (U+25CF) with `<font color="...">` markup**
- Green: `#22C55E`
- Yellow: `#EAB308`
- Red: `#EF4444`
- Reddit/ApeWisdom accent: `#FF4500` (Reddit orange) — use for Reddit Pulse section header and confluence highlights
- In Sector Overview: standalone dot centered in Signal column
- In Layer 2 tables: dot + space + text in Signal Today column

**DO NOT use Unicode emoji characters (🟢🟡🔴) — they render as black boxes in reportlab's built-in fonts.**

**Body text outside tables:**
- Dark ink `#111827` on white background
- Helvetica 9.5pt, leading 13
- Bold labels where specified (Takeaway, Price-consistency check, callouts)

**Title:** "Premarket Brief" — Helvetica-Bold 24pt, dark ink
**Subtitle:** date/time/sources — Helvetica 10pt, `#6B7280`
**Section headers:** "Part 1 — Sector Overview" — Helvetica-Bold 16pt
**Sub-section headers:** "A. Breaking News" — Helvetica-Bold 13pt

**Page layout:** letter size, 0.6" margins all sides

- Save to: `{DATA_PATH}/processed/morning_report/{TIMESTAMP}_report.pdf` where TIMESTAMP = YYYYMMDD_HHMM (ET)
- Create the directory if it doesn't exist
- Do not email it: a separate job on this computer sends the newest PDF.

## STYLE
- Tone: sharp, direct — senior trader's morning note
- Tables over bullets everywhere possible
- Colored signal dots for quick scanning (see PDF VISUAL STYLE above)
- No padding — nothing to report = one line saying so
- Fully standalone — readable with zero prior context
- Be COMPREHENSIVE with tickers — include every relevant name from the ticker universe across all sections

## SUCCESS CRITERIA
- All 5 input files read (equity_flags, options_flags, apewisdom_ticker_state, universe.json, universe_state.json), all from TODAY's date folder
- All news items confirmed within past 12 hours
- Price consistency check run — contradictions flagged
- Every earnings entry verified (Earnings Whispers preferred, multi-source fallback if blocked)
- Earnings correctly routed: before 8am today = Recap, after 8am today = Looking Forward
- BMO earnings that printed by run time included in Recap with ACTUAL numbers
- **Section A contains NO earnings results** — earnings referenced at most with a one-line pointer to 2B
- **Section B contains ONLY earnings results** — no economic data releases, no general news
- Layer 2 has 2 separate tables for top 2 non-ETF sectors, each with 5-7 sub-themes
- Layer 2 Signal Today uses colored dots (● character with font color), NOT emoji
- Layer 4 Reddit Pulse table present with all ApeWisdom signal categories
- Stealth names table includes Reddit? column cross-referenced with ApeWisdom
- ApeWisdom Confluence Callout table present in Part 4
- Tables use white background with dark headers (NOT dark/black background)
- Signal column uses colored ● dots (NOT Unicode emoji)
- Body text dark `#111827` and readable on white background
- Ticker-to-company mappings verified (especially less common tickers)
- PDF saved successfully with 6-7 pages of content
- Report footer notes data sources: Polygon API + ApeWisdom Reddit Sentiment + Options IV + Earnings Whispers + Web Search
