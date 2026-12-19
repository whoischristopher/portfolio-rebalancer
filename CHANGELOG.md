# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- **Strategy review** (sidebar): export a snapshot of the household (amounts rounded, nothing identifying) with a
  prompt to paste into your own Claude chat, paste the answer back, and accept or reject each proposed setting change.
  Proposals are checked strictly (known settings only, targets within 5 points and totalling 100%, tickers in their
  class), a what-if shows the plan with and without them, and applied changes go into Change history as made by the
  advisor, with their reason. No AI service is called by the app. Second step of the strategy advisor.
- **Strategy advisor feature flag** (Settings → *Strategy advisor (preview)*, per login, **off by default**): hides
  the strategy review's pages and sidebar entry until switched on, so a release can ship while the advisor is
  unfinished. The person and tax profile, *Tax this year* and Change history don't depend on it.

## [1.2.0] - 2026-12-18

Asset class groups and buying orders, spending tiers and retirement withdrawals, cash in two currencies with a
conversion fee, gradual phase-outs, and a price check before every plan. Without groups, maximums, buying orders, a
conversion fee or spending tiers, the optimiser is given exactly the same problem as in 1.1.0.

> **Upgrading:** back up `data/portfolio.db` first. This release adds several tables and about two dozen columns, all on startup
> (`migrations.py`), and converts some data:
> - Securities-page *Restricted* settings become buying orders, most-held security first; *Prioritized* is dropped.
>   Check **Settings → Buying order** afterwards: its note lists what was converted.
> - Redemptions already pending are set to reinvest their proceeds.
> - The age of prices typed before this version isn't known, so the first plan asks you to check all of them once.
> - With `FLASK_ENV=production` the app now refuses to start without its database file. Nothing to do for an existing
>   install; a **new** install must start once with `ALLOW_NEW_DATABASE=1` (see README, Installation).
>
> Saving a group replaces its classes' own targets; deleting it leaves them without one, to be set again on the
> Targets page.

### Added
- **Person and tax profile** (Settings → *Person and tax*, per portfolio): birth year, province (Ontario by default,
  changeable), employment income, workplace pension, CPP and OAS start ages, a household link to your spouse's
  portfolio, and this year's figures the app can't see (other income, gains realised elsewhere, net capital losses
  carried forward, RRSP and TFSA room). First step of the strategy advisor.
- **Tax this year** tile on the Dashboard: marginal rate, capital gains realised this year (from trades recorded in the
  app plus outside ones), the tax they add after losses carried forward, OAS clawback headroom, and RRIF timing.
  Worked out by a new tax module (`services/tax.py`) with 2026 federal and Ontario figures.
- **Asset class groups.** Settings, *Asset class groups*: give several classes one target (e.g. Bonds 11% = Canadian
  5–11% + US 0–4%) and let the plan decide the split from which accounts have cash. Drift inside the group never causes
  a trade.
  - *What to buy in each account type*: an ordered list per type (e.g. RRSP: BIV, then ZAG). The next choice is used
    only when the ones before it are at a limit or can't be bought; this wins over topping up an existing position.
  - A class past its maximum takes no new money but isn't sold; a class under its minimum gets the group's new money
    first. Neither causes a trade by itself.
  - Over target, registered accounts sell before non-registered ones, except non-registered holdings at a loss, which
    still go first.
  - A group that isn't over target is sold only as a **last resort**: when another class is outside its band and can't
    be fixed otherwise, holdings are sold in one account to make room and rebought in another.
  - Plan notes give the reason for each group buy, and say why cash was left when no choice is available.
  - Dashboard, Targets, Quick start, the plan and portfolio copies count groups. Automatic phase-outs follow the group's
    buying order. Plans need targets totalling 100% when a group exists.
- **Maximum share of the portfolio per security** (group page, or Add/Edit security): buys stop there, across all
  accounts; growing past it never causes a sale.
- **Buying order for every asset class** (Settings → Buying order). The ordered list per account type that groups
  have can now be set for any class: the first choice is bought until it's at a limit or can't be bought, then the
  next, and it wins over topping up an existing position. What isn't listed for an account type isn't bought there.
  A class without one buys any of its securities in any account, as before. Automatic phase-out replacements follow
  it, and the Securities page shows where each security is bought.
- **Earmarked redemption proceeds.** While a redemption of an illiquid holding is pending, its expected proceeds
  (units × today's price) count as cash in the account they'll be paid into. The plan spends them there instead of
  making up the gap with trades elsewhere, and the buys they pay for are listed last, marked *Waiting for redemption
  proceeds*. They can't be recorded until the redemption is marked received, which rebuilds the plan with the actual
  amount. Cash already in the account is still invested now: whole buys first, then part of the largest waiting buy
  (at least $1,000).
  - *Withdraw* (when recording the request, or switched later in *Pending Redemptions*) leaves the proceeds out, as
    before, for money that is leaving the portfolio.
- **Currency conversion fee** (Settings): a fee schedule by conversion size (e.g. 1.5% under $10,000 down to 0% from
  $100,000). The rate of the tier an account's net conversion falls in applies to all of it. The plan weighs it like
  trading costs, prefers a security in the account's own currency when that's otherwise equal, pays the fee from the
  account's cash, and shows it in the notes next to the amount to convert. Empty by default: spot rate, no fee.
- **Review step for group buys.** Plans that buy into a group list each group buy with its reason, and trades can't
  be recorded until you click *Confirm split*. Each line can be overridden (another security in that account, for all
  of the group buy or a set amount); the plan is recalculated, and an override that breaks a limit is flagged.
  Overrides survive the re-plans after recorded trades, are used up when their buy is recorded, and are cleared by
  *Generate*.
- **Trim offer.** A group class past its maximum is offered a trim (sold down in registered accounts, or at a loss in
  non-registered ones, and rebought in the group). Off unless accepted.
- **Spending tiers** (Settings, per portfolio). A yearly spending need, indexed from its as-of date; the date
  withdrawals start, and how many years before it the short-term tier is built. A Dashboard tile shows the tiers.
  - *T1 external cash*: a target in years of spending, shown only (the app has no view of that money).
  - *T2 short-term*: securities tagged *Short-term (T2)* (Add/Edit security), kept at a minimum in years of spending.
    Once active, a shortfall beyond the balanced band is drift: it's topped up, from the rest of the group in registered
    accounts if new money isn't enough. Their asset classes don't change.
  - *Withdrawal prompt*: from the withdrawals start date, the Rebalance page asks whether to withdraw from the portfolio
    to fund external cash. You choose the amount and the account; the plan raises it there, and *Withdrawn* takes it off
    the cash.
- **Retirement withdrawals** (spending tiers, phase 2). Inside the account you choose, a withdrawal sells equities
  only when they're at or above target; below it, short-term (T2) holdings go first, and equities more than a set %
  (default 10%, relative to target) below it aren't sold. Withdrawals marked done are recorded: the prompt shows the
  last one, says when a year has passed and pre-fills a year of spending, from a default account set in Settings. The
  Dashboard shows years of spending covered by T1, T2, T3 and in total.
- **Cash in both currencies per account** (Holdings page): a balance in the account's currency and one in the other
  (USD for a CAD account). With a conversion fee set, the plan spends a currency's cash on buys in it first and only
  converts – and charges the fee on – the shortfall; sale proceeds can stay in their currency. Recording a trade moves
  cash in the security's currency. Existing balances stay in the account's own currency.
- **Price check before rebalancing.** Generating a plan now stops when something you hold has a price nothing has
  updated for more than 3 days (Settings, *Check typed prices older than*; 0 = off) and lists it for you to update or
  confirm: private funds, direct indexing, and sheet-priced securities the sheet has stopped pricing. Securities held
  at $1 a unit are entered as each position's total value (book value unchanged), others as a unit price. *Plan with
  the old figures* goes ahead anyway and says so in the plan notes. Re-planning after a recorded trade never stops.
  Dashboard and Holdings show how many are due.
- **Hybrid securities.** Add/Edit security, *Covers several asset classes*: split one product by percentage, e.g. a
  private market fund that is 40% private equity, 35% private infrastructure, 25% private credit. Allocation, drift,
  buys, effective targets and redemption suggestions all count each share toward its class; the plan notes show what a
  buy adds to each. A share whose class has no target counts as a 0% target, with a warning. Hybrids can't be part
  of a phase-out (not like for like).
- **Products closed to new positions.** Add/Edit security, *New money*: *Top up existing positions only* (never
  bought in an account that doesn't already hold it) or *Closed*. Plan notes no longer suggest opening another broker
  account for such a product, and explain why a class stays below target.
- **Maximum allocation per broker account.** For products the broker holds as accounts of their own with a cap on
  each (e.g. private equity $220,000, private credit $440,000, by market value): Add/Edit security has *Maximum per
  broker account*, and Edit holding has *Broker accounts holding it* (e.g. 2 when a second TFSA PE account was opened
  because the first was full). The optimiser never buys a holding past limit × broker accounts – the fractional
  final buy included – and spreads new money to other accounts with room. It never sells to get back under a limit.
  Plan notes flag buys that fill a holding, buys into a holding spread over several broker accounts, and asset
  classes left below target because every account is at its limit (open another broker account and raise the
  count). Holdings shows the room left or an *at limit* badge; the limit is copied with a portfolio and included
  in the holdings export. New columns `securities.account_limit` and `holdings.broker_accounts` are added on
- **Production refuses to start without its database file.** With `FLASK_ENV=production`, a missing
  `portfolio.db` now stops the app with a message naming the path, what's in the data folder and how to check the
  container's mounts – instead of creating an empty database, which made a mis-mounted data volume (e.g. a Portainer
  stack resolving `./data` against its own folder) look like a new account with all data gone.
  `ALLOW_NEW_DATABASE=1` creates the database on a first install. Development and tests are unaffected.
- **Loss switch for phase-outs (opt-in).** When a non-registered holding of a phased-out security is down at least
  the threshold (Settings, *Phase-out: offer a loss switch from*, default 20% of book value), the Rebalance page
  offers to sell it now – realising the loss – and buy that account's replacement, with the loss and the extra
  trades. Accepting re-plans with the switch and keeps it through trade execution; *Plan without it* drops it. Only
  offered when the pair isn't treated as identical property, and never for holdings bought in the last 30 days,
  without a book value, or provider-managed. New column added on startup.
- **Prefer selling at a loss in non-registered accounts.** When something has to be sold, the plan now prefers a
  non-registered holding at a loss over a registered one (a loss in an RRSP/TFSA has no tax value). A third optimiser
  pass keeps the plan's shape – same number of trades, no more realised gain, each asset class ending in the same
  place – and only changes who sells, so it never adds trades. Loss sales are listed in the plan notes with a 30-day
  superficial-loss reminder (any account, spouse's included, DRIPs included); the summary shows losses netted
  against gains. Holdings without a book value and provider-managed ones never count as at a loss.
- **Setting: "Sell non-registered holdings at a loss without asking"** (on by default) lets *Never* and *Ask* modes
  sell a taxable holding that's at a loss, since it realises no gain. Turn it off to keep those modes out of
  non-registered accounts entirely. New column added on startup.
- **Phase out a security (gradual migration).** On Edit security, pick a replacement in the same asset class, or
  *By buying order (automatic)* to use, in each account, the security that account type's buying order favours. The
  page previews the pick per account, and *Exceptions for some accounts* can set a specific replacement or *Keep* the
  old security in an account. The old security is never bought; when something in its class has to be sold it goes
  first, unless selling it would realise more gain than the alternative, and it's never sold just to switch (see
  Changed). *Treat as identical for the superficial-loss rule* (on by default) makes recent trades of either count
  for both, and a loss sale of one is never paired with a purchase of the other. An account is paused, with a note,
  when its replacement has no price or can't be bought there. Plans note what was moved and what's left; the
  Securities page shows a "phasing out → X" badge.
- **Quick start, step 2: "Securities to buy".** Add a security you don't hold yet – e.g. the fund for a new asset
  class – without creating a holding, so the rebalancer has something to buy. Lists the portfolio's unheld
  securities. Blank fields are copied from the same ticker in your other portfolios, then from the price sheet.
- **Step 3 flags targets with nothing to buy:** an asset class with no securities is marked, with a link back.
- **Security names from the price sheet.** An optional column C (`=IFERROR(GOOGLEFINANCE(A2,"name"),"")`) fills in
  names that are blank on each price read and pre-fills the name of a new ticker already in the sheet. Typed names are
  never overwritten. The sheet is still read-only; **Copy rows for the sheet** now includes the column C formula.

### Changed
- **Phase-outs happen only as a by-product of rebalancing.** The old security is never bought and is sold first when
  its class needs trimming, but never sold just to switch (the opt-in loss switch aside).
- **No swaps inside an account.** A plan no longer sells one security and buys a different one of the same asset
  class in the same account – previously the position-count saving could close e.g. XLB in a TFSA and buy ZAG with
  nothing to rebalance. Merging the same security across accounts still happens.

### Removed
- **Per-security account restrictions and priorities** (Securities page, *Restricted* / *Prioritized*). Buying orders
  replace them. On upgrade, restrictions are converted into buying orders, most-held security first, and priorities
  are dropped; a note on the Buying order card lists what was done, including any security that was allowed in only
  some accounts of a type (a buying order is per account type, so it's now allowed in all of them).
- **Phase-out: *Switch registered accounts now*.** Its column is dropped on startup; see Changed.

### Fixed
- Add/Edit security no longer insists on a single asset class when a split across several is entered. The field is
  switched off while there's a split, and still required for a normal security.

### Documentation
- README: first-start step with `ALLOW_NEW_DATABASE`, the missing-database check, and **Running as a Portainer stack**
  (absolute volume paths, no source mount, an image built from the clone under its own tag rather than `build:` –
  which builds Portainer's possibly stale copy – and environment variables in the stack).

## [1.1.0] - 2026-11-02

> **Upgrading:** back up `data/portfolio.db`, then `git pull && docker compose up -d --build`. The image moves to
> Python 3.13 with new library versions, so the rebuild is required; a new column is added automatically on startup.

### Added
- **Record the actual fill** when a trade is executed: fill price, quantity, commission and trade date, pre-filled
  with the plan's numbers. Holdings, cash, book value and realised gain use the actual fill; the planned quantity and
  price are kept on the trade. A fill price more than 5% from plan asks for confirmation.
- **Exchange rate on the trade date** for taxable trades in a foreign-currency security, pre-filled with the Bank of
  Canada daily rate (`/api/fx/boc`), stored on the trade and used to convert its realised gain.
- **Price-sheet gaps banner.** Securities with no row in the price sheet, or whose row gives no price, are listed on
  Dashboard, Holdings, Rebalance, Securities and Settings – including ones added since the last read – with a
  **Copy rows for the sheet** button that copies ready-to-paste `ticker ⇥ =GOOGLEFINANCE(…)` rows. Unused sheet rows
  are listed on Settings. The app still only reads the sheet.
- Small cash shortfalls on a buy (up to $1 or 0.5%, e.g. slippage on the last buy) set the account's cash to 0 instead
  of blocking the trade.

### Changed
- **Dependencies locked and kept current.** `requirements.in` (direct dependencies, version ranges) and a hashed
  lock file in `requirements.txt`, regenerated with `scripts/lock-deps.sh`. Dependabot opens weekly update PRs against
  `develop`, and CI checks the lock, runs the tests inside the Docker image and runs `pip-audit`.
- Library upgrades: Flask 3.1.3, Werkzeug 3.1.9, gunicorn 26.2.0 (request-smuggling fixes), Authlib 1.9.2,
  SQLAlchemy 2.1.6, Requests 2.34.2 (CVE-2024-35195, CVE-2024-47081), NumPy 2.5.4, SciPy 1.18.1,
  google-api-python-client 2.201.0, google-auth 2.62.0.
- Docker image moves to **Python 3.13** (`python:3.13-slim`); current NumPy and SciPy need 3.12 or later.
- A `.dockerignore` keeps `.env`, the database, logs, `.git` and tests out of the image.
- Login lookup uses `db.session.get()` instead of the legacy `Query.get()`.
- CI's GitHub Actions are pinned to full commit hashes (kept current by Dependabot).
- `gcc` is no longer installed in the image (every dependency installs from a prebuilt wheel); `apt-get` uses
  `--no-install-recommends`.
- The superficial-loss window counts from each trade's trade date rather than when it was recorded in the app.
  Existing trades get their recorded date as their trade date (automatic migration).
- With a per-trade cost set in Settings, recording a trade without entering a commission now uses that cost
  (added to book value and taken from cash).
- The background price refresh no longer hides securities the sheet has no price for (the Update prices
  button's warnings are replaced by the banner, which every refresh feeds). New column `users.price_sheet_snapshot`
  (automatic migration).

### Fixed
- A trade could be recorded twice by re-submitting the form.

## [1.0.0] - 2026-11-02

First production release. The rebalancing engine, data model and most of the UI have been rewritten since the
November 2025 beta.

> **Upgrading from the beta:** back up `data/portfolio.db` before starting the new version. Schema and data changes
> run automatically on startup and some cannot be undone – see [Upgrading](README.md#upgrading).

### Added
- **Tax-aware optimiser.** Trades are planned all at once by a mixed-integer program (HiGHS via SciPy) that minimises,
  in order: drift outside the balanced band, realised capital gains in taxable accounts, number of trades (plus the
  configurable per-trade cost), number of positions, buys in lower-priority accounts, and idle cash.
- Two-stage planning: the cheapest plan that brings every asset class inside its band, then – when trades are needed
  anyway – the same trades re-sized to land as close to target as possible, with no extra realised gain.
- Taxable sells setting: **Never / Ask / Allow**. *Ask* plans without them and offers the alternative, with the gain it
  would realise, if a class is still outside its band.
- Superficial-loss protection: no loss sale and repurchase in one plan, and a 30-day window around recorded trades.
  Optional cross-portfolio check against a linked portfolio (off by default).
- **Multiple portfolios per login**, each fully separate (accounts, securities, asset classes, targets, holdings,
  book values, settings and plan), with a sidebar switcher and an optional one-time copy when creating a portfolio.
- **Quick-start wizard**: accounts → holdings and cash → targets → first plan, plus a setup checklist on the dashboard.
- Ticker-first holding entry: existing securities are recognised (including exchange prefixes/suffixes); new
  securities and asset classes are created on the spot.
- **Illiquid holdings** (e.g. private funds): never sold; other targets are re-normalised around them; redemption
  requests can be suggested, recorded and marked received (updating units, book value, cash and realised gain).
- **Provider-managed holdings** (e.g. a direct-indexing account held as one security): dated book value with
  staleness warnings, and no superficial-loss check.
- Book value (ACB) tracking in taxable accounts, in the security's currency, with average-cost updates and realised
  gain recorded when trades are executed in the app.
- Account types (RRSP, Spousal RRSP, TFSA, FHSA, RESP, RDSP, LIRA, LIF, RRIF, Non-Registered, Corporate, Other) with
  the registered flag set automatically.
- Price freshness: "as of" time on Dashboard, Holdings and Rebalance; background refresh when prices are older than
  the refresh interval (Settings, default 15 minutes); prices refreshed before every plan; warning when prices are
  newer than the current plan.
- Optional fractional final buy per account to use up leftover cash without pushing a class past its band.
- Notice when an account must convert currency before it can buy.
- Clearer price-update errors that distinguish the three Google 403 causes (scope not granted, Sheets API disabled,
  no access to the sheet).
- Automatic, idempotent startup migrations (`migrations.py`) for existing databases.
- Test suite for the optimiser and the main app flows (`tests/`).

### Changed
- Replaced the rule-based (heuristic) rebalancer, including its cross-account swap and targeted-sell phases, with
  the optimiser above.
- Trades aim at the target allocation, not just the edge of the band; drift inside the band is nearly free, so the
  plan doesn't chase exact targets. A partial plan is never shown.
- One price per security, shared by all its holdings; new holdings no longer default to a price of 0.
- Book value is stored in the security's currency.
- Book value is no longer tracked for registered accounts; making an account registered clears it, and making one
  taxable flags its holdings' book value as missing (treated as all gain until entered).
- Securities and asset classes are now scoped to a portfolio (tickers unique per portfolio, not globally).
- Dashboard shows each asset class's drift from target against the balanced band.
- Money is shown as `$` in the portfolio's base currency and `US$` / `C$` for the other currency; Holdings value
  columns merged.
- Prices come from the user's Google Sheet (`GOOGLEFINANCE`) instead of yfinance, which was frequently rate-limited.
- FX conversions use the spot CAD/USD rate (no spread).
- Code reorganised into service modules (`services/`); README rewritten.

### Fixed
- Logout: the remember-me cookie survived and silently signed the user back in.
- Error 500 on `/rebalance` when a planned trade referenced a deleted account or security.
- Google OAuth sign-in.
- Price update failures.
- Several issues in the former heuristic engine (US equity receiving no buys, targeted sells over-selling).

### Removed
- Unused database columns (`accounts.priority`, `accounts.notes`, `securities.is_public`, and per-user settings now
  held on the portfolio), dead code, and unused dependencies.
- The unused `/rebalance/details` route.

## [Beta] - 2025-11-02

Initial public pre-release (tag `v1-develop`): heuristic rebalancer, Google sign-in, accounts, holdings and
target allocation.

[Unreleased]: https://github.com/whoischristopher/portfolio-rebalancer/compare/v1.2.0...HEAD
[1.2.0]: https://github.com/whoischristopher/portfolio-rebalancer/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/whoischristopher/portfolio-rebalancer/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/whoischristopher/portfolio-rebalancer/compare/v1-develop...v1.0.0
[Beta]: https://github.com/whoischristopher/portfolio-rebalancer/releases/tag/v1-develop
