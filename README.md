# Portfolio Rebalancer

A self-hosted web app that turns a target asset allocation into a short list of trades across all of your
accounts – RRSP, TFSA, LIRA, taxable and so on – while keeping realised capital gains, the number of trades and
superficial losses in check. Built for Canadian investors (CAD base currency, USD-listed securities supported).

> **Disclaimer:** this project was built mostly through AI-assisted ("vibe") coding without a line-by-line manual
> code review. No warranty is implied – check every trade before you place it, and keep backups of your data.

## Contents
- [Features at a glance](#features-at-a-glance)
- [Getting started](#getting-started)
- [Accounts and tax status](#accounts-and-tax-status)
- [Securities](#securities)
- [Prices and exchange rates](#prices-and-exchange-rates)
- [Asset class groups](#asset-class-groups)
- [Spending tiers](#spending-tiers)
- [Person and tax](#person-and-tax)
- [Strategy review](#strategy-review)
- [How the rebalancer works](#how-the-rebalancer-works)
- [Recording executed trades](#recording-executed-trades)
- [Multiple portfolios](#multiple-portfolios)
- [Not (yet) handled](#not-yet-handled)
- [Installation](#installation)
- [Upgrading](#upgrading)
- [Development](#development)
- [Dependencies](#dependencies)

## Features at a glance
- Sign in with Google; several fully separate portfolios per login (e.g. yours and your spouse's)
- Quick-start wizard: accounts → holdings and cash → target mix → first plan
- Holdings entered by ticker; new securities and asset classes are created on the spot
- Registered vs taxable accounts, with book value (ACB) tracked only where it matters for tax
- Prices from your own Google Sheet (`GOOGLEFINANCE`), refreshed automatically when stale
- An optimiser (mixed-integer program) that plans all trades at once: drift band, realised gains, trade count,
  buying order per account type, superficial-loss rule, illiquid and provider-managed holdings, per-account maximum
  allocations, hybrid funds covering several asset classes, products closed to new positions
- Asset class groups: one target for, say, all bonds, with the fund chosen per account type
- A check of typed prices (private funds etc.) before each plan when they haven't been updated for a few days
- Dashboard showing each asset class's drift from target against the balanced band
- A person and tax profile per portfolio, with a *Tax this year* tile: marginal rate, gains realised and their tax,
  OAS clawback headroom (Ontario tax tables)
- A change history of every setting, with one-click revert of single values
- A strategy review (preview, switched on in Settings): Claude, in your own Claude chat, proposes setting changes; the app checks each one, shows the
  plan it would give, and applies only those you accept
- Amounts shown as `$` in the portfolio's base currency and `US$` (or `C$`) for the other currency

## Getting started
1. **Sign in** and open **Quick start** (sidebar). The dashboard shows a setup checklist until everything is in place;
   new portfolios open straight into the wizard. Each step saves as you go and can be re-run any time.
2. **Accounts** – add several at once (name, type, currency).
3. **Holdings and cash** – one account at a time. Type a ticker: one already in the portfolio is recognised (also with
   exchange prefixes/suffixes, e.g. `XIC.TO` → `XIC`); a new one asks for a name, asset class (type a new name to create
   the class), currency and optional price – pre-filled from your other portfolios when the same ticker exists there.
   Entering a ticker you already hold in that account tops up the position. A batch with a bad row is rejected as a
   whole, so nothing is half-saved.
4. **Targets** – the share of the portfolio for each asset class, shown next to your current mix. Must total 100%.
5. **Review** – generate the first plan.

Afterwards, the Holdings page offers the same ticker-first entry per account ("Add holdings"), and Accounts,
Securities and Targets can be edited on their own pages.

## Accounts and tax status
- **Registered (tax-sheltered):** RRSP, Spousal RRSP, TFSA, FHSA, RESP, RDSP, LIRA, LIF, RRIF. Choosing one of these
  types marks the account registered. Non-Registered and Corporate are always taxable; "Other" leaves it to you.
- The rebalancer only looks at registered vs taxable – all registered types behave the same. (A spousal RRSP belongs
  in the annuitant's portfolio if you run separate ones.)
- **Book value (ACB)** is tracked for taxable accounts only: enter the total cost, in the security's currency;
  executing trades in the app updates it (average cost) and records realised gains. It isn't stored for registered
  accounts – values there are cleared, and making an account registered (or moving a holding into one) clears it.
  Making an account taxable flags its holdings' book value as missing until you enter it; a missing book value is
  treated as all gain, the conservative choice.
- Each book value carries an "as of" date. For provider-managed holdings (below) the Holdings page – and the
  Rebalance page when taxable sells are in play – flags one that is missing, undated or more than 90 days old.

## Securities
- One price per security, used by every holding of it. Either filled from your price sheet (auto-update on) or typed
  by hand (e.g. private funds – turn auto-update off).
- **Buying order** (Settings → Buying order): for an asset class, what each account type buys, first choice first,
  e.g. US equity – RRSP: XUS, then VFV; TFSA: VFV (US-listed ETFs only in the RRSP, for the withholding-tax treaty
  exemption). The next choice is used only when the earlier ones are at a limit or can't be bought, and the order wins
  over topping up an existing position. What isn't listed for an account type isn't bought there, and a type with no
  list doesn't buy the class. A class with no buying order buys any of its securities in any account. Classes in a
  group use the group's buying order (below). The Securities page shows where each security is bought.
  This replaces the old per-security *Restricted* / *Prioritized* settings: on upgrade, restrictions become buying
  orders (a note on the Buying order card says what was converted) and priorities are dropped.
- **Illiquid** (private funds and similar): bought but never sold. If they alone exceed their class's target, the
  other targets shrink proportionally; beyond the band, the Rebalance page suggests a redemption request (how many
  units, from which accounts – registered first). Recorded requests are left out of planning until you mark them
  received, which updates units, book value, cash and realised gain in one step. Meanwhile their expected proceeds
  are earmarked as cash in the same account: the plan spends them there, and the buys they pay for are shown as
  *waiting* and can't be recorded until the money arrives. Mark a request *Withdraw* if the money is leaving the
  portfolio; its proceeds are then left out of the plan.
- **Provider-managed** (e.g. a direct-indexing account held as one security at $1/unit): traded like any other
  taxable position, but the superficial-loss checks are skipped for it – the provider's underlying trades are the
  real dispositions – and its book value needs regular updates from your statements (see above).
- **Maximum per broker account** (e.g. private equity $220,000, private credit $440,000): for products the broker
  holds as accounts of their own, each capped at a market value. Set the limit on the security (in its currency) and,
  on each holding, how many broker accounts it's spread over – e.g. 2 if you opened a second "TFSA – Private Equity"
  account because the first was full. The plan never buys a holding past *limit × broker accounts*, uses other
  accounts with room instead, and never sells to get back under (a holding that grew past it just stops taking new
  money). Holdings shows the room left or an *at limit* badge; the plan notes buys that fill a holding, buys into a
  holding spread over several broker accounts (put them in one with room), and an asset class left short because
  every account is full – the cue to open another broker account and raise the count. A holding not yet held counts
  as one broker account (you'd open it first).
- **New money** (Edit security): *Open*; *Top up existing positions only* – for a product the provider has closed to new
  positions: still bought in accounts that hold it, up to the maximum above, never started in another; or *Closed* –
  never bought. Existing holdings stay either way.
- **Hybrid funds** (Edit security → *Covers several asset classes*): one product split by percentage, e.g. a private
  market fund of 40% private equity / 35% private infrastructure / 25% private credit. Every dollar held, bought or
  redeemed counts toward each class by its share. The optimiser buys it as long as that fixes more drift than it
  causes, and uses single-class products (where still open, with room) to fill the gaps.
  - Each class needs a **target**. A share whose class has none counts as a 0% target, which holds back buying; you're
    warned on save and in the plan. To not track a class on its own, add its share to another (e.g. 75% / 25%).
  - A hybrid can only move its classes in its fixed ratio. If it's the only way left to add to a class, set targets
    that ratio can reach; the plan notes say when a class is stuck short for this reason.
  - Hybrids can't be phased out or be a replacement, since the swap wouldn't be like for like.
- **Phasing out (gradual migration)** – Edit security → *Replace with*: move from one security to another in the
  same asset class (e.g. a less tax-efficient ETF to a more efficient one). The phase-out is a **by-product of
  rebalancing**, never a rush:
  - the old security is **never bought** – new money in that class goes to the replacement;
  - when the class has to be trimmed, the old one goes **first, unless** selling it would realise more capital gain
    than selling something else – tax still comes first;
  - it's **never sold just to switch**, in any account (no swap of the old for the replacement inside an account);
  - **the one exception – loss switch:** when a non-registered holding of it is down at least the Settings threshold
    (default **20%**) from its book value, the Rebalance page *offers* to switch it now – sell it, realising the loss,
    and buy that account's replacement. Nothing happens until you accept, and the choice is kept while you execute
    the plan. Only when *treat as identical* is unticked (otherwise the loss would be denied), never for a holding
    bought in the last 30 days, one with no book value, or a provider-managed one;
  - **Treat as identical for the superficial-loss rule** (default on): two funds tracking the same index may be
    identical property, so a loss sale of one and a purchase of the other within 30 days are kept apart, and recent
    trades of either count for both. Untick only if you're sure they aren't (check with a tax professional).
  - **Replacement by buying order (automatic):** choose *By buying order* and each account gets the first security
    on the buying order for its account type (the group's, if the class is in one). Example: Canadian bonds, with B
    first for RRSP accounts and C first for non-registered ones → A is replaced by B in the RRSP and by C in the
    non-registered account. A class without a buying order takes the security already held most in that account,
    then in the portfolio. The edit page shows what automatic picks for each account. Or pick **one security** for every account instead.
  - **Exceptions per account** (optional): a specific replacement, or *Keep* the old security, in chosen accounts;
    they win over the default. An explicit replacement must be on the buying order for that account's type – if it
    isn't, or automatic finds nothing allowed, that account is paused (you're warned on save and in the plan).
  - Each plan says how much was moved and what's left, split registered/taxable. A migration pauses in an account
    (with a note) if its replacement has no price or isn't allowed there. Deleting the default replacement ends the
    phase-out wherever it applied; deleting an account's own replacement means that account keeps the old security.
    Copying a portfolio's setup copies the default replacement only (the copy has its own accounts).

## Prices and exchange rates
- **Price sheet:** a Google Sheet with tickers in column A (e.g. `TSE:XEC`, `NYSEARCA:ITOT`; the exchange prefix is
  ignored when matching) and `=GOOGLEFINANCE(A2,"price")` in column B. Put its ID in Settings. One sheet prices every
  portfolio of your login – list each ticker once. (Google Sheets replaced yfinance, which kept being rate-limited.)
- **Names from the sheet (optional):** put `=IFERROR(GOOGLEFINANCE(A2,"name"),"")` in column C and each read fills
  in the name of any security that doesn't have one (names you typed are never overwritten). A new ticker that's
  already in the sheet gets its name pre-filled when you enter it. `"name"` isn't in Google's documented attribute
  list, so treat it as best-effort: it works for listed stocks and ETFs, and may come back blank for others.
- **Keeping the sheet in step:** the app only *reads* the sheet, so it can't add rows itself. After each read it
  remembers the sheet's tickers, and Dashboard, Holdings, Rebalance, Securities and Settings show a banner when an
  auto-priced security has no row (with a **Copy rows for the sheet** button – paste into the first empty cell of
  column A to fill columns A–C; the exchange prefix is a guess, `TSE:` for CAD and none for USD) or when its row gives no price (usually
  `#N/A` from a wrong prefix). Rows no security uses are listed on Settings.
- **Freshness:** Dashboard, Holdings and Rebalance show when prices were last read, with an **Update prices** button.
  When they're older than the refresh interval (Settings, default 15 minutes; 0 = off) those pages update them in the
  background and reload; generating a plan updates them first. A failed read keeps the old prices and shows a small
  "couldn't update" note (hover for the reason). GOOGLEFINANCE quotes can lag by up to 20 minutes.
- **Typed prices are checked before planning.** Nothing updates the price of a private fund or a direct-indexing account,
  so generating a plan first lists any holding whose figure hasn't been entered or confirmed for more than 3 days
  (Settings, *Check typed prices older than*, per portfolio; 0 = off). Update or confirm them and the plan follows, or
  plan with the old figures and the plan notes say so.
  - Held at **$1 a unit**: enter each position's total value as the provider shows it. The quantity changes, book value
    doesn't (growth isn't a cost). Record deposits and withdrawals on the holding instead.
  - Any other typed price: enter the price per unit, once for all accounts (and your other portfolios).
  - A sheet-priced security is listed too if the sheet has given it no price for that long.
  - Re-planning after you record a trade doesn't stop to ask.
- Each plan records when it was made and which prices it used; the Rebalance page warns when prices are newer than
  the plan, so share counts may be off.
- **Exchange rates** (CAD/USD, spot – no FX spread) come from exchangerate-api.com and are cached for 4 hours; if the
  site is unreachable the last cached rate is used.
- **Currency conversion fee** (Settings, optional): your brokerage's fee schedule by conversion size, e.g. under
  $10,000 → 1.5%, $10,000+ → 1%, $25,000+ → 0.5%, $100,000+ → 0%. The rate of the tier a conversion falls in applies
  to all of it. Each account's net conversion per currency in a plan is one conversion. The optimiser weighs the fee
  like a trading cost: it prefers a security in the account's own currency when the two are otherwise equal, and it
  pays the fee from the account's cash. The aim-for-target resizing adds no fees. The plan notes give the amount to
  convert and the fee. Leave it empty to plan at the spot rate with no fee, as before.
- **Cash in both currencies:** each account has a cash balance in its own currency and one in the other (USD for a
  CAD account), as brokers keep them (Holdings page, next to each account). With a fee schedule, a buy spends cash in
  its own currency first and only the shortfall is converted and charged; sale proceeds stay in the currency they came
  in, and are converted back only when the account's other buys need them. Without a fee schedule the two are
  planned as one pot, as before.

## Asset class groups
Optional (Settings → *Asset class groups*). A group gives several asset classes **one target** and leaves the split to
the plan, based on which accounts have cash. Example:

| | |
|---|---|
| Bonds | target 11% |
| Range of each class | Canadian bonds 5–11%, US bonds 0–4% |
| RRSP, LIRA buy | BIV, then ZAG |
| TFSA buys | ZAG |
| Non-Registered buys | ZSDB, then ZDB |
| Maximum for one security | ZSDB 3% |

All percentages are of the whole portfolio, cash included.
- **The group is planned as one class.** Its classes have no target of their own, and the split between them never
  causes a trade.
- **Buying order:** each account buys its type's first choice. The next one is used only when the earlier ones are at
  a limit (class maximum, security maximum, maximum per broker account) or can't be bought there (closed to new
  money, no price, phased out, sold at a loss in the last 30 days). The order wins over topping up an existing
  position. An account type with no order doesn't buy the group; Settings points these out.
- **Maximums steer buys only.** A class or security that grows past its maximum isn't sold; new money goes elsewhere.
- **Minimums** get the group's new money first, ahead of the buying order, but never cause a trade.
- **Over target:** registered accounts sell first, so there's no tax – except that a non-registered holding at a loss
  goes before them. A class past its maximum is trimmed first, then later choices before earlier ones.
- **At or under target, nothing in the group is sold – with one last resort.** Cash can't move between accounts, so another
  class may be stuck: say US equity is short, only allowed in the RRSP, and the cash is in a non-registered account. If
  that class is **outside its band** and **nothing simpler fixes it**, the plan sells bonds in the RRSP to make room and
  rebuys bonds in the non-registered account, back to target in one go. The plan notes say so. A non-registered holding
  at a loss is never used for this.
- **The reverse also holds:** a class that isn't over its band isn't sold to make room for the group while the group can be
  bought with cash somewhere.
- Small leftovers stay in cash when they aren't worth another position, and the plan notes say why.
- **Review step.** When a plan buys into a group, the Rebalance page lists each group buy (account, security, amount,
  reason) and asks you to **Confirm split** before any trade can be recorded. On any line you can override the
  security, for the whole group buy in that account or a set amount (the rest follows the buying order); the plan is
  recalculated and asks again. An override that breaks a limit (class or security maximum, maximum per broker account,
  not on the buying order) is allowed but flagged. Overrides last through the re-plans after each recorded trade, are
  used up when that buy is recorded, and are cleared by *Generate*.
- **Trim offer.** A class past its maximum that new money can't bring back is offered a trim: *Include the trim* sells
  the excess in registered accounts (or non-registered holdings at a loss) and rebuys elsewhere in the group. Nothing
  is trimmed unless you accept.
- A class can be in one group only, the target must be between the sum of the minimums and the sum of the maximums, and
  all targets (groups included) must total 100% before a plan is made.

## Spending tiers
Optional (Settings → *Spending tiers*), for when you draw on the portfolio. Set per portfolio, so two portfolios can
retire at different times. The Dashboard shows a *Spending tiers* tile once a spending need is set.

| Tier | What it is | What the app does |
|---|---|---|
| T1 – external cash | Years of spending kept outside the portfolio (bank, HISA) | Shows the target only (years × spending). It doesn't track that money. |
| T2 – short-term | Securities you tag **Short-term (T2)** when editing them (e.g. ZSDB) | Keeps them at **T2 years** of spending |
| T3 – broad | The rest of their group (e.g. Bonds) | As before |

Setup: Settings → Spending tiers (need, dates, T1 and T2 years), then tick *Short-term (T2)* on each short-term
security. Their asset classes don't change: ZSDB still counts toward Canadian bonds' range.
- **Spending need:** a yearly amount as of a date, indexed by a % a year (default 2%). Every amount shown is today's.
- **When it applies:** the T2 minimum applies from *Withdrawals start* less *Build T2 this many years before*, or right
  away with no date. Until then nothing changes.
- **T2 minimum:** tagged securities must all be in one asset class group, and at least one must be on its buying order
  (Settings and the Dashboard tile warn otherwise). Short of the minimum by **more than the band**, it's treated as
  drift outside the band: the plan tops it up, selling the rest of the group in registered accounts (or non-registered
  holdings at a loss) to rebuy it if new money isn't enough. Within the band, the group's new money goes there first.
- **Withdrawal prompt:** from *Withdrawals start*, the Rebalance page asks *Do you need to withdraw from the portfolio to
  fund external cash?* and shows the T1 target. Enter an amount and **choose the account** – which one to draw from is a
  tax decision (RRSP/RRIF withdrawals are income, LIRA withdrawals are restricted). The plan treats it as cash leaving
  that account: it raises the amount there and balances what stays. Once you've withdrawn it, *Withdrawn* takes it off
  the account's cash (refused while the cash isn't there yet).
- **Where a withdrawal comes from** (inside the account you chose): equities (every class outside the T2 group) at or
  above target are sold as usual. Below target, short-term (T2) holdings there are sold first. More than *Don't sell
  equities … below target* (Settings, default 10%, relative: with a 60% target, below 54%) they aren't sold at all:
  T2 first, then the rest of the group. If the account can't raise it without equities, or holds no T2, the plan
  says so and plans as usual, so pick another account.
- **Yearly prompt:** each withdrawal marked *Withdrawn* is recorded with its date. The prompt shows the last one and
  the past 12 months' total; with none in a year, it says a withdrawal is due and pre-fills one year of spending. A
  *Default account for withdrawals* (Settings) is pre-selected – your or your tax specialist's choice; the app
  doesn't optimise it.
- **Refilling T2:** a shortfall beyond the band is topped up from the rest of the group in registered accounts, or
  from equities above their band.
- **Dashboard:** years of spending covered by T1 (its target), T2, T3, the whole portfolio, and in total.

## Person and tax
Optional (Settings → *Person and tax*), per portfolio. It's the first step toward a strategy advisor and feeds the
Dashboard's *Tax this year* tile. Figures are estimates for your own homework, not for filing.
- **Person:** birth year, province or territory (Ontario by default), employment income until withdrawals start
  (Spending tiers' date), a workplace pension from then, CPP start age and amount, OAS start age.
- **Household:** link your spouse's portfolio (both ways). The strategy advisor will read both as one household; nothing
  else changes.
- **This year's figures the app can't see:** taxable income apart from capital gains (left empty, it's estimated from
  the person fields – without OAS, withdrawals or investment income), net capital gains realised outside the app, net
  capital losses carried forward (as on your notice of assessment), RRSP and TFSA room. Stored per tax year.
- **Tax this year (Dashboard):** marginal rate on ordinary income and on the next dollar of capital gain; net gains
  realised this year (trades and redemptions recorded in the app, plus those outside); the extra tax they cause after
  losses carried forward; OAS clawback headroom (or the amount repayable) once you're 60 or have an OAS start age; the
  year RRSPs must become RRIFs, and the RRIF minimum once it applies.
- **The arithmetic** (`services/tax.py`): 2026 federal and Ontario brackets, basic personal amounts (the federal one
  shrinking across the 29% bracket), Ontario surtax and Health Premium, 50% capital gains inclusion, OAS recovery
  threshold and 15% rate, RRIF minimum factors. Only the basic personal amount is claimed (no age, pension or dividend
  credits). Other provinces can be chosen, but their tax isn't worked out yet. A year without its own tables uses the
  latest one. Sources are listed at the top of the module.

### Change history
Settings → *Change history* lists every change to the portfolio's settings, targets, groups (target, ranges, buying
orders), class buying orders, securities' settings (asset class, buying, limits, short-term, phase-out) and the person
and tax profile: when, from what, to what, and who (you, a revert, or the strategy review, with its reason). Every form is
covered: the app compares a snapshot of the settings before and after each save (`services/changelog.py`). *Revert*
puts a single value back and logs that too; lists such as a buying order, and settings that didn't exist before the
change, are changed on their own page. Reverting one target can leave targets not totalling 100%, so check them.

## Strategy review
**Preview, off by default.** Switch it on under Settings → *Strategy advisor (preview)* (per login); switched off, its
pages and sidebar entry are hidden and nothing else changes. The flag lets releases ship from `develop` while the
advisor is still being built.

*Strategy review* in the sidebar asks Claude to review the household's strategy and propose setting changes. It runs
in your own Claude chat (claude.ai), so it costs nothing beyond your Claude plan, and the app never calls an AI service
itself. Claude only proposes; trades still come from the rebalance plan.
1. **Start a review.** The app takes a snapshot of the active portfolio and, if linked under *Person and tax*, your
   spouse's: holdings by account type, targets and group ranges, buying orders, securities and their flags, unrealised
   gains in non-registered accounts, the *Tax this year* figures, spending tiers and a few plan settings. Amounts are
   rounded to $1,000 ($100 below $10,000). It holds **no names, email, broker, account names or numbers**: accounts are
   labelled like *RRSP 1*. The prompt shown is exactly what Claude will see.
2. **Copy the prompt** into a new Claude chat (the strongest model you have, with extended thinking if offered).
3. **Paste Claude's whole answer back.** It has a short memo and a JSON block of proposals, each with its reason, the
   snapshot figures it relies on and a confidence. Each is checked against today's settings (and again every time the
   page opens): only these settings can change – a class or group target, a class's range in its group, a buying order
   (tickers already in that class or group), the loss-switch threshold, how non-registered sales are handled, and years
   of spending kept short-term. A target may move at most 5 points per review. An answer for another snapshot is
   refused. A proposal that fails is listed with the reason and can't be accepted.
4. **Accept or reject each proposal.** The *what-if* works out the rebalance plan under today's settings and with the
   accepted changes, side by side (trades, sales in non-registered accounts, gains and losses realised, drift), without
   saving anything. Targets must still total 100%.
5. **Apply.** Each change is logged in *Change history* as made by the advisor, with its reason, and can be reverted
   there. Generate a new rebalance plan to use them. Reviews are kept, with the memo, until you delete them.

Coming next: an *Explain* question for a plan, and a decision check before irreversible moves (illiquid redemptions,
large taxable sales or withdrawals). Fund research and decumulation (RRSP meltdown) come later.

## How the rebalancer works
The plan comes from an optimiser (mixed-integer program, solved with HiGHS via SciPy) that weighs all possible trades
at once instead of applying rules one after another. Logic: `services/optimizer.py` (pure, unit-tested);
database adapter: `rebalancer.py`.

It minimises, in order of weight:
- Drift outside the balanced band (Settings) – drift inside the band is nearly free, so it doesn't chase exact targets
- Capital gains realised in taxable accounts (from book value; losses aren't penalised – see stage 3 below)
- Number of trades (plus the per-trade cost from Settings)
- Number of positions – discourages new positions and closes small scattered ones when cheap (by merging the same
  security across accounts – a plan never sells one security and buys a different one of the same asset class in
  the same account)
- Buying in lower-priority accounts
- Idle cash
- A tiny tie-breaker toward selling a security that's being phased out (never enough to add a trade)

Two stages: first the cheapest plan that brings every class inside its band (a portfolio already within its bands
gets no trades). Then, if trades are needed anyway, the same number of trades with no extra realised gain is re-sized
to land as close to target as possible – furthest-off classes first. Finally (stage 3), with that plan's shape frozen
– same number of trades, no more realised gain, every asset class ending in the same place – it re-picks *who* sells,
preferring a non-registered holding at a loss over a registered one: a loss in an RRSP or TFSA has no tax value, a
non-registered one offsets capital gains this year, the previous three, or later. This never adds trades, and a loss
sale it picks is never paired with a buy of another security in the same asset class (the two could be identical
property). Holdings with no book value, and provider-managed ones, never count as at a loss. The plan lists the loss
sales and reminds you not to rebuy them – in any account, yours or your spouse's, DRIPs included – for 30 days.

Always respected:
- Each account funds its own buys; no account's cash goes negative; FX at the spot rate, plus your conversion fee if
  you set one (you're told when an account needs to convert currency, and what it costs)
- Taxable sells: **Never / Ask / Allow** (Settings). *Ask* plans without them and, if something is still outside its
  band, offers the alternative along with the gain it would realise. **Sell non-registered holdings at a loss
  without asking** (Settings, on by default) lets *Never* and *Ask* still sell a taxable holding that's at a loss,
  since that realises no gain
- Superficial-loss rule: no loss sale and repurchase of the same security in one plan, no buy within 30 days of a
  recorded loss sale, no loss sale within 30 days of a recorded buy. Only trades executed in this app are known.
  Optionally also checked against a linked portfolio (Settings, default off)
- Optional fractional final buy per account to use up leftover cash, without pushing a class past its band

## Recording executed trades
Place the plan's trades at your brokerage, then click **Executed…** on each one and enter what was actually filled.
The fields come pre-filled with the plan's numbers, so a trade that went exactly as planned is one click.
- **Fill price and quantity:** these, not the plan's numbers, update holdings, cash and book value. The plan's
  numbers are kept on the trade for reference. A price more than 5% from the planned one asks you to confirm.
- **Commission** (taxable accounts, or any account when Settings has a per-trade cost): in the security's currency,
  pre-filled from the per-trade cost. It's added to book value on a buy and taken off the proceeds on a sale.
- **Trade date** (every account, default today): the 30-day superficial-loss window counts from this date. It matters
  in registered accounts too: buying in an RRSP or TFSA within 30 days of a taxable loss sale makes the loss superficial.
- **Exchange rate** (taxable trades in a security priced in another currency than the base): pre-filled with the Bank
  of Canada daily rate for the trade date (the last one published before it on weekends and holidays), which the CRA
  accepts. You can enter your own instead. It's stored on the trade and used for the realised gain; book value stays
  in the security's currency. If no rate can be found, the spot rate is used and you're told.
- Cash moves in the security's currency: a USD sale adds to the account's USD cash, a USD buy spends it first. Only
  what has to be converted moves at the spot rate, since the brokerage's own conversion isn't known here.
- After each trade, the rest of the plan is re-planned from the actual cash and holdings, so the last buy in each
  account is re-sized for you. If a buy cost slightly more than the cash recorded here (up to $1 or 0.5%), the cash is
  set to 0; a bigger gap means the cash balance is wrong, so you're asked to fix it on the Holdings page first.

## Multiple portfolios
- Switch the active portfolio from the selector at the top of the sidebar; manage them on the Portfolios page.
- Each portfolio is fully separate: accounts, securities, asset classes, targets, holdings and book values,
  rebalancing settings and plan. A page or form can only touch the active portfolio's data.
- Shared between them: the price sheet and refresh interval (login settings), and a price typed by hand is copied to
  the same ticker in your other portfolios.
- A new portfolio can start with a one-time copy of the current one's asset classes, securities and targets.
- Superficial loss across portfolios is opt-in: link your spouse's portfolio so a loss sale in one isn't paired with a
  buy of the same ticker in the other.

## Not (yet) handled
Tax-loss harvesting, asset location beyond buying orders by account type (no per-account exceptions), cross-account transfers, and trades
placed outside the app (they aren't seen by the 30-day superficial-loss window).

## Installation
Runs as a single Docker container with a SQLite database in `./data`.

1. **Google Cloud project** (console.cloud.google.com):
   - Enable the **Google Sheets API**.
   - Configure the OAuth consent screen (External; add yourself as a test user) with the scopes `openid`, `email`,
     `profile` and `https://www.googleapis.com/auth/spreadsheets.readonly`.
   - Create an **OAuth client ID** (Web application) with the authorised redirect URI
     `https://<your-host>/auth/callback` (`http://localhost:8080/auth/callback` for local testing).
2. **Environment** – create a `.env` next to `docker-compose.yml`:
   ```
   SECRET_KEY=<long random string, e.g. from `openssl rand -hex 32`>
   GOOGLE_CLIENT_ID=<from step 1>
   GOOGLE_CLIENT_SECRET=<from step 1>
   ```
   `FLASK_ENV=production` makes the callback URL and session cookie HTTPS-only, so put the app behind a reverse proxy
   with TLS (or leave it unset for plain-HTTP testing).
3. **docker-compose.yml**:
   ```yaml
   services:
     web:
       build: .
       container_name: portfolio_rebalancer
       ports:
         - "8080:5000"
       environment:
         - FLASK_ENV=production
         - SECRET_KEY=${SECRET_KEY}
         - GOOGLE_CLIENT_ID=${GOOGLE_CLIENT_ID}
         - GOOGLE_CLIENT_SECRET=${GOOGLE_CLIENT_SECRET}
         - DATABASE_URL=sqlite:////app/data/portfolio.db   # 4 slashes = absolute path
         - ALLOW_NEW_DATABASE=${ALLOW_NEW_DATABASE:-}   # first install only, see README
       volumes:
         - ./data:/app/data
         - ./logs:/app/logs
       restart: unless-stopped
       healthcheck:
         test: ["CMD", "curl", "-f", "http://localhost:5000/"]
         interval: 30s
         timeout: 10s
         retries: 3
         start_period: 40s
   ```
   (The `docker-compose.yml` in the repo also mounts the source tree into the container – handy for development,
   not needed to run it.)
4. **First start only:** `ALLOW_NEW_DATABASE=1 docker compose up -d --build` (or add `ALLOW_NEW_DATABASE=1` to `.env`
   and remove it once the app is up). Sign in, then set your price sheet ID in **Settings** and open **Quick start**.

**Missing-database check.** In production (`FLASK_ENV=production`) the app refuses to start if the database file
doesn't exist, instead of quietly creating an empty one. That turns a mis-mounted data folder into an obvious error
(container exits; the reason is in `docker logs portfolio_rebalancer` and `logs/error.log`) rather than a
"Your account has been created" welcome on a blank database while your data sits elsewhere. `ALLOW_NEW_DATABASE=1`
is only for creating the database on a new install – leave it set and the check is off. Development (no
`FLASK_ENV=production`) and the tests are unaffected.

### Running as a Portainer stack
Portainer resolves relative paths (`./data`, `./logs`, `.`) against its own stack folder (e.g.
`/data/compose/<id>/`), not your clone, so a stack pasted from the repo's `docker-compose.yml` starts on an empty
data folder. In the stack:
- Use **absolute host paths** for the volumes, e.g. `/mnt/docker-config/portfolio-rebalancer/data:/app/data` and
  `…/logs:/app/logs`.
- Drop the source mount (`.:/app`) – under Portainer it would mount the empty stack folder over the code – or make it
  absolute too if you want live code from your clone.
- Don't use `build: .` in the stack: Portainer builds from its own copy in the stack folder, which can be far older
  than your clone, and the old code then fails against your migrated database (e.g. `no such column:
  users.base_currency`). Build from the clone under a tag of its own – `docker build -t portfolio-rebalancer:local .`
  – and use `image: portfolio-rebalancer:local` in the stack. To upgrade: `git pull`, rebuild that tag, redeploy.
  (Not `portfolio-rebalancer-web`: that's the name compose gives its own build, so a stack named
  `portfolio-rebalancer` would overwrite it.)
- Set `SECRET_KEY`, `GOOGLE_CLIENT_ID` and `GOOGLE_CLIENT_SECRET` under the stack's **Environment variables** (your
  `.env` isn't read).

To check where a running container keeps its data:
```
docker inspect portfolio_rebalancer --format '{{range .Mounts}}{{.Source}} -> {{.Destination}}{{"\n"}}{{end}}'
```

## Upgrading
What changed in each release: [CHANGELOG.md](CHANGELOG.md). `main` holds the latest release, tagged `vX.Y.Z` (1.2.0
is current); `develop` holds the work for the next one.

Pull, rebuild and restart (`docker compose up -d --build` – the code is mounted into the container, but new
library versions only arrive with a rebuild). Schema and data changes run automatically on startup (`migrations.py`, no Alembic) and are
safe to run repeatedly. **Back up `data/portfolio.db` first** – some steps can't be undone:
- Pre-portfolio databases move into a portfolio called "My Portfolio" with your old settings; the securities and
  asset-class tables are rebuilt so tickers are unique per portfolio instead of globally.
- Book values stored for registered accounts are cleared.
- Unused columns are dropped (old per-user settings once copied to the first portfolio, `accounts.priority/notes`,
  `securities.is_public`). Needs SQLite 3.35+ (the Docker image has it); otherwise they're left in place, harmlessly.
- From 1.1 to 1.2: Securities-page *Restricted* settings become buying orders and *Prioritized* is dropped (check
  **Settings → Buying order**), pending redemptions are set to reinvest, and the first plan asks you to confirm every
  typed price once.

## Development
```
pip install -r requirements.txt
SECRET_KEY=dev GOOGLE_CLIENT_ID=… GOOGLE_CLIENT_SECRET=… python app.py      # http://localhost:5000
python -m pytest tests/ -q
```
Layout: `app.py` (routes), `models.py`, `migrations.py`, `rebalancer.py` (database ↔ optimiser), `services/`
(`optimizer.py`, `prices.py`, `fx.py`, `portfolio.py`, `entry.py` for data entry, `money.py` for amount formatting,
`price_review.py` for the check of typed prices, `groups.py` for asset class groups, `db_guard.py` for the missing-database check),
`templates/`, `static/` (`app.css`, `app.js`), `tests/`.

## Dependencies
- `requirements.in` lists the direct dependencies with version ranges. `requirements.txt` is the **lock file**: every
  package, including dependencies of dependencies, pinned to an exact version with hashes, so each build installs
  exactly what was tested and pip refuses a tampered download.
- **Changing a dependency:** edit `requirements.in`, then regenerate the lock in the same Python as the image:
  ```
  docker run --rm -v "$PWD":/w -w /w -u "$(id -u):$(id -g)" -e HOME=/tmp python:3.13-slim sh scripts/lock-deps.sh
  ```
  Add `--upgrade` at the end to move every pin to the newest version the ranges allow.
- **Dependabot** opens update PRs against `develop` every Saturday (Python packages grouped into one PR for
  minor/patch, major versions separately; the base image; GitHub Actions monthly).
- **CI** (`.github/workflows/ci.yml`) runs on every PR and push to `main`/`develop`: the lock file must match
  `requirements.in`, the tests run inside the built Docker image, and `pip-audit` fails on any known vulnerability.
  The audit also runs every Monday, since new CVEs get published for versions that haven't changed.
- Merge an update PR when CI is green, then on the server: `git pull && docker compose up -d --build`.
