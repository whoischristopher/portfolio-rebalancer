from flask_login import UserMixin
from datetime import date, datetime
from extensions import db

# A provider-managed holding's book value (see Security.is_managed) goes out of date on
# its own, so the app asks for the statement date and flags it after this many days.
BOOK_VALUE_STALE_DAYS = 90

# Days after which a price nobody feeds automatically has to be checked before a plan is
# made (Portfolio.manual_price_max_days; 0 = never ask).
MANUAL_PRICE_MAX_DAYS = 3

# Security.buy_status: may the plan put money into it?
BUY_OPEN = 'open'            # anywhere the account restrictions allow
BUY_EXISTING = 'existing'    # only accounts that already hold it (no new positions)
BUY_CLOSED = 'closed'        # no new money at all
BUY_STATUSES = (BUY_OPEN, BUY_EXISTING, BUY_CLOSED)

class User(UserMixin, db.Model):
    '''User model for authentication'''
    __tablename__ = 'users'
    
    id = db.Column(db.Integer, primary_key=True)
    google_id = db.Column(db.String(255), unique=True, nullable=False, index=True)
    email = db.Column(db.String(255), unique=True, nullable=False, index=True)
    name = db.Column(db.String(255))
    picture = db.Column(db.String(512))
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    last_login = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    # Rebalancing settings live on Portfolio. The old copies on this table (base_currency,
    # balanced_threshold, trade_cost, …) are read once by migrations.py and then dropped.

    # OAuth token storage
    google_token = db.Column(db.Text)  # JSON string of the token dict
    
    # Optional: store the user's price sheet ID
    price_sheet_id = db.Column(db.String(255))  # e.g., "1abc...xyz"
    prices_updated_at = db.Column(db.DateTime)                  # last successful price-sheet read (UTC)
    price_refresh_minutes = db.Column(db.Integer, default=15)   # auto-refresh when older; 0 = never
    # Column-A tickers at the last successful read, JSON {"tickers": [...], "priced": [...]} –
    # lets every page show which securities the sheet is missing without re-reading it.
    price_sheet_snapshot = db.Column(db.Text)
    # Feature flag: the strategy advisor (Strategy review page and what comes after it) is
    # shown only when this is on. Off by default while the advisor is being built.
    advisor_enabled = db.Column(db.Boolean, default=False)
 
    # Relationships
    portfolios = db.relationship('Portfolio', back_populates='user', lazy=True, cascade='all, delete-orphan',
                                 foreign_keys='Portfolio.user_id', order_by='Portfolio.id')
    targets = db.relationship('Target', back_populates='user', lazy=True, cascade='all, delete-orphan')
    accounts = db.relationship('Account', back_populates='user', lazy=True, cascade='all, delete-orphan')
    security_preferences = db.relationship('SecurityPreference', back_populates='user', lazy=True, cascade='all, delete-orphan') 
    
    def __repr__(self):
        return f'<User {self.email}>'


class Portfolio(db.Model):
    '''A self-contained portfolio: its own accounts, securities, asset classes, targets,
    holdings/ACB, plan and rebalancing settings. One login can manage several (e.g. your
    own and your spouse's); nothing is shared between them except the price feed.

    The rebalancing settings below used to live on User (migrated by migrations.py).'''
    __tablename__ = 'portfolios'

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('users.id'), nullable=False, index=True)
    name = db.Column(db.String(100), nullable=False)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    base_currency = db.Column(db.String(3), default='CAD')
    balanced_threshold = db.Column(db.Float, default=0.5)
    precision_rebalancing = db.Column(db.Boolean, default=True)   # = fractional final buy per account
    trade_cost = db.Column(db.Float, default=0.0)                 # per trade, in base currency
    taxable_sell_mode = db.Column(db.String(10), default='ask')   # 'never' | 'ask' | 'allow'
    # In Never/Ask mode, still allow selling a taxable holding that's at a loss (it realises
    # no gain) – and when something has to be sold, prefer it over a registered holding.
    allow_loss_sells = db.Column(db.Boolean, default=True)
    # Phase-outs: offer to switch a taxable holding of a phased-out security now when that
    # realises a loss of at least this % of its book value (the replacement must not be
    # treated as identical property). Shown as an opt-in offer on the Rebalance page.
    loss_switch_min_pct = db.Column(db.Float, default=20.0)
    # Ask to check typed prices/values older than this many days before planning. 0 = never.
    manual_price_max_days = db.Column(db.Integer, default=MANUAL_PRICE_MAX_DAYS)
    last_plan_summary = db.Column(db.Text)                        # JSON from rebalancer.generate_plan
    # What the upgrade did with the old Securities-page restrictions (JSON list of lines),
    # shown on the Buying order page until dismissed.
    buying_order_notice = db.Column(db.Text)
    # Currency conversion fee schedule, JSON [[from amount (base), % fee], …] ascending from 0.
    # NULL/empty = conversions are free (planned at spot rate).
    fx_fee_tiers = db.Column(db.Text)
    # Spending tiers (Settings). Off unless a spending need is set. The need is a yearly
    # amount in the base currency as of spending_as_of, indexed by spending_index_pct a year.
    spending_need = db.Column(db.Float)
    spending_as_of = db.Column(db.Date)
    spending_index_pct = db.Column(db.Float, default=2.0)
    retirement_date = db.Column(db.Date)              # withdrawals start; the prompt shows from here
    tiers_lead_years = db.Column(db.Float, default=0.0)   # short-term minimums apply this long before it
    external_cash_years = db.Column(db.Float)         # T1: years of spending to keep outside the portfolio
    short_term_years = db.Column(db.Float)            # T2: years of spending in short-term-tagged securities
    # A withdrawal to fund external cash, planned until marked done: JSON {"account_id", "amount" (base)}.
    planned_withdrawal = db.Column(db.Text)
    withdrawal_account_id = db.Column(db.Integer, nullable=True)        # default account (plain id: no FK cycle)
    # Withdrawals don't sell equities more than this % (relative to their target) below target.
    equity_floor_pct = db.Column(db.Float, default=10.0)

    # Person and tax profile (strategy advisor, Phase 0). One person per portfolio; a spouse
    # has their own portfolio, linked below as the household.
    birth_year = db.Column(db.Integer)
    province = db.Column(db.String(2), default='ON')
    employment_income = db.Column(db.Float)       # yearly, until the retirement date
    pension_income = db.Column(db.Float)          # defined-benefit pension, yearly, once it starts
    cpp_start_age = db.Column(db.Integer)
    cpp_income = db.Column(db.Float)              # yearly estimate at that start age, today's dollars
    oas_start_age = db.Column(db.Integer)
    # The spouse's portfolio, for a household view (set both ways). Plain id: no FK cycle.
    household_portfolio_id = db.Column(db.Integer, nullable=True)

    @property
    def fx_tiers(self) -> list:
        import json
        try:
            return [tuple(t) for t in json.loads(self.fx_fee_tiers)] if self.fx_fee_tiers else []
        except (ValueError, TypeError):
            return []
    # Optional: also respect the superficial-loss rule against trades recorded in this
    # other portfolio (e.g. your spouse's – an affiliated person). NULL = off (default).
    sl_link_portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=True)

    user = db.relationship('User', back_populates='portfolios', foreign_keys=[user_id])
    sl_link_portfolio = db.relationship('Portfolio', remote_side=[id], foreign_keys=[sl_link_portfolio_id])
    accounts = db.relationship('Account', back_populates='portfolio', lazy=True, cascade='all, delete-orphan')
    targets = db.relationship('Target', back_populates='portfolio', lazy=True, cascade='all, delete-orphan')
    securities = db.relationship('Security', back_populates='portfolio', lazy=True, cascade='all, delete-orphan')
    asset_classes = db.relationship('AssetClass', back_populates='portfolio', lazy=True, cascade='all, delete-orphan')
    security_preferences = db.relationship('SecurityPreference', back_populates='portfolio', lazy=True,
                                           cascade='all, delete-orphan')

    allocation_groups = db.relationship('AllocationGroup', back_populates='portfolio', lazy=True,
                                        cascade='all, delete-orphan')
    plan_overrides = db.relationship('PlanOverride', lazy=True, cascade='all, delete-orphan')
    tax_years = db.relationship('TaxYear', lazy=True, cascade='all, delete-orphan', order_by='TaxYear.year')
    setting_changes = db.relationship('SettingChange', lazy=True, cascade='all, delete-orphan')
    advisor_reviews = db.relationship('AdvisorReview', lazy=True, cascade='all, delete-orphan',
                                      order_by='AdvisorReview.id.desc()')

    def __repr__(self):
        return f'<Portfolio {self.id} {self.name}>'


class Account(db.Model):
    '''Investment account model'''
    __tablename__ = 'accounts'
    
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('users.id'), nullable=False, index=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    name = db.Column(db.String(255), nullable=False)
    account_type = db.Column(db.String(50))  # 'RRSP', 'TFSA', 'Non-registered', etc.
    currency = db.Column(db.String(3), default='CAD')  # Account currency
    is_registered = db.Column(db.Boolean, default=False)  # Tax status
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    cash_balance = db.Column(db.Float, default=0.0)  # In account's currency
    # Cash held in the other currency (USD for a CAD account, CAD for a USD one): brokers keep
    # the two apart, and converting costs a fee (Settings).
    cash_alt = db.Column(db.Float, default=0.0)
    
    # Relationships
    holdings = db.relationship('Holding', back_populates='account', lazy=True, cascade='all, delete-orphan')
    user = db.relationship('User', back_populates='accounts')
    portfolio = db.relationship('Portfolio', back_populates='accounts')
    
    @property
    def alt_currency(self) -> str:
        return 'CAD' if (self.currency or 'CAD') == 'USD' else 'USD'

    def cash_by_currency(self) -> dict:
        """{currency: amount} of the account's cash, home currency first."""
        return {self.currency or 'CAD': self.cash_balance or 0.0, self.alt_currency: self.cash_alt or 0.0}

    def cash_in_base(self, base, exchange_rates) -> float:
        from services.fx import convert_to_base
        return sum(convert_to_base(v, c, base, exchange_rates) for c, v in self.cash_by_currency().items() if v)

    def add_cash(self, amount, ccy, exchange_rates):
        """Credit *amount* in *ccy* to that currency's cash (another currency: converted at spot
        into the account's own)."""
        from services.fx import convert_to_base
        home = self.currency or 'CAD'
        if ccy == self.alt_currency:
            self.cash_alt = (self.cash_alt or 0.0) + amount
        else:
            self.cash_balance = (self.cash_balance or 0.0) + (
                amount if ccy == home else convert_to_base(amount, ccy, home, exchange_rates))

    def spend_cash(self, amount, ccy, exchange_rates) -> float:
        """Pay *amount* in *ccy*: from that currency's cash first, the rest converted at spot from
        the other. Returns the shortfall (in *ccy*) left after both are used up, without
        taking either below 0 for it."""
        from services.fx import convert_to_base
        home = self.currency or 'CAD'
        mine, other = ('cash_alt', 'cash_balance') if ccy == self.alt_currency else ('cash_balance', 'cash_alt')
        mine_ccy = ccy if ccy in (home, self.alt_currency) else home
        need = amount if mine_ccy == ccy else convert_to_base(amount, ccy, mine_ccy, exchange_rates)
        have = getattr(self, mine) or 0.0
        take = min(max(have, 0.0), need)
        setattr(self, mine, have - take)
        need -= take
        if need <= 1e-9:
            return 0.0
        other_ccy = self.alt_currency if mine == 'cash_balance' else home
        need_other = convert_to_base(need, mine_ccy, other_ccy, exchange_rates)
        have = getattr(self, other) or 0.0
        take = min(max(have, 0.0), need_other)
        setattr(self, other, have - take)
        left = convert_to_base(need_other - take, other_ccy, ccy, exchange_rates)
        return left if left > 1e-6 else 0.0

    def total_value_in_base_currency(self, exchange_rates):
        '''Calculate total account value in base currency'''
        total = 0
        for holding in self.holdings:
            total += holding.market_value_in_base_currency(exchange_rates)
        return total

    
    def __repr__(self):
        return f'<Account {self.name}>'


class Holding(db.Model):
    '''Individual security holding'''
    __tablename__ = 'holdings'
    
    id = db.Column(db.Integer, primary_key=True)
    account_id = db.Column(db.Integer, db.ForeignKey('accounts.id'), nullable=False, index=True)

    # NEW line: link each holding directly to its Security entry
    security_id = db.Column(db.Integer, db.ForeignKey("securities.id"), nullable=False, index=True)

    quantity = db.Column(db.Float, nullable=False)
    price = db.Column(db.Float, nullable=False)
    # Book value (adjusted cost base): TOTAL for the position, in the SECURITY's
    # currency (same as price). Gains are estimated by converting at spot, so for
    # USD holdings the FX component of the gain is approximate.
    # Only matters for non-registered accounts; NULL = unknown (treated as all gain).
    book_value = db.Column(db.Float, nullable=True)
    # Date the book value was true (e.g. the statement date it was copied from). Matters
    # for provider-managed securities, whose ACB changes without any trade recorded here.
    book_value_as_of = db.Column(db.Date, nullable=True)
    # How many broker accounts this holding is spread over, for a security with a
    # per-account limit (Security.account_limit). E.g. PE in the TFSA held in two broker
    # "TFSA – Private Equity" accounts because the first one reached its limit → 2, and
    # the holding may grow to 2 × the limit. NULL/0 is read as 1.
    broker_accounts = db.Column(db.Integer, nullable=True, default=1)
    # When this position's value was last entered or confirmed (UTC). Used for $1-a-unit
    # securities, where the value lives in the quantity (see services/price_review.py).
    # NULL = unknown (rows from before this column existed).
    valued_at = db.Column(db.DateTime, nullable=True, default=datetime.utcnow)
    notes = db.Column(db.Text)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    # Relationships
    account = db.relationship("Account", back_populates="holdings")
    security = db.relationship("Security", back_populates="holdings")
    
    @property
    def market_value(self):
        '''Market value in security's currency'''
        return self.quantity * self.price
    
    def market_value_in_base_currency(self, exchange_rates):
        value = self.market_value
        sec_currency = self.security.currency  # single source of truth
        base_currency = self.account.portfolio.base_currency
        if sec_currency != base_currency:
            rate = exchange_rates.get(f"{sec_currency}_TO_{base_currency}", 1.0)
            value *= rate
        return value

    @property
    def book_value_age_days(self):
        '''Days since book_value_as_of; None if no date was recorded.'''
        return None if self.book_value_as_of is None else (date.today() - self.book_value_as_of).days

    @property
    def book_value_stale(self):
        '''True when this is a provider-managed position in a taxable account whose book
        value is missing, undated, or older than BOOK_VALUE_STALE_DAYS.'''
        if not self.security.is_managed or self.account.is_registered:
            return False
        if self.book_value is None or self.book_value_as_of is None:
            return True
        return self.book_value_age_days > BOOK_VALUE_STALE_DAYS

    @property
    def broker_account_count(self):
        return max(1, int(self.broker_accounts or 1))

    @property
    def limit_value(self):
        """Most this holding may be worth (security currency) before the plan stops buying
        it here – None when the security has no per-account limit."""
        lim = self.security.account_limit
        return None if not lim or lim <= 0 else lim * self.broker_account_count

    @property
    def limit_room(self):
        """What can still be added before the limit (security currency, never negative)."""
        lim = self.limit_value
        return None if lim is None else max(0.0, lim - self.market_value)

    @property
    def ticker(self):
        return self.security.ticker
    
    @property
    def currency(self):
        return self.security.currency
    
    @property
    def asset_class_id(self):
        return self.security.asset_class_id
    
    def __repr__(self):
        return f'<Holding {self.security.ticker}: {self.quantity} @ ${self.price} {self.security.currency}>'


class Target(db.Model):
    '''Target allocation for asset classes'''
    __tablename__ = 'targets'
    
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('users.id'), nullable=False, index=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    asset_class_id = db.Column(db.Integer, db.ForeignKey('asset_classes.id'), nullable=False)
    asset_class = db.relationship('AssetClass', back_populates='targets')
    portfolio = db.relationship('Portfolio', back_populates='targets')
    target_percentage = db.Column(db.Float, nullable=False)
    
    user = db.relationship('User', back_populates='targets')
    
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    
    def __repr__(self):
        return f'<Target {self.asset_class}: {self.target_percentage}%>'


class ExchangeRate(db.Model):
    '''Store exchange rates for currency conversion'''
    __tablename__ = 'exchange_rates'
    
    id = db.Column(db.Integer, primary_key=True)
    from_currency = db.Column(db.String(3), nullable=False, index=True)
    to_currency = db.Column(db.String(3), nullable=False, index=True)
    rate = db.Column(db.Float, nullable=False)
    date = db.Column(db.DateTime, default=datetime.utcnow, index=True)
    source = db.Column(db.String(50))  # 'manual', 'api'
    
    def __repr__(self):
        return f'<ExchangeRate {self.from_currency}/{self.to_currency}: {self.rate}>'

class RebalanceTransaction(db.Model):
    '''Recommended transactions for rebalancing'''
    __tablename__ = 'rebalance_transactions'
    
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('users.id'), nullable=False, index=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    account_id = db.Column(db.Integer, db.ForeignKey('accounts.id'), nullable=False)
    security_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=True)
    
    action = db.Column(db.String(10))  # 'BUY' or 'SELL'
    quantity = db.Column(db.Float, nullable=False)
    price = db.Column(db.Float, nullable=False)
    amount = db.Column(db.Float, nullable=False)  # Total dollar amount
    currency = db.Column(db.String(3))
    
    is_final_trade = db.Column(db.Boolean, default=False)  # Use fractional shares to zero cash
    requires_user_selection = db.Column(db.Boolean, default=False)  # Multiple securities available
    available_securities = db.Column(db.JSON, nullable=True)  # List of security IDs if user needs to choose
    
    realized_gain = db.Column(db.Float, nullable=True)  # SELLs in taxable accounts, base currency

    execution_order = db.Column(db.Integer)  # Sequence number
    executed = db.Column(db.Boolean, default=False)
    executed_at = db.Column(db.DateTime)     # when it was recorded in the app (UTC)

    # Filled in when a trade is recorded as executed. quantity/price/amount above then hold
    # the ACTUAL fill; the plan's numbers are kept here for reference.
    planned_quantity = db.Column(db.Float, nullable=True)
    planned_price = db.Column(db.Float, nullable=True)
    commission = db.Column(db.Float, nullable=True)     # security currency; added to ACB / taken off proceeds
    trade_date = db.Column(db.Date, nullable=True)      # date the trade was placed (superficial-loss window)
    # Taxable trades in a security priced in another currency than the base: the
    # security→base rate on trade_date (Bank of Canada daily rate by default, as the CRA
    # accepts). Kept per trade so base-currency ACB can be rebuilt later.
    fx_rate = db.Column(db.Float, nullable=True)
    fx_rate_source = db.Column(db.String(20), nullable=True)  # 'boc' | 'manual' | 'spot'
    # A buy paid for by the expected proceeds of a pending redemption: shown, but it can't be
    # recorded until the money arrives (the plan is rebuilt then anyway).
    awaiting_redemption = db.Column(db.Boolean, default=False)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    
    account = db.relationship('Account')
    user = db.relationship('User')
    security = db.relationship('Security')
    
    def __repr__(self):
        return f'<Transaction {self.action} {self.quantity} of {self.security.ticker if self.security else "?"} @ ${self.price}>'


class PendingRedemption(db.Model):
    '''A redemption request filed for an illiquid holding, paid out months later.
    While pending, the units are left out of rebalancing. With reinvest (the default) the
    expected proceeds are earmarked as cash in the account: the plan spends them, and the
    buys they pay for wait until the money arrives. Without it (money to be withdrawn) the
    proceeds are left out too.'''
    __tablename__ = 'pending_redemptions'

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey('users.id'), nullable=False, index=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    account_id = db.Column(db.Integer, db.ForeignKey('accounts.id'), nullable=False)
    security_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=False)
    quantity = db.Column(db.Float, nullable=False)
    requested_on = db.Column(db.Date, default=lambda: datetime.utcnow().date())
    expected_on = db.Column(db.Date, nullable=True)
    status = db.Column(db.String(10), default='pending')    # pending | received | cancelled
    received_on = db.Column(db.Date, nullable=True)
    proceeds = db.Column(db.Float, nullable=True)           # security currency
    reinvest = db.Column(db.Boolean, default=True)          # False = proceeds will be withdrawn

    account = db.relationship('Account')
    security = db.relationship('Security')


class AssetClass(db.Model):
    __tablename__ = 'asset_classes'
    __table_args__ = (db.UniqueConstraint('portfolio_id', 'name', name='uq_asset_classes_portfolio_name'),)
    id = db.Column(db.Integer, primary_key=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    name = db.Column(db.String(100), nullable=False)          # unique within a portfolio
    portfolio = db.relationship('Portfolio', back_populates='asset_classes')

    # One-to-many link: an asset class has many securities
    securities = db.relationship('Security', back_populates='asset_class', cascade='all, delete-orphan')

    targets = db.relationship('Target', back_populates='asset_class', cascade='all, delete-orphan')
    allocations = db.relationship('SecurityAllocation', back_populates='asset_class', cascade='all, delete-orphan')
    group_membership = db.relationship('AllocationGroupMember', back_populates='asset_class',
                                       cascade='all, delete-orphan')
    buying_order = db.relationship('ClassAccountPreference', back_populates='asset_class',
                                   cascade='all, delete-orphan', order_by='ClassAccountPreference.rank')


# ---------- Asset class groups ---------- #
class AllocationGroup(db.Model):
    """Several asset classes sharing one target, e.g. Bonds 11% = Canadian + US bonds. The
    member classes have no Target of their own. See services/groups.py."""
    __tablename__ = 'allocation_groups'
    __table_args__ = (db.UniqueConstraint('portfolio_id', 'name', name='uq_allocation_groups_portfolio_name'),)

    id = db.Column(db.Integer, primary_key=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    name = db.Column(db.String(100), nullable=False)
    target_percentage = db.Column(db.Float, nullable=False)

    portfolio = db.relationship('Portfolio', back_populates='allocation_groups')
    members = db.relationship('AllocationGroupMember', back_populates='group', cascade='all, delete-orphan',
                              order_by='AllocationGroupMember.id')
    preferences = db.relationship('GroupAccountPreference', back_populates='group', cascade='all, delete-orphan',
                                  order_by='GroupAccountPreference.rank')


class AllocationGroupMember(db.Model):
    """A class in a group and the range it may move in, in % of the portfolio. The unique
    asset_class_id is what keeps a class in one group only."""
    __tablename__ = 'allocation_group_members'

    id = db.Column(db.Integer, primary_key=True)
    group_id = db.Column(db.Integer, db.ForeignKey('allocation_groups.id'), nullable=False, index=True)
    asset_class_id = db.Column(db.Integer, db.ForeignKey('asset_classes.id'), nullable=False, unique=True)
    min_percentage = db.Column(db.Float, nullable=False, default=0.0)
    max_percentage = db.Column(db.Float, nullable=False)
    # LEGACY (spending tiers v1): converted to Portfolio.short_term_years + Security.short_term on upgrade.
    min_years = db.Column(db.Float)

    group = db.relationship('AllocationGroup', back_populates='members')
    asset_class = db.relationship('AssetClass', back_populates='group_membership')


class GroupAccountPreference(db.Model):
    """What to buy for a group in accounts of a type: rank 1 first, the next only when the
    ones before it are at a limit or can't be bought."""
    __tablename__ = 'group_account_preferences'
    __table_args__ = (db.UniqueConstraint('group_id', 'account_type', 'security_id', name='uq_group_pref_security'),
                      db.UniqueConstraint('group_id', 'account_type', 'rank', name='uq_group_pref_rank'))

    id = db.Column(db.Integer, primary_key=True)
    group_id = db.Column(db.Integer, db.ForeignKey('allocation_groups.id'), nullable=False, index=True)
    account_type = db.Column(db.String(50), nullable=False)
    rank = db.Column(db.Integer, nullable=False)
    security_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=False)

    group = db.relationship('AllocationGroup', back_populates='preferences')
    security = db.relationship('Security', back_populates='group_preferences')


class Withdrawal(db.Model):
    """A withdrawal to fund external cash (spending tiers), recorded when marked done."""
    __tablename__ = 'withdrawals'

    id = db.Column(db.Integer, primary_key=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    account_id = db.Column(db.Integer, db.ForeignKey('accounts.id', ondelete='SET NULL'), nullable=True)
    amount = db.Column(db.Float, nullable=False)          # base currency
    date = db.Column(db.Date, nullable=False)

    account = db.relationship('Account')


class PlanOverride(db.Model):
    """A review-step override: in this account, the group's buy goes to this security – all
    of it (amount NULL), or exactly this much (base currency) with the rest following the
    buying order. Kept across the re-plans after each recorded trade; used up when a buy
    of that security in that account is recorded, and cleared by a fresh "Generate"."""
    __tablename__ = 'plan_overrides'
    __table_args__ = (db.UniqueConstraint('account_id', 'group_id', name='uq_plan_override_account_group'),)

    id = db.Column(db.Integer, primary_key=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    account_id = db.Column(db.Integer, db.ForeignKey('accounts.id', ondelete='CASCADE'), nullable=False)
    group_id = db.Column(db.Integer, db.ForeignKey('allocation_groups.id', ondelete='CASCADE'), nullable=False)
    security_id = db.Column(db.Integer, db.ForeignKey('securities.id', ondelete='CASCADE'), nullable=False)
    amount = db.Column(db.Float, nullable=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    account = db.relationship('Account')
    group = db.relationship('AllocationGroup')
    security = db.relationship('Security')


class ClassAccountPreference(db.Model):
    """The buying order of an asset class that isn't in a group, like GroupAccountPreference:
    what accounts of a type may buy for the class, rank 1 first. A class with no rows at all
    may be bought anywhere, any of its securities; once it has some, an account type without
    a list doesn't buy it. While the class is in a group, the group's order is used instead."""
    __tablename__ = 'class_account_preferences'
    __table_args__ = (
        db.UniqueConstraint('asset_class_id', 'account_type', 'security_id', name='uq_class_pref_security'),
        db.UniqueConstraint('asset_class_id', 'account_type', 'rank', name='uq_class_pref_rank'))

    id = db.Column(db.Integer, primary_key=True)
    asset_class_id = db.Column(db.Integer, db.ForeignKey('asset_classes.id'), nullable=False, index=True)
    account_type = db.Column(db.String(50), nullable=False)
    rank = db.Column(db.Integer, nullable=False)
    security_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=False)

    asset_class = db.relationship('AssetClass', back_populates='buying_order')
    security = db.relationship('Security', back_populates='class_preferences')


# ---------- Security / SecurityPreference Models ---------- #
class Security(db.Model):
    __tablename__ = 'securities'
    __table_args__ = (db.UniqueConstraint('portfolio_id', 'ticker', name='uq_securities_portfolio_ticker'),)
    
    id = db.Column(db.Integer, primary_key=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    ticker = db.Column(db.String(20), nullable=False)       # e.g. VTI, MUB – unique within a portfolio
    name = db.Column(db.String(120))
    asset_class_id = db.Column(db.Integer, db.ForeignKey('asset_classes.id'), nullable=False)

    currency = db.Column(db.String(3), default='CAD')
    auto_update_price = db.Column(db.Boolean, default=True)
    is_illiquid = db.Column(db.Boolean, default=False)  # can't be sold on demand (private funds etc.)
    # Managed by a provider who trades inside it (e.g. a direct-indexing account held as
    # one $1-unit "security"). Its book value changes without trades recorded here, and
    # the superficial-loss rule doesn't apply to it as a whole – the provider's
    # underlying stock trades are the real dispositions.
    is_managed = db.Column(db.Boolean, default=False)
    last_price = db.Column(db.Float, nullable=True)   # THE price (security currency); holdings mirror it
    # When last_price was last read from the sheet, typed or confirmed (UTC). NULL = unknown.
    price_updated_at = db.Column(db.DateTime, nullable=True, default=datetime.utcnow)
    # Can the plan buy it? One of BUY_STATUSES, e.g. 'existing' for a product the provider
    # closed to new positions but still lets you top up.
    buy_status = db.Column(db.String(10), default=BUY_OPEN)
    # Broker's maximum allocation per account, by market value, in the security's currency
    # (e.g. $220k for a private equity fund held as its own broker account). The plan never
    # buys a holding past account_limit × Holding.broker_accounts. NULL = no limit.
    account_limit = db.Column(db.Float, nullable=True)
    # Most of the whole portfolio this security may make up, in %. Buys stop there; growing
    # past it never causes a sale. NULL = no cap.
    portfolio_cap_pct = db.Column(db.Float, nullable=True)
    # Spending tiers: counts toward the short-term (T2) tier of its group.
    short_term = db.Column(db.Boolean, default=False)
    # Gradual migration: this security is being phased out in favour of replaced_by (same
    # portfolio and asset class) – the DEFAULT replacement; account_replacements override
    # it per account (a different security, or "keep it here"). Where it's being replaced
    # it's never bought, and is the first thing sold in its class when that's no worse for
    # tax – a by-product of rebalancing, never a sale just to switch (except an accepted
    # loss switch in a taxable account, see Portfolio.loss_switch_min_pct).
    # migration_sl_link: treat it and its replacements as identical property for the
    # superficial-loss rule (the conservative default).
    replaced_by_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=True)
    # Automatic default: in each account, the replacement is the security of the same asset
    # class that the account preferences (Restricted / Prioritized) favour there – see
    # rebalancer.replacement_map(). Per-account overrides still win.
    phase_out_auto = db.Column(db.Boolean, default=False)
    migration_sl_link = db.Column(db.Boolean, default=True)

    # Relationship links
    replaced_by = db.relationship('Security', remote_side=[id], foreign_keys=[replaced_by_id],
                                  backref=db.backref('replacing', lazy=True))
    portfolio = db.relationship('Portfolio', back_populates='securities')
    asset_class = db.relationship('AssetClass', back_populates='securities')
    preferences = db.relationship('SecurityPreference', back_populates='security', cascade='all, delete-orphan')

    # Optional if you want holdings to reference this security directly
    holdings = db.relationship('Holding', back_populates='security', cascade='all, delete-orphan')
    # Hybrid product: the asset classes it's spread over (empty = all in asset_class).
    allocations = db.relationship('SecurityAllocation', back_populates='security', cascade='all, delete-orphan',
                                  order_by='SecurityAllocation.percentage.desc()')
    group_preferences = db.relationship('GroupAccountPreference', back_populates='security',
                                        cascade='all, delete-orphan')
    class_preferences = db.relationship('ClassAccountPreference', back_populates='security',
                                        cascade='all, delete-orphan')
    account_replacements = db.relationship('SecurityReplacement', foreign_keys='SecurityReplacement.security_id',
                                           back_populates='security', cascade='all, delete-orphan')

    @property
    def is_hybrid(self):
        return bool(self.allocations)

    @property
    def class_weights(self):
        """{asset_class_id: fraction of its value}; a plain security is 100% in its class."""
        if self.allocations:
            return {a.asset_class_id: a.percentage / 100 for a in self.allocations}
        return {} if self.asset_class_id is None else {self.asset_class_id: 1.0}

    @property
    def asset_class_label(self):
        """'Bonds', or 'Private Equity 40%, Infrastructure 35%, …' for a hybrid."""
        if self.allocations:
            return ', '.join(f'{a.asset_class.name} {a.percentage:g}%' for a in self.allocations)
        return self.asset_class.name if self.asset_class else '—'

    @property
    def is_unit_priced(self):
        """Typed price of exactly 1: the position's value is kept in the quantity."""
        return not self.auto_update_price and self.last_price is not None and abs(self.last_price - 1) < 1e-9

    def override_for(self, account_id):
        """This account's own choice: a SecurityReplacement row (replacement None = keep), or None."""
        return next((r for r in self.account_replacements if r.account_id == account_id), None)

    def replacement_for(self, account_id):
        """The explicitly chosen replacement in that account (override, else the fixed default),
        or None. With phase_out_auto the default comes from the account preferences instead –
        use rebalancer.replacement_map() for the full picture."""
        r = self.override_for(account_id)
        return r.replacement if r else self.replaced_by

    @property
    def is_phasing_out(self):
        return (bool(self.replaced_by_id) or bool(self.phase_out_auto)
                or any(r.replacement_id for r in self.account_replacements))

    @property
    def replacement_securities(self):
        """Every security this one is being replaced by, default first."""
        out = [self.replaced_by] if self.replaced_by else []
        for r in sorted(self.account_replacements, key=lambda r: r.account_id):
            if r.replacement and r.replacement not in out:
                out.append(r.replacement)
        return out


class SecurityAllocation(db.Model):
    """One asset class of a hybrid security and its share, e.g. a private market fund that
    is 40% private equity, 35% infrastructure, 25% private credit. A security's rows add up
    to 100; Security.asset_class is the largest of them."""
    __tablename__ = 'security_allocations'
    __table_args__ = (db.UniqueConstraint('security_id', 'asset_class_id', name='uq_security_allocation_class'),)

    id = db.Column(db.Integer, primary_key=True)
    security_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=False, index=True)
    asset_class_id = db.Column(db.Integer, db.ForeignKey('asset_classes.id'), nullable=False)
    percentage = db.Column(db.Float, nullable=False)

    security = db.relationship('Security', back_populates='allocations')
    asset_class = db.relationship('AssetClass', back_populates='allocations')


class SecurityReplacement(db.Model):
    """Per-account override of a phase-out: in this account, security is replaced by
    replacement – or, with replacement_id NULL, kept (not phased out there)."""
    __tablename__ = 'security_replacements'
    __table_args__ = (db.UniqueConstraint('security_id', 'account_id', name='uq_security_replacement_account'),)

    id = db.Column(db.Integer, primary_key=True)
    security_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=False, index=True)
    account_id = db.Column(db.Integer, db.ForeignKey('accounts.id'), nullable=False, index=True)
    replacement_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=True)

    security = db.relationship('Security', foreign_keys=[security_id], back_populates='account_replacements')
    replacement = db.relationship('Security', foreign_keys=[replacement_id])
    account = db.relationship('Account')


class SecurityPreference(db.Model):
    """LEGACY: per-security account restrictions (Restricted / Prioritized). Replaced by
    buying orders (ClassAccountPreference, GroupAccountPreference); migrations.py converts
    any rows left on startup and deletes them. Nothing else reads this table."""
    __tablename__ = 'security_preferences'

    id = db.Column(db.Integer, primary_key=True)
    security_id = db.Column(db.Integer, db.ForeignKey('securities.id'), nullable=False, index=True)
    user_id = db.Column(db.Integer, db.ForeignKey('users.id'), nullable=False, index=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)

    restriction_type = db.Column(
        db.String(30),
        nullable=False,
        default='unrestricted'
    )

    # Store account preferences as JSON for flexibility
    # Format examples:
    # Restricted: {"allowed": [1, 3, 5]}
    # Prioritized: {"priority_1": [1, 2], "priority_2": [3, 4], "priority_3": [5]}
    account_config = db.Column(db.JSON, nullable=True)

    notes = db.Column(db.String(255), nullable=True)

    # Relationship links
    security = db.relationship('Security', back_populates='preferences')
    user = db.relationship('User', back_populates='security_preferences')
    portfolio = db.relationship('Portfolio', back_populates='security_preferences')


class TaxYear(db.Model):
    """What the app can't see for one tax year: income outside this portfolio, gains realised
    elsewhere, losses carried forward and contribution room. All in dollars (CAD)."""
    __tablename__ = 'tax_years'
    __table_args__ = (db.UniqueConstraint('portfolio_id', 'year', name='uq_tax_year'),)

    id = db.Column(db.Integer, primary_key=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    year = db.Column(db.Integer, nullable=False)
    # Taxable income this year apart from capital gains (employment, pensions, CPP/OAS, RRSP/RRIF
    # withdrawals, interest, dividends). Empty = estimated from the person's profile.
    other_income = db.Column(db.Float)
    outside_gains = db.Column(db.Float)        # net capital gains realised outside this app this year
    loss_carryforward = db.Column(db.Float)    # net capital losses from earlier years (notice of assessment)
    rrsp_room = db.Column(db.Float)
    tfsa_room = db.Column(db.Float)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class SettingChange(db.Model):
    """One setting changed: by a form (source 'form'), by putting an old value back
    ('revert') or, from Phase 1, by an accepted advisor proposal ('advisor').
    See services/changelog.py."""
    __tablename__ = 'setting_changes'

    id = db.Column(db.Integer, primary_key=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    changed_at = db.Column(db.DateTime, default=datetime.utcnow, index=True)
    setting = db.Column(db.String(200), nullable=False)     # label as it read when changed
    old_value = db.Column(db.Text)
    new_value = db.Column(db.Text)
    source = db.Column(db.String(20), default='form')
    note = db.Column(db.Text)                                # e.g. the advisor's reason
    revert = db.Column(db.Text)                              # JSON {model, id, field, value}; NULL = can't
    reverted_at = db.Column(db.DateTime)


class AdvisorReview(db.Model):
    """One strategy review (services/advisor.py): the snapshot exported for Claude, the answer
    pasted back, and its proposals. Kept for the record once applied."""
    __tablename__ = 'advisor_reviews'

    id = db.Column(db.Integer, primary_key=True)
    portfolio_id = db.Column(db.Integer, db.ForeignKey('portfolios.id'), nullable=False, index=True)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    snapshot_id = db.Column(db.String(20), nullable=False)
    snapshot = db.Column(db.Text, nullable=False)             # JSON, as exported
    answer = db.Column(db.Text)                               # Claude's answer, as pasted
    memo = db.Column(db.Text)
    imported_at = db.Column(db.DateTime)
    applied_at = db.Column(db.DateTime)

    proposals = db.relationship('AdvisorProposal', back_populates='review', cascade='all, delete-orphan',
                                order_by='AdvisorProposal.position')

    @property
    def status(self):
        if self.applied_at:
            return 'applied'
        return 'imported' if self.imported_at else 'exported'


class AdvisorProposal(db.Model):
    """One proposed setting change. status: pending, accepted, rejected, invalid (failed the
    checks; error says why) or applied."""
    __tablename__ = 'advisor_proposals'

    id = db.Column(db.Integer, primary_key=True)
    review_id = db.Column(db.Integer, db.ForeignKey('advisor_reviews.id'), nullable=False, index=True)
    position = db.Column(db.Integer, nullable=False, default=0)
    raw = db.Column(db.Text)                                  # the proposal as Claude wrote it (JSON)
    portfolio_id = db.Column(db.Integer)                      # the household portfolio it changes
    setting = db.Column(db.String(40))
    label = db.Column(db.String(200))
    current = db.Column(db.String(400))
    proposed = db.Column(db.String(400))
    value = db.Column(db.Text)                                # JSON for services.advisor.apply
    reason = db.Column(db.Text)
    relies_on = db.Column(db.Text)                            # JSON list of snapshot figures
    confidence = db.Column(db.String(10))
    status = db.Column(db.String(10), nullable=False, default='pending')
    error = db.Column(db.Text)

    review = db.relationship('AdvisorReview', back_populates='proposals')

    @property
    def relies_on_list(self):
        import json
        try:
            v = json.loads(self.relies_on or '[]')
        except ValueError:
            return []
        return [str(x) for x in v] if isinstance(v, list) else []
