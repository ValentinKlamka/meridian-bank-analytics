# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "949c422a-f218-4114-a86e-1c00c83e4878",
# META       "default_lakehouse_name": "BankLakehouse",
# META       "default_lakehouse_workspace_id": "f2298ade-6dd2-4456-91d3-8fbcd24b8b37"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 01 · Generate synthetic core-banking extracts
#
# Simulates a core banking system dropping daily and monthly extracts into `Files/landing`.
#
# **Shape:** 1,500 retail customers, ~2,200 accounts, 700 merchants, ~440k card
# transactions over 12 months (Dec 2025 – Nov 2026).
#
# **Deliberate realism built in:**
# - monthly snapshot files for customers/accounts/cards → drives SCD2 history downstream
# - a re-sent transaction file for three days → duplicate rows to deduplicate
# - `device_type` only appears in extracts from 2026-07 → schema drift
# - a corrections feed with comma-decimal text amounts → type coercion
# - a card-testing ring on MCC 5816 during Aug 2026 → surfaced later via disputes
#
# Deterministic (seeded). Re-running overwrites the landing zone.

# CELL ********************

import numpy as np
import pandas as pd

SEED = 42
START = pd.Timestamp("2025-12-01")
END = pd.Timestamp("2026-11-30")
N_CUSTOMERS = 1500
LANDING = "Files/landing"
FRAUD_START = pd.Timestamp("2026-08-01")
FRAUD_END = pd.Timestamp("2026-08-12")
DRIFT_START = pd.Timestamp("2026-07-01")

rng = np.random.default_rng(SEED)
print("seed:", SEED, "| window:", START.date(), "->", END.date())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Customers — monthly snapshots
# Segment upgrades, risk-rating moves and relocations happen between snapshots so that
# `dim_customer` has real history to track.

# CELL ********************

MARKETS = [
    ("Sweden", "Stockholm", "Nordics"), ("Sweden", "Gothenburg", "Nordics"), ("Sweden", "Malmo", "Nordics"),
    ("Denmark", "Copenhagen", "Nordics"), ("Norway", "Oslo", "Nordics"),
    ("Germany", "Berlin", "Western Europe"), ("Germany", "Munich", "Western Europe"), ("Germany", "Hamburg", "Western Europe"),
    ("Netherlands", "Amsterdam", "Western Europe"), ("France", "Paris", "Western Europe"), ("Ireland", "Dublin", "Western Europe"),
    ("Spain", "Madrid", "Southern Europe"), ("Italy", "Milan", "Southern Europe"), ("Portugal", "Lisbon", "Southern Europe"),
    ("Poland", "Warsaw", "Central Europe"), ("Czechia", "Prague", "Central Europe"),
]
FIRST = ["Anna", "Lars", "Mia", "Jonas", "Sofia", "Erik", "Clara", "Nils", "Elena", "Marco",
         "Ines", "Pavel", "Astrid", "Tomas", "Greta", "Hugo", "Lena", "Sven", "Nora", "Felix"]
LAST = ["Andersson", "Berg", "Costa", "Dubois", "Eriksen", "Fischer", "Garcia", "Hansen", "Ivanova", "Jensen",
        "Kowalski", "Lindqvist", "Moreau", "Novak", "Olsen", "Petrov", "Quinn", "Rossi", "Silva", "Torres"]
SEGMENTS = ["Mass", "Plus", "Premier", "Private"]
SEG_P = [0.55, 0.28, 0.13, 0.04]
RISK = ["A", "B", "C", "D"]
RISK_P = [0.55, 0.30, 0.12, 0.03]

n = N_CUSTOMERS
mkt = rng.integers(0, len(MARKETS), n)
customers = pd.DataFrame({
    "customer_id": [f"CUST{i:06d}" for i in range(1, n + 1)],
    "first_name": rng.choice(FIRST, n),
    "last_name": rng.choice(LAST, n),
    "country": [MARKETS[i][0] for i in mkt],
    "city": [MARKETS[i][1] for i in mkt],
    "region": [MARKETS[i][2] for i in mkt],
    "segment": rng.choice(SEGMENTS, n, p=SEG_P),
    "risk_rating": rng.choice(RISK, n, p=RISK_P),
    "kyc_status": rng.choice(["Verified", "Pending", "Expired"], n, p=[0.94, 0.04, 0.02]),
    "annual_income": np.round(rng.lognormal(10.6, 0.45, n), -2),
    "branch_code": [f"BR-{i:03d}" for i in rng.integers(1, 41, n)],
})
customers["email"] = [f"{f.lower()}.{l.lower()}{i}@example.com"
                      for i, (f, l) in enumerate(zip(customers["first_name"], customers["last_name"]), start=1)]
customers["phone"] = [f"+46{v}" for v in rng.integers(100000000, 999999999, n)]
customers["date_of_birth"] = pd.Timestamp("1950-01-01") + pd.to_timedelta(rng.integers(0, 20000, n), unit="D")
customers["onboarding_date"] = pd.Timestamp("2012-01-01") + pd.to_timedelta(rng.integers(0, 4700, n), unit="D")

month_ends = pd.date_range(START, END, freq="ME")
cust_snapshots = []
live = customers.copy()
for me in month_ends:
    k = max(1, int(len(live) * 0.01))
    idx = rng.choice(len(live), size=k, replace=False)
    live.loc[idx, "segment"] = rng.choice(["Mass", "Plus", "Premier", "Private"], size=k)
    idx = rng.choice(len(live), size=k, replace=False)
    live.loc[idx, "risk_rating"] = rng.choice(RISK, size=k, p=RISK_P)
    idx = rng.choice(len(live), size=max(1, k // 2), replace=False)
    new_mkt = rng.integers(0, len(MARKETS), len(idx))
    live.loc[idx, "country"] = [MARKETS[i][0] for i in new_mkt]
    live.loc[idx, "city"] = [MARKETS[i][1] for i in new_mkt]
    snap = live.copy()
    snap["extract_date"] = me.strftime("%Y-%m-%d")
    cust_snapshots.append(snap)
customers_snap = pd.concat(cust_snapshots, ignore_index=True)
print(f"customers          {len(customers):>8,} base rows / {len(customers_snap):>8,} snapshot rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Accounts and cards — monthly snapshots
# Status transitions, credit-limit and rate changes create the SCD2 history that the
# gold dimension consumes.

# CELL ********************

PRODUCTS = ["Current", "Savings", "Credit Card", "Personal Loan"]
PROD_P = [0.45, 0.27, 0.20, 0.08]

acct_rows = []
seq = 1
for _, c in customers.iterrows():
    k = int(rng.choice([1, 2, 3], p=[0.45, 0.40, 0.15]))
    prods = rng.choice(PRODUCTS, size=k, replace=False, p=PROD_P)
    for p in prods:
        opened = c["onboarding_date"] + pd.to_timedelta(int(rng.integers(0, 900)), unit="D")
        if opened > pd.Timestamp("2026-06-30"):
            opened = pd.Timestamp("2026-06-30")
        if p == "Savings":
            rate, limit, overdraft, fee = round(float(rng.uniform(0.5, 2.6)), 2), None, 0.0, 0.0
        elif p == "Credit Card":
            rate, overdraft, fee = round(float(rng.uniform(14.9, 22.5)), 2), 0.0, 0.0
            limit = int(rng.choice([1000, 2000, 3000, 5000, 8000, 12000, 15000]))
        elif p == "Personal Loan":
            rate, limit, overdraft, fee = round(float(rng.uniform(4.2, 9.5)), 2), None, 0.0, 0.0
        else:
            rate, limit, fee = 0.0, None, float(rng.choice([0, 5, 9]))
            overdraft = float(rng.choice([0, 500, 1000, 2000]))
        acct_rows.append({
            "account_id": f"ACCT{seq:07d}",
            "customer_id": c["customer_id"],
            "product": p,
            "currency": "EUR",
            "branch_code": c["branch_code"],
            "status": str(rng.choice(["Active", "Dormant", "Closed"], p=[0.93, 0.05, 0.02])),
            "opened_date": opened,
            "interest_rate": rate,
            "credit_limit": limit,
            "overdraft_limit": overdraft,
            "monthly_fee": fee,
        })
        seq += 1
accounts = pd.DataFrame(acct_rows)

acct_snapshots = []
live = accounts.copy()
for me in month_ends:
    k = max(1, int(len(live) * 0.02))
    idx = rng.choice(len(live), size=k, replace=False)
    live.loc[idx, "status"] = rng.choice(["Active", "Active", "Dormant", "Closed"], size=k)
    cc = live.index[live["product"] == "Credit Card"]
    if len(cc):
        idx = rng.choice(cc, size=max(1, len(cc) // 60), replace=False)
        live.loc[idx, "credit_limit"] = (live.loc[idx, "credit_limit"] * rng.uniform(0.8, 1.4, len(idx))).round(-2)
    snap = live.copy()
    snap["extract_date"] = me.strftime("%Y-%m-%d")
    acct_snapshots.append(snap)
accounts_snap = pd.concat(acct_snapshots, ignore_index=True)

cards = []
cid = 1
for _, a in accounts.iterrows():
    if a["product"] == "Current":
        ctype = "Debit"
    elif a["product"] == "Credit Card":
        ctype = "Credit"
    else:
        continue
    cards.append({
        "card_id": f"CARD{cid:08d}",
        "account_id": a["account_id"],
        "card_type": ctype,
        "network": str(rng.choice(["Visa", "Mastercard", "Amex"], p=[0.55, 0.40, 0.05])),
        "issue_date": a["opened_date"] + pd.to_timedelta(int(rng.integers(0, 30)), unit="D"),
        "expiry_date": a["opened_date"] + pd.DateOffset(years=4),
        "status": str(rng.choice(["Active", "Active", "Active", "Blocked", "Frozen"], p=[0.7, 0.15, 0.1, 0.03, 0.02])),
        "contactless": bool(rng.random() < 0.9),
    })
    cid += 1
cards = pd.DataFrame(cards)
cards_snap = pd.concat(
    [cards.assign(extract_date=me.strftime("%Y-%m-%d")) for me in month_ends], ignore_index=True
)
print(f"accounts           {len(accounts):>8,} base rows / {len(accounts_snap):>8,} snapshot rows")
print(f"cards              {len(cards):>8,} base rows / {len(cards_snap):>8,} snapshot rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Merchants
# 700 legitimate merchants plus 12 shell merchants onboarded late July 2026 on
# MCC 5816 (digital goods) — the ring that shows up in August disputes.

# CELL ********************

MCCS = [
    ("5411", "Grocery Stores, Supermarkets", "Groceries", 48, 22, 0.05, 0.20),
    ("5812", "Eating Places, Restaurants", "Dining", 32, 18, 0.18, 0.16),
    ("5814", "Fast Food Restaurants", "Dining", 14, 6, 0.25, 0.06),
    ("5541", "Service Stations", "Fuel", 62, 18, 0.02, 0.10),
    ("5311", "Department Stores", "Retail", 78, 55, 0.20, 0.08),
    ("5651", "Family Clothing Stores", "Retail", 64, 40, 0.35, 0.06),
    ("5732", "Electronic Sales", "Electronics", 320, 240, 0.55, 0.04),
    ("5912", "Drug Stores, Pharmacies", "Health", 24, 12, 0.10, 0.05),
    ("4111", "Transportation", "Transport", 12, 6, 0.40, 0.05),
    ("4121", "Taxicabs/Limousines", "Transport", 22, 11, 0.60, 0.03),
    ("4511", "Airlines", "Travel", 420, 260, 0.80, 0.02),
    ("7011", "Hotels/Motels", "Travel", 380, 200, 0.75, 0.02),
    ("4899", "Cable/Pay TV", "Utilities", 65, 25, 0.60, 0.03),
    ("4900", "Utilities", "Utilities", 95, 40, 0.50, 0.03),
    ("7995", "Betting/Casino Gambling", "Gambling", 120, 140, 0.85, 0.015),
    ("5816", "Digital Goods - Games", "Digital Services", 28, 35, 0.95, 0.02),
    ("5968", "Continuity/Subscription", "Digital Services", 18, 12, 0.90, 0.01),
    ("4814", "Telecom Services", "Utilities", 45, 20, 0.55, 0.02),
]
N_MERCHANTS = 700
mcc_p = np.array([m[6] for m in MCCS])
mcc_p = mcc_p / mcc_p.sum()
mcc_idx = rng.choice(len(MCCS), N_MERCHANTS, p=mcc_p)

PREFIX = ["Nordic", "Baltic", "City", "Metro", "Prime", "Sunrise", "Crown", "Silver", "Golden",
          "Urban", "Green", "Blue", "Royal", "Grand", "Swift", "Evergreen", "Harbor"]
SUFFIX = {
    "Groceries": ["Market", "Fresh", "Foods"], "Dining": ["Kitchen", "Bistro", "Table"],
    "Fuel": ["Fuel", "Stations", "Energy"], "Retail": ["Store", "Outfitters", "Depot"],
    "Electronics": ["Electronics", "Tech", "Digital"], "Health": ["Pharmacy", "Care", "Health"],
    "Transport": ["Transit", "Mobility", "Ride"], "Travel": ["Travel", "Air", "Stays"],
    "Utilities": ["Utility", "Connect", "Services"], "Gambling": ["Bet", "Casino", "Play"],
    "Digital Services": ["Digital", "Games", "Studio"],
}
merch_rows = []
for i in range(N_MERCHANTS):
    code, desc, cat, mean, sd, online, _ = MCCS[mcc_idx[i]]
    country, city, _ = MARKETS[rng.integers(0, len(MARKETS))]
    merch_rows.append({
        "merchant_id": f"MERCH{i + 1:05d}",
        "merchant_name": f"{rng.choice(PREFIX)} {rng.choice(SUFFIX[cat])} {city}",
        "mcc": code, "mcc_description": desc, "category": cat,
        "country": country, "city": city,
        "onboarding_date": pd.Timestamp("2015-01-01") + pd.to_timedelta(int(rng.integers(0, 4000)), unit="D"),
        "amt_mean": float(mean), "amt_sd": float(sd), "online_prob": float(online),
        "popularity": float(MCCS[mcc_idx[i]][6] / 12),
        "ring": False,
    })

RING_NAMES = ["NovaPlay", "PixelForge", "StreamNest", "GameVault", "TapJoy Digital", "Aurora Games",
              "QuickByte", "ZoomPlay", "NeonArcade", "PlaySphere", "CloudQuest", "MetaGames"]
for i, name in enumerate(RING_NAMES):
    merch_rows.append({
        "merchant_id": f"MERCH{N_MERCHANTS + i + 1:05d}",
        "merchant_name": f"{name} Ltd",
        "mcc": "5816", "mcc_description": "Digital Goods - Games", "category": "Digital Services",
        "country": "Netherlands", "city": "Amsterdam",
        "onboarding_date": pd.Timestamp("2026-07-20") + pd.to_timedelta(int(rng.integers(0, 11)), unit="D"),
        "amt_mean": 28.0, "amt_sd": 35.0, "online_prob": 0.97,
        "popularity": 0.004, "ring": True,
    })
merchants = pd.DataFrame(merch_rows)
print(f"merchants          {len(merchants):>8,} rows ({int(merchants['ring'].sum())} ring)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Transactions — one file per day
# Purchases, ATM withdrawals, incoming transfers and salary credits. The ring gets
# ~250 small card-testing charges plus ~25 larger hits per day while active.

# CELL ********************

HOUR_P = np.array([1, 1, 1, 1, 1, 2, 3, 5, 7, 8, 9, 10, 11, 10, 10, 10, 10, 9, 8, 7, 6, 5, 3, 2], dtype=float)
HOUR_P = HOUR_P / HOUR_P.sum()
DECLINE_REASONS = ["Insufficient funds", "Card expired", "Suspected fraud", "Do not honour"]
DECLINE_P = [0.60, 0.10, 0.10, 0.20]

acct_by_prod = {p: accounts.loc[accounts["product"] == p, "account_id"].to_numpy() for p in PRODUCTS}
all_accts = accounts["account_id"].to_numpy()
card_of = cards.set_index("account_id")["card_id"].to_dict()

merch_ids = merchants["merchant_id"].to_numpy()
merch_w = (merchants["popularity"] / merchants["popularity"].sum()).to_numpy()
m_mean = merchants["amt_mean"].to_numpy()
m_sd = merchants["amt_sd"].to_numpy()
m_online = merchants["online_prob"].to_numpy()
ring_ids = merchants.loc[merchants["ring"], "merchant_id"].to_numpy()

TXN_COLS = ["transaction_id", "account_id", "card_id", "merchant_id", "transaction_ts", "amount",
            "currency", "direction", "channel", "auth_result", "decline_reason", "device_type", "extract_date"]

tx_frames = []
tx_seq = 1
for d in pd.date_range(START, END, freq="D"):
    dow = d.dayofweek
    vol = 1050 * (1.15 if dow <= 3 else 1.22 if dow == 4 else 1.02 if dow == 5 else 0.72)
    if d.month == 12:
        vol *= 1.28
    elif d.month == 1:
        vol *= 0.84
    n_pos = max(50, int(rng.poisson(vol)))

    prods = rng.choice(PRODUCTS, size=n_pos, p=[0.60, 0.10, 0.24, 0.06])
    acc = np.empty(n_pos, dtype=object)
    for p in PRODUCTS:
        m = prods == p
        if m.any():
            acc[m] = rng.choice(acct_by_prod[p], size=int(m.sum()), replace=True)

    mi = rng.choice(len(merch_ids), size=n_pos, p=merch_w)
    amounts = np.round(np.maximum(1.0, rng.normal(m_mean[mi], m_sd[mi])), 2)
    channel = np.where(rng.random(n_pos) < m_online[mi], "ECOM", "POS")
    device = np.where(rng.random(n_pos) < 0.55, "Web", np.where(rng.random(n_pos) < 0.62, "Mobile", "SDK"))
    declined = rng.random(n_pos) < 0.042
    reason = np.where(declined, rng.choice(DECLINE_REASONS, n_pos, p=DECLINE_P), None)
    hours = rng.choice(24, n_pos, p=HOUR_P)
    offsets = hours * 3600 + rng.integers(0, 3600, n_pos)
    ts = d + pd.to_timedelta(offsets, unit="s")

    purchases = pd.DataFrame({
        "transaction_id": [f"TXN{t:09d}" for t in range(tx_seq, tx_seq + n_pos)],
        "account_id": acc,
        "card_id": [card_of.get(a) for a in acc],
        "merchant_id": merch_ids[mi],
        "transaction_ts": ts,
        "amount": amounts,
        "currency": "EUR",
        "direction": "Debit",
        "channel": channel,
        "auth_result": np.where(declined, "Declined", "Approved"),
        "decline_reason": reason,
        "device_type": np.where(channel == "ECOM", device, None),
        "extract_date": d.strftime("%Y-%m-%d"),
    })
    tx_seq += n_pos
    frames = [purchases]

    n_atm = int(rng.poisson(80))
    acc_atm = rng.choice(all_accts, n_atm, replace=True)
    frames.append(pd.DataFrame({
        "transaction_id": [f"TXN{t:09d}" for t in range(tx_seq, tx_seq + n_atm)],
        "account_id": acc_atm, "card_id": [card_of.get(a) for a in acc_atm], "merchant_id": None,
        "transaction_ts": d + pd.to_timedelta(rng.choice(24, n_atm, p=HOUR_P) * 3600, unit="s"),
        "amount": np.round(np.maximum(10, rng.normal(115, 60, n_atm)), 2),
        "currency": "EUR", "direction": "Debit", "channel": "ATM",
        "auth_result": "Approved", "decline_reason": None, "device_type": None,
        "extract_date": d.strftime("%Y-%m-%d"),
    }))
    tx_seq += n_atm

    n_tr = int(rng.poisson(70))
    acc_tr = rng.choice(all_accts, n_tr, replace=True)
    frames.append(pd.DataFrame({
        "transaction_id": [f"TXN{t:09d}" for t in range(tx_seq, tx_seq + n_tr)],
        "account_id": acc_tr, "card_id": None, "merchant_id": None,
        "transaction_ts": d + pd.to_timedelta(rng.choice(24, n_tr, p=HOUR_P) * 3600, unit="s"),
        "amount": np.round(rng.lognormal(6.0, 0.6, n_tr), 2),
        "currency": "EUR", "direction": "Credit", "channel": "TRANSFER",
        "auth_result": "Approved", "decline_reason": None, "device_type": None,
        "extract_date": d.strftime("%Y-%m-%d"),
    }))
    tx_seq += n_tr

    if d.day == 25:
        acc_sal = acct_by_prod["Current"]
        n_sal = len(acc_sal)
        frames.append(pd.DataFrame({
            "transaction_id": [f"TXN{t:09d}" for t in range(tx_seq, tx_seq + n_sal)],
            "account_id": acc_sal, "card_id": None, "merchant_id": None,
            "transaction_ts": d + pd.to_timedelta(9 * 3600, unit="s"),
            "amount": np.round(np.maximum(1200, rng.normal(3800, 900, n_sal)), 2),
            "currency": "EUR", "direction": "Credit", "channel": "SALARY",
            "auth_result": "Approved", "decline_reason": None, "device_type": None,
            "extract_date": d.strftime("%Y-%m-%d"),
        }))
        tx_seq += n_sal

    if FRAUD_START <= d <= FRAUD_END:
        n_small, n_big = 240, 25
        ring_acc = rng.choice(all_accts, n_small + n_big, replace=True)
        frames.append(pd.DataFrame({
            "transaction_id": [f"TXN{t:09d}" for t in range(tx_seq, tx_seq + n_small + n_big)],
            "account_id": ring_acc,
            "card_id": [card_of.get(a) for a in ring_acc],
            "merchant_id": rng.choice(ring_ids, n_small + n_big),
            "transaction_ts": d + pd.to_timedelta(rng.integers(0, 86400, n_small + n_big), unit="s"),
            "amount": np.round(np.concatenate([np.maximum(1, rng.lognormal(0.6, 0.4, n_small)),
                                               rng.uniform(180, 950, n_big)]), 2),
            "currency": "EUR", "direction": "Debit", "channel": "ECOM",
            "auth_result": np.where(rng.random(n_small + n_big) < 0.92, "Approved", "Declined"),
            "decline_reason": None, "device_type": "SDK",
            "extract_date": d.strftime("%Y-%m-%d"),
        }))
        tx_seq += n_small + n_big

    tx_frames.append(pd.concat(frames, ignore_index=True)[TXN_COLS])

transactions = pd.concat(tx_frames, ignore_index=True)
print(f"transactions       {len(transactions):>8,} rows, {transactions['extract_date'].nunique()} daily files")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Disputes and month-end balances
# Disputes arrive 1–3 days after they are opened (late-arriving data). Resolution
# outcomes drive the chargeback-loss measures.

# CELL ********************

approved = transactions[transactions["auth_result"] == "Approved"].copy()
approved["is_ring"] = approved["merchant_id"].isin(ring_ids)

base_mask = (~approved["is_ring"]) & (rng.random(len(approved)) < 0.0025)
ring_mask = approved["is_ring"] & (rng.random(len(approved)) < np.where(approved["amount"] > 100, 0.85, 0.10))
disp = approved[base_mask | ring_mask].copy()

disp["reason_code"] = np.where(
    disp["is_ring"], "FRD",
    rng.choice(["FRD", "NRI", "DUP", "CRD"], len(disp), p=[0.15, 0.45, 0.25, 0.15]),
)
opened = pd.to_datetime(disp["extract_date"]) + pd.to_timedelta(rng.integers(1, 22, len(disp)), unit="D")
resolved = opened + pd.to_timedelta(rng.integers(20, 61, len(disp)), unit="D")
outcome = rng.choice(["Won", "Lost", "Withdrawn"], len(disp), p=[0.60, 0.20, 0.20])
is_resolved = resolved <= END

disputes = pd.DataFrame({
    "dispute_id": [f"DISP{i:07d}" for i in range(1, len(disp) + 1)],
    "transaction_id": disp["transaction_id"].to_numpy(),
    "opened_date": opened.dt.strftime("%Y-%m-%d").to_numpy(),
    "reason_code": disp["reason_code"].to_numpy(),
    "status": np.where(is_resolved, outcome, np.where(rng.random(len(disp)) < 0.5, "Open", "Under Review")),
    "resolved_date": np.where(is_resolved, resolved.dt.strftime("%Y-%m-%d"), None),
    "disputed_amount": disp["amount"].to_numpy(),
    "chargeback_amount": np.round(np.where(is_resolved & (outcome == "Won"), disp["amount"], 0.0), 2),
    "extract_date": (opened + pd.to_timedelta(rng.integers(1, 4, len(disp)), unit="D")).dt.strftime("%Y-%m-%d"),
})
print(f"disputes           {len(disputes):>8,} rows ({int((disputes['reason_code'] == 'FRD').sum()):,} fraud)")

bal_rows = []
for _, a in accounts.iterrows():
    base = {"Current": 2400, "Savings": 9000, "Credit Card": -450, "Personal Loan": -6000}[a["product"]]
    b = max(50.0, float(rng.normal(base, abs(base) * 0.5 + 100)))
    for me in month_ends:
        b = b + float(rng.normal(0, abs(b) * 0.06 + 60))
        bal_rows.append({
            "account_id": a["account_id"],
            "snapshot_date": me.strftime("%Y-%m-%d"),
            "ledger_balance": round(b, 2),
            "available_balance": round(b - (a["overdraft_limit"] if a["product"] == "Current" else 0.0), 2),
            "currency": "EUR",
        })
balances = pd.DataFrame(bal_rows)
print(f"balances           {len(balances):>8,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Write the landing zone
# Partitioned parquet per extract date. Two writes create the schema drift; an extra
# append re-sends three days (duplicates); corrections land as a text-typed feed.

# CELL ********************

def write_partitioned(name, pdf):
    spark.createDataFrame(pdf).write.mode("overwrite").partitionBy("extract_date").parquet(f"{LANDING}/{name}")
    print(f"{name:<24} {len(pdf):>9,} rows written")

write_partitioned("customers", customers_snap)
write_partitioned("accounts", accounts_snap)
write_partitioned("cards", cards_snap)
write_partitioned("disputes", disputes)
write_partitioned("balances", balances.assign(extract_date=balances["snapshot_date"]))

tx_pre = transactions[transactions["extract_date"] < DRIFT_START.strftime("%Y-%m-%d")].drop(columns=["device_type"])
tx_post = transactions[transactions["extract_date"] >= DRIFT_START.strftime("%Y-%m-%d")]
spark.createDataFrame(tx_pre).write.mode("overwrite").partitionBy("extract_date").parquet(f"{LANDING}/transactions")
spark.createDataFrame(tx_post).write.mode("append").partitionBy("extract_date").parquet(f"{LANDING}/transactions")
print(f"{'transactions':<24} {len(transactions):>9,} rows written (drift from {DRIFT_START.date()})")

resend = transactions[transactions["extract_date"].isin(["2026-09-18", "2026-10-02", "2026-11-05"])]
spark.createDataFrame(resend).write.mode("append").partitionBy("extract_date").parquet(f"{LANDING}/transactions")
print(f"{'re-sent files':<24} {len(resend):>9,} duplicate rows appended")

spark.createDataFrame(merchants).write.mode("overwrite").parquet(f"{LANDING}/merchants")

corr_src = transactions[transactions["extract_date"] == "2026-10-15"].head(6)
corrections = pd.DataFrame({
    "transaction_id": corr_src["transaction_id"].to_numpy(),
    "amount": [f"{v:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".") for v in corr_src["amount"]],
    "correction_reason": "amount restated by issuer",
    "extract_date": "2026-11-20",
})
spark.createDataFrame(corrections).write.mode("overwrite").parquet(f"{LANDING}/transactions_corrections")
print(f"{'corrections':<24} {len(corrections):>9,} text-amount rows (comma decimals)")

manifest = [
    ("customers", len(customers_snap), cust_snapshots[0]["extract_date"].iloc[0], cust_snapshots[-1]["extract_date"].iloc[0]),
    ("accounts", len(accounts_snap), acct_snapshots[0]["extract_date"].iloc[0], acct_snapshots[-1]["extract_date"].iloc[0]),
    ("cards", len(cards_snap), month_ends[0].strftime("%Y-%m-%d"), month_ends[-1].strftime("%Y-%m-%d")),
    ("merchants", len(merchants), "", ""),
    ("transactions", len(transactions), START.strftime("%Y-%m-%d"), END.strftime("%Y-%m-%d")),
    ("disputes", len(disputes), disputes["extract_date"].min(), disputes["extract_date"].max()),
    ("balances", len(balances), month_ends[0].strftime("%Y-%m-%d"), month_ends[-1].strftime("%Y-%m-%d")),
]
spark.createDataFrame(manifest, ["entity", "rows", "min_date", "max_date"]) \
     .write.mode("overwrite").saveAsTable("dbo.landing_manifest")
print("manifest written to dbo.landing_manifest")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
