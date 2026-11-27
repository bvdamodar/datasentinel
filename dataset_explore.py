import sys
import os
import argparse
from datetime import datetime

try:
    import pandas as pd
except ImportError:
    print("[ERROR] pandas not installed.  Run: pip install pandas openpyxl")
    sys.exit(1)

CSV_CANDIDATES = [
    "data/online_retail_II.csv",
    "data/online_retail_II.xlsx",
    "online_retail_II.csv",
    os.path.expanduser("~/Downloads/online_retail_II.csv"),
    os.path.expanduser("~/Downloads/online_retail_II.xlsx"),
]

APPROVED_COUNTRIES = {
    "United Kingdom", "Germany", "France", "EIRE", "Spain",
    "Netherlands", "Belgium", "Switzerland", "Portugal", "Australia",
    "Norway", "Italy", "Channel Islands", "Finland", "Cyprus",
    "Sweden", "Austria", "Denmark", "Japan", "Poland",
    "Israel", "USA", "Hong Kong", "Singapore", "Iceland",
    "Canada", "Greece", "Malta", "United Arab Emirates", "European Community",
    "RSA", "Brazil", "Lebanon", "Lithuania", "West Indies",
    "Korea", "Bahrain", "Czech Republic", "Saudi Arabia", "Nigeria",
    "unspecified",
}

# R11 outlier threshold (matches quality_checker.py constant)
UNIT_PRICE_MAX = 10_000.0

W = 65   # output width constant


def divider(char="="):
    print(char * W)


def section(title):
    print(f"\n{title}")
    print("-" * W)


def pct(count, total):
    return count / total * 100 if total > 0 else 0.0


def find_dataset(override=None):
    if override:
        if os.path.exists(override):
            return override
        print(f"[ERROR] File not found: {override}")
        sys.exit(1)
    for path in CSV_CANDIDATES:
        if os.path.exists(path):
            return path
    return None


def load_dataset(path: str) -> pd.DataFrame:
    ext = os.path.splitext(path)[1].lower()
    print(f"[INFO] Loading: {path}")

    if ext == ".xlsx":
        try:
            df1 = pd.read_excel(path, sheet_name="Year 2009-2010")
            df2 = pd.read_excel(path, sheet_name="Year 2010-2011")
            df  = pd.concat([df1, df2], ignore_index=True)
            print(f"[INFO] Loaded 2 sheets and merged.")
        except Exception:
            df = pd.read_excel(path)
    else:
        df = pd.read_csv(path, encoding="utf-8", low_memory=False)

    df.columns = df.columns.str.strip()
    rename_map = {
        "Invoice":     "InvoiceNo",
        "Price":       "UnitPrice",
        "Customer ID": "CustomerID",
    }
    df = df.rename(columns=rename_map)

    return df


def explore(df: pd.DataFrame):
    total = len(df)

    # ── Coerce types ──────────────────────────────────────────────────────────
    df["Quantity"]  = pd.to_numeric(df.get("Quantity"),  errors="coerce")
    df["UnitPrice"] = pd.to_numeric(df.get("UnitPrice"), errors="coerce")

    df["InvoiceDate"] = pd.to_datetime(df.get("InvoiceDate"), errors="coerce")

    # CustomerID — treat NaN and literal "nan"/"" as missing
    cid_raw = df.get("CustomerID", pd.Series(dtype=object))
    cid_null_mask = cid_raw.isna() | cid_raw.astype(str).str.strip().isin(["", "nan", "None", "NaN"])
    cid = cid_raw.astype(str).str.strip()

    # StockCode
    sc = df.get("StockCode", pd.Series(dtype=str)).astype(str).str.strip()
    sc_empty_mask = sc.isin(["", "nan", "None", "NaN"])

    # Description
    desc = df.get("Description", pd.Series(dtype=str)).astype(str).str.strip()
    desc_empty_mask = desc.isin(["", "nan", "None", "NaN"])

    # InvoiceNo
    inv = df.get("InvoiceNo", pd.Series(dtype=str)).astype(str).str.strip()

    # Country
    country_col = df.get("Country", pd.Series(dtype=str)).astype(str).str.strip()
    invalid_country_mask = ~country_col.isin(APPROVED_COUNTRIES)

    now = datetime.utcnow()

    # ─────────────────────────────────────────────────────────────────────────
    divider()
    print(f"  DataSentinel — Dataset Exploration Report")
    print(f"  UK Online Retail II  |  Source: Kaggle / UCI ML Repository")
    print(f"  Explored at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    divider()

    # ── 1. Basic statistics ───────────────────────────────────────────────────
    section("1. BASIC STATISTICS")

    date_min = df["InvoiceDate"].min()
    date_max = df["InvoiceDate"].max()

    n_invoices  = df["InvoiceNo"].nunique()  if "InvoiceNo"  in df.columns else "N/A"
    n_customers = cid[~cid_null_mask].nunique()
    n_products  = df["StockCode"].nunique()  if "StockCode"  in df.columns else "N/A"
    n_countries = country_col.nunique()

    print(f"  {'Total records':<35}: {total:>12,}")
    print(f"  {'Date range':<35}: {str(date_min)[:10]}  →  {str(date_max)[:10]}")
    print(f"  {'Unique invoices':<35}: {n_invoices:>12,}")
    print(f"  {'Unique customers (non-null)':<35}: {n_customers:>12,}")
    print(f"  {'Unique products (StockCodes)':<35}: {n_products:>12,}")
    print(f"  {'Unique countries':<35}: {n_countries:>12,}")

    # ── 2. DAMA Rule Baseline Defect Rates ────────────────────────────────────
    section("2. DAMA RULE BASELINE DEFECT RATES  (pre-cleaning, all 12 rules)")

    # R01 — Null CustomerID (Completeness/High)
    r01 = cid_null_mask.sum()

    # R02 — Negative Quantity (Validity/High)
    r02 = (df["Quantity"] <= 0).sum()

    # R03 — Invalid UnitPrice ≤ 0 (Validity/High)
    r03 = (df["UnitPrice"] <= 0).sum()

    # R04 — Future InvoiceDate (Timeliness/Medium)
    r04 = (df["InvoiceDate"] > now).sum()

    # R05 — Invalid Country (Consistency/Medium)
    r05 = invalid_country_mask.sum()

    # R06 — Missing StockCode (Completeness/High)
    r06 = sc_empty_mask.sum()

    # R07 — Missing Description (Completeness/Low)
    r07 = desc_empty_mask.sum()

    # R08 — Invalid InvoiceNo format (Validity/Medium)
    import re as _re
    r08 = inv.apply(lambda x: not bool(_re.fullmatch(r"C?\d+", x)) if x else True).sum()

    # R09 — Cancelled invoice with positive Quantity (Consistency/High)
    cancelled_mask = inv.str.startswith("C")
    r09 = (cancelled_mask & (df["Quantity"] > 0)).sum()

    # R10 — Duplicate InvoiceNo + StockCode (Uniqueness/Medium)
    dup_cols = [c for c in ["InvoiceNo", "StockCode"] if c in df.columns]
    r10 = df.duplicated(subset=dup_cols).sum() if len(dup_cols) == 2 else 0

    # R11 — UnitPrice outlier > 10,000 (Accuracy/Medium)
    r11 = (df["UnitPrice"] > UNIT_PRICE_MAX).sum()

    # R12 — Stream lag (N/A in batch analysis — set to 0)
    r12 = 0

    rules = [
        ("R01", "Null CustomerID",              r01, "Completeness / High"),
        ("R02", "Negative Quantity",             r02, "Validity     / High"),
        ("R03", "Zero/Neg UnitPrice",            r03, "Validity     / High"),
        ("R04", "Future InvoiceDate",            r04, "Timeliness   / Medium"),
        ("R05", "Invalid Country",               r05, "Consistency  / Medium"),
        ("R06", "Missing StockCode",             r06, "Completeness / High"),
        ("R07", "Missing Description",           r07, "Completeness / Low"),
        ("R08", "Invalid InvoiceNo Format",      r08, "Validity     / Medium"),
        ("R09", "Cancelled Invoice +ve Qty",     r09, "Consistency  / High"),
        ("R10", "Duplicate InvoiceNo+StockCode", r10, "Uniqueness   / Medium"),
        ("R11", "UnitPrice Outlier >10k",        r11, "Accuracy     / Medium"),
        ("R12", "Stream Lag >60s",               r12, "Timeliness   / Medium (streaming only)"),
    ]

    print(f"  {'Rule':<6}  {'Violation':<32}  {'Count':>9}  {'%':>6}  {'DAMA Dimension'}")
    print(f"  {'-'*6}  {'-'*32}  {'-'*9}  {'-'*6}  {'-'*30}")
    for rule_id, label, count, dim in rules:
        print(
            f"  [{rule_id}]  {label:<32}  {count:>9,}  "
            f"{pct(count, total):>5.2f}%  {dim}"
        )

    total_violations = sum(
        [r01, r02, r03, r04, r05, r06, r07, r08, r09, r10, r11]
    )
    print(f"\n  {'Total rule violations (R01–R11)':<38}: {total_violations:>9,}")
    print(f"  {'Overall defect rate (any rule triggered)':<38}: {pct(total_violations, total):>8.2f}%")

    # ── 3. Quantity analysis ──────────────────────────────────────────────────
    section("3. QUANTITY DISTRIBUTION")
    qty = df["Quantity"].dropna()
    print(f"  {'Min Quantity':<35}: {qty.min():>12,.0f}")
    print(f"  {'Max Quantity':<35}: {qty.max():>12,.0f}")
    print(f"  {'Mean Quantity':<35}: {qty.mean():>12,.2f}")
    print(f"  {'Median Quantity':<35}: {qty.median():>12,.0f}")
    print(f"  {'Std Dev Quantity':<35}: {qty.std():>12,.2f}")

    # ── 4. UnitPrice analysis ─────────────────────────────────────────────────
    section("4. UNIT PRICE DISTRIBUTION")
    price = df["UnitPrice"].dropna()
    price_valid = price[price > 0]
    print(f"  {'Min UnitPrice':<35}: £{price.min():>11,.2f}")
    print(f"  {'Max UnitPrice':<35}: £{price.max():>11,.2f}")
    print(f"  {'Mean UnitPrice (all)':<35}: £{price.mean():>11,.2f}")
    print(f"  {'Mean UnitPrice (valid >0 only)':<35}: £{price_valid.mean():>11,.2f}")
    print(f"  {'Median UnitPrice (valid)':<35}: £{price_valid.median():>11,.2f}")
    print(f"  {'Outliers > £10,000 (R11)':<35}: {r11:>12,}")

    # ── 5. Top 10 countries ───────────────────────────────────────────────────
    section("5. TOP 10 COUNTRIES BY RECORD VOLUME")
    top_countries = country_col.value_counts().head(10)
    for country, count in top_countries.items():
        bar_len = int(count / total * 40)
        bar     = "█" * bar_len
        print(f"  {country:<30}: {count:>8,}  ({pct(count, total):>5.1f}%)  {bar}")

    # ── 6. Temporal analysis ──────────────────────────────────────────────────
    section("6. TEMPORAL ANALYSIS")
    df_dated = df.dropna(subset=["InvoiceDate"])
    monthly  = df_dated.groupby(df_dated["InvoiceDate"].dt.to_period("M")).size()
    if len(monthly) > 0:
        peak_month = monthly.idxmax()
        peak_count = monthly.max()
        print(f"  {'Peak month':<35}: {peak_month}  ({peak_count:,} records)")
        print(f"  {'Avg records/month':<35}: {monthly.mean():>12,.0f}")
        print(f"  {'Total months in dataset':<35}: {len(monthly):>12}")

    business_hrs = df_dated[
        df_dated["InvoiceDate"].dt.hour.between(8, 17)
    ]
    print(f"  {'Records in business hours 08-17':<35}: {len(business_hrs):>12,}  "
          f"({pct(len(business_hrs), len(df_dated)):.1f}%)")

    # ── 7. Revenue estimate ───────────────────────────────────────────────────
    section("7. REVENUE ESTIMATE  (Quantity × UnitPrice, valid rows only)")
    valid_rows = df[
        (df["Quantity"] > 0) &
        (df["UnitPrice"] > 0) &
        (~df["Quantity"].isna()) &
        (~df["UnitPrice"].isna())
    ].copy()
    valid_rows["LineRevenue"] = valid_rows["Quantity"] * valid_rows["UnitPrice"]
    total_revenue = valid_rows["LineRevenue"].sum()
    avg_order     = valid_rows["LineRevenue"].mean()
    print(f"  {'Valid revenue rows':<35}: {len(valid_rows):>12,}")
    print(f"  {'Total gross revenue':<35}: £{total_revenue:>12,.2f}")
    print(f"  {'Avg revenue per line item':<35}: £{avg_order:>12,.2f}")

    # ── 8. Chapter 5 copy-paste block ────────────────────────────────────────
    divider()
    print("  CHAPTER 5 READY-TO-CITE NUMBERS  (copy into your report)")
    divider("-")
    print(f"  Dataset: UK Online Retail II, {total:,} records,")
    print(f"  {str(date_min)[:10]} to {str(date_max)[:10]},")
    print(f"  {n_countries} countries, {n_customers:,} unique customers.")
    print()
    print(f"  Baseline defect rates identified by DataSentinel rules:")
    print(f"    Null CustomerID (R01)           : {r01:,} records ({pct(r01,total):.2f}%)")
    print(f"    Negative Quantity (R02)         : {r02:,} records ({pct(r02,total):.2f}%)")
    print(f"    Zero/Neg UnitPrice (R03)        : {r03:,} records ({pct(r03,total):.2f}%)")
    print(f"    Future InvoiceDate (R04)        : {r04:,} records ({pct(r04,total):.2f}%)")
    print(f"    Invalid Country (R05)           : {r05:,} records ({pct(r05,total):.2f}%)")
    print(f"    Missing StockCode (R06)         : {r06:,} records ({pct(r06,total):.2f}%)")
    print(f"    Missing Description (R07)       : {r07:,} records ({pct(r07,total):.2f}%)")
    print(f"    Invalid InvoiceNo Format (R08)  : {r08:,} records ({pct(r08,total):.2f}%)")
    print(f"    Cancelled Invoice +ve Qty (R09) : {r09:,} records ({pct(r09,total):.2f}%)")
    print(f"    Duplicate Invoice+SKU (R10)     : {r10:,} records ({pct(r10,total):.2f}%)")
    print(f"    UnitPrice Outlier >£10k (R11)   : {r11:,} records ({pct(r11,total):.2f}%)")
    print(f"    Stream Lag >60s (R12)           : N/A (streaming only)")
    divider()
    print()


def main():
    parser = argparse.ArgumentParser(description="DataSentinel Dataset Explorer")
    parser.add_argument("--path", type=str, default=None,
                        help="Path to dataset CSV or XLSX (auto-detected if omitted)")
    args = parser.parse_args()

    path = find_dataset(args.path)
    if not path:
        print("[ERROR] Dataset not found. Searched:")
        for p in CSV_CANDIDATES:
            print(f"         {p}")
        print("\nDownload: https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci")
        print("Place file in: datasentinel/data/online_retail_II.csv")
        sys.exit(1)

    df = load_dataset(path)
    explore(df)


if __name__ == "__main__":
    main()