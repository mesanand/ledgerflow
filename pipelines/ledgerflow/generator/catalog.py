"""Merchant + spending-profile catalog for the synthetic data generator.

Design intent: rules in `dbt/seeds/category_rules.csv` deliberately cover only the *chain*
merchants below. The long tail of procedurally generated local merchants is left to the ML
classifier, which has to generalise from tokens like "TAQUERIA" or "ROASTERS" -- the same
coverage gap you hit with real bank data.
"""

from __future__ import annotations

from dataclasses import dataclass

CATEGORIES = (
    "Income",
    "Housing",
    "Utilities",
    "Groceries",
    "Dining",
    "Coffee",
    "Transportation",
    "Shopping",
    "Entertainment",
    "Subscriptions",
    "Health & Fitness",
    "Personal Care",
    "Travel",
    "Education",
    "Fees & Interest",
    "Transfer",
)


@dataclass(frozen=True)
class Merchant:
    name: str
    descriptor: str  # raw bank descriptor template; {n} -> store number
    category: str
    median: float
    sigma: float  # log-space dispersion of the amount
    channel: str = "in store"
    weight: float = 1.0


@dataclass(frozen=True)
class SpendProfile:
    category: str
    monthly_rate: float  # Poisson rate of transactions per month
    chains: tuple[Merchant, ...]
    local_suffixes: tuple[str, ...]
    local_median: float
    local_sigma: float
    local_share: float  # probability a txn goes to a local (long-tail) merchant
    seasonality: dict[int, float] | None = None  # month -> multiplier on rate


M = Merchant

PROFILES: tuple[SpendProfile, ...] = (
    SpendProfile(
        "Groceries",
        7.0,
        (
            M("Whole Foods", "WHOLEFDS MKT #{n}", "Groceries", 72, 0.45, weight=2),
            M("Trader Joe's", "TRADER JOE S #{n}", "Groceries", 58, 0.4, weight=3),
            M("Star Market", "STAR MARKET {n}", "Groceries", 64, 0.5),
            M("Costco", "COSTCO WHSE #{n}", "Groceries", 165, 0.35, weight=0.6),
            M("Instacart", "INSTACART*{n}", "Groceries", 88, 0.4, "online", 0.6),
        ),
        ("MARKET", "GROCERY", "FOODS", "FARM STAND", "BODEGA", "PRODUCE"),
        38,
        0.55,
        0.30,
    ),
    SpendProfile(
        "Dining",
        9.0,
        (
            M("Chipotle", "CHIPOTLE {n}", "Dining", 15, 0.25, weight=2),
            M("Sweetgreen", "SWEETGREEN {n}", "Dining", 17, 0.2, weight=2),
            M("Cava", "CAVA {n}", "Dining", 16, 0.2),
            M("Shake Shack", "SHAKE SHACK {n}", "Dining", 22, 0.3),
            M("DoorDash", "DOORDASH*ORDER {n}", "Dining", 38, 0.35, "online", 1.5),
            M("Uber Eats", "UBER *EATS {n}", "Dining", 36, 0.35, "online"),
        ),
        (
            "PIZZA",
            "TAQUERIA",
            "SUSHI",
            "RAMEN",
            "THAI KITCHEN",
            "GRILL",
            "BISTRO",
            "DINER",
            "BBQ",
            "TAVERN",
            "NOODLE HOUSE",
            "TRATTORIA",
        ),
        42,
        0.5,
        0.45,
    ),
    SpendProfile(
        "Coffee",
        10.0,
        (
            M("Starbucks", "STARBUCKS STORE {n}", "Coffee", 6.4, 0.3, weight=2),
            M("Dunkin", "DUNKIN #{n}", "Coffee", 4.8, 0.3, weight=2),
            M("Blue Bottle", "SQ *BLUE BOTTLE COFFEE", "Coffee", 7.2, 0.25),
            M("Tatte", "TST* TATTE BAKERY {n}", "Coffee", 9.5, 0.35),
        ),
        ("COFFEE", "ESPRESSO BAR", "ROASTERS", "COFFEE HOUSE", "CAFE"),
        6.5,
        0.35,
        0.40,
    ),
    SpendProfile(
        "Transportation",
        6.0,
        (
            M("Uber", "UBER *TRIP {n}", "Transportation", 21, 0.5, "online", 2),
            M("Lyft", "LYFT *RIDE {n}", "Transportation", 19, 0.5, "online"),
            M("Shell", "SHELL OIL {n}", "Transportation", 42, 0.3),
            M("Exxon", "EXXONMOBIL {n}", "Transportation", 40, 0.3),
            M("Bluebikes", "BLUEBIKES {n}", "Transportation", 4.5, 0.4, "online"),
        ),
        ("PARKING", "GAS", "FUEL", "AUTO SERVICE", "CAR WASH"),
        24,
        0.6,
        0.25,
    ),
    SpendProfile(
        "Shopping",
        5.0,
        (
            M("Amazon", "AMZN MKTP US*{n}", "Shopping", 34, 0.75, "online", 3),
            M("Target", "TARGET T-{n}", "Shopping", 48, 0.6, weight=1.5),
            M("Uniqlo", "UNIQLO USA {n}", "Shopping", 62, 0.5),
            M("Best Buy", "BEST BUY {n}", "Shopping", 95, 0.8),
            M("IKEA", "IKEA STOUGHTON {n}", "Shopping", 120, 0.7, weight=0.4),
            M("Etsy", "ETSY.COM*{n}", "Shopping", 38, 0.6, "online"),
        ),
        ("OUTFITTERS", "BOUTIQUE", "BOOKS", "HARDWARE", "GIFTS", "SUPPLY CO", "THRIFT"),
        44,
        0.6,
        0.30,
        {11: 1.4, 12: 2.0},
    ),
    SpendProfile(
        "Entertainment",
        2.0,
        (
            M("AMC Theatres", "AMC {n} ONLINE", "Entertainment", 19, 0.3, "online"),
            M("Ticketmaster", "TICKETMASTER {n}", "Entertainment", 85, 0.6, "online"),
            M("Steam", "STEAMGAMES.COM {n}", "Entertainment", 24, 0.6, "online"),
        ),
        ("CINEMA", "BOWLING", "COMEDY CLUB", "ARCADE", "KARAOKE"),
        32,
        0.5,
        0.45,
    ),
    SpendProfile(
        "Health & Fitness",
        1.3,
        (
            M("CVS", "CVS/PHARMACY #{n}", "Health & Fitness", 22, 0.7, weight=2),
            M("Walgreens", "WALGREENS #{n}", "Health & Fitness", 19, 0.7),
        ),
        ("PHARMACY", "DENTAL", "CLINIC", "PHYSICAL THERAPY", "YOGA STUDIO"),
        60,
        0.7,
        0.40,
    ),
    SpendProfile(
        "Personal Care",
        1.0,
        (M("Sephora", "SEPHORA #{n}", "Personal Care", 45, 0.5),),
        ("SALON", "BARBER", "NAIL SPA", "SKIN STUDIO"),
        38,
        0.4,
        0.60,
    ),
    SpendProfile(
        "Education",
        0.3,
        (
            M("Coursera", "COURSERA.ORG {n}", "Education", 49, 0.2, "online"),
            M("Udemy", "UDEMY.COM {n}", "Education", 18, 0.4, "online"),
        ),
        ("BOOKSTORE", "LEARNING CENTER"),
        55,
        0.5,
        0.30,
    ),
)

TRAVEL_FLIGHTS = (
    M("Delta", "DELTA AIR {n}", "Travel", 360, 0.35, "online"),
    M("JetBlue", "JETBLUE {n}", "Travel", 290, 0.35, "online"),
    M("United", "UNITED {n}", "Travel", 410, 0.35, "online"),
)
TRAVEL_LODGING = (
    M("Marriott", "MARRIOTT {n}", "Travel", 540, 0.35),
    M("Hilton", "HILTON HOTELS {n}", "Travel", 480, 0.35),
    M("Airbnb", "AIRBNB * HM{n}", "Travel", 610, 0.4, "online"),
)

LOCAL_FIRST_WORDS = (
    "BLUE",
    "GOLDEN",
    "OLD TOWN",
    "NORTH END",
    "HARBOR",
    "MAPLE",
    "ELM",
    "LUCKY",
    "SUNNY",
    "STONE",
    "RIVER",
    "CORNER",
    "VILLAGE",
    "UNION",
    "PARKSIDE",
    "LIBERTY",
    "EMERALD",
    "SILVER",
    "JOE'S",
    "MARIA'S",
    "SAL'S",
    "KIM'S",
    "NONNA'S",
    "BACK BAY",
    "FENWAY",
    "BEACON",
    "COPLEY",
    "SOUTHIE",
    "ALLSTON",
    "DAVIS SQ",
)

CITIES = ("BOSTON MA", "CAMBRIDGE MA", "SOMERVILLE MA", "BROOKLINE MA")
TRAVEL_CITIES = ("NEW YORK NY", "CHICAGO IL", "SEATTLE WA", "MIAMI FL", "AUSTIN TX")

# Merchants only ever seen in injected anomalies (large first-time charges).
SUSPICIOUS_MERCHANTS = (
    "VOLTCORE ELECTRONICS",
    "PRIMEGEAR ONLINE",
    "LUXE WATCH CO",
    "TECHHAVEN DIRECT",
    "NOVA LUXURY GOODS",
    "QUANTUM GADGETS",
    "ORBIT TRAVEL DEALS",
    "ZENITH JEWELERS",
)
