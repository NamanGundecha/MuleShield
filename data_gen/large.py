"""
MuleShield - large realistic dataset (synthetic, no real people, banks details or phone numbers).

Compared with generator.py (the small 7-day demo the READMEs are based on) this builds:
  * ~1,900 accounts with realistic UPI IDs (name.surname@bank, phone-style ids, shop ids), names, banks, cities, KYC level, account age
  * 36 Indian cities with real coordinates (also written to places.json so the map reads them)
  * 14 days of payments: shops, bill-pay companies, salaries, rent, person-to-person transfers
  * 14 mule attacks (fan-out, fan-in, circular, shared device, dormant), spread over the 14 days and many cities
  * a few INNOCENT look-alikes (a hostel sharing Wi-Fi, friends collecting money for a gift) that the
    detectors flag on purpose, so analysts can practise the "not fraud" decision

    python large.py --seed 42 --out ../data            # writes transactions_large.csv, accounts_large.csv, places.json

Mule accounts get ordinary-looking names and IDs: nothing in an ID reveals a mule. Labels live only in
the answer-key columns (label, scenario, is_mule) and are never read by the detectors or the API.
"""
import argparse
import json
import os
import random
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from generator import EVENT_FIELDS, LABEL_FIELDS, World, write_csv  # noqa: E402

START = datetime(2026, 11, 14, 0, 0, 0)          # 14 days: 14 to 27 November 2026

# city, state, latitude, longitude, share of the population
PLACES = [
    ("Mumbai", "Maharashtra", 19.076, 72.878, 10), ("Delhi", "Delhi", 28.614, 77.209, 10),
    ("Bengaluru", "Karnataka", 12.972, 77.595, 9), ("Hyderabad", "Telangana", 17.385, 78.487, 6),
    ("Chennai", "Tamil Nadu", 13.083, 80.271, 6), ("Kolkata", "West Bengal", 22.573, 88.364, 6),
    ("Pune", "Maharashtra", 18.520, 73.857, 5), ("Ahmedabad", "Gujarat", 23.023, 72.572, 5),
    ("Jaipur", "Rajasthan", 26.912, 75.787, 4), ("Lucknow", "Uttar Pradesh", 26.847, 80.947, 4),
    ("Surat", "Gujarat", 21.170, 72.831, 3), ("Kanpur", "Uttar Pradesh", 26.449, 80.332, 2),
    ("Nagpur", "Maharashtra", 21.146, 79.088, 3), ("Indore", "Madhya Pradesh", 22.720, 75.858, 3),
    ("Bhopal", "Madhya Pradesh", 23.259, 77.413, 3), ("Patna", "Bihar", 25.594, 85.138, 3),
    ("Vadodara", "Gujarat", 22.307, 73.181, 2), ("Visakhapatnam", "Andhra Pradesh", 17.687, 83.218, 2),
    ("Kochi", "Kerala", 9.931, 76.267, 3), ("Thiruvananthapuram", "Kerala", 8.524, 76.937, 2),
    ("Coimbatore", "Tamil Nadu", 11.017, 76.956, 2), ("Chandigarh", "Chandigarh", 30.733, 76.779, 2),
    ("Guwahati", "Assam", 26.144, 91.736, 2), ("Bhubaneswar", "Odisha", 20.296, 85.825, 2),
    ("Ranchi", "Jharkhand", 23.344, 85.310, 2), ("Raipur", "Chhattisgarh", 21.251, 81.630, 2),
    ("Dehradun", "Uttarakhand", 30.316, 78.032, 1), ("Amritsar", "Punjab", 31.634, 74.872, 2),
    ("Ludhiana", "Punjab", 30.901, 75.857, 2), ("Mysuru", "Karnataka", 12.296, 76.639, 1),
    ("Jodhpur", "Rajasthan", 26.239, 73.024, 2), ("Varanasi", "Uttar Pradesh", 25.318, 82.974, 2),
    ("Gurugram", "Haryana", 28.459, 77.027, 3), ("Noida", "Uttar Pradesh", 28.535, 77.391, 3),
    ("Panaji", "Goa", 15.491, 73.828, 1), ("Srinagar", "Jammu and Kashmir", 34.084, 74.797, 1),
]
CITY_NAMES = [p[0] for p in PLACES]
CITY_WEIGHTS = [p[4] for p in PLACES]
STATE_OF = {p[0]: p[1] for p in PLACES}

FIRST = ["Aarav", "Vivaan", "Aditya", "Arjun", "Rohan", "Karan", "Rahul", "Amit", "Vikram", "Suresh", "Ramesh", "Manoj",
         "Sanjay", "Deepak", "Anil", "Nikhil", "Siddharth", "Harsh", "Yash", "Ishaan", "Priya", "Anita", "Sunita", "Kavita",
         "Neha", "Pooja", "Riya", "Anjali", "Divya", "Meera", "Sneha", "Shreya", "Aisha", "Fatima", "Zoya", "Imran", "Farhan",
         "Irfan", "Salman", "Gurpreet", "Harpreet", "Jaspreet", "Manpreet", "Lakshmi", "Ganesh", "Murugan", "Karthik",
         "Venkat", "Srinivas", "Ravi", "Kiran", "Mohan", "Abhishek", "Pranav", "Tanvi", "Isha", "Kriti", "Naina", "Rekha"]
LAST = ["Sharma", "Verma", "Gupta", "Singh", "Kumar", "Patel", "Shah", "Mehta", "Joshi", "Iyer", "Nair", "Reddy", "Rao",
        "Naidu", "Das", "Bose", "Ghosh", "Banerjee", "Chatterjee", "Mukherjee", "Khan", "Ansari", "Qureshi", "Siddiqui",
        "Pillai", "Menon", "Kulkarni", "Deshmukh", "Patil", "Jadhav", "Yadav", "Mishra", "Tiwari", "Pandey", "Chauhan",
        "Rathore", "Bhatia", "Malhotra", "Kapoor", "Sethi", "Gill", "Dhillon", "Thakur", "Agarwal", "Jain", "Saxena"]
HANDLES = [("okhdfcbank", "HDFC Bank", 22), ("oksbi", "State Bank of India", 18), ("okicici", "ICICI Bank", 14),
           ("okaxis", "Axis Bank", 10), ("ybl", "PhonePe (Yes Bank)", 16), ("ibl", "PhonePe (ICICI Bank)", 6),
           ("axl", "PhonePe (Axis Bank)", 3), ("paytm", "Paytm Payments Bank", 6), ("apl", "Amazon Pay", 3),
           ("upi", "BHIM UPI", 2)]
# shop kind -> (label, typical payment sizes)
SHOPS = {
    "kirana": ("General Store", [10, 20, 35, 50, 80, 120, 200, 350, 500]), "tea": ("Tea Stall", [10, 15, 20, 30]),
    "medical": ("Medical Store", [60, 120, 250, 450, 800]), "dairy": ("Dairy", [30, 60, 120]),
    "tiffin": ("Tiffin Service", [60, 80, 100, 120, 150]), "salon": ("Salon", [100, 200, 300, 500]),
    "fruits": ("Fruit Vendor", [20, 40, 80, 150]), "auto": ("Auto Rickshaw", [30, 50, 80, 120, 200]),
    "cab": ("Cab Driver", [150, 250, 400, 600]), "stationery": ("Stationery", [20, 50, 100, 200]),
    "sweets": ("Sweet Shop", [100, 250, 500, 800]),
}
BIG_MERCHANTS = [("QuickBite Foods", "quickbite"), ("CityMart Online", "citymart"), ("MetroRide Cabs", "metroride"),
                 ("PowerGrid Bill Pay", "powergrid"), ("TeleLink Recharge", "telelink")]
EMPLOYERS = ["Northwind Logistics", "Bluepeak Software", "Sunrise Textiles", "Apex Healthcare", "Orbit Retail", "Greenfield Agro"]
BIG_AMOUNTS = [99, 149, 199, 249, 299, 399, 499, 599, 799]
P2P_AMOUNTS = [50, 100, 100, 150, 200, 200, 300, 500, 500, 750, 1000, 1500, 2000, 2500, 5000]


class LargeWorld(World):
    def __init__(self, seed):
        super().__init__(seed)
        self.used = set()

    # ------------------------------------------------------------ identities
    def city(self):
        return self.rng.choices(CITY_NAMES, CITY_WEIGHTS)[0]

    def upi_id(self, base):
        handle = self.rng.choices([h[0] for h in HANDLES], [h[2] for h in HANDLES])[0]
        n = 0
        while True:
            cand = f"{base}{'' if n == 0 else self.rng.randint(1, 99)}@{handle}"
            if cand not in self.used:
                self.used.add(cand)
                return cand, dict((h[0], h[1]) for h in HANDLES)[handle]
            n += 1

    def person_identity(self):
        r = self.rng
        first, last = r.choice(FIRST), r.choice(LAST)
        style = r.random()
        if style < 0.5:
            base = f"{first.lower()}.{last.lower()}"
        elif style < 0.75:
            base = f"{first.lower()}{r.randint(80, 2005) % 100:02d}{r.randint(10, 99)}"
        else:
            base = f"{r.choice('6789')}{r.randint(100000000, 999999999)}"       # phone-number style id (synthetic)
        uid, bank = self.upi_id(base)
        return f"{first} {last}", uid, bank

    def add_account(self, prefix="", kind="casual", is_mule=0, device=None, ip=None, city=None, name=None, base=None, age=None):
        r = self.rng
        if name is None:
            name, uid, bank = self.person_identity()
        else:
            uid, bank = self.upi_id(base)
        city = city or self.city()
        if age is None:
            age = {"student": r.randint(60, 1400), "dormant": r.randint(2000, 5000), "mule": r.choice([r.randint(2, 120)] * 3 + [r.randint(120, 900)]),
                   "merchant": r.randint(300, 3000), "big_merchant": r.randint(900, 3500), "business": r.randint(900, 4000)}.get(kind, r.randint(180, 5000))
        kyc = "full" if (age > 365 and r.random() < 0.9) or r.random() < 0.15 else "min"
        self.accounts[uid] = {
            "account_id": uid, "type": kind, "is_mule": is_mule,
            "device_id": device or f"DEV-{r.randrange(16 ** 6):06X}",
            "ip": ip or f"{r.randint(20, 220)}.{r.randint(0, 255)}.{r.randint(0, 255)}.{r.randint(1, 254)}",
            "geo": city, "name": name, "bank": bank, "state": STATE_OF[city], "kyc_level": kyc,
            "account_age_days": age, "phone": f"{r.choice('6789')}{r.randint(0, 9)}****{r.randint(1000, 9999)}",
        }
        return uid

    def rand_time(self, day, lo_h=8, hi_h=22):
        return START + timedelta(days=day, seconds=self.rng.randint(lo_h * 3600, hi_h * 3600 - 1))


# ------------------------------------------------------------------ normal life
def normal_life(w, scale, days):
    r = w.rng
    n_people = max(40, int(1700 * scale))
    personas = ["salaried"] * 45 + ["student"] * 12 + ["casual"] * 28 + ["freelancer"] * 15
    people = [w.add_account(kind=r.choice(personas)) for _ in range(n_people)]
    kind_of = lambda a: w.accounts[a]["type"]  # noqa: E731
    by_city = {}
    for p in people:
        by_city.setdefault(w.accounts[p]["geo"], []).append(p)

    shops = []
    for _ in range(max(6, int(80 * scale))):
        k = r.choice(list(SHOPS))
        city = w.city()
        owner = r.choice(LAST)
        name = f"{owner} {SHOPS[k][0]}"
        uid = w.add_account(kind="merchant", city=city, name=name, base=f"{owner.lower()}.{k}")
        shops.append((uid, k, city))
    shops_by_city = {}
    for uid, k, city in shops:
        shops_by_city.setdefault(city, []).append((uid, k))
    bigs = [(w.add_account(kind="big_merchant", city=r.choice(["Mumbai", "Bengaluru", "Gurugram", "Hyderabad"]), name=n, base=b + ".pay"), b)
            for n, b in BIG_MERCHANTS]
    employers = [w.add_account(kind="business", city=w.city(), name=n, base=n.split()[0].lower() + ".payroll") for n in EMPLOYERS]

    # a few families share one home IP (innocent: only two accounts on one address)
    for i in range(0, 16, 2):
        w.accounts[people[i + 1]]["ip"] = w.accounts[people[i]]["ip"]
        w.accounts[people[i + 1]]["geo"] = w.accounts[people[i]]["geo"]
        w.accounts[people[i + 1]]["state"] = w.accounts[people[i]]["state"]
    # a hostel: four students on one Wi-Fi (the detectors will flag this: an INNOCENT look-alike)
    students = [p for p in people if kind_of(p) == "student"][:4]
    hostel_ip, hostel_city = "103.47.88.21", "Pune"
    for s in students:
        w.accounts[s]["ip"], w.accounts[s]["geo"], w.accounts[s]["state"] = hostel_ip, hostel_city, STATE_OF[hostel_city]

    hostel_shops = [u for u, _ in (shops_by_city.get(hostel_city) or [(x[0], x[1]) for x in shops[:3]])][:3]
    rate = {"salaried": 0.5, "student": 0.65, "casual": 0.7, "freelancer": 0.55}
    for d in range(days):
        for p in people:
            a = w.accounts[p]
            if p in students:                                       # hostel students use the same three shops, so their case stays small
                if r.random() < 0.3:
                    uid = r.choice(hostel_shops)
                    kind = next(k for u, k, _ in shops if u == uid)
                    w.pay(p, uid, r.choice(SHOPS[kind][1]), w.rand_time(d, 8, 22))
                continue
            # shop visits (mostly in the customer's own city)
            if r.random() < rate[a["type"]]:
                local = shops_by_city.get(a["geo"])
                uid = r.choice(local)[0] if local and r.random() < 0.85 else r.choice(shops)[0]
                kind = next(k for u, k, _ in shops if u == uid)
                w.pay(p, uid, r.choice(SHOPS[kind][1]), w.rand_time(d, 7, 22))
            # bill pay / delivery / rides
            if r.random() < 0.28:
                bm = r.choice(bigs)[0]
                w.pay(p, bm, r.choice(BIG_AMOUNTS), w.rand_time(d, 8, 23))
            # person to person
            if r.random() < 0.3:
                pool = by_city.get(a["geo"], people)
                q = r.choice(pool if len(pool) > 1 and r.random() < 0.7 else people)
                if q != p and q not in students:
                    w.pay(p, q, r.choice(P2P_AMOUNTS), w.rand_time(d))
    # salaries on day 1 (employer -> 30 employees each) and a few rent payments
    salaried = [p for p in people if kind_of(p) == "salaried"]
    for e in employers:
        t0 = w.rand_time(1, 9, 10)
        for i, emp in enumerate(r.sample(salaried, min(30, len(salaried)))):
            w.pay(e, emp, r.randint(25, 80) * 1000, t0 + timedelta(seconds=7 + i * r.randint(9, 40)))
    for _ in range(max(3, int(25 * scale))):
        a, b = r.sample(people, 2)
        w.pay(a, b, r.randint(8, 25) * 1000, w.rand_time(1, 8, 12))
    # friends collecting for a gift: INNOCENT, but "collected from many accounts and forwarding it" looks like a mule
    for day in (3, 8, 11):
        org = r.choice(people)
        t0 = w.rand_time(day, 17, 20)
        friends = r.sample([p for p in people if p != org], 6)
        for i, f in enumerate(friends):
            w.pay(f, org, r.choice([500, 600, 700]), t0 + timedelta(seconds=i * 35))
        w.pay(org, r.choice(shops)[0], 3600, t0 + timedelta(seconds=300))
    return people


# ---------------------------------------------------------------------- attacks
def _victim(w, people):
    return w.rng.choice(people)


def fanout(w, people, day):
    r = w.rng
    victim, hub = _victim(w, people), w.add_account(kind="mule", is_mule=1)
    mules = [w.add_account(kind="mule", is_mule=1) for _ in range(r.randint(8, 20))]
    end = w.add_account(kind="mule", is_mule=1)
    chunk = r.choice([4999, 4999, 2499, 9900, 9999])
    t0 = w.rand_time(day, 0, 4)
    w.pay(victim, hub, chunk * len(mules), t0, 1, "fanout")
    for i, m in enumerate(mules):
        w.pay(hub, m, chunk, t0 + timedelta(seconds=2 + i * 2), 1, "fanout")
    for i, m in enumerate(mules):
        w.pay(m, end, chunk, t0 + timedelta(seconds=70 + i * 3), 1, "fanout")


def fanin(w, people, day):
    r = w.rng
    col = w.add_account(kind="mule", is_mule=1)
    outs = [w.add_account(kind="mule", is_mule=1) for _ in range(r.randint(2, 4))]
    t0 = w.rand_time(day, 0, 4)
    for i, v in enumerate(r.sample(people, r.randint(9, 20))):
        w.pay(v, col, r.choice([4999, 4500, 3999, 4800, 3500]), t0 + timedelta(seconds=i * r.randint(6, 12)), 1, "fanin")
    for i in range(r.randint(5, 9)):
        w.pay(col, outs[i % len(outs)], r.choice([12000, 15000, 20000]), t0 + timedelta(seconds=150 + i * 10), 1, "fanin")


def circular(w, people, day):
    r = w.rng
    ring = [w.add_account(kind="mule", is_mule=1) for _ in range(r.randint(3, 6))]
    t0 = w.rand_time(day, 0, 5)
    base = r.choice([6000, 9000, 14000])
    for lap in range(r.randint(2, 4)):
        for i in range(len(ring)):
            w.pay(ring[i], ring[(i + 1) % len(ring)], base - lap * 100, t0 + timedelta(seconds=lap * 70 + i * 12), 1, "circular")


def shared_device(w, people, day, tag):
    r = w.rng
    dev, ip, city = f"DEV-EMU{tag}", f"45.33.{12 + tag}.{7 + tag}", w.city()
    ring = [w.add_account(kind="mule", is_mule=1, device=dev, ip=ip, city=city) for _ in range(r.randint(5, 8))]
    t0 = w.rand_time(day, 9, 18)
    for i, m in enumerate(ring):
        w.pay(_victim(w, people), m, r.choice([4900, 4990, 4999]), t0 + timedelta(minutes=i * 3), 1, "shared_device")
        w.pay(m, ring[(i + 1) % len(ring)], 4500, t0 + timedelta(minutes=i * 3, seconds=40), 1, "shared_device")


def dormant(w, people, day):
    r = w.rng
    d = w.add_account(kind="dormant", is_mule=1)
    w.pay(r.choice(people), d, 500, START - timedelta(days=200))              # old harmless activity (label 0)
    t0 = w.rand_time(day, 1, 5)
    cash = w.add_account(kind="mule", is_mule=1)
    w.pay(_victim(w, people), d, r.choice([80000, 95000, 120000]), t0, 1, "dormant")
    w.pay(d, cash, r.choice([79000, 94000, 119000]), t0 + timedelta(seconds=45), 1, "dormant")


def build_large(seed=42, scale=1.0, days=14):
    w = LargeWorld(seed)
    people = normal_life(w, scale, days)
    plan = [(fanout, 2), (fanin, 3), (circular, 4), (dormant, 5), (shared_device, 6), (fanout, 7), (fanin, 8), (dormant, 9),
            (circular, 10), (shared_device, 10), (fanout, 11), (fanin, 12), (dormant, 12), (circular, 13)]
    for i, (fn, day) in enumerate(plan):
        if day >= days:
            continue
        fn(w, people, day, i) if fn is shared_device else fn(w, people, day)
    w.txns.sort(key=lambda t: t["timestamp"])
    for i, t in enumerate(w.txns, 1):
        t["txn_id"] = f"L{i:07d}"
    return w


ACCOUNT_FIELDS = ["account_id", "type", "is_mule", "device_id", "ip", "geo", "name", "bank", "state", "kyc_level", "account_age_days", "phone"]


def write_all(w, out):
    os.makedirs(out, exist_ok=True)
    write_csv(os.path.join(out, "transactions_large.csv"), w.txns, EVENT_FIELDS + LABEL_FIELDS)
    write_csv(os.path.join(out, "accounts_large.csv"), list(w.accounts.values()), ACCOUNT_FIELDS)
    with open(os.path.join(out, "places.json"), "w") as f:
        json.dump([{"city": c, "state": s, "lat": la, "lon": lo} for c, s, la, lo, _ in PLACES], f, indent=1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--scale", type=float, default=1.0, help="1.0 is the full dataset; 0.1 is tiny (for tests)")
    ap.add_argument("--out", default="../data")
    a = ap.parse_args()
    world = build_large(a.seed, a.scale)
    write_all(world, a.out)
    n, bad = len(world.txns), sum(t["label"] for t in world.txns)
    print(f"{n} transactions, {bad} labelled mule ({bad / n:.2%}), {len(world.accounts)} accounts, "
          f"{sum(1 for x in world.accounts.values() if x['is_mule'])} mule accounts, {len({t['geo'] for t in world.txns})} cities")
    scen = {}
    for t in world.txns:
        scen[t["scenario"]] = scen.get(t["scenario"], 0) + 1
    for k, v in sorted(scen.items()):
        print(f"  {k:14s} {v}")
