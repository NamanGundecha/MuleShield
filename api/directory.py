"""
MuleShield - account directory (who an account belongs to) and map places.

In production this is the bank's customer record (name, bank, KYC, account age). Here it is read from
data/accounts*.csv and data/places.json, which the data generators write.

It exposes ONLY what an analyst would see on a real record. The answer-key columns (is_mule, and a
'type' of mule or dormant) are never returned, so the dashboard cannot leak the labels.
"""
import csv
import json
from pathlib import Path

BUSINESS_TYPES = {"merchant", "big_merchant", "business"}


class Directory:
    def __init__(self, data_dir):
        self.dir = Path(data_dir)
        self._sig = None
        self._people = {}
        self._places = []

    def _signature(self):
        files = sorted(self.dir.glob("accounts*.csv")) + [self.dir / "places.json"]
        return tuple((f.name, f.stat().st_mtime_ns) for f in files if f.exists())

    def _load(self):
        sig = self._signature()
        if sig == self._sig:
            return
        people = {}
        for f in sorted(self.dir.glob("accounts*.csv")):
            with open(f, newline="") as fh:
                for r in csv.DictReader(fh):
                    age = r.get("account_age_days")
                    people[r["account_id"]] = {
                        "account": r["account_id"],
                        "name": r.get("name") or None,
                        "bank": r.get("bank") or None,
                        "city": r.get("geo") or None,
                        "state": r.get("state") or None,
                        "kyc_level": r.get("kyc_level") or None,
                        "account_age_days": int(age) if age and age.isdigit() else None,
                        "phone_masked": r.get("phone") or None,
                        "category": "business" if r.get("type") in BUSINESS_TYPES else "individual",
                    }
        places = []
        pf = self.dir / "places.json"
        if pf.exists():
            places = json.loads(pf.read_text())
        self._people, self._places, self._sig = people, places, sig

    def get(self, account):
        self._load()
        return self._people.get(account)

    def places(self):
        self._load()
        return self._places

    def size(self):
        self._load()
        return len(self._people)
