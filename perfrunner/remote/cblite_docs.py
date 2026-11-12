#!/usr/bin/env python3
"""Write and update the docs of a cblite db for the delta sync push tests.

Runs on the client, so it uses only the standard library. The docs are written as JSON lines for
`cblite import`, then updated with one `cblite put --update` each, as a second import would
conflict. As YCSB's, a doc has ``fields`` fields of ``fieldlength`` bytes, but realistic values.
"""

import argparse
import json
import random
import subprocess
import sys
from datetime import datetime, timedelta, timezone

# Linux caps each argument at 128 KiB, and cblite joins its trailing arguments with spaces
MAX_ARG_BYTES = 128 * 1024 - 1

NAMES = ("Maria", "James", "Aisha", "Wei", "Olga", "Liam", "Priya", "Diego", "Emma", "Kenji")
SURNAMES = ("Lopez", "Smith", "Khan", "Chen", "Ivanova", "Murphy", "Patel", "Garcia", "Sato")
CITIES = ("Austin", "Dublin", "Pune", "Lyon", "Osaka", "Denver", "Leeds", "Porto", "Toronto")
STREETS = ("Elm St", "Main St", "Oak Ave", "High St", "Park Rd", "Mill Ln", "Lake Dr")
PRODUCTS = ("Desk lamp", "USB-C cable", "Running shoes", "Coffee beans", "Yoga mat",
            "Headphones", "Backpack", "Water bottle", "Notebook", "Phone case")
WORDS = ("the", "order", "was", "delivered", "late", "customer", "asked", "about", "a", "refund",
         "for", "item", "prefers", "email", "over", "phone", "will", "call", "back", "next",
         "week", "after", "payment", "confirmed", "please", "gift", "wrap", "new", "address")
# Fixed, as the seed is, so every run writes the same docs and updates them the same way
NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def compact(value) -> str:
    return json.dumps(value, separators=(",", ":"))


def timestamp() -> str:
    return (NOW - timedelta(seconds=random.randrange(10**8))).strftime("%Y-%m-%dT%H:%M:%SZ")


def contact() -> dict:
    name, surname = random.choice(NAMES), random.choice(SURNAMES)
    return {"name": f"{name} {surname}", "email": f"{name}.{surname}@example.com".lower(),
            "phone": f"+1-555-{random.randrange(10**7):07d}"}


def address() -> dict:
    return {"street": f"{random.randrange(1, 999)} {random.choice(STREETS)}",
            "city": random.choice(CITIES), "zip": f"{random.randrange(10**5):05d}"}


def order() -> dict:
    return {"sku": f"SKU-{random.randrange(10**5):05d}", "product": random.choice(PRODUCTS),
            "qty": random.randint(1, 5), "price": round(random.uniform(1, 300), 2),
            "date": timestamp()}


def text(size: int) -> str:
    sentences, length = [], 0
    while length < size:
        sentence = " ".join(random.choices(WORDS, k=random.randint(6, 14))).capitalize() + "."
        sentences.append(sentence)
        length += len(sentence) + 1
    return " ".join(sentences)[:size]


# A field holds text, or records of a kind
KINDS = {
    "contacts": contact, "addresses": address, "orders": order, "notes": None,
    "referrals": contact, "shipping": address, "returns": order, "reviews": None,
    "wishlist": order, "comments": None,
}


def value(field: str, size: int):
    """Return a value for ``field`` whose JSON is as near ``size`` bytes as whole records allow."""
    kind = KINDS[field.rstrip("0123456789")]
    if kind is None:
        return text(size - 2)  # The quotes are the other 2 bytes
    records, length = [], 1  # "["
    while True:
        record = kind()
        longer = length + len(compact(record)) + 1  # The record, then "," or "]"
        if records and abs(longer - size) >= abs(length - size):
            return records
        records.append(record)
        length = longer


def field_names(fields: int) -> list[str]:
    """Return ``fields`` field names, numbering them past the first round of kinds."""
    kinds = list(KINDS)
    return [kinds[j % len(kinds)] + (str(j // len(kinds)) if j >= len(kinds) else "")
            for j in range(fields)]


def generate(docs: int, fields: int, fieldlength: int, channels: int, json_file: str):
    """Write ``docs`` docs as JSON lines, with "_id" as the doc ID for `cblite import`."""
    names = field_names(fields)
    with open(json_file, "w") as f:
        for i in range(docs):
            doc = {"_id": f"doc_{i}", "channels": [f"channel-{i % channels}"]}
            # A YCSB field's JSON is its fieldlength characters, in quotes
            doc.update((name, value(name, fieldlength + 2)) for name in names)
            f.write(compact(doc) + "\n")


def body_args(body: dict) -> list[str]:
    """Split ``body``'s JSON into one argument per property, for cblite to join back."""
    items = [compact({k: v})[1:-1] for k, v in body.items()]
    args = [f"{item}," for item in items[:-1]] + [items[-1]]
    args[0] = "{" + args[0]
    args[-1] += "}"
    for arg in args:
        if len(arg.encode()) > MAX_ARG_BYTES:
            raise ValueError(f"A property of the doc is over {MAX_ARG_BYTES} bytes: {arg[:40]}...")
    return args


def update(cblite: str, db_path: str, json_file: str, update_fields: int, updates: int) -> int:
    """Update each doc ``updates`` times, rewriting ``update_fields`` fields; return the count."""
    updated = 0
    with open(json_file) as f:
        for line in f:
            body = json.loads(line)
            key = body.pop("_id")
            fields = [name for name in body if name != "channels"]
            for _ in range(updates):
                for name in random.sample(fields, min(update_fields, len(fields))):
                    body[name] = value(name, len(compact(body[name])))
                r = subprocess.run(
                    [cblite, "put", "--update", db_path, key, *body_args(body)],
                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
                )
                if r.returncode:
                    raise RuntimeError(f"cblite put of {key} failed ({r.returncode}): {r.stderr}")
                updated += 1
    return updated


def main(argv: list[str]):
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    gen = subparsers.add_parser("generate")
    gen.add_argument("--docs", type=int, required=True)
    gen.add_argument("--fields", type=int, required=True)
    gen.add_argument("--fieldlength", type=int, required=True)
    gen.add_argument("--channels", type=int, required=True)
    gen.add_argument("json_file")

    upd = subparsers.add_parser("update")
    upd.add_argument("--cblite", required=True)
    upd.add_argument("--update-fields", type=int, required=True, help="fields each update writes")
    upd.add_argument("--updates", type=int, required=True, help="updates of each doc")
    upd.add_argument("db_path")
    upd.add_argument("json_file")

    args = parser.parse_args(argv)
    random.seed(args.command)
    if args.command == "generate":
        generate(args.docs, args.fields, args.fieldlength, args.channels, args.json_file)
    else:
        updated = update(args.cblite, args.db_path, args.json_file, args.update_fields,
                         args.updates)
        print(f"Made {updated} updates")


if __name__ == "__main__":
    main(sys.argv[1:])
