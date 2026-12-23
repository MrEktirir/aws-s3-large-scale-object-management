"""Deterministic, in-memory S3 fixtures."""
import io
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta
from random import Random

from PIL import Image, ImageDraw

START = date(2026, 1, 1)
END = date(2026, 12, 23)


def order(uid, day, rng):
    items = [{"sku": rng.randrange(10000), "quantity": rng.randint(1, 9),
              "unit_cents": rng.randint(100, 9999)} for _ in range(rng.randint(22, 75))]
    return json.dumps({"order": uid, "date": str(day), "items": items}).encode()


def customer(uid, day, rng):
    return json.dumps({
        "customer": uid, "created": str(day), "segment": rng.choice("ABC"),
        "favorites": [f"SKU-{rng.randrange(10000):04}" for _ in range(rng.randint(40, 145))]
    }).encode()


def log(uid, day, rng):
    lines = (f"{day}T00:{i//60:02}:{i%60:02}Z INFO service=demo trace={uid} "
             f"latency_ms={rng.randrange(1000)}\n" for i in range(rng.randint(80, 220)))
    return "".join(lines).encode()


def product_image(uid, day, rng):
    # A synthetic package against a textured background.
    image = Image.frombytes("RGB", (320, 320), rng.randbytes(320 * 320 * 3))
    draw = ImageDraw.Draw(image)
    draw.rectangle((80, 50, 240, 270), fill=tuple(rng.randbytes(3)))
    draw.rectangle((90, 140, 230, 180), fill="white")
    draw.text((96, 153), uid, fill="black")
    buffer = io.BytesIO()
    image.save(buffer, format="JPEG", quality=rng.randint(65, 90))
    return buffer.getvalue()


def financial_report(uid, day, rng):
    rows = (f"{uid},{day},{i},{rng.randint(10000, 99999)}\r\n"
            for i in range(rng.randint(260, 1000)))
    return ("report,date,line,amount_cents\r\n" + "".join(rows)).encode()


@dataclass(frozen=True)
class Category:
    percent: int
    extension: str
    mime: str
    minimum: int
    maximum: int
    generate: Callable[[str, date, Random], bytes]


CATEGORIES = {
    "orders": Category(40, "json", "application/json", 1024, 5000, order),
    "customers": Category(20, "json", "application/json", 512, 2000, customer),
    "logs": Category(25, "log", "text/plain", 5120, 20000, log),
    "product-images": Category(10, "jpg", "image/jpeg", 20480, 100000, product_image),
    "financial-reports": Category(5, "csv", "text/csv", 10240, 50000, financial_report),
}


def distribution(total):
    """Largest remainders, breaking ties in category declaration order."""
    if total < 0:
        raise ValueError("Negative object count")
    weights = {name: total * spec.percent for name, spec in CATEGORIES.items()}
    counts = {name: w // 100 for name, w in weights.items()}
    ranked = sorted(weights, key=lambda name: weights[name] % 100, reverse=True)
    for name in ranked[:total - sum(counts.values())]:
        counts[name] += 1
    return counts


@dataclass(frozen=True)
class Job:
    category: str
    uid: str
    day: date
    seed: int

    @property
    def key(self):
        return f"{self.category}/{self.day.year:04}/{self.day:%m/%d}/{self.uid}.{CATEGORIES[self.category].extension}"

    def payload(self):
        spec = CATEGORIES[self.category]
        body = spec.generate(self.uid, self.day, Random(f"{self.seed}:{self.key}"))
        if not spec.minimum <= len(body) <= spec.maximum:
            raise ValueError("Payload outside approved bounds")
        return body


def jobs(total=10000, seed=42, start=START, end=END):
    if start > end:
        raise ValueError("Start date after end date")
    for name, count in distribution(total).items():
        for index in range(count):
            uid = f"{name}-{index:08d}"
            offset = Random(f"{seed}:{uid}").randint(0, (end - start).days)
            yield Job(name, uid, start + timedelta(days=offset), seed)
