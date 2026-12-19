"""Natural-key dimensions and fact transitions. No storage dependencies."""
from datetime import datetime, time

import pandas as pd

from .validation import code, day, field, number, production, require, sale, timestamp

KEYS = {"production": ("production_order_id", "vin"), "sales": ("invoice_id", "invoice_line_no")}
EVENTS = {
    "production": "production_order_id vin plant_code completion_date units_produced actual_hours "
                  "rework_hours defect_count primary_defect_code first_pass_flag inspection_available",
    "sales": "invoice_id invoice_line_no vin dealer_code invoice_date units_sold gross_amount "
             "discount_amount net_sales_amount currency",
}
DIMENSIONS = {
    "date": "date_key full_date day month quarter year week day_name",
    "vehicle": "vin model_code variant engine_type fuel_type model_year model_name",
    "plant": "plant_code plant_name city state country daily_capacity_units",
    "dealer": "dealer_code dealer_name region city state",
    "defect": "defect_code defect_category severity defect_description",
}
REFERENCES = {"vin": "vehicle", "plant_code": "plant", "dealer_code": "dealer",
              "primary_defect_code": "defect", "completion_date": "date", "invoice_date": "date"}


def calendar(row):
    dt = day(row, "full_date")
    result = {k: number(row, k, minimum=1) for k in "date_key day month quarter year week".split()}
    require((result["day"], result["month"], result["year"], result["quarter"]) ==
            (dt.day, dt.month, dt.year, (dt.month - 1) // 3 + 1)
            and result["week"] <= 53 and result["date_key"] == int(dt.strftime("%Y%m%d")),
            "inconsistent calendar")
    return dict(result, full_date=dt, day_name=field(row, "day_name"))


def dimensions(select):
    models = select("model_catalog.csv", ("model_code",), lambda r: dict(
        model_code=code(r, "model_code"), model_name=field(r, "model_name"),
        **{k: field(r, k) for k in ("engine_type", "fuel_type", "body_type")}))
    catalog = pd.DataFrame(models, columns=["model_code", "model_name"]).set_index("model_code")

    def vehicle(row):
        model = code(row, "model_code")
        require(model in catalog.index, "unknown model_code")
        year = number(row, "model_year")
        require(1000 <= year <= 9999, "invalid model_year")
        return dict(vin=code(row, "vin"), model_code=model,
                    model_year=year, **{k: field(row, k) for k in ("variant", "engine_type", "fuel_type")})

    def site(row, kind):
        key, *attrs = DIMENSIONS[kind].split()
        result = {key: code(row, key)}
        for k in attrs:
            result[k] = number(row, k, minimum=1) if k == "daily_capacity_units" else field(row, k)
        return result

    vehicles = select("vehicle_master.csv", ("vin",), vehicle)
    if vehicles:
        vehicles = (pd.DataFrame(vehicles)
                    .join(catalog, on="model_code", validate="many_to_one")
                    .to_dict("records"))
    return {
        "date": select("calendar.csv", ("full_date",), calendar),
        "vehicle": vehicles,
        "plant": select("plant_master.csv", ("plant_code",), lambda r: site(r, "plant")),
        "dealer": select("dealer_master.csv", ("dealer_code",), lambda r: site(r, "dealer")),
        "defect": [{"defect_code": k} for k in ("UNKNOWN", "NONE", "PAINT")],
    }


def business_key(kind, row):
    return tuple(row[k] for k in KEYS[kind])


def facts(batch, kind, select, refs, previous, tombstones, warnings):
    initial = batch == "DAY1"
    is_order = kind == "production"
    filename = "production_orders_cdc.csv" if is_order else "dealer_sales.csv"
    if not initial:
        filename = f"fact_{kind}_{batch.lower()}_incremental.csv"
    active = {business_key(kind, r): r for r in previous}

    def missing(record):
        return [k for k, dim in REFERENCES.items()
                if record.get(k) is not None and record[k] not in refs[dim]]

    def parse(row):
        record = (production if is_order else sale)(row, initial)
        if initial:
            require(not missing(record), "unknown reference " + ",".join(missing(record)))
            ts = (record.get("actual_completion") or record["actual_start"]) if is_order else (
                datetime.combine(record["invoice_date"], time.min))
            op = "INSERT"
        else:
            require(code(row, "batch_id") == batch, "wrong batch_id")
            ts = timestamp(row, "change_timestamp")
            op = code(row, "operation")
            require(op in ("INSERT", "UPDATE", "DELETE"), "invalid operation")
            key = business_key(kind, record)
            old = active.get(key)
            last = old["change_timestamp"] if old else tombstones.get(key)
            require(last is None or ts > last, "outdated or repeated change")
            if op == "INSERT":
                require(not old or old.get("status") == "IN PROGRESS", "already active")
            else:
                require(old and old.get("status") != "IN PROGRESS", "missing active Gold key")
        return dict(record, batch_id=batch, change_timestamp=ts, operation=op)

    changes = []
    for record in select(filename, KEYS[kind], parse, latest=not initial):
        key = business_key(kind, record)
        for attr in missing(record):
            warnings.append(dict(source=filename, key=key, field=attr, value=str(record[attr])))
        if record["operation"] == "DELETE":
            del active[key]
        else:
            state = {**active.get(key, {}), **record}
            finish = state.get("actual_completion")
            if finish and finish.date() != state["completion_date"]:
                state["actual_completion"] = None
            active[key] = state
        if record.get("status") != "IN PROGRESS":
            changes.append(record)
    return changes, list(active.values())
