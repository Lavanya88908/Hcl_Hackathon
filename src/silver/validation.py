"""Conversions shared by the snapshot and CDC readers."""
import re
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def field(row, name):
    value = row.get(name, "")
    require(value, f"missing {name}")
    return value


def code(row, name):
    value = field(row, name).upper()
    if name == "vin":
        require(re.fullmatch("[A-Z0-9]{17}", value), "invalid vin")
    if name == "currency":
        require(re.fullmatch("[A-Z]{3}", value), "invalid currency")
    return value


def number(row, name, *, minimum=0, money=False, hours=False):
    try:
        value = Decimal(field(row, name))
        require(value.is_finite() and minimum <= value < 10**16, f"invalid {name}")
        if money:
            require(value == value.quantize(Decimal("0.01")), f"invalid cents in {name}")
            return value.quantize(Decimal("0.01"))
        if hours:
            return float(value)
        require(value == int(value), f"invalid integer {name}")
        return int(value)
    except InvalidOperation:
        raise ValueError(f"invalid {name}") from None


def day(row, name):
    try:
        return date.fromisoformat(field(row, name))
    except ValueError:
        raise ValueError(f"invalid {name}") from None


def timestamp(row, name):
    value = field(row, name)
    require(re.match(r"^\d{4}-\d\d-\d\d[T ]\d\d:\d\d", value), f"invalid {name}")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except (ValueError, OverflowError):
        raise ValueError(f"invalid {name}") from None


def quality(row):
    measures = ("rework_hours", "defect_count", "first_pass_flag")
    defect = row.get("primary_defect_code", "").upper()
    available = any(row.get(k) for k in measures) or defect not in ("", "UNKNOWN")
    if row.get("inspection_available"):
        flag = number(row, "inspection_available")
        require(flag in (0, 1), "invalid inspection_available")
        available = bool(flag)
    values = {k: number(row, k, hours=k == "rework_hours") if row.get(k) else 0
              for k in measures}
    require(values["first_pass_flag"] in (0, 1), "invalid first_pass_flag")
    require(available or (not any(values.values()) and defect in ("", "UNKNOWN")),
            "inspection evidence contradicts availability")
    return dict(values, primary_defect_code=defect or "UNKNOWN",
                inspection_available=int(available))


def sale(row, initial):
    gross = number(row, "gross_sales_amount" if initial else "gross_amount", money=True)
    discount = number(row, "discount_amount", money=True)
    net = number(row, "net_sales_amount", money=True)
    require(discount <= gross and gross - discount == net, "invalid sales amounts")
    return dict(invoice_id=code(row, "invoice_id"),
                invoice_line_no=number(row, "invoice_line_no", minimum=1),
                vin=code(row, "vin"), dealer_code=code(row, "dealer_code"),
                invoice_date=day(row, "invoice_date"),
                units_sold=number(row, "quantity" if initial else "units_sold", minimum=1),
                gross_amount=gross, discount_amount=discount, net_sales_amount=net,
                currency=code(row, "currency"))


def production(row, initial):
    result = dict(production_order_id=code(row, "production_order_id"),
                  vin=code(row, "vin"), plant_code=code(row, "plant_code"),
                  **quality(row))
    if initial:
        status = code(row, "status")
        require(status in ("COMPLETED", "IN PROGRESS"), "invalid status")
        result.update(status=status, standard_hours=number(row, "standard_hours", hours=True))
        for name in ("planned_start", "planned_completion", "actual_start"):
            result[name] = timestamp(row, name)
        require(result["planned_start"] <= result["planned_completion"], "invalid plan")
        completed = status == "COMPLETED"
        finish = timestamp(row, "actual_completion") if completed else None
        require(not completed or finish >= result["actual_start"], "invalid completion")
        require(completed or not row.get("actual_completion"), "unexpected completion")
        result.update(actual_completion=finish, completion_date=finish.date() if finish else None)
    else:
        completed = True
        result.update(status="COMPLETED", completion_date=day(row, "completion_date"))
    units = number(row, "units_produced")
    require((units > 0) == completed, "units inconsistent with status")
    hours = number(row, "actual_hours", hours=True) if completed or row.get("actual_hours") else None
    return dict(result, units_produced=units, actual_hours=hours)
