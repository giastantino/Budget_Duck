"""Full snapshots of selected Splitwise groups, projected into personal budgets."""

import csv
import logging
import re
import shutil
import tomllib
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from scripts.budget_planner import update_planner

PEOPLE = ("jakub", "lucja")
PAGE_SIZE = 100
CATEGORY_TAG = re.compile(r"#([^#]+)#")


@dataclass(frozen=True)
class Expense:
    transaction_id: int
    date: date
    category: str
    amount: Decimal
    description: str
    currency: str


def load_client(profile):
    from scripts.utils.splitwise_client import get_splitwise_client

    return get_splitwise_client(profile)


def fetch_group(client, group_id):
    expenses = {}
    offset = 0
    while True:
        page = client.getExpenses(group_id=group_id, limit=PAGE_SIZE, offset=offset)
        if not page:
            return expenses
        fresh = {expense.getId(): expense for expense in page}
        if expenses.keys() & fresh.keys() or len(fresh) != len(page):
            raise RuntimeError(f"Splitwise returned overlapping pages for group {group_id}")
        if any(expense.getGroupId() != group_id for expense in page):
            raise RuntimeError(f"Splitwise returned an unexpected group for {group_id}")
        expenses.update(fresh)
        offset += len(page)


def normalize(expenses, shared_ids, user_id, start_date, end_date=None):
    records = []
    for expense in expenses.values():
        description = (expense.getDescription() or "").strip()
        if expense.getDeletedAt() or expense.getPayment() or description in {"Total balance", "Payment"}:
            continue
        expense_date = date.fromisoformat(expense.getDate()[:10])
        if expense_date < start_date or (end_date and expense_date >= end_date):
            continue
        if expense.getGroupId() in shared_ids:
            amount = sum(
                (Decimal(user.getOwedShare()) for user in expense.getUsers() if user.getId() == user_id),
                Decimal(0),
            )
            if not amount:
                continue
        else:
            amount = Decimal(expense.getCost())
        if not amount.is_finite():
            raise ValueError(f"Invalid amount for expense {expense.getId()}")
        category = expense.getCategory()
        category_name = category.getName() if category else ""
        tag = CATEGORY_TAG.search(description)
        if tag:
            category_name = tag[1].strip() or category_name
            description = CATEGORY_TAG.sub("", description).strip()
        records.append(Expense(
            expense.getId(), expense_date, (category_name or "").capitalize(),
            amount, description, expense.getCurrencyCode(),
        ))
    return sorted(records, key=lambda record: (record.date, record.transaction_id), reverse=True)


def write_csv(path, records):
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("transaction_id", "date", "type", "category", "amount", "description", "currency"))
        for record in records:
            writer.writerow((
                record.transaction_id, record.date, "Expenses", record.category,
                record.amount, record.description, record.currency,
            ))


def refresh(config_path, person, *, month=None, client_factory=load_client, planner_writer=update_planner):
    path = config_path.resolve()
    with path.open("rb") as stream:
        config = tomllib.load(stream)
    selected = PEOPLE if person == "both" else (person,)
    if month is not None:
        refresh_month(path, config, selected, month, client_factory, planner_writer)
        return
    profiles = {name: config[name] for name in selected}
    shared_ids = set(config["shared_group_ids"])
    start_date = config["start_date"]
    currency = config["currency"]
    output_dir = (path.parent / config["output_dir"]).resolve()
    destinations = {}
    for name, profile in profiles.items():
        planner = (path.parent / profile["planner"]).resolve()
        if not planner.is_file() or planner.suffix.lower() != ".xlsx":
            raise ValueError(f"Expected an existing .xlsx planner for {name}: {planner}")
        personal_ids = set(profile["group_ids"])
        if not (shared_ids or personal_ids) or shared_ids & personal_ids:
            raise ValueError(f"Configure distinct shared and personal groups for {name}")
        if any(type(group_id) is not int or group_id <= 0 for group_id in shared_ids | personal_ids):
            raise ValueError(f"Invalid group ID for {name}")
        destinations[name] = planner
    if len(set(destinations.values())) != len(destinations):
        raise ValueError("Each person needs a separate planner")

    snapshots = {}
    shared = None
    for name, profile in profiles.items():
        client = client_factory(profile["profile"])
        if shared is None:
            shared = {}
            for group_id in sorted(shared_ids):
                shared.update(fetch_group(client, group_id))
        expenses = shared.copy()
        for group_id in sorted(set(profile["group_ids"])):
            expenses.update(fetch_group(client, group_id))
        user_id = client.getCurrentUser().getId()
        if not user_id:
            raise RuntimeError(f"Could not identify the Splitwise user for {name}")
        records = normalize(expenses, shared_ids, user_id, start_date)
        if any(record.currency != currency for record in records):
            raise ValueError(f"Unexpected currency for {name}. The planner uses {currency}.")
        snapshots[name] = records

    publish(output_dir, destinations, snapshots, start_date, planner_writer)


def publish(output_dir, destinations, snapshots, start_date, planner_writer, end_date=None):
    output_dir.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        staged = []
        for name, records in snapshots.items():
            planner = destinations[name]
            csv_path = output_dir / f"budget_{name}.csv"
            csv_stage = Path(stack.enter_context(TemporaryDirectory(dir=output_dir))) / csv_path.name
            planner_stage = Path(stack.enter_context(TemporaryDirectory(dir=planner.parent))) / planner.name
            shutil.copyfile(planner, planner_stage)
            write_csv(csv_stage, records)
            if end_date is None:
                planner_writer(planner_stage, records, start_date)
            else:
                planner_writer(planner_stage, records, start_date, end_date)
            staged.extend(((planner_stage, planner), (csv_stage, csv_path)))

        for source, destination in staged:
            source.replace(destination)
        for name, records in snapshots.items():
            logging.info("%s: saved %d expenses", name, len(records))


def refresh_month(path, config, selected, month, client_factory, planner_writer):
    if not re.fullmatch(r"(0[1-9]|1[0-2])\.\d{4}", month):
        raise ValueError("Expected a month in MM.RRRR format")
    start = datetime.strptime(month, "%m.%Y").date()
    end = date(start.year + 1, 1, 1) if start.month == 12 else start.replace(month=start.month + 1)
    name_pattern = re.compile(rf"(?<!\d){re.escape(month)}(?!\d)")
    output_dir = (path.parent / config["output_dir"]).resolve()
    user_ids = {name: config[name]["user_id"] for name in PEOPLE}
    if len(set(user_ids.values())) != len(PEOPLE):
        raise ValueError("Each person needs a distinct Splitwise user_id")
    planners = {name: (path.parent / config[name]["planner"]).resolve() for name in selected}
    if len(set(planners.values())) != len(planners):
        raise ValueError("Each person needs a separate planner")

    sources = {}
    for name in ("lucja", "jakub"):
        try:
            client = client_factory(config[name]["profile"])
            groups = client.getGroups()
        except Exception as error:
            logging.error("%s: could not list Splitwise groups: %s", name, error)
            continue
        for group in groups:
            if name_pattern.search(group.getName() or ""):
                sources.setdefault(group.getId(), []).append((name, client))

    expenses_by_person = {name: {} for name in selected}
    matched = set()
    failed = set()
    for group_id, candidates in sources.items():
        members = None
        for name, client in candidates:
            try:
                members = {member.getId() for member in client.getGroup(group_id).getMembers()}
                group_expenses = fetch_group(client, group_id)
            except Exception as error:
                logging.error("%s: could not fetch group %s: %s", name, group_id, error)
                continue
            for person in selected:
                if user_ids[person] in members:
                    matched.add(person)
                    expenses_by_person[person].update(group_expenses)
            break
        else:
            failed.update(
                person for person in selected
                if members is None or user_ids[person] in members
            )

    for name, expenses in expenses_by_person.items():
        if name in failed or name not in matched:
            logging.warning("%s: no complete snapshot for %s; planner skipped", name, month)
            continue
        try:
            # Use each member's share, including expenses where one person owes the full amount.
            groups = {item.getGroupId() for item in expenses.values()}
            records = normalize(expenses, groups, user_ids[name], start, end)
            if any(record.currency != config["currency"] for record in records):
                raise ValueError(f"Unexpected currency. The planner uses {config['currency']}.")
            planner = planners[name]
            if not planner.is_file() or planner.suffix.lower() != ".xlsx":
                raise ValueError(f"Expected an existing .xlsx planner: {planner}")
            publish(output_dir, {name: planner}, {name: records}, start, planner_writer, end)
        except Exception as error:
            logging.error("%s: could not update planner: %s", name, error)
