import csv
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

from scripts.budget_pipeline import fetch_group, refresh
from scripts.budget_planner import existing_rows_to_keep


def expense(expense_id, group_id, cost="30", *, payment=False, deleted=False):
    item = Mock()
    item.getId.return_value = expense_id
    item.getGroupId.return_value = group_id
    item.getCost.return_value = cost
    item.getDate.return_value = "2026-02-02T12:00:00Z"
    item.getDescription.return_value = "#Żywność# Zakupy"
    item.getCategory.return_value = None
    item.getCurrencyCode.return_value = "PLN"
    item.getPayment.return_value = payment
    item.getDeletedAt.return_value = deleted
    item.getUsers.return_value = []
    return item


class BudgetPipelineTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.config = self.root / "budget.toml"
        self.config.write_text("""
start_date = 2026-01-01
currency = "PLN"
output_dir = "current"
shared_group_ids = [10]
[jakub]
profile = "Jakub"
user_id = 1
group_ids = [20]
planner = "jakub.xlsx"
[lucja]
profile = "Lucja"
user_id = 2
group_ids = [30]
planner = "lucja.xlsx"
""", encoding="utf-8")
        for name in ("jakub", "lucja"):
            (self.root / f"{name}.xlsx").write_bytes(b"fixture")

        shared = expense(100, 10)
        for user_id, share in ((1, "10.25"), (2, "19.75")):
            participant = Mock()
            participant.getId.return_value = user_id
            participant.getOwedShare.return_value = share
            shared.getUsers.return_value.append(participant)
        self.groups = {10: [shared], 20: [expense(200, 20)], 30: [expense(300, 30)]}
        self.clients = {}
        self.accesses = []
        for profile, user_id in (("Jakub", 1), ("Lucja", 2)):
            client = Mock()
            client.getCurrentUser.return_value.getId.return_value = user_id
            client.getExpenses.side_effect = self.get_page
            self.clients[profile] = client
        self.planner_writer = Mock(side_effect=self.write_planner)

    def get_page(self, group_id, limit, offset):
        self.accesses.append((group_id, offset))
        return self.groups[group_id][offset:offset + limit]

    @staticmethod
    def write_planner(path, records, start_date, end_date=None):
        path.write_text(",".join(str(record.transaction_id) for record in records))

    def run_pipeline(self, person):
        refresh(
            self.config, person, client_factory=self.clients.__getitem__,
            planner_writer=self.planner_writer,
        )

    def read_csv(self, person):
        with (self.root / "current" / f"budget_{person}.csv").open(encoding="utf-8-sig") as file:
            return {row["transaction_id"]: row for row in csv.DictReader(file)}

    @patch("scripts.budget_pipeline.PAGE_SIZE", 1)
    def test_two_people_share_download_and_receive_their_own_expenses(self):
        self.groups[10].append(expense(101, 10, payment=True))
        self.run_pipeline("both")
        jakub, lucja = self.read_csv("jakub"), self.read_csv("lucja")
        self.assertEqual(set(jakub), {"100", "200"})
        self.assertEqual(set(lucja), {"100", "300"})
        self.assertEqual(jakub["100"]["amount"], "10.25")
        self.assertEqual(lucja["100"]["amount"], "19.75")
        self.assertEqual(jakub["100"]["category"], "Żywność")
        self.assertEqual(jakub["100"]["description"], "Zakupy")
        self.assertEqual(jakub["100"]["date"], "2026-02-02")
        self.assertEqual([offset for group, offset in self.accesses if group == 10], [0, 1, 2])

    def test_rerun_edit_and_delete_affect_only_selected_person(self):
        self.run_pipeline("both")
        first = self.read_csv("lucja")
        first_workbook = (self.root / "lucja.xlsx").read_bytes()
        self.run_pipeline("lucja")
        self.assertEqual(self.read_csv("lucja"), first)
        self.assertEqual((self.root / "lucja.xlsx").read_bytes(), first_workbook)
        self.groups[20] = [expense(200, 20, "45"), expense(201, 20, deleted=True)]
        self.run_pipeline("jakub")
        self.assertEqual(self.read_csv("jakub")["200"]["amount"], "45")
        self.assertNotIn("201", self.read_csv("jakub"))
        self.groups[20].clear()
        self.run_pipeline("jakub")
        self.assertEqual(set(self.read_csv("jakub")), {"100"})
        self.assertEqual(self.read_csv("lucja"), first)
        self.assertEqual((self.root / "lucja.xlsx").read_bytes(), first_workbook)

    def test_fetch_failure_keeps_previous_outputs(self):
        self.run_pipeline("both")
        before = self.read_csv("jakub")
        self.groups[20].clear()
        self.clients["Lucja"].getExpenses.side_effect = RuntimeError("offline")
        with self.assertRaisesRegex(RuntimeError, "offline"):
            self.run_pipeline("both")
        self.assertEqual(self.read_csv("jakub"), before)

    def test_planner_failure_keeps_previous_outputs(self):
        self.run_pipeline("both")
        before = self.read_csv("jakub")
        self.groups[20].clear()
        self.planner_writer.side_effect = [None, RuntimeError("planner error")]
        with self.assertRaisesRegex(RuntimeError, "planner error"):
            self.run_pipeline("both")
        self.assertEqual(self.read_csv("jakub"), before)

    def test_repeated_api_page_fails(self):
        client = Mock()
        client.getExpenses.return_value = [expense(100, 10)]
        with self.assertRaisesRegex(RuntimeError, "overlapping pages"):
            fetch_group(client, 10)

    def test_planner_preserves_older_expenses_and_other_types(self):
        epoch = date(1899, 12, 30)
        cutoff = date(2026, 1, 1)
        serial = (cutoff - epoch).days
        old = (serial - 1, "Expenses", "Food", 10, None)
        income = (serial, "Income", "Salary", 20, None)
        managed = ("2026-01-01", "Expenses", "Food", 30, None)
        blank = (None,) * 5
        self.assertEqual(existing_rows_to_keep([old, income, managed, blank], cutoff, epoch), [old, income])

    def test_month_uses_shared_group_from_working_profile_for_both_people(self):
        group = Mock()
        group.getName.return_value = "Mieszkanko - 02.2026"
        group.getId.return_value = 10
        group.getMembers.return_value = self.groups[10][0].getUsers()
        unrelated = Mock()
        unrelated.getName.return_value = "Mieszkanko - 02.2025"
        self.clients["Lucja"].getGroups.return_value = [unrelated, group]
        self.clients["Lucja"].getGroup.return_value = group
        self.clients["Jakub"].getGroups.side_effect = RuntimeError("access denied")
        with self.assertLogs(level="ERROR") as logs:
            refresh(self.config, "both", month="02.2026",
                    client_factory=self.clients.__getitem__, planner_writer=self.planner_writer)
        self.assertIn("access denied", "\n".join(logs.output))
        self.assertEqual(self.read_csv("jakub")["100"]["amount"], "10.25")
        self.assertEqual(self.read_csv("lucja")["100"]["amount"], "19.75")
        self.assertEqual([group_id for group_id, offset in self.accesses if offset == 0], [10])
        self.assertEqual(self.planner_writer.call_args.args[-1], date(2026, 3, 1))
