# Budget Duck 🦆

## Splitwise → CSV → Excel

The current import runs on Windows with Python 3.11+ and desktop Excel. Install
its dependencies and copy the sample configuration:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-budget.txt
Copy-Item budget.example.toml budget.toml
```

In `budget.toml`, set the actual group IDs, planner paths, currency and
the first date managed by the import. List **all** groups with expenses in
that period. Shared groups must be accessible to both accounts if both
single-person modes are used. Prefer testing with copies of the planners.
Credentials are stored in Windows Credential Manager. For each profile use services Splitwise_<PROFILE>_Consumer_Key, Splitwise_<PROFILE>_Consumer_Secret and Splitwise_<PROFILE>_API_Key, with usernames Consumer_Key, Consumer_Secret and API_Key respectively.

```powershell
.\run_budget.bat --month 11.2026
.\run_budget.bat --month 11.2026 --person lucja
.\run_budget.bat --person both
.\run_budget.bat --person jakub
.\run_budget.bat --person lucja
.\.venv\Scripts\python.exe -m unittest tests.test_budget_pipeline
```

With `--month MM.RRRR`, the import tries both Splitwise profiles and selects
groups that include the month in their names. Set each person's `user_id` and
planner path in the configuration. This mode discovers group IDs automatically.
If a profile fails, the error is logged and imports continue with groups
visible to the other profile. Shared groups can supply both planners, while
groups inaccessible from either working profile are missing from the result.
Only expenses dated in the requested month are replaced in each planner.

Each run saves one current CSV per selected person and updates their existing
`Tracking` table on `Budget Tracking`. The table's Expenses entries from
the configured start date onward are regenerated from Splitwise. Older entries
and other types, such as income, are carried forward. The planner uses one
currency. The import stops if any expense for the selected period uses a
different currency. Close the planners in Excel before running the import.

To schedule later, point Windows Task Scheduler at `run_budget.bat` with
`--person both` and use the Windows account that has the Splitwise credentials
and desktop Excel. Configure the task to run only when that user is logged on,
and set it to skip starting a second instance while one is running. The script
writes to `etl.log` and returns a nonzero exit code on failure.
