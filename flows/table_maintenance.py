"""Run the maintenance of the Iceberg tables as a Metaflow flow (ADR-020).

    python flows/table_maintenance.py run --events-root /path/to/root --pushgateway HOST:PORT

The step calls featureforge.streaming.table_maintenance, so the flow holds no logic of its own.
It compacts and measures the event table and every table of --history-tables, one after the other.
It never expires snapshots and never deletes orphans.
"""

import contextlib
import io
import json

from metaflow import FlowSpec, Parameter, step

from featureforge.streaming.table_maintenance import main as maintain_table


class TableMaintenanceFlow(FlowSpec):
    events_root = Parameter("events-root", required=True, help="Directory of the catalog.")
    events_catalog_url = Parameter("events-catalog-url", default="", help="SQL catalog URL.")
    history_tables = Parameter(
        "history-tables", default="", help="History tables to maintain, separated by commas."
    )
    pushgateway = Parameter("pushgateway", default="", help="Pushgateway at HOST:PORT.")
    now = Parameter("now", default="", help="Moment that defines today, with a time zone.")

    @step
    def start(self):
        self.tables = [""] + [name for name in self.history_tables.split(",") if name]
        self.next(self.maintain)

    @step
    def maintain(self):
        self.reports = {}
        failed = []
        for table in self.tables:
            arguments = ["--events-root", self.events_root, "--measure"]
            if self.events_catalog_url:
                arguments += ["--events-catalog-url", self.events_catalog_url]
            if self.pushgateway:
                arguments += ["--pushgateway", self.pushgateway]
            if self.now:
                arguments += ["--now", self.now]
            if table:
                arguments += ["--history-table", table]
            buffer = io.StringIO()
            try:
                with contextlib.redirect_stdout(buffer):
                    maintain_table(arguments)
                report = json.loads(buffer.getvalue().strip().splitlines()[-1])
            except Exception as error:
                failed.append(f"{table or 'event table'}: {type(error).__name__}: {error}")
                continue
            self.reports[report["table"]] = report
            if self.pushgateway and report.get("pushgateway") is False:
                print(f"WARNING: the push of {report['table']} to {self.pushgateway} failed.")
        if failed:
            raise RuntimeError("Maintenance failed for " + "; ".join(failed))
        self.next(self.end)

    @step
    def end(self):
        for table, report in self.reports.items():
            print(table, json.dumps(report.get("measurement", {})))


if __name__ == "__main__":
    TableMaintenanceFlow()
