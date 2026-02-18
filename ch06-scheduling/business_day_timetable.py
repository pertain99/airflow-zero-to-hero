"""Chapter 6: Custom Timetable for US Business Days.
Place in plugins/ directory.
"""
from airflow.plugins_manager import AirflowPlugin
from airflow.timetables.base import DagRunInfo, DataInterval, Timetable
from pendulum import DateTime
from typing import Optional

class USBusinessDayTimetable(Timetable):
    description = "US Business Days (Mon-Fri, excluding federal holidays)"

    US_HOLIDAYS_2026 = {
        "2026-01-01", "2026-01-19", "2026-02-16", "2026-05-25",
        "2026-07-03", "2026-09-07", "2026-11-11", "2026-11-26", "2026-12-25",
    }

    def _is_business_day(self, dt: DateTime) -> bool:
        if dt.day_of_week >= 5: return False
        if dt.format("YYYY-MM-DD") in self.US_HOLIDAYS_2026: return False
        return True

    def _next_business_day(self, dt: DateTime) -> DateTime:
        candidate = dt.add(days=1).start_of("day")
        while not self._is_business_day(candidate):
            candidate = candidate.add(days=1)
        return candidate

    def next_dagrun_info(self, *, last_automated_data_interval, restriction):
        if last_automated_data_interval is None:
            start = restriction.earliest
            if start is None: return None
            start = start.start_of("day")
            while not self._is_business_day(start):
                start = start.add(days=1)
        else:
            start = last_automated_data_interval.end
            if not self._is_business_day(start):
                start = self._next_business_day(start.subtract(days=1))
        end = self._next_business_day(start)
        if restriction.latest is not None and start > restriction.latest: return None
        return DagRunInfo(run_after=end, data_interval=DataInterval(start=start, end=end))

    def serialize(self): return {}
    @classmethod
    def deserialize(cls, data): return cls()

class BusinessDayTimetablePlugin(AirflowPlugin):
    name = "business_day_timetable"
    timetables = [USBusinessDayTimetable]
