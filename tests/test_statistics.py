"""Tests for merging API data into stored statistics.

These run polls and backfills against an in-memory recorder, so they check
the rows a user would end up with rather than individual calls.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, date, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

import pytest

from meridian_energy import coordinator as coordinator_module
from meridian_energy.api import ApiError, AuthError
from meridian_energy.const import DAILY_OVERLAP_DAYS, DOMAIN
from meridian_energy.coordinator import HomeAssistantError

from .test_coordinator import _make_coordinator

NZ = ZoneInfo("Pacific/Auckland")
NIGHT = f"{DOMAIN}:consumption_night"
NIGHT_COST = f"{DOMAIN}:cost_night"
OFFPEAK = f"{DOMAIN}:consumption_offpeak"
CONTROLLED = f"{DOMAIN}:consumption_controlled"
DAILY = f"{DOMAIN}:cost_daily_charge"

SCHEDULE = {
    "scheme_name": "TEST",
    "timeslots": [
        {"period": "night", "bucket": "N9", "start": "22:00", "end": "07:00",
         "weekdays": True, "weekends": True},
        {"period": "offpeak", "bucket": "OPK10", "start": "07:00", "end": "22:00",
         "weekdays": True, "weekends": True},
    ],
}


def nz(*args) -> datetime:
    return datetime(*args, tzinfo=NZ)


class FakeRecorder:
    """Keeps published rows by statistic and timestamp."""

    def __init__(self) -> None:
        self.rows: dict[str, dict[float, dict]] = {}
        self.writes = 0
        self.async_block_till_done = AsyncMock()

    async def async_add_executor_job(self, target, *args):
        return target(*args)

    def add(self, _hass, metadata, stats) -> None:
        self.writes += 1
        rows = self.rows.setdefault(metadata["statistic_id"], {})
        for row in stats:
            start = row["start"].timestamp()
            rows[start] = {**row, "start": start}

    def last(self, _hass, _count, stat_id, _convert, _types):
        rows = self.rows.get(stat_id)
        return {stat_id: [rows[max(rows)]]} if rows else {}

    def during(self, _hass, start, end, stat_ids, _period, _units, _types):
        end_ts = end.timestamp() if end else float("inf")
        found = {
            sid: [
                self.rows[sid][ts] for ts in sorted(self.rows[sid])
                if start.timestamp() <= ts < end_ts
            ]
            for sid in stat_ids if sid in self.rows
        }
        return {sid: rows for sid, rows in found.items() if rows}

    def metadata(self, _hass, *, statistic_source):
        assert statistic_source == DOMAIN
        return {sid: (1, {}) for sid in self.rows}

    def seed(self, stat_id, values, *, state=True) -> None:
        """Store ``(start, value)`` rows, optionally sum-only as v1 did."""
        total = 0.0
        rows = self.rows.setdefault(stat_id, {})
        for start, value in values:
            total += value
            ts = start.timestamp()
            rows[ts] = {
                "start": ts, "sum": total, "state": value if state else None,
            }

    def value(self, stat_id, start) -> float:
        return self.rows[stat_id][start.timestamp()]["state"]

    def total(self, stat_id) -> float:
        rows = self.rows[stat_id]
        return rows[max(rows)]["sum"]

    def assert_consistent(self) -> None:
        """Every row's sum must be the previous sum plus its own value."""
        for stat_id, rows in self.rows.items():
            if stat_id.endswith("consumption_daily_charge"):
                continue
            previous = None
            for ts in sorted(rows):
                row = rows[ts]
                if previous is not None and row["state"] is not None:
                    assert row["sum"] == pytest.approx(previous + row["state"]), (
                        stat_id, datetime.fromtimestamp(ts, NZ),
                    )
                previous = row["sum"]


def readings(start, end, kwh=1.0, *, rate=None):
    """Half-hourly nodes covering [start, end), optionally with labels."""
    nodes = []
    ts, end = start.astimezone(UTC), end.astimezone(UTC)
    while ts < end:
        node = {"startAt": ts.astimezone(NZ).isoformat(), "value": str(kwh)}
        if rate is not None:
            node["metaData"] = {"statistics": [
                {"label": f"CONSUMPTION_CHARGE_TOU_{rate}", "value": str(kwh),
                 "costInclTax": {"estimatedAmount": str(kwh * rate)}},
                {"label": "CONSUMPTION_CHARGE_ctrl", "value": "0.00",
                 "costInclTax": {"estimatedAmount": "0"}},
            ]}
        nodes.append(node)
        ts += timedelta(minutes=30)
    return nodes


def day_node(day, cents=414):
    return {
        "startAt": nz(day.year, day.month, day.day).isoformat(),
        "metaData": {"statistics": [
            {"label": "STANDING_CHARGE_x",
             "costInclTax": {"estimatedAmount": str(cents)}},
        ]},
    }


class Harness:
    """A coordinator wired to a fake API and recorder."""

    def __init__(self) -> None:
        self.db = FakeRecorder()
        self.half_hourly: list[dict] = []
        self.daily: list[dict] = []
        self.coord = _make_coordinator(
            rates={"night": 0.20, "offpeak": 0.25},
            rate_to_period={20.0: "night", 25.0: "offpeak"},
            detected_periods=["night", "offpeak"],
            schedule=SCHEDULE,
        )
        self.coord.hass = MagicMock()
        self.coord._async_refresh_rates = AsyncMock()
        self.coord._api.async_get_measurements = self._measurements
        self.coord._api.async_get_daily_cost_measurements = self._daily

    @staticmethod
    def _between(nodes, start, end):
        return [
            n for n in nodes
            if start <= datetime.fromisoformat(n["startAt"]) < end
        ]

    async def _measurements(self, start, end, frequency, direction):
        if direction == "GENERATION":
            return []
        return self._between(self.half_hourly, start, end)

    async def _daily(self, start, end):
        return self._between(self.daily, start, end)

    def run(self, now, call):
        class FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return now.astimezone(tz)

        with patch.multiple(
            coordinator_module,
            datetime=FrozenDatetime,
            get_instance=lambda _hass: self.db,
            get_last_statistics=self.db.last,
            get_metadata=self.db.metadata,
            statistics_during_period=self.db.during,
            async_add_external_statistics=self.db.add,
        ):
            return asyncio.run(call())

    def poll(self, now):
        return self.run(now, self.coord._async_fetch_and_publish_stats)

    def backfill(self, now, start):
        return self.run(now, lambda: self.coord.async_backfill(start))


@pytest.fixture
def harness():
    return Harness()


class TestDaylightSaving:
    @pytest.mark.parametrize(
        ("first", "change", "hours"),
        [
            (nz(2026, 9, 24), date(2026, 9, 27), 23),
            (nz(2027, 4, 1), date(2027, 4, 4), 25),
        ],
        ids=["spring", "autumn"],
    )
    def test_polling_through_clock_change(self, harness, first, change, hours):
        everything = readings(first, first + timedelta(days=8))
        for day in range(1, 8):
            now = first + timedelta(days=day, hours=12)
            harness.half_hourly = Harness._between(everything, first, now)
            harness.poll(now)
            total = harness.db.total(NIGHT) + harness.db.total(OFFPEAK)
            assert total == pytest.approx(len(harness.half_hourly))

        stored = {
            ts for sid in (NIGHT, OFFPEAK) for ts in harness.db.rows[sid]
            if datetime.fromtimestamp(ts, NZ).date() == change
        }
        assert len(stored) == hours
        harness.db.assert_consistent()

    def test_backfill_across_clock_change(self, harness):
        start, now = nz(2026, 9, 20), nz(2026, 10, 1)
        harness.half_hourly = readings(start, now)
        harness.backfill(now, start.date())
        total = harness.db.total(NIGHT) + harness.db.total(OFFPEAK)
        assert total == pytest.approx(len(harness.half_hourly))

    def test_backfill_repairs_hours_lost_to_clock_change(self, harness):
        """The gap left on 27 September 2026 can be filled in."""
        start, now = nz(2026, 9, 25), nz(2026, 10, 1)
        complete = readings(start, now)
        harness.half_hourly = [
            n for n in complete
            if not nz(2026, 9, 27, 3)
            <= datetime.fromisoformat(n["startAt"]) < nz(2026, 9, 28)
        ]
        harness.backfill(now, start.date())
        assert nz(2026, 9, 27, 12).timestamp() not in harness.db.rows[OFFPEAK]

        harness.half_hourly = complete
        harness.backfill(now, date(2026, 9, 27))
        assert harness.db.value(OFFPEAK, nz(2026, 9, 27, 12)) == 2.0
        total = harness.db.total(NIGHT) + harness.db.total(OFFPEAK)
        assert total == pytest.approx(len(complete))
        harness.db.assert_consistent()


class TestMissingReadings:
    def test_readings_after_a_gap_are_published(self, harness):
        start, now = nz(2026, 6, 1), nz(2026, 6, 3)
        harness.half_hourly = (
            readings(start, nz(2026, 6, 1, 10))
            + readings(nz(2026, 6, 1, 15), now)
        )
        harness.poll(now)
        assert harness.db.value(OFFPEAK, nz(2026, 6, 1, 16)) == 2.0
        assert nz(2026, 6, 1, 12).timestamp() not in harness.db.rows[OFFPEAK]

    def test_gap_is_filled_when_readings_arrive_late(self, harness):
        start, now = nz(2026, 6, 1), nz(2026, 6, 3)
        complete = readings(start, now)
        harness.half_hourly = complete[:20] + complete[30:]
        harness.poll(now)
        harness.half_hourly = complete
        harness.poll(now)
        total = harness.db.total(NIGHT) + harness.db.total(OFFPEAK)
        assert total == pytest.approx(len(complete))
        harness.db.assert_consistent()

    def test_stored_hours_missing_from_api_are_kept(self, harness):
        start, now = nz(2026, 6, 1), nz(2026, 6, 3)
        complete = readings(start, now)
        harness.half_hourly = complete
        harness.poll(now)
        before = {k: dict(v) for k, v in harness.db.rows.items()}
        harness.half_hourly = complete[:20] + complete[30:]
        harness.poll(now)
        assert harness.db.rows == before

    def test_revised_reading_updates_later_sums(self, harness):
        start, now = nz(2026, 6, 1), nz(2026, 6, 2)
        harness.half_hourly = readings(start, now)
        harness.poll(now)
        harness.half_hourly[4]["value"] = "6.0"
        # The rest of the day is no longer returned.
        harness.half_hourly = harness.half_hourly[:6]
        harness.poll(now)
        total = harness.db.total(NIGHT) + harness.db.total(OFFPEAK)
        assert total == pytest.approx(48 + 5)
        harness.db.assert_consistent()

    def test_half_an_hour_does_not_replace_a_full_hour(self, harness):
        start, now = nz(2026, 6, 1), nz(2026, 6, 2)
        harness.half_hourly = readings(start, now)
        harness.poll(now)
        del harness.half_hourly[21]
        harness.poll(now)
        assert harness.db.value(OFFPEAK, nz(2026, 6, 1, 10)) == 2.0

    def test_half_an_hour_is_completed_later(self, harness):
        start = nz(2026, 6, 1)
        harness.half_hourly = readings(start, nz(2026, 6, 1, 10, 30))
        harness.poll(nz(2026, 6, 1, 11))
        assert harness.db.value(OFFPEAK, nz(2026, 6, 1, 10)) == 1.0
        harness.half_hourly = readings(start, nz(2026, 6, 1, 11))
        harness.poll(nz(2026, 6, 1, 12))
        assert harness.db.value(OFFPEAK, nz(2026, 6, 1, 10)) == 2.0

    def test_repeated_polls_do_not_inflate_totals(self, harness):
        """Holds even for a period missing from the current rates."""
        harness.coord._detected_periods = []
        harness.coord._rates = {}
        now = nz(2026, 6, 5, 12)
        harness.half_hourly = readings(nz(2026, 6, 1), now)
        for _ in range(3):
            harness.poll(now)
            total = harness.db.total(NIGHT) + harness.db.total(OFFPEAK)
            assert total == pytest.approx(len(harness.half_hourly))


class TestPriceChanges:
    def test_usage_at_old_prices_is_kept(self, harness):
        """Old prices match no current rate, but the usage still counts."""
        change, now = nz(2026, 6, 4), nz(2026, 6, 5)
        old = readings(nz(2026, 6, 1), change, rate=30.0)
        harness.half_hourly = old
        harness.poll(change)
        harness.half_hourly = old + readings(change, now, rate=20.0)
        harness.poll(now)

        total = harness.db.total(NIGHT) + harness.db.total(OFFPEAK)
        assert total == pytest.approx(len(harness.half_hourly))
        # Costs come from the price billed at the time.
        assert harness.db.value(NIGHT_COST, nz(2026, 6, 3, 1)) == pytest.approx(0.60)
        assert harness.db.value(NIGHT_COST, nz(2026, 6, 4, 1)) == pytest.approx(0.40)
        harness.db.assert_consistent()

    def test_old_price_matching_another_period(self, harness):
        """An old night price equal to today's off-peak price is still night."""
        now = nz(2026, 6, 2)
        harness.half_hourly = readings(
            nz(2026, 6, 1), nz(2026, 6, 1, 6), rate=25.0,
        )
        harness.poll(now)
        assert harness.db.total(NIGHT) == 12.0
        assert OFFPEAK not in harness.db.rows

    def test_unmatched_usage_without_a_schedule_is_kept(self, harness):
        harness.coord._schedule = {}
        now = nz(2026, 6, 2)
        harness.half_hourly = readings(nz(2026, 6, 1), now, rate=99.0)
        harness.poll(now)
        assert harness.db.total(OFFPEAK) == 48.0

    def test_reclassified_hours_are_not_counted_twice(self, harness):
        now = nz(2026, 6, 2)
        harness.db.seed(OFFPEAK, [(nz(2026, 6, 1, h), 2.0) for h in range(3)])
        harness.half_hourly = readings(nz(2026, 6, 1), nz(2026, 6, 1, 3))
        harness.backfill(now, date(2026, 6, 1))
        assert harness.db.total(NIGHT) == 6.0
        assert harness.db.total(OFFPEAK) == 0.0


class TestBackfill:
    NOW = nz(2026, 6, 4)

    def _populate(self, harness):
        harness.half_hourly = readings(nz(2026, 6, 1), self.NOW)
        harness.daily = [day_node(date(2026, 6, d)) for d in (1, 2, 3)]
        harness.poll(self.NOW)
        return {k: dict(v) for k, v in harness.db.rows.items()}

    @pytest.mark.parametrize(
        "error", [ApiError("503"), AuthError("expired"), TimeoutError()],
    )
    @pytest.mark.parametrize(
        "method",
        ["async_get_measurements", "async_get_daily_cost_measurements"],
    )
    def test_failed_fetch_changes_nothing(self, harness, method, error):
        before = self._populate(harness)
        writes = harness.db.writes
        setattr(harness.coord._api, method, AsyncMock(side_effect=error))
        with pytest.raises(HomeAssistantError):
            harness.backfill(self.NOW, date(2026, 6, 1))
        assert harness.db.rows == before
        assert harness.db.writes == writes

    def test_no_data_changes_nothing(self, harness):
        before = self._populate(harness)
        harness.half_hourly, harness.daily = [], []
        with pytest.raises(HomeAssistantError):
            harness.backfill(self.NOW, date(2026, 6, 1))
        assert harness.db.rows == before

    def test_only_returned_hours_are_replaced(self, harness):
        self._populate(harness)
        harness.half_hourly = readings(
            nz(2026, 6, 2, 10), nz(2026, 6, 2, 12), kwh=3.0,
        )
        harness.backfill(self.NOW, date(2026, 6, 1))
        assert harness.db.value(OFFPEAK, nz(2026, 6, 2, 10)) == 6.0
        assert harness.db.value(OFFPEAK, nz(2026, 6, 2, 13)) == 2.0
        total = harness.db.total(NIGHT) + harness.db.total(OFFPEAK)
        assert total == pytest.approx(144 + 8)
        harness.db.assert_consistent()

    def test_continues_from_a_distant_baseline(self, harness):
        """A period unused for months must not restart from zero."""
        harness.db.seed(CONTROLLED, [(nz(2025, 6, 1), 500.0)])
        node = readings(nz(2026, 6, 1), nz(2026, 6, 1, 0, 30), rate=20.0)[0]
        node["metaData"]["statistics"][1]["value"] = "4.0"
        harness.half_hourly = [node]
        harness.backfill(self.NOW, date(2026, 6, 1))
        assert harness.db.total(CONTROLLED) == 504.0

    def test_v1_rows_without_state_keep_their_usage(self, harness):
        harness.db.seed(
            OFFPEAK, [(nz(2026, 6, 1, h), 1.5) for h in range(8, 14)],
            state=False,
        )
        harness.half_hourly = readings(nz(2026, 6, 1, 8), nz(2026, 6, 1, 9))
        harness.backfill(self.NOW, date(2026, 6, 1))
        assert harness.db.total(OFFPEAK) == pytest.approx(2.0 + 5 * 1.5)

    def test_waits_for_rows_queued_by_an_earlier_poll(self, harness):
        self._populate(harness)
        harness.db.async_block_till_done.assert_not_awaited()
        harness.backfill(self.NOW, date(2026, 6, 1))
        harness.db.async_block_till_done.assert_awaited_once()


class TestLateDailyCharges:
    def test_late_day_is_added(self, harness):
        days = [date(2026, 9, d) for d in range(15, 21)]
        late = date(2026, 9, 18)
        harness.daily = [day_node(d) for d in days if d != late]
        harness.poll(nz(2026, 9, 21))
        assert harness.db.total(DAILY) == pytest.approx(5 * 4.14)

        harness.daily = [day_node(d) for d in days]
        harness.poll(nz(2026, 9, 22))
        assert harness.db.value(DAILY, nz(2026, 9, 18)) == pytest.approx(4.14)
        assert harness.db.total(DAILY) == pytest.approx(6 * 4.14)
        harness.db.assert_consistent()

    def test_poll_does_not_rewrite_stored_days(self, harness):
        day = date(2026, 6, 1)
        harness.daily = [day_node(day)]
        harness.poll(nz(2026, 6, 2))
        writes = harness.db.writes
        harness.daily = [day_node(day, cents=300)]
        harness.poll(nz(2026, 6, 2))
        assert harness.db.writes == writes

    def test_older_late_day_needs_a_backfill(self, harness):
        newest = date(2026, 6, 30)
        late = newest - timedelta(days=DAILY_OVERLAP_DAYS + 5)
        harness.daily = [day_node(newest)]
        harness.poll(nz(2026, 7, 1))
        harness.daily.insert(0, day_node(late))
        harness.poll(nz(2026, 7, 1))
        assert harness.db.total(DAILY) == pytest.approx(4.14)
        harness.backfill(nz(2026, 7, 1), late)
        assert harness.db.total(DAILY) == pytest.approx(8.28)

    def test_backfill_keeps_stored_charge_when_api_has_none(self, harness):
        day = nz(2026, 6, 1)
        harness.db.seed(DAILY, [(day, 3.74)])
        harness.daily = [{"startAt": day.isoformat()}]
        harness.backfill(nz(2026, 6, 3), day.date())
        assert harness.db.value(DAILY, day) == 3.74
