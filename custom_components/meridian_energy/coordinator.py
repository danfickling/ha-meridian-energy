"""DataUpdateCoordinator for Meridian Energy / Powershop integration (v2).

Fetches rates, TOU schedules, consumption measurements, daily costs,
and ledger balances via the Kraken GraphQL API.  Publishes external
statistics to the HA recorder for the energy dashboard.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from functools import partial

import aiohttp
from zoneinfo import ZoneInfo

from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.models import (
    StatisticData,
    StatisticMetaData,
    StatisticMeanType,
)
from homeassistant.components.recorder.statistics import (
    async_add_external_statistics,
    get_last_statistics,
    get_metadata,
    statistics_during_period,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import UnitOfEnergy
from homeassistant.core import HomeAssistant
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.update_coordinator import (
    DataUpdateCoordinator,
    UpdateFailed,
)
from homeassistant.exceptions import ConfigEntryAuthFailed, HomeAssistantError

from .api import MeridianEnergyApi, AuthError, ApiError
from .rates import parse_rates, classify_bucket, period_display_name
from .schedule import parse_tou_scheme, classify_period, get_boundary_times, match_period
from .const import (
    DOMAIN,
    USAGE_UPDATE_INTERVAL,
    RATES_UPDATE_INTERVAL,
    BRAND_CONFIG,
    DEFAULT_BRAND,
    DAILY_OVERLAP_DAYS,
    DEFAULT_LOOKBACK_DAYS,
    OVERLAP_DAYS,
    PERIOD_CONTROLLED,
    PERIOD_OFFPEAK,
)

_LOGGER = logging.getLogger(__name__)

NZ_TZ = ZoneInfo("Pacific/Auckland")

# Data freshness threshold — if the most recent API measurement is older
# than this, raise a repair issue so the user knows data is stale.
STALE_DATA_THRESHOLD = timedelta(days=4)
SEED_LOOKBACK_DAYS = 45
RECORDER_TIMEOUT = 60
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

DAILY_COST_STAT_ID = f"{DOMAIN}:cost_daily_charge"
DAILY_ENERGY_STAT_ID = f"{DOMAIN}:consumption_daily_charge"


def _energy_stat_id(period: str) -> str:
    return f"{DOMAIN}:consumption_{period}"


def _cost_stat_id(period: str) -> str:
    return f"{DOMAIN}:cost_{period}"


def _parse_utc(value: str | None) -> datetime | None:
    """Parse an API timestamp to UTC, or None if it is missing or invalid.

    Readings are keyed in UTC because NZ local time skips an hour in
    spring and repeats one in autumn.
    """
    if not value:
        return None
    try:
        return datetime.fromisoformat(value).astimezone(UTC)
    except (TypeError, ValueError):
        return None


@dataclass
class MeridianData:
    """Data returned by the coordinator for sensor entities."""

    brand: str = DEFAULT_BRAND
    sensor_name: str = "Powershop"

    # Rates
    rates: dict[str, float] = field(default_factory=dict)
    daily_charge: float = 0.0
    product: str = ""

    # TOU
    tou_period: str = PERIOD_OFFPEAK
    current_rate: float = 0.0
    schedule: dict = field(default_factory=dict)

    # Solar
    solar_export_kwh: float = 0.0
    has_solar: bool = False

    # Balance (dict with ahead, future_packs)
    balance: dict[str, float | None] | None = None

    # Billing cycle
    billing_period_start: str | None = None
    billing_period_end: str | None = None
    next_billing_date: str | None = None

    # Status
    last_usage_update: datetime | None = None
    detected_periods: list[str] = field(default_factory=list)


class MeridianCoordinator(DataUpdateCoordinator[MeridianData]):
    """Coordinate energy data: rates, usage, statistics, balance."""

    def __init__(
        self,
        hass: HomeAssistant,
        api: MeridianEnergyApi,
        entry: ConfigEntry,
    ) -> None:
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            config_entry=entry,
            update_interval=USAGE_UPDATE_INTERVAL,
            always_update=False,
        )
        self._api = api
        self._brand = api.brand
        self._sensor_name = BRAND_CONFIG[self._brand]["name"]

        # Cached rates + schedule (persists across poll cycles)
        self._schedule: dict = {}
        self._rates: dict[str, float] = {}
        self._daily_charge: float = 0.0
        self._detected_periods: list[str] = []
        self._product: str = ""
        self._last_rates_refresh: datetime | None = None
        # Map from TOU rate (cents/kWh) to canonical period key
        self._rate_to_period: dict[float, str] = {}
        # Cache of stat label hash → period (populated on first encounter)
        self._label_to_period: dict[str, str] = {}
        # Cumulative sums for external statistics (re-seeded from DB each poll)
        self._energy_sums: dict[str, float] = defaultdict(float)
        self._cost_sums: dict[str, float] = defaultdict(float)
        self._daily_charge_sum: float = 0.0
        self._solar_sum: float = 0.0
        # Polls and backfills both read then rewrite the same rows.
        self._stats_lock = asyncio.Lock()
        # True once we have queued rows the recorder may not have committed.
        self._stats_queued = False

    # -- Public interface for sensors -----------------------------------------

    @property
    def sensor_name(self) -> str:
        """Display name derived from brand."""
        return self._sensor_name

    @property
    def brand(self) -> str:
        return self._brand

    def get_current_tou_period(self) -> str:
        """Return canonical period key for the current local time."""
        return classify_period(datetime.now(NZ_TZ), self._schedule)

    def get_current_rate(self) -> float:
        """Return the NZD/kWh rate for the current TOU period."""
        if not self._rates:
            return 0.0
        return self._rates.get(self.get_current_tou_period(), 0.0)

    def get_boundary_times(self) -> list[tuple[int, int]]:
        """TOU boundary (hour, minute) pairs for time-change listeners."""
        return get_boundary_times(self._schedule)

    async def async_force_rate_refresh(self) -> None:
        """Force an immediate rate + TOU refresh, then update sensors."""
        self._last_rates_refresh = None
        await self.async_refresh()

    async def async_backfill(
        self, start_date: date, end_date: date | None = None,
    ) -> None:
        """Re-fetch statistics from *start_date* and repair the stored rows.

        Nothing is deleted.  Hours and days the API returns replace the
        stored values, everything else keeps its stored value, and the
        cumulative sums are recalculated through to the latest row.

        Raises ``HomeAssistantError``, leaving the stored statistics
        untouched, if the data cannot be fetched.
        """
        now = datetime.now(NZ_TZ)
        end_date = end_date or now.date()
        start_dt = datetime.combine(
            start_date, datetime.min.time(), tzinfo=NZ_TZ,
        )
        fetch_end = max(
            datetime.combine(
                end_date + timedelta(days=1),
                datetime.min.time(),
                tzinfo=NZ_TZ,
            ),
            now,
        )

        async with self._stats_lock:
            # Fetch everything before writing anything.
            try:
                self._last_rates_refresh = None
                await self._async_refresh_rates()
                daily_nodes = await self._api.async_get_daily_cost_measurements(
                    start_dt, fetch_end,
                )
                half_hourly_nodes = await self._api.async_get_measurements(
                    start_dt, fetch_end,
                    frequency="THIRTY_MIN_INTERVAL",
                    direction="CONSUMPTION",
                )
            except (
                AuthError, ApiError, aiohttp.ClientError, TimeoutError,
            ) as err:
                raise HomeAssistantError(
                    f"Backfill failed, existing statistics were not changed: {err}"
                ) from err

            if not daily_nodes and not half_hourly_nodes:
                raise HomeAssistantError(
                    f"Backfill found no data from {start_date}; "
                    "existing statistics were not changed"
                )

            await self._async_wait_for_queued_stats()
            now = datetime.now(NZ_TZ)
            await self._async_reconcile_consumption(half_hourly_nodes, now)
            await self._async_reconcile_daily_charges(
                daily_nodes, now, overwrite=True,
            )

        _LOGGER.info(
            "Backfill complete: %s to %s (%d daily, %d half-hourly nodes)",
            start_date, end_date,
            len(daily_nodes), len(half_hourly_nodes),
        )

    # -- Core update loop ----------------------------------------------------

    async def _async_update_data(self) -> MeridianData:
        """Fetch data from the Kraken API and publish statistics."""
        try:
            await self._async_refresh_rates()
            stats_info = await self._async_fetch_and_publish_stats()
            balance = await self._async_fetch_balance()
            billing = await self._async_fetch_billing()
        except AuthError as err:
            raise ConfigEntryAuthFailed(str(err)) from err
        except (ApiError, aiohttp.ClientError) as err:
            raise UpdateFailed(str(err)) from err

        tou = self.get_current_tou_period()

        # Check data freshness and manage repair issue
        self._check_data_freshness(stats_info)

        return MeridianData(
            brand=self._brand,
            sensor_name=self._sensor_name,
            rates=self._rates.copy(),
            daily_charge=self._daily_charge,
            product=self._product,
            tou_period=tou,
            current_rate=self._rates.get(tou, 0.0),
            solar_export_kwh=stats_info.get("solar_kwh", 0.0),
            has_solar=stats_info.get("has_solar", False),
            balance=balance,
            billing_period_start=billing.get("period_start"),
            billing_period_end=billing.get("period_end"),
            next_billing_date=billing.get("next_billing_date"),
            schedule=self._schedule,
            last_usage_update=datetime.now(NZ_TZ),
            detected_periods=self._detected_periods.copy(),
        )

    def _check_data_freshness(self, stats_info: dict) -> None:
        """Create or clear a repair issue based on data freshness."""
        latest_data_ts: datetime | None = stats_info.get("latest_data_ts")
        issue_id = f"stale_usage_data_{self.config_entry.entry_id}"
        now = datetime.now(NZ_TZ)

        if latest_data_ts is not None and (now - latest_data_ts) <= STALE_DATA_THRESHOLD:
            # Data is fresh — clear any existing issue
            ir.async_delete_issue(self.hass, DOMAIN, issue_id)
        elif latest_data_ts is not None:
            # Data is stale — create a repair issue
            age_hours = int((now - latest_data_ts).total_seconds() / 3600)
            ir.async_create_issue(
                self.hass,
                DOMAIN,
                issue_id,
                is_fixable=False,
                severity=ir.IssueSeverity.WARNING,
                translation_key="stale_usage_data",
                translation_placeholders={
                    "sensor_name": self._sensor_name,
                    "hours_ago": str(age_hours),
                },
            )

    # -- Rates + TOU ---------------------------------------------------------

    async def _async_refresh_rates(self) -> None:
        """Refresh rates and TOU schedule from the API (daily)."""
        now = datetime.now(NZ_TZ)
        if (
            self._last_rates_refresh
            and (now - self._last_rates_refresh) < RATES_UPDATE_INTERVAL
            and self._rates
        ):
            return

        try:
            data = await self._api.async_get_rates_and_tou()
        except AuthError:
            raise
        except (ApiError, aiohttp.ClientError) as err:
            if self._rates:
                _LOGGER.warning("Rate refresh failed, using cached: %s", err)
                return
            raise

        parsed = parse_rates(data.get("rates", []))
        self._rates = parsed["tou_rates"]
        self._daily_charge = parsed["daily_charge"]
        self._detected_periods = list(self._rates.keys())
        self._product = data.get("product", "")
        self._schedule = parse_tou_scheme(data.get("tou_schemes", []))
        self._last_rates_refresh = now

        # Build rate → period map for stat label identification
        self._rate_to_period = {}
        for rate_entry in data.get("rates", []):
            bucket = (rate_entry.get("touBucketName") or "").strip()
            band = (rate_entry.get("bandCategory") or "").upper()
            if not bucket or "STANDING" in band:
                continue
            period = classify_bucket(bucket)
            rate_val = float(rate_entry.get("rateIncludingTax") or 0)
            if period and rate_val > 0:
                self._rate_to_period[rate_val] = period
        # Clear label cache when rates change (hashes may differ)
        self._label_to_period = {}

        _LOGGER.info(
            "Rates refreshed: %s, daily=$%.4f, scheme=%s",
            {k: f"${v:.4f}" for k, v in self._rates.items()},
            self._daily_charge,
            self._schedule.get("scheme_name", "?"),
        )

    # -- Stat identification ---------------------------------------------------

    def _identify_stat_period(
        self, stat: dict, ts: datetime | None = None,
    ) -> str | None:
        """Identify the canonical TOU period from a statistic entry.

        Handles both new-format hash labels (CONSUMPTION_CHARGE_TOU_<hash>)
        and legacy bucket-name labels (N9, PK5, OPK10, etc.).

        *ts* is the NZ-local time of the reading.  Hash labels do not name
        their period, so it comes from the plan's schedule.  Matching on
        price is only a fallback: prices change over time, so an older
        reading may match no current rate, or the wrong one.
        """
        label = (stat.get("label") or "").strip()
        if not label:
            return None

        if ts is not None and label.startswith("CONSUMPTION_CHARGE_TOU_"):
            if float(stat.get("value") or 0) <= 0:
                return None
            period = match_period(ts, self._schedule)
            if period:
                return period

        # Check label cache first
        if label in self._label_to_period:
            return self._label_to_period[label]

        # New format: hash-based labels
        if label.startswith("STANDING_CHARGE_"):
            return None  # Daily charge, not energy

        if label.startswith("CONSUMPTION_CHARGE_TOU_"):
            # TOU energy — match by effective rate
            period = self._match_stat_rate_to_period(stat)
            if period:
                self._label_to_period[label] = period
            return period

        if label.startswith("CONSUMPTION_CHARGE_"):
            self._label_to_period[label] = PERIOD_CONTROLLED
            return PERIOD_CONTROLLED

        # Legacy format: direct bucket names (N9, PK5, etc.)
        period = classify_bucket(label)
        if period:
            self._label_to_period[label] = period
        return period

    def _match_stat_rate_to_period(self, stat: dict) -> str | None:
        """Match a TOU stat to a period by comparing its effective rate."""
        if not self._rate_to_period:
            return None

        value = float(stat.get("value") or 0)
        cost_raw = float(
            (stat.get("costInclTax") or {}).get("estimatedAmount") or 0
        )
        if value <= 0 or cost_raw <= 0:
            return None

        eff_rate = cost_raw / value  # cents per kWh

        best_period: str | None = None
        best_diff = float("inf")
        for known_rate, period in self._rate_to_period.items():
            diff = abs(eff_rate - known_rate)
            if diff < best_diff:
                best_diff = diff
                best_period = period

        # Allow up to 5% tolerance for rounding
        if best_period and best_diff / eff_rate < 0.05:
            return best_period
        return None

    def _extract_period_entries(
        self, stats: list[dict], ts: datetime | None = None,
    ) -> list[tuple[str, float, float]]:
        """Extract per-period (period, kwh, cost_nzd) from stat labels.

        Returns a list of ``(period, kwh, cost_nzd)`` tuples for each
        consumption stat in *stats*.  Standing-charge entries are
        skipped.  Returns an empty list if no consumption entries were
        identified (caller should fall back to schedule classification).

        When *ts* is given, usage whose period cannot be identified is
        assigned by time of day rather than being lost.
        """
        entries: list[tuple[str, float, float]] = []
        for stat in stats:
            period = self._identify_stat_period(stat, ts)
            kwh = float(stat.get("value") or 0)
            if not period:
                label = (stat.get("label") or "").strip()
                if (
                    ts is None
                    or kwh <= 0
                    or not label.startswith("CONSUMPTION_CHARGE_")
                ):
                    continue
                period = classify_period(ts, self._schedule)
            cost_incl = stat.get("costInclTax") or {}
            cost_nzd = float(
                cost_incl.get("estimatedAmount") or 0,
            ) / 100.0
            entries.append((period, kwh, cost_nzd))
        return entries

    # -- Statistics -----------------------------------------------------------

    async def _async_seed_from_latest(
        self,
        stat_ids: list[str],
    ) -> tuple[dict[str, datetime], dict[str, float]]:
        """Seed cumulative sums from the latest DB entry per stat ID.

        Returns a tuple of:

        * *latest_map* – dict mapping each stat ID with existing data to
          its latest entry's NZ-aware timestamp.
        * *last_states* – dict mapping each stat ID to the ``state``
          (non-cumulative value) of its latest entry.

        Fresh installs return empty dicts.
        """
        recorder = get_instance(self.hass)
        latest_map: dict[str, datetime] = {}
        last_states: dict[str, float] = {}

        for stat_id in stat_ids:
            last = await recorder.async_add_executor_job(
                get_last_statistics, self.hass, 1, stat_id, False,
                {"sum", "state"},
            )
            if stat_id not in last or not last[stat_id]:
                continue

            entry = last[stat_id][0]
            seed_sum = entry.get("sum") or 0.0
            seed_state = entry.get("state") or 0.0
            entry_ts = entry.get("start", 0.0)

            last_states[stat_id] = seed_state

            if stat_id == f"{DOMAIN}:return_to_grid":
                self._solar_sum = seed_sum
            elif stat_id == f"{DOMAIN}:cost_daily_charge":
                self._daily_charge_sum = seed_sum
            elif stat_id == f"{DOMAIN}:consumption_daily_charge":
                pass  # Always 0
            elif stat_id.startswith(f"{DOMAIN}:consumption_"):
                period = stat_id.removeprefix(f"{DOMAIN}:consumption_")
                self._energy_sums[period] = seed_sum
            elif stat_id.startswith(f"{DOMAIN}:cost_"):
                period = stat_id.removeprefix(f"{DOMAIN}:cost_")
                self._cost_sums[period] = seed_sum

            if entry_ts:
                latest_map[stat_id] = datetime.fromtimestamp(
                    entry_ts, tz=NZ_TZ,
                )

        _LOGGER.info(
            "Seeded from latest DB entries: energy=%s, cost=%s, "
            "dc=%.2f, solar=%.1f",
            {k: f"{v:.1f}" for k, v in self._energy_sums.items()},
            {k: f"{v:.2f}" for k, v in self._cost_sums.items()},
            self._daily_charge_sum,
            self._solar_sum,
        )
        return latest_map, last_states

    async def _async_wait_for_queued_stats(self) -> None:
        """Wait until rows we queued earlier can be read back.

        Skipped when we have queued nothing, because the recorder may not
        process its queue until Home Assistant has finished starting.
        """
        if not self._stats_queued:
            return
        async with asyncio.timeout(RECORDER_TIMEOUT):
            await get_instance(self.hass).async_block_till_done()
        self._stats_queued = False

    async def _async_known_stat_ids(self) -> set[str]:
        """Return the energy/cost statistic IDs that exist in the recorder.

        Includes periods from earlier plans, not just the current rates.
        """
        metadata = await get_instance(self.hass).async_add_executor_job(
            partial(get_metadata, self.hass, statistic_source=DOMAIN),
        )
        return {
            sid for sid in metadata
            if sid.startswith((f"{DOMAIN}:consumption_", f"{DOMAIN}:cost_"))
            and sid not in (DAILY_COST_STAT_ID, DAILY_ENERGY_STAT_ID)
        }

    async def _async_load_rows(
        self, stat_ids: set[str], start: datetime,
    ) -> tuple[dict[str, float], dict[str, dict[datetime, float]]]:
        """Load the stored statistics that a rewrite from *start* affects.

        Returns the cumulative sum of each statistic just before *start*,
        and its per-row values from *start* onwards keyed by UTC time.
        """
        recorder = get_instance(self.hass)

        async def _query(
            ids: set[str], begin: datetime, end: datetime | None,
        ) -> dict[str, list]:
            return await recorder.async_add_executor_job(
                statistics_during_period,
                self.hass, begin, end, ids, "hour", None, {"sum", "state"},
            )

        baselines = {sid: 0.0 for sid in stat_ids}
        missing = set(stat_ids)
        # Most statistics have a recent row; only search all history for
        # those that do not.
        for begin in (start - timedelta(days=SEED_LOOKBACK_DAYS), EPOCH):
            if not missing:
                break
            for sid, entries in (await _query(missing, begin, start)).items():
                if entries:
                    baselines[sid] = entries[-1].get("sum") or 0.0
                    missing.discard(sid)

        rows: dict[str, dict[datetime, float]] = {}
        for sid, entries in (await _query(stat_ids, start, None)).items():
            previous = baselines[sid]
            values: dict[datetime, float] = {}
            for entry in entries:
                total = entry.get("sum") or 0.0
                state = entry.get("state")
                if state is None:
                    # Rows written by v1 only have a cumulative sum.
                    state = max(0.0, total - previous)
                values[datetime.fromtimestamp(entry["start"], tz=UTC)] = state
                previous = total
            rows[sid] = values
        return baselines, rows

    async def _async_reconcile_consumption(
        self, nodes: list[dict], now: datetime,
    ) -> None:
        """Merge half-hourly readings into the stored energy/cost rows."""
        hourly, half_hours = self._aggregate_hourly(nodes, now=now)
        if not half_hours:
            return
        start = min(half_hours)

        stat_ids = await self._async_known_stat_ids()
        for period in hourly:
            stat_ids |= {_energy_stat_id(period), _cost_stat_id(period)}
        baselines, rows = await self._async_load_rows(stat_ids, start)

        stored: dict[str, dict[datetime, list[float]]] = defaultdict(
            lambda: defaultdict(lambda: [0.0, 0.0])
        )
        for sid in stat_ids:
            if sid.startswith(f"{DOMAIN}:consumption_"):
                period = sid.removeprefix(f"{DOMAIN}:consumption_")
                self._energy_sums[period] = baselines[sid]
                column = 0
            else:
                period = sid.removeprefix(f"{DOMAIN}:cost_")
                self._cost_sums[period] = baselines[sid]
                column = 1
            for hour, value in rows.get(sid, {}).items():
                stored[period][hour][column] = value

        for hour, seen in half_hours.items():
            if len(seen) >= 2:
                continue
            # Only half the hour was returned.  Keep the stored hour if it
            # holds more, as it was probably built from both readings.
            stored_kwh = sum(r[hour][0] for r in stored.values() if hour in r)
            fetched_kwh = sum(r[hour][0] for r in hourly.values() if hour in r)
            if stored_kwh > fetched_kwh:
                for period_rows in hourly.values():
                    period_rows.pop(hour, None)
                for period, period_rows in stored.items():
                    if hour in period_rows:
                        hourly[period][hour] = period_rows[hour]

        for period, period_rows in stored.items():
            for hour, values in period_rows.items():
                if hour not in half_hours:
                    hourly[period][hour] = values
                elif hour not in hourly[period]:
                    # The API now puts this hour in another period.
                    hourly[period][hour] = [0.0, 0.0]

        self._publish_hourly(hourly)

    async def _async_reconcile_daily_charges(
        self, nodes: list[dict], now: datetime, *, overwrite: bool = False,
    ) -> None:
        """Merge daily charges into the stored rows.

        Days that are missing are always added, however late they arrive.
        Stored days are only replaced when *overwrite* is set.
        """
        starts = [ts for n in nodes if (ts := self._day_start(n)) is not None]
        if not starts:
            return
        baselines, rows = await self._async_load_rows(
            {DAILY_COST_STAT_ID}, min(starts),
        )
        self._daily_charge_sum = baselines[DAILY_COST_STAT_ID]
        self._publish_daily_charge_stats(
            nodes,
            now=now,
            stored=rows.get(DAILY_COST_STAT_ID, {}),
            overwrite=overwrite,
        )

    async def _async_fetch_and_publish_stats(self) -> dict:
        """Fetch measurements and publish external statistics."""
        async with self._stats_lock:
            return await self._async_fetch_and_publish_stats_locked()

    async def _async_fetch_and_publish_stats_locked(self) -> dict:
        """Fetch measurements and merge them into the stored statistics.

        Fetches half-hourly consumption data for hourly-resolution
        per-period statistics (energy dashboard), daily cost data for
        the daily charge stat, and solar generation data.

        Both API queries request ``readingQuality: ACTUAL`` so only
        meter-reconciled data is returned.  Each poll overlaps what is
        already stored so that late data is picked up.
        """
        now = datetime.now(NZ_TZ)
        await self._async_wait_for_queued_stats()

        energy_ids = await self._async_known_stat_ids()
        latest_map, _ = await self._async_seed_from_latest([
            *sorted(energy_ids),
            f"{DOMAIN}:return_to_grid",
            DAILY_COST_STAT_ID,
        ])
        energy_latest = max(
            (ts for sid, ts in latest_map.items() if sid in energy_ids),
            default=None,
        )
        dc_latest = latest_map.get(DAILY_COST_STAT_ID)
        solar_skip = latest_map.get(f"{DOMAIN}:return_to_grid")

        first_start = now - timedelta(days=DEFAULT_LOOKBACK_DAYS)
        start = (
            max(latest_map.values()) - timedelta(days=OVERLAP_DAYS)
            if latest_map else first_start
        )
        energy_start = (
            energy_latest - timedelta(days=OVERLAP_DAYS)
            if energy_latest else first_start
        )
        daily_start = (
            dc_latest - timedelta(days=DAILY_OVERLAP_DAYS)
            if dc_latest else first_start
        )

        # Daily cost measurements (for daily charge / standing charge)
        daily_nodes: list[dict] = []
        try:
            daily_nodes = await self._api.async_get_daily_cost_measurements(
                daily_start, now,
            )
        except (AuthError, ApiError) as err:
            _LOGGER.warning("Cost measurements fetch failed: %s", err)

        # Half-hourly consumption data (for hourly per-period statistics)
        half_hourly_nodes: list[dict] = []
        try:
            half_hourly_nodes = await self._api.async_get_measurements(
                energy_start, now,
                frequency="THIRTY_MIN_INTERVAL",
                direction="CONSUMPTION",
            )
        except (AuthError, ApiError) as err:
            _LOGGER.debug("Half-hourly measurements unavailable: %s", err)

        await self._async_reconcile_consumption(half_hourly_nodes, now)
        await self._async_reconcile_daily_charges(daily_nodes, now)

        # Solar export
        solar_kwh = 0.0
        has_solar = False
        try:
            solar_nodes = await self._api.async_get_measurements(
                start, now,
                frequency="DAY_INTERVAL",
                direction="GENERATION",
            )
            if solar_nodes:
                solar_kwh = sum(float(n.get("value", 0)) for n in solar_nodes)
                has_solar = solar_kwh > 0
                if has_solar:
                    self._publish_solar_stats(
                        solar_nodes,
                        skip_before=solar_skip,
                        now=now,
                    )
        except (AuthError, ApiError):
            _LOGGER.debug("Solar data unavailable (may not have solar)")

        # Determine the most recent data timestamp from API results
        latest_data_ts: datetime | None = None
        for nodes_list in (daily_nodes, half_hourly_nodes):
            for node in nodes_list:
                end_str = node.get("endAt") or node.get("startAt")
                if end_str:
                    try:
                        ts = datetime.fromisoformat(end_str)
                        if latest_data_ts is None or ts > latest_data_ts:
                            latest_data_ts = ts
                    except (ValueError, TypeError):
                        pass

        return {"solar_kwh": solar_kwh, "has_solar": has_solar, "latest_data_ts": latest_data_ts}

    def _publish_hourly_consumption_stats(
        self, nodes: list[dict], *,
        skip_before: datetime | None = None,
        now: datetime | None = None,
    ) -> None:
        """Publish per-period energy/cost stats at hourly resolution.

        When *skip_before* is set, entries strictly before that
        timestamp are skipped.
        """
        hourly, _ = self._aggregate_hourly(
            nodes, skip_before=skip_before, now=now,
        )
        self._publish_hourly(hourly)

    def _aggregate_hourly(
        self, nodes: list[dict], *,
        skip_before: datetime | None = None,
        now: datetime | None = None,
    ) -> tuple[
        dict[str, dict[datetime, list[float]]], dict[datetime, set[datetime]],
    ]:
        """Total half-hourly readings into hours per period.

        Splits each reading into per-period kWh and cost using its
        ``metaData.statistics`` labels (which distinguish TOU usage and
        controlled load), or by schedule when it has none.

        Returns ``{period: {hour: [kwh, cost]}}`` and the distinct
        readings seen in each hour.  All hours are in UTC.
        """
        hourly: dict[str, dict[datetime, list[float]]] = defaultdict(
            lambda: defaultdict(lambda: [0.0, 0.0])
        )
        half_hours: dict[datetime, set[datetime]] = defaultdict(set)

        for node in nodes:
            ts = _parse_utc(node.get("startAt"))
            if ts is None:
                continue
            hour = ts.replace(minute=0, second=0, microsecond=0)
            # Skip data for hours that haven't started yet.
            if now is not None and hour > now:
                continue
            if skip_before is not None and hour < skip_before:
                continue

            ts_nz = ts.astimezone(NZ_TZ)
            stats = (
                (node.get("metaData") or {}).get("statistics") or []
            )
            period_entries = self._extract_period_entries(stats, ts_nz)
            if not period_entries:
                # Fallback: no metadata — use schedule classification
                # with the node's total value.
                kwh = float(node.get("value") or 0)
                period = classify_period(ts_nz, self._schedule)
                rate = self._rates.get(period, 0.0)
                period_entries = [(period, kwh, kwh * rate)]

            half_hours[hour].add(ts)
            for period, kwh, cost in period_entries:
                hourly[period][hour][0] += kwh
                hourly[period][hour][1] += cost

        return hourly, half_hours

    def _publish_hourly(
        self, hourly: dict[str, dict[datetime, list[float]]],
    ) -> None:
        """Publish hourly rows, continuing from the current sums."""
        energy_stats: dict[str, list[StatisticData]] = defaultdict(list)
        cost_stats: dict[str, list[StatisticData]] = defaultdict(list)

        for period, period_rows in hourly.items():
            for hour in sorted(period_rows):
                kwh, cost = (max(0.0, v) for v in period_rows[hour])
                self._energy_sums[period] += kwh
                self._cost_sums[period] += cost
                start = hour.astimezone(NZ_TZ)
                energy_stats[period].append(
                    StatisticData(
                        start=start, state=kwh, sum=self._energy_sums[period],
                    )
                )
                cost_stats[period].append(
                    StatisticData(
                        start=start, state=cost, sum=self._cost_sums[period],
                    )
                )

        if energy_stats:
            self._stats_queued = True

        for period in energy_stats:
            if energy_stats[period]:
                async_add_external_statistics(
                    self.hass,
                    StatisticMetaData(
                        has_mean=False,
                        has_sum=True,
                        name=(
                            f"{self._sensor_name}"
                            f" ({period_display_name(period)})"
                        ),
                        source=DOMAIN,
                        statistic_id=_energy_stat_id(period),
                        unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
                        mean_type=StatisticMeanType.NONE,
                        unit_class="energy",
                    ),
                    energy_stats[period],
                )
            if cost_stats[period]:
                async_add_external_statistics(
                    self.hass,
                    StatisticMetaData(
                        has_mean=False,
                        has_sum=True,
                        name=(
                            f"{self._sensor_name} Cost"
                            f" ({period_display_name(period)})"
                        ),
                        source=DOMAIN,
                        statistic_id=_cost_stat_id(period),
                        unit_of_measurement="NZD",
                        mean_type=StatisticMeanType.NONE,
                        unit_class=None,
                    ),
                    cost_stats[period],
                )

        _LOGGER.info(
            "Hourly statistics published: %d hours, %s",
            len({row["start"].timestamp() for rows in energy_stats.values() for row in rows}),
            {
                p: f"{self._energy_sums[p]:.1f}kWh/${self._cost_sums[p]:.2f}"
                for p in energy_stats
                if self._energy_sums[p] > 0
            },
        )

    @staticmethod
    def _day_start(node: dict) -> datetime | None:
        """Return NZ midnight for a daily node, in UTC."""
        start_str = node.get("startAt")
        if not start_str:
            return None
        try:
            day = datetime.fromisoformat(start_str).date()
        except (TypeError, ValueError):
            return None
        return datetime.combine(
            day, datetime.min.time(), tzinfo=NZ_TZ,
        ).astimezone(UTC)

    def _node_daily_charge(self, node: dict, day: date) -> tuple[float, bool]:
        """Return a day's standing charge and whether the API supplied it."""
        charge = 0.0
        for stat in (node.get("metaData") or {}).get("statistics") or []:
            if (stat.get("label") or "").strip().startswith("STANDING_CHARGE"):
                cost = stat.get("costInclTax") or {}
                charge += float(cost.get("estimatedAmount") or 0) / 100.0

        # For the current (incomplete) day the API prorates the standing
        # charge; use the full-day rate instead.
        if charge == 0.0 or day >= datetime.now(NZ_TZ).date():
            return self._daily_charge, False
        # Reject anomalous standing charges (e.g. API returning
        # cumulative totals, wrong components).
        if self._daily_charge > 0 and charge > self._daily_charge * 2:
            _LOGGER.warning(
                "Standing charge for %s is $%.2f (expected ~$%.2f); "
                "using known rate to prevent stat corruption",
                day, charge, self._daily_charge,
            )
            return self._daily_charge, False
        return charge, True

    def _publish_daily_charge_stats(
        self, nodes: list[dict], *,
        now: datetime | None = None,
        stored: dict[datetime, float] | None = None,
        overwrite: bool = False,
    ) -> None:
        """Publish daily charge statistics.

        *stored* holds the rows already in the recorder from the first
        node onwards.  They are kept, and re-summed after any day that is
        added.  With *overwrite*, they are replaced by charges the API
        supplied, but never by an assumed charge.
        """
        charges = dict(stored or {})
        changed: list[datetime] = []
        for node in nodes:
            ts = self._day_start(node)
            if ts is None or (now is not None and ts > now):
                continue
            if ts in charges and not overwrite:
                continue
            charge, supplied = self._node_daily_charge(
                node, ts.astimezone(NZ_TZ).date(),
            )
            if ts in charges and not supplied:
                continue
            charges[ts] = charge
            changed.append(ts)

        if not changed:
            return
        first_changed = min(changed)

        dc_energy: list[StatisticData] = []
        dc_cost: list[StatisticData] = []
        for ts in sorted(charges):
            self._daily_charge_sum += charges[ts]
            if ts < first_changed:
                continue
            start = ts.astimezone(NZ_TZ)
            dc_energy.append(StatisticData(start=start, state=0.0, sum=0.0))
            dc_cost.append(
                StatisticData(
                    start=start, state=charges[ts], sum=self._daily_charge_sum,
                )
            )
        self._stats_queued = True

        if dc_cost:
            async_add_external_statistics(
                self.hass,
                StatisticMetaData(
                    has_mean=False,
                    has_sum=True,
                    name=f"{self._sensor_name} (Daily Charge)",
                    source=DOMAIN,
                    statistic_id=DAILY_ENERGY_STAT_ID,
                    unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
                    mean_type=StatisticMeanType.NONE,
                    unit_class="energy",
                ),
                dc_energy,
            )
            async_add_external_statistics(
                self.hass,
                StatisticMetaData(
                    has_mean=False,
                    has_sum=True,
                    name=f"{self._sensor_name} Cost (Daily Charge)",
                    source=DOMAIN,
                    statistic_id=DAILY_COST_STAT_ID,
                    unit_of_measurement="NZD",
                    mean_type=StatisticMeanType.NONE,
                    unit_class=None,
                ),
                dc_cost,
            )

    def _publish_solar_stats(
        self, solar_nodes: list[dict], *,
        skip_before: datetime | None = None,
        now: datetime | None = None,
    ) -> None:
        """Publish solar export statistics from daily generation data."""

        sorted_nodes = sorted(
            solar_nodes, key=lambda n: n.get("startAt", "")
        )
        data: list[StatisticData] = []

        for node in sorted_nodes:
            start_str = node.get("startAt")
            if not start_str:
                continue

            ts = datetime.fromisoformat(start_str)
            date_only = ts.date()
            ts = datetime.combine(
                date_only, datetime.min.time(), tzinfo=NZ_TZ,
            )

            # Skip future days.
            if now is not None and ts > now:
                continue

            if skip_before is not None and ts <= skip_before:
                continue

            solar_kwh = max(0.0, float(node.get("value", 0)))
            self._solar_sum += solar_kwh
            data.append(
                StatisticData(start=ts, state=solar_kwh, sum=self._solar_sum)
            )

        if data:
            self._stats_queued = True
            async_add_external_statistics(
                self.hass,
                StatisticMetaData(
                    has_mean=False,
                    has_sum=True,
                    name=f"{self._sensor_name} (Solar Export)",
                    source=DOMAIN,
                    statistic_id=f"{DOMAIN}:return_to_grid",
                    unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
                    mean_type=StatisticMeanType.NONE,
                    unit_class="energy",
                ),
                data,
            )

    # -- Balance --------------------------------------------------------------

    async def _async_fetch_balance(self) -> dict[str, float | None] | None:
        """Fetch ledger balances."""
        try:
            ledgers = await self._api.async_get_ledger_balances()
            electricity = ledgers.get("electricity", 0) / 100.0
            powerpacks = ledgers.get("powerpacks", 0) / 100.0
            return {
                "ahead": round(electricity, 2),
                "future_packs": round(powerpacks, 2),
            }
        except (AuthError, ApiError) as err:
            _LOGGER.warning("Balance fetch failed: %s", err)
            return self.data.balance if self.data else None

    # -- Billing ---------------------------------------------------------------

    async def _async_fetch_billing(self) -> dict:
        """Fetch billing period dates."""
        try:
            return await self._api.async_get_billing_info()
        except (AuthError, ApiError) as err:
            _LOGGER.warning("Billing info fetch failed: %s", err)
            if self.data:
                return {
                    "period_start": self.data.billing_period_start,
                    "period_end": self.data.billing_period_end,
                    "next_billing_date": self.data.next_billing_date,
                }
            return {}
