"""Datadis API connector."""

import asyncio
import contextlib
import enum
import hashlib
import json
import logging
import os
import tempfile
import typing
from datetime import datetime, timedelta

import aiohttp
import diskcache
from dateutil.relativedelta import relativedelta

from edata.models import Contract, Energy, Power, Supply

_LOGGER = logging.getLogger(__name__)

# Token-related constants
URL_TOKEN = "https://datadis.es/nikola-auth/tokens/login"
TOKEN_USERNAME = "username"
TOKEN_PASSWD = "password"



class LoginStatus(enum.StrEnum):
    """Outcome of the last attempt to log in to Datadis."""

    OK = "ok"
    REJECTED = "rejected"  # Datadis refused the username/password
    UNAVAILABLE = "unavailable"  # no answer, or an error that says nothing about them


def _login_rejected(status: int, text: str) -> bool:
    """Return whether a failed login response means wrong credentials.

    Datadis answers wrong credentials with a 500 whose message is "Bad
    credentials" (checked 2026-10); 401/403 are taken the same way in case it
    switches to the standard codes. Any other failure says nothing about them.
    """

    return status in (401, 403) or "bad credentials" in text.lower()


# Supplies-related constants
URL_GET_SUPPLIES = "https://datadis.es/api-private/api/get-supplies-v2"
GET_SUPPLIES_MANDATORY_FIELDS = [
    "cups",
    "validDateFrom",
    "validDateTo",
    "pointType",
    "distributorCode",
]

# Contracts-related constants
URL_GET_CONTRACT_DETAIL = "https://datadis.es/api-private/api/get-contract-detail-v2"
GET_CONTRACT_DETAIL_MANDATORY_FIELDS = [
    "startDate",
    "endDate",
    "marketer",
    "contractedPowerkW",
]

# Consumption-related constants
URL_GET_CONSUMPTION_DATA = "https://datadis.es/api-private/api/get-consumption-data-v2"
GET_CONSUMPTION_DATA_MANDATORY_FIELDS = [
    "time",
    "date",
    "consumptionKWh",
    "obtainMethod",
]

# Maximeter-related constants
URL_GET_MAX_POWER = "https://datadis.es/api-private/api/get-max-power-v2"
GET_MAX_POWER_MANDATORY_FIELDS = ["time", "date", "maxPower"]

# Timing constants
TIMEOUT = 3 * 60  # requests timeout
QUERY_LIMIT = timedelta(hours=24)  # a datadis limitation, again...
# Datadis rejects (400) any query starting more than two years ago, which made
# a first sync of an older supply fail as a whole
MAX_HISTORY = relativedelta(years=2)


# Cache-related constants
RECENT_CACHE_SUBDIR = "edata_cache"


def migrate_storage(storage_dir: str) -> None:
    """Migrate storage from older versions."""
    with contextlib.suppress(FileNotFoundError):
        os.remove(os.path.join(storage_dir, "edata_recent_queries.json"))
        os.remove(os.path.join(storage_dir, "edata_recent_queries_cache.json"))


def earliest_query_start(now: datetime | None = None) -> datetime:
    """Return the oldest start date Datadis accepts.

    Queries are monthly (``YYYY/MM``), so this is the first month whose first
    day is still within ``MAX_HISTORY`` of ``now``.
    """

    limit = (now or datetime.now()) - MAX_HISTORY
    month = limit.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    return month if month >= limit else month + relativedelta(months=1)


def _parse_consumptions(
    response: dict[str, typing.Any], start_date: datetime, end_date: datetime
) -> list[Energy]:
    """Build the energy records of a 'get_consumption_data' response."""

    consumptions = []
    for i in response.get("timeCurve", []):
        if "consumptionKWh" in i:
            if all(k in i for k in GET_CONSUMPTION_DATA_MANDATORY_FIELDS):
                raw_hour = int(i["time"].split(":")[0])
                # Datadis delivers hours 1..24 (end-of-interval). A sporadic
                # i-DE glitch emits an extra "00:00" row on a day already
                # carrying its full 24 hours, so drop it -- 01:00..24:00
                # already covers the day -- instead of remapping onto 23:00
                # and overlapping that day's 24:00 slot.
                if raw_hour == 0:
                    continue
                date_as_dt = datetime.strptime(
                    i["date"], "%Y/%m/%d"
                ) + timedelta(hours=raw_hour - 1)
                if not (start_date <= date_as_dt <= end_date):
                    continue  # skip element if dt is out of range
                # Datadis may list an hour it has no reading for yet, with a
                # null consumption. Leave that hour out instead of storing 0:
                # its day stays incomplete, so a later sync asks for it again.
                if i["consumptionKWh"] is None:
                    continue

                # sanitize these values
                _surplus_kwh = i.get("surplusEnergyKWh", 0)
                if _surplus_kwh is None:
                    _surplus_kwh = 0
                _generation_kwh = i.get("generationEnergyKWh", 0)
                if _generation_kwh is None:
                    _generation_kwh = 0
                _selfconsumption_kwh = i.get("selfConsumptionEnergyKWh", 0)
                if _selfconsumption_kwh is None:
                    _selfconsumption_kwh = 0

                consumptions.append(
                    Energy(
                        datetime=date_as_dt,
                        delta_h=1,
                        consumption_kwh=i["consumptionKWh"],
                        surplus_kwh=_surplus_kwh,
                        generation_kwh=_generation_kwh,
                        selfconsumption_kwh=_selfconsumption_kwh,
                        real=i["obtainMethod"] == "Real",
                    )
                )
            else:
                _LOGGER.warning(
                    "Weird data structure while fetching consumption data, got %s",
                    response,
                )
    return consumptions


class DatadisConnector:
    """A Datadis private API connector."""

    def __init__(
        self,
        username: str,
        password: str,
        enable_smart_fetch: bool = True,
        storage_path: str | None = None,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        """Init the connector.

        ``session`` lets the caller share a long-lived aiohttp session (e.g. Home
        Assistant's) so requests reuse pooled TLS connections; without it a
        short-lived session is opened per request.
        """
        self._session = session
        self._usr = username
        self._pwd = password
        self._token = {}
        # outcome of the last login attempt, None until one is made
        self.login_status: LoginStatus | None = None
        self._smart_fetch = enable_smart_fetch
        self._recent_queries = {}
        self._recent_cache = {}
        self._warned_queries = []
        if storage_path is not None:
            self._recent_cache_dir = os.path.join(storage_path, RECENT_CACHE_SUBDIR)
            migrate_storage(storage_path)
        else:
            self._recent_cache_dir = os.path.join(
                tempfile.gettempdir(), RECENT_CACHE_SUBDIR
            )
        os.makedirs(self._recent_cache_dir, exist_ok=True)
        self._cache = diskcache.Cache(self._recent_cache_dir)

    @contextlib.asynccontextmanager
    async def _client(self) -> typing.AsyncIterator[aiohttp.ClientSession]:
        """Yield the shared session, or a short-lived one when none was given."""
        if self._session is not None:
            yield self._session
        else:
            async with aiohttp.ClientSession() as session:
                yield session

    def _get_hash(self, item: str) -> str:
        """Return a hash."""
        return hashlib.md5(item.encode()).hexdigest()

    def _set_cache(self, key: str, data: dict | None = None) -> None:
        """Cache a successful query to avoid exceeding query limits (diskcache)."""
        hash_query = self._get_hash(key)
        try:
            self._cache.set(hash_query, data, expire=QUERY_LIMIT.total_seconds())
            _LOGGER.debug("Updating cache item '%s'", hash_query)
        except Exception as e:
            _LOGGER.warning("Unknown error while updating cache: %s", e)

    def _is_cached(self, key: str) -> bool:
        """Check if a query has been done recently to avoid exceeding query limits (diskcache)."""
        hash_query = self._get_hash(key)
        return hash_query in self._cache

    def _get_cache(self, key: str) -> dict | None:
        """Return cached response for a query (diskcache)."""
        hash_query = self._get_hash(key)
        try:
            return self._cache.get(hash_query, default=None)
        except Exception:
            return None

    async def _async_get_token(self) -> bool:
        """Private async method that fetches a new token if needed."""
        _LOGGER.debug("No token found, fetching a new one")
        is_valid_token = False
        timeout = aiohttp.ClientTimeout(total=TIMEOUT)
        async with self._client() as session:
            try:
                async with session.post(
                    URL_TOKEN,
                    data={
                        TOKEN_USERNAME: self._usr,
                        TOKEN_PASSWD: self._pwd,
                    },
                    timeout=timeout,
                ) as response:
                    text = await response.text()
                    if response.status == 200:
                        self._token["encoded"] = text
                        self._token["headers"] = {
                            "Authorization": "Bearer " + self._token["encoded"]
                        }
                        is_valid_token = True
                        self.login_status = LoginStatus.OK
                    elif _login_rejected(response.status, text):
                        self.login_status = LoginStatus.REJECTED
                        _LOGGER.error(
                            "Datadis rejected the username or password, got %s", text
                        )
                    else:
                        self.login_status = LoginStatus.UNAVAILABLE
                        _LOGGER.error(
                            "Unknown error while retrieving token, got %s", text
                        )
            except Exception as e:
                self.login_status = LoginStatus.UNAVAILABLE
                _LOGGER.error("Exception while retrieving token: %s", e)
        return is_valid_token

    async def async_login(self) -> bool:
        """Test to login with provided credentials (async)."""
        return await self._async_get_token()

    def login(self) -> bool:
        """Test to login with provided credentials (sync wrapper)."""
        return asyncio.run(self.async_login())

    async def _async_get(
        self,
        url: str,
        request_data: dict | None = None,
        refresh_token: bool = False,
        is_retry: bool = False,
        ignore_cache: bool = False,
    ) -> dict[str, typing.Any]:
        """Async get request for Datadis API."""

        if request_data is None:
            data = {}
        else:
            data = request_data

        is_valid_token = False
        response = {}
        if refresh_token:
            is_valid_token = await self._async_get_token()
        if is_valid_token or not refresh_token:
            params = "?" if len(data) > 0 else ""
            for param in data:
                key = param
                value = data[param]
                params = params + f"{key}={value}&"
            anonym_params = "?" if len(data) > 0 else ""
            for anonym_param in data:
                key = anonym_param
                if key == "cups":
                    value = "xxxx" + str(data[anonym_param])[-5:]
                elif key == "authorizedNif":
                    value = "xxxx"
                else:
                    value = data[anonym_param]
                anonym_params = anonym_params + f"{key}={value}&"

            is_recent_query = await asyncio.to_thread(self._is_cached, url + params)
            if not ignore_cache and is_recent_query:
                _cache = await asyncio.to_thread(self._get_cache, url + params)
                if _cache is not None:
                    _LOGGER.info("CACHED %s", url + anonym_params)
                    return _cache  # type: ignore
                return {}

            try:
                _LOGGER.info("GET %s", url + anonym_params)
                headers = {"Accept-Encoding": "identity"}
                if self._token.get("headers"):
                    headers.update(self._token["headers"])
                timeout = aiohttp.ClientTimeout(total=TIMEOUT)
                async with self._client() as session:
                    async with session.get(
                        url + params,
                        headers=headers,
                        timeout=timeout,
                    ) as reply:
                        # the body is only needed as text to log errors; decoding
                        # it here as well would decode every (large) payload twice
                        if reply.status == 200:
                            try:
                                # decode off the event loop: a full-history
                                # response is several MB of JSON
                                body = await reply.read()
                                json_data = await asyncio.to_thread(json.loads, body)
                                if json_data:
                                    response = json_data
                                    if not ignore_cache:
                                        await asyncio.to_thread(
                                            self._set_cache,
                                            url + params,
                                            response,
                                        )
                                else:
                                    _LOGGER.info("200 OK but empty response")
                                    if not ignore_cache:
                                        await asyncio.to_thread(
                                            self._set_cache, url + params
                                        )
                            except Exception as e:
                                _LOGGER.warning(
                                    "200 OK but failed to parse the response"
                                )
                        elif reply.status == 401 and not refresh_token:
                            response = await self._async_get(
                                url,
                                request_data=data,
                                refresh_token=True,
                                ignore_cache=ignore_cache,
                            )
                        elif reply.status == 429:
                            _LOGGER.warning(
                                "%s with message '%s'",
                                reply.status,
                                await reply.text(),
                            )
                            if not ignore_cache:
                                await asyncio.to_thread(self._set_cache, url + params)
                        elif is_retry:
                            if (url + params) not in self._warned_queries:
                                _LOGGER.warning(
                                    "%s with message '%s'. %s. %s",
                                    reply.status,
                                    await reply.text(),
                                    "Query temporary disabled",
                                    "Future 500 code errors for this query will be silenced until restart",
                                )
                            if not ignore_cache:
                                await asyncio.to_thread(self._set_cache, url + params)
                            self._warned_queries.append(url + params)
                        else:
                            response = await self._async_get(
                                url,
                                request_data,
                                is_retry=True,
                                ignore_cache=ignore_cache,
                            )
            except asyncio.TimeoutError:
                _LOGGER.warning("Timeout at %s", url + anonym_params)
                return {}
            except Exception as e:
                _LOGGER.warning("Exception at %s: %s", url + anonym_params, e)
                return {}
        return response

    async def _async_get_monthly_range(
        self,
        url: str,
        request_data: dict[str, typing.Any],
        start_date: datetime,
        end_date: datetime,
        key: str,
    ) -> list[dict[str, typing.Any]]:
        """Return the ``key`` rows of a monthly range query.

        Some distributors fail (500) any query that includes the first month of
        a contract, which would lose the whole range. If a multi-month query
        brings nothing, ask month by month (newest first) so a broken month only
        loses itself. Rows are returned in chronological order.

        ``request_data`` already carries ``startDate``/``endDate`` in place, so
        the cache key of the range query is unchanged.
        """

        first = start_date.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        last = end_date.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        data = dict(request_data)
        rows = (await self._async_get(url, request_data=data)).get(key, [])
        if rows or first == last:
            return rows

        _LOGGER.info("No data for %s to %s, retrying month by month", first, last)
        months = []
        month = last
        while month >= first:
            months.append(month)
            month -= relativedelta(months=1)

        chunks = []
        for month in months:
            data["startDate"] = data["endDate"] = datetime.strftime(month, "%Y/%m")
            chunks.append((await self._async_get(url, request_data=data)).get(key, []))
        return [row for chunk in reversed(chunks) for row in chunk]

    async def async_get_supplies(
        self, authorized_nif: str | None = None
    ) -> list[Supply]:
        """Datadis 'get_supplies' query."""
        data = {}
        if authorized_nif is not None:
            data["authorizedNif"] = authorized_nif
        response = await self._async_get(
            URL_GET_SUPPLIES, request_data=data, ignore_cache=True
        )
        supplies = []
        tomorrow_str = (datetime.today() + timedelta(days=1)).strftime("%Y/%m/%d")
        for i in response.get("supplies", []):
            if all(k in i for k in GET_SUPPLIES_MANDATORY_FIELDS):
                supplies.append(
                    Supply(
                        cups=i["cups"],
                        date_start=datetime.strptime(
                            (
                                i["validDateFrom"]
                                if i["validDateFrom"] != ""
                                else "1970/01/01"
                            ),
                            "%Y/%m/%d",
                        ),
                        date_end=datetime.strptime(
                            (
                                i["validDateTo"]
                                if i["validDateTo"] != ""
                                else tomorrow_str
                            ),
                            "%Y/%m/%d",
                        ),
                        address=i.get("address", None),
                        postal_code=i.get("postalCode", None),
                        province=i.get("province", None),
                        municipality=i.get("municipality", None),
                        distributor=i.get("distributor", None),
                        point_type=i["pointType"],
                        distributor_code=i["distributorCode"],
                    )
                )
            else:
                _LOGGER.warning(
                    "Weird data structure while fetching supplies data, got %s",
                    response,
                )
        return supplies

    def get_supplies(self, authorized_nif: str | None = None) -> list[Supply]:
        """Datadis 'get_supplies' query (sync wrapper)."""
        return asyncio.run(self.async_get_supplies(authorized_nif=authorized_nif))

    async def async_get_contract_detail(
        self, cups: str, distributor_code: str, authorized_nif: str | None = None
    ) -> list[Contract]:
        """Datadis 'get_contract_detail' query."""
        data = {"cups": cups, "distributorCode": distributor_code}
        if authorized_nif is not None:
            data["authorizedNif"] = authorized_nif
        response = await self._async_get(
            URL_GET_CONTRACT_DETAIL, request_data=data, ignore_cache=True
        )
        contracts = []
        tomorrow_str = (datetime.today() + timedelta(days=1)).strftime("%Y/%m/%d")
        for i in response.get("contract", []):
            if all(k in i for k in GET_CONTRACT_DETAIL_MANDATORY_FIELDS):
                contracts.append(
                    Contract(
                        date_start=datetime.strptime(
                            i["startDate"] if i["startDate"] != "" else "1970/01/01",
                            "%Y/%m/%d",
                        ),
                        date_end=datetime.strptime(
                            i["endDate"] if i["endDate"] != "" else tomorrow_str,
                            "%Y/%m/%d",
                        ),
                        marketer=i["marketer"],
                        distributor_code=distributor_code,
                        power=i["contractedPowerkW"],
                    )
                )
            else:
                _LOGGER.warning(
                    "Weird data structure while fetching contracts data, got %s",
                    response,
                )
        return contracts

    def get_contract_detail(
        self, cups: str, distributor_code: str, authorized_nif: str | None = None
    ) -> list[Contract]:
        """Datadis get_contract_detail query (sync wrapper)."""
        return asyncio.run(
            self.async_get_contract_detail(cups, distributor_code, authorized_nif)
        )

    async def async_get_consumption_data(
        self,
        cups: str,
        distributor_code: str,
        start_date: datetime,
        end_date: datetime,
        measurement_type: str,
        point_type: int,
        authorized_nif: str | None = None,
    ) -> list[Energy]:
        """Datadis 'get_consumption_data' query."""
        start_date = max(start_date, earliest_query_start())
        if start_date > end_date:
            _LOGGER.debug("Skipping consumption query older than Datadis history")
            return []
        data = {
            "cups": cups,
            "distributorCode": distributor_code,
            "startDate": datetime.strftime(start_date, "%Y/%m"),
            "endDate": datetime.strftime(end_date, "%Y/%m"),
            "measurementType": measurement_type,
            "pointType": point_type,
        }
        if authorized_nif is not None:
            data["authorizedNif"] = authorized_nif

        rows = await self._async_get_monthly_range(
            URL_GET_CONSUMPTION_DATA, data, start_date, end_date, "timeCurve"
        )

        # building tens of thousands of records on a first import takes long
        # enough to stall the event loop, so parse in a worker thread
        return await asyncio.to_thread(
            _parse_consumptions, {"timeCurve": rows}, start_date, end_date
        )

    def get_consumption_data(
        self,
        cups: str,
        distributor_code: str,
        start_date: datetime,
        end_date: datetime,
        measurement_type: str,
        point_type: int,
        authorized_nif: str | None = None,
    ) -> list[Energy]:
        """Datadis get_consumption_data query (sync wrapper)."""
        return asyncio.run(
            self.async_get_consumption_data(
                cups,
                distributor_code,
                start_date,
                end_date,
                measurement_type,
                point_type,
                authorized_nif,
            )
        )

    async def async_get_max_power(
        self,
        cups: str,
        distributor_code: str,
        start_date: datetime,
        end_date: datetime,
        authorized_nif: str | None = None,
    ) -> list[Power]:
        """Datadis 'get_max_power' query."""
        start_date = max(start_date, earliest_query_start())
        if start_date > end_date:
            _LOGGER.debug("Skipping max power query older than Datadis history")
            return []
        data = {
            "cups": cups,
            "distributorCode": distributor_code,
            "startDate": datetime.strftime(start_date, "%Y/%m"),
            "endDate": datetime.strftime(end_date, "%Y/%m"),
        }
        if authorized_nif is not None:
            data["authorizedNif"] = authorized_nif
        rows = await self._async_get_monthly_range(
            URL_GET_MAX_POWER, data, start_date, end_date, "maxPower"
        )
        maxpower_values = []
        for i in rows:
            if all(k in i for k in GET_MAX_POWER_MANDATORY_FIELDS):
                maxpower_values.append(
                    Power(
                        datetime=datetime.strptime(
                            f"{i['date']} {i['time']}", "%Y/%m/%d %H:%M"
                        ),
                        value_kw=i["maxPower"],
                    )
                )
            else:
                _LOGGER.warning(
                    "Weird data structure while fetching maximeter data, got %s",
                    i,
                )
        return maxpower_values

    def get_max_power(
        self,
        cups: str,
        distributor_code: str,
        start_date: datetime,
        end_date: datetime,
        authorized_nif: str | None = None,
    ) -> list[Power]:
        """Datadis get_max_power query (sync wrapper)."""
        return asyncio.run(
            self.async_get_max_power(
                cups,
                distributor_code,
                start_date,
                end_date,
                authorized_nif,
            )
        )
