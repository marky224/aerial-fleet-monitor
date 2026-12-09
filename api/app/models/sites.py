"""Site models for /v1/sites/* (API.md §5).

Four endpoints:
- GET /v1/sites           -> SiteListResponse / SiteListItem
- GET /v1/sites/{icao}    -> SiteDetail (composes SiteWeather)
- GET /v1/sites/{icao}/sla -> SiteSla (composes SparklinePoint)
- GET /v1/sites/{icao}/{inbound,outbound} -> SiteFlightListResponse / FlightSummary

Shared Literals (FlightCategory, FlightStatus, SlaPeriod, WeatherImpact)
live in `models/common.py`.
"""

from __future__ import annotations

from datetime import date, datetime

from pydantic import BaseModel, Field

from app.models.common import FlightCategory, FlightStatus, SlaPeriod, WeatherImpact


class SiteListItem(BaseModel):
    """One row of GET /v1/sites."""

    icao: str = Field(description="4-char ICAO identifier (e.g. 'KSFO').")
    iata: str | None = Field(description="3-char IATA code if assigned (e.g. 'SFO').")
    name: str = Field(description="Airport name from the FAA registry.")
    state: str = Field(description="2-char US state postal abbreviation.")
    customer_regions: list[str] = Field(
        description="Customer regions this site covers (subset of {west, east, all})."
    )
    is_in_scope: bool = Field(
        description="True if the caller's Scope grants read access to this site."
    )


class SiteListResponse(BaseModel):
    """Response for GET /v1/sites."""

    items: list[SiteListItem] = Field(description="One entry per watched airport.")
    count: int = Field(description="Length of `items`.")


class SiteWeather(BaseModel):
    """Weather attached to a SiteDetail.

    Sourced from app.airport_conditions (refreshed every 5 min by the
    noaa_weather asset).
    """

    metar_raw: str = Field(description="Raw METAR text as published by the station.")
    metar_plain_english: str | None = Field(
        description="Plain-English METAR translation. Always null in v1."
    )
    flight_category: FlightCategory = Field(
        description="FAA flight category derived from ceiling + visibility."
    )
    wind_kt: int | None = Field(description="Wind speed in knots, null if calm or unreported.")
    visibility_sm: float | None = Field(description="Prevailing visibility in statute miles.")
    ceiling_ft: int | None = Field(
        description="Ceiling above ground in feet. Null when CAVU (no ceiling layer)."
    )
    observed_at: datetime = Field(description="UTC timestamp of the METAR observation.")


class SiteDetail(BaseModel):
    """Response for GET /v1/sites/{icao}."""

    icao: str = Field(description="4-char ICAO identifier.")
    iata: str | None = Field(description="3-char IATA code if assigned.")
    name: str = Field(description="Airport name from the FAA registry.")
    city: str | None = Field(description="Nearest associated city.")
    state: str = Field(description="2-char US state postal abbreviation.")
    lat: float = Field(ge=-90, le=90, description="Latitude in decimal degrees (WGS84).")
    lon: float = Field(ge=-180, le=180, description="Longitude in decimal degrees (WGS84).")
    elevation_ft: int | None = Field(description="Field elevation above MSL in feet.")
    timezone: str | None = Field(
        description=(
            "IANA timezone (e.g. 'America/Los_Angeles'). Always null in v1 — "
            "ref.airports.timezone backfill lands in a later phase."
        )
    )
    weather: SiteWeather | None = Field(
        description="Most recent weather observation, or null if the station hasn't reported."
    )
    inbound_count_60m: int = Field(description="Aircraft inbound within the next 60 minutes.")
    outbound_count_60m: int = Field(
        description="Aircraft that departed within the last 60 minutes."
    )
    active_case_count: int = Field(
        description="Open AFM cases against this site. Always 0 until Phase 05."
    )
    customer_regions: list[str] = Field(
        description="Customer regions this site covers (subset of {west, east, all})."
    )


class SparklinePoint(BaseModel):
    """One day of an SLA scorecard's 7-day trend line."""

    day: date = Field(description="Calendar day this point represents (UTC).")
    on_time_pct: float | None = Field(
        description="On-time percentage for that day (0-100). Always null in v1; not computed."
    )
    avg_delay_min: float | None = Field(
        description="Average delay in minutes for that day. Always null in v1; not computed."
    )


class SiteSla(BaseModel):
    """Response for GET /v1/sites/{icao}/sla.

    The inbound and outbound counts are always 0 and the on-time and
    delay fields always null in v1: nothing computes them. `weather_impact`
    and `flight_category` come from the site's current weather. The shape
    stays so the dashboard renders the scorecard with a no-data fallback.
    """

    icao: str = Field(description="4-char ICAO identifier.")
    period: SlaPeriod = Field(description="Aggregation window (echoed from the query param).")
    inbound_count: int = Field(
        description="Inbound arrivals in `period`. Always 0 in v1; not computed."
    )
    outbound_count: int = Field(
        description="Outbound departures in `period`. Always 0 in v1; not computed."
    )
    on_time_arrival_pct: float | None = Field(
        description="Arrival on-time percentage (0-100). Always null in v1; not computed."
    )
    on_time_departure_pct: float | None = Field(
        description="Departure on-time percentage (0-100). Always null in v1; not computed."
    )
    avg_arrival_delay_min: float | None = Field(
        description="Average arrival delay in minutes. Always null in v1; not computed."
    )
    avg_departure_delay_min: float | None = Field(
        description="Average departure delay in minutes. Always null in v1; not computed."
    )
    weather_impact: WeatherImpact = Field(
        description=(
            "Qualitative weather-impact bucket. In v1 this is derived from the "
            "current flight_category (LIFR -> high, IFR -> medium, otherwise low)."
        )
    )
    flight_category: FlightCategory = Field(description="Current FAA flight category at this site.")
    active_cases: int = Field(description="Open AFM cases. Always 0 until Phase 05.")
    sparkline_7d: list[SparklinePoint] = Field(
        description="Seven daily points for trend rendering. Empty list in v1."
    )


class FlightSummary(BaseModel):
    """One row of GET /v1/sites/{icao}/{inbound,outbound}.

    `eta_minutes` is always null and `status` always 'unknown' in v1.
    `origin_icao` and `destination_icao` come from app.current_positions,
    which the OpenSky ingest leaves null (flight_plan_enrichment writes
    app.flight_plans, which this endpoint does not read).
    """

    icao24: str = Field(description="Lowercase 24-bit ICAO transponder address.")
    callsign: str | None = Field(description="Mode S callsign.")
    origin_icao: str | None = Field(
        description=(
            "Departure airport ICAO from app.current_positions; always null in v1 "
            "(the OpenSky ingest leaves it null)."
        )
    )
    destination_icao: str | None = Field(
        description=(
            "Arrival airport ICAO from app.current_positions; always null in v1 "
            "(the OpenSky ingest leaves it null)."
        )
    )
    eta_minutes: int | None = Field(description="Estimated minutes to destination. Null in v1.")
    status: FlightStatus = Field(
        description="Flight lifecycle status. Always 'unknown' in v1: nothing computes it."
    )
    aircraft_type: str | None = Field(description="ICAO type code (e.g. 'B738') from the registry.")


class SiteFlightListResponse(BaseModel):
    """Response for GET /v1/sites/{icao}/{inbound,outbound}."""

    items: list[FlightSummary] = Field(description="One entry per matching aircraft.")
    count: int = Field(description="Length of `items`.")
