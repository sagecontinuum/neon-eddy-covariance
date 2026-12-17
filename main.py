"""Sage plugin: every half-hour, compute the eddy-covariance fluxes of momentum, sensible heat,
water vapour and CO2 at a NEON tower with eddy4py, from the CSAT3B sonic anemometer, the LI-7200
gas analyser and its sample-flow controller as read from the sage-kafka mirror, and publish them."""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from dataclasses import replace
from typing import Optional, Sequence

import pandas as pd
from confluent_kafka import KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from eddy4py import NeonSite, ProcessingConfig, RunConfig, neon_site, process
from eddy4py.kafka import DEFAULT_REGISTRY_URL, MirrorSource
from neon_sage_edge import KafkaSettings, RegistrySettings, override_host, show_notes
from waggle.plugin import Plugin

from window import (DEFAULT_OUTPUTS, choose_outputs, latest_window, measurements, sensor_coverage,
                    unchecked_gas_fraction, valid_prefix)

log = logging.getLogger("neon-eddy-covariance")

# The schema registry check gives up after 10 s, with one retry, rather than the client's
# defaults of no timeout and 3 retries.
REGISTRY_LIMITS = {"timeout": 10, "max.retries": 1}
# How long to wait for pywaggle to pass a window's values to the node's message broker.
SEND_TIMEOUT_S = 30


class CannotRun(RuntimeError):
    """Something every window needs is unreachable or missing: Kafka, the schema registry or the
    site's metadata. Unlike a problem with one window's data, this ends the plugin, with or without
    --once: Sage reports a plugin as failed only when it exits with a non-zero status."""


class NothingToPublish(Exception):
    """The window had no sonic readings, e.g. because none reached Kafka."""


class NotSent(Exception):
    """The node's message broker didn't take the window's values in time."""


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    mirror = parser.add_argument_group("mirror")
    mirror.add_argument("--kafka", default=os.getenv("MIRROR_BOOTSTRAP", "localhost:9094"),
                        help="the mirror's reader address (default: localhost:9094)")
    mirror.add_argument("--registry-url", default=os.getenv("SCHEMA_REGISTRY_URL", DEFAULT_REGISTRY_URL),
                        help=f"schema registry, to decode the Avro readings (default: {DEFAULT_REGISTRY_URL})")
    mirror.add_argument("--registry-ip", default=os.getenv("SCHEMA_REGISTRY_IP", ""),
                        help="IP address to use for the registry's name, if it doesn't resolve")
    mirror.add_argument("--sonic-source", default="", help="CSAT3B source_id, if the topic carries several")
    mirror.add_argument("--irga-source", default="", help="LI-7200 source_id, if the topic carries several")
    mirror.add_argument("--flow-source", default="",
                        help="sample-flow controller source_id (default: the busiest, the 20 Hz one)")

    site = parser.add_argument_group("site", "Looked up in NEON's locations API; the other options replace "
                                             "NEON's values.")
    site.add_argument("--site", default=os.getenv("NEON_SITE", "CPER"),
                      help="NEON site code (default: CPER); empty to give every value by hand")
    site.add_argument("--height", type=float, help="sonic height above ground [m]")
    site.add_argument("--latitude", type=float, help="site latitude [degrees]")
    site.add_argument("--sonic-azimuth", type=float,
                      help="direction the sonic's transducer array points, clockwise from north [degrees]")
    site.add_argument("--displacement", type=float, help="zero-plane displacement height [m]")
    site.add_argument("--pressure", type=float, help="air pressure for windows without the gas analyser's [Pa]")

    run = parser.add_argument_group("processing")
    run.add_argument("--window-minutes", type=float, default=30,
                     help="averaging period, aligned to the clock (default: 30)")
    run.add_argument("--settle-minutes", type=float, default=5,
                     help="how long after a period ends to wait for late readings before processing it (default: 5)")
    run.add_argument("--once", action="store_true",
                     help="process the latest period and exit, for runs started by a Sage schedule")
    run.add_argument("--sonic-only", action="store_true",
                     help="ignore the gas analyser: momentum and buoyancy flux only")
    run.add_argument("--lag-co2", type=float, help="fixed CO2 lag behind the sonic [s] instead of searching")
    run.add_argument("--lag-h2o", type=float, help="fixed H2O lag behind the sonic [s] instead of searching")

    out = parser.add_argument_group("publishing")
    out.add_argument("--prefix", default="neon.ec", help="start of the published names (default: neon.ec)")
    out.add_argument("--outputs", default=",".join(DEFAULT_OUTPUTS),
                     help=f"comma-separated eddy4py outputs to publish, or all (default: the {len(DEFAULT_OUTPUTS)} "
                          f"in the README)")

    args = parser.parse_args(argv)
    try:
        args.outputs = choose_outputs(args.outputs)
    except ValueError as error:
        parser.error(f"--outputs: {error}")
    if not valid_prefix(args.prefix):
        parser.error("--prefix: use lowercase words of a-z, 0-9 and _ joined by dots, e.g. neon.ec")
    if not args.registry_url:
        parser.error("--registry-url is needed to decode the readings")
    if args.window_minutes <= 0 or (24 * 60) % args.window_minutes:
        parser.error("--window-minutes must divide a day evenly, e.g. 15, 30 or 60")
    if args.settle_minutes < 0:
        parser.error("--settle-minutes can't be negative")
    return args


def connect(args: argparse.Namespace) -> MirrorSource:
    """A reader for the mirror. The registry is tried once here, so that one that can't be reached
    fails the run at once rather than slowly, record by record."""
    registry = RegistrySettings(url=args.registry_url, ip=args.registry_ip, value_format="avro")
    if registry.ip:
        override_host(registry.host, registry.ip)
    try:
        SchemaRegistryClient({**registry.client_config(), **REGISTRY_LIMITS}).get_subjects()
    except Exception as error:
        raise CannotRun(f"Couldn't reach the schema registry at {registry.url}: {error}") from error
    kafka = replace(KafkaSettings.from_env(), bootstrap_servers=args.kafka)
    return MirrorSource.connect(kafka, registry)


def run_config(args: argparse.Namespace) -> RunConfig:
    """eddy4py's settings: the site from NEON's records, with values given here in their place."""
    given = {"measurement_height_m": args.height, "latitude_deg": args.latitude,
             "sonic_azimuth_deg": args.sonic_azimuth, "displacement_height_m": args.displacement,
             "pressure_pa": args.pressure}
    try:
        site = neon_site(args.site) if args.site else NeonSite(site_id="site")
        site = replace(site, **{name: value for name, value in given.items() if value is not None})
        site_config = site.site_config()
    except (OSError, LookupError, ValueError) as error:  # NEON's API unreachable, or a value missing
        raise CannotRun(f"Couldn't describe the site {args.site or '(given by hand)'}: {error}") from error
    log.info("Site: %s", site)
    processing = ProcessingConfig(averaging_period=f"{args.window_minutes:g}min",
                                  fixed_lag_co2_s=args.lag_co2, fixed_lag_h2o_s=args.lag_h2o)
    return RunConfig(site_config, air=site.air_config(), processing=processing)


def compute(mirror: MirrorSource, config: RunConfig, start: pd.Timestamp, end: pd.Timestamp,
            args: argparse.Namespace) -> pd.Series:
    """Read the window's readings and compute its fluxes: eddy4py's results as one row."""
    sources = {"sonic": args.sonic_source, "irga": args.irga_source, "flow_controller": args.flow_source}
    try:
        data = mirror.read_flux_inputs(start, end, sampling_rate_hz=config.site.sampling_rate_hz,
                                       gas_analyser=not args.sonic_only, flow_controller=not args.sonic_only,
                                       source_ids={sensor: source for sensor, source in sources.items() if source})
    except KafkaException as error:  # e.g. nothing listening at the address, or its name doesn't resolve
        raise CannotRun(f"Couldn't read from Kafka at {args.kafka}: {error}") from error
    log.info("Readings: %s", ", ".join(f"{sensor} {100 * share:.1f}%"
                                       for sensor, share in sensor_coverage(data).items()))
    unchecked = unchecked_gas_fraction(data)
    if unchecked > 0.001:
        log.warning("%.1f%% of the window has gas-analyser data but no sample-flow reading; gaps over 1 s "
                    "are dropped, since a validation can't be ruled out there.", 100 * unchecked)
    results = process(data, config)
    if results.empty or results.iloc[0]["n_samples"] == 0:
        raise NothingToPublish("no sonic readings in the window")
    return results.iloc[0]


def publish(plugin: Plugin, row: pd.Series, start: pd.Timestamp, end: pd.Timestamp,
            args: argparse.Namespace) -> None:
    """Publish the chosen outputs, timestamped at the window's end."""
    meta = {"window_start": start.isoformat(), "window_end": end.isoformat(),
            "window_minutes": f"{args.window_minutes:g}"}
    values, missing = measurements(row, args.outputs, args.prefix, meta)
    timestamp = int(end.value)  # nanoseconds since the epoch, as pywaggle expects
    for value in values:
        plugin.publish(value.name, value.value, timestamp=timestamp, meta=value.meta)
    log.info("Window %s to %s: %.1f%% of samples valid; u* %.3f m s-1, H %.1f W m-2, LE %.1f W m-2, "
             "CO2 flux %.2f umol m-2 s-1. Published %d values.", start, end, 100 * row["valid_fraction"],
             row["friction_velocity"], row["sensible_heat_flux"], row["latent_heat_flux"], row["co2_flux"],
             len(values))
    if missing:
        log.warning("No value this window for %s.", ", ".join(missing))


def send(row: pd.Series, start: pd.Timestamp, end: pd.Timestamp, args: argparse.Namespace) -> None:
    """Publish the window's values over a connection to the node's message broker opened just for
    them, and don't close it before pywaggle has passed them all on.

    pywaggle sends from a background thread. Its connection goes stale while idle (the broker drops
    it after missed heartbeats, which pywaggle only answers while sending), and a value whose send
    fails is retried on a new connection only until the plugin starts closing. After that it is lost
    without an error. Opening the connection late keeps it fresh; waiting for the queue to empty
    lets pywaggle reconnect if it must."""
    with Plugin() as plugin:
        publish(plugin, row, start, end, args)
        if os.getenv("PYWAGGLE_LOG_DIR") is not None:
            return  # testing: the values went to a local file, and there is no broker to wait for
        deadline = time.monotonic() + SEND_TIMEOUT_S
        while not plugin.send.empty() and time.monotonic() < deadline:  # pywaggle 0.56's outgoing queue
            time.sleep(0.1)
        unsent = plugin.send.qsize()
    if unsent:
        raise NotSent(f"{unsent} values weren't taken by the node's message broker within {SEND_TIMEOUT_S} s")


def sleep_until(moment: pd.Timestamp) -> None:
    wait = (moment - pd.Timestamp.now(tz="UTC")).total_seconds()
    if wait > 0:
        time.sleep(wait)


def run(args: argparse.Namespace) -> int:
    """Process the latest period, then each one after it, or only the one with --once. Returns the
    exit status; raises CannotRun if Kafka, the registry or the site's metadata can't be had."""
    period, settle = pd.Timedelta(minutes=args.window_minutes), pd.Timedelta(minutes=args.settle_minutes)
    with connect(args) as mirror:
        config = run_config(args)
        start, end = latest_window(pd.Timestamp.now(tz="UTC"), args.window_minutes)
        while True:
            if pd.Timestamp.now(tz="UTC") < end + settle:
                log.info("Waiting until %s for late readings of %s to %s.", end + settle, start, end)
                sleep_until(end + settle)
            status = 0
            try:
                send(compute(mirror, config, start, end, args), start, end, args)
            except CannotRun:
                raise
            except NothingToPublish as error:  # without --once, the next window may have data again
                log.error("Nothing to publish for %s to %s: %s.", start, end, error)
                status = 1
            except NotSent as error:
                log.error("Values for %s to %s were lost: %s.", start, end, error)
                status = 1
            except Exception:  # any other bad window, e.g. unexpected data, must not end the plugin
                log.exception("Couldn't process %s to %s.", start, end)
                status = 1
            if args.once:
                return status
            start, end = end, end + period  # the next period, even if this one took longer than a period


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    for http_logger in ("httpx", "httpx2", "httpcore", "httpcore2"):  # the registry client logs every request
        logging.getLogger(http_logger).setLevel(logging.WARNING)
    show_notes()  # print neon_sage_edge's notes, e.g. records it couldn't deserialize
    try:
        return run(args)
    except CannotRun as error:
        log.error("%s", error)
        return 1


if __name__ == "__main__":
    sys.exit(main())
