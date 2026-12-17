"""Whole-page delivery over ADBC Flight SQL 1.9 and PyArrow 19.

The trusted resolver returns an authenticated endpoint and fresh bearer token
for the same principal, tenant and policy on every attempt. Use one consumer
per request. The callback must commit idempotently by (request_id, page).
"""
import random
import struct
import time
from urllib.parse import urlsplit
from uuid import UUID

import adbc_driver_flightsql.dbapi as flightsql
import adbc_driver_manager as adbc
import pyarrow.flight as flight


def deliver(resolve, request_id: UUID, sql: str, consume, *, attempts=5, rpc_seconds=90,
            loopback_test=False):
    """Return the durable next page. Application callback failures propagate immediately."""
    if not isinstance(request_id, UUID) or not 1 <= attempts <= 12 or not 1 <= rpc_seconds <= 600:
        raise ValueError("Invalid request or retry budget")
    pending = None
    expected = None
    for attempt in range(attempts):
        uri, token = resolve()
        endpoint = urlsplit(uri)
        local = loopback_test and endpoint.scheme == "grpc" and endpoint.hostname == "127.0.0.1"
        if (not local and endpoint.scheme != "grpc+tls") or not endpoint.hostname or any(
                (endpoint.username, endpoint.password, endpoint.path, endpoint.query, endpoint.fragment)):
            raise ValueError("Expected a trusted TLS Flight authority")
        if not token or not token.isascii() or any(ch.isspace() for ch in token):
            raise ValueError("Invalid bearer token")
        auth = "Bearer " + token
        call = flight.FlightCallOptions(timeout=rpc_seconds,
                                        headers=[(b"authorization", auth.encode())])
        options = {"adbc.flight.sql.authorization_header": auth,
                   "adbc.flight.sql.rpc.call_header.x-ha-request-id": str(request_id),
                   "adbc.flight.sql.rpc.timeout_seconds.query": str(rpc_seconds),
                   "adbc.flight.sql.rpc.timeout_seconds.fetch": str(rpc_seconds)}
        in_callback = False
        try:
            with flight.FlightClient(uri) as control:
                def action(name, suffix=b""):
                    request = flight.Action(name, request_id.bytes + suffix)
                    response, = control.do_action(request, options=call)
                    return bytes(response.body)

                def acknowledge(page):
                    next_page, = struct.unpack(">i", action("ha.ack.v1", struct.pack(">i", page)))
                    if next_page != page + 1:
                        raise RuntimeError("Concurrent consumer advanced the durable cursor")
                    return next_page

                if pending is not None:
                    # The consumer committed but the server or its reply may have died.
                    expected = acknowledge(pending)
                    pending = None
                with flightsql.connect(uri, db_kwargs=options, autocommit=True) as connection:
                    with connection.cursor() as cursor:
                        cursor.execute(sql)
                        layout = action("ha.cursor.v1")
                        page, count = struct.unpack_from(">ii", layout)
                        if not 0 <= page <= count <= 32768 or len(layout) != 8 + 4 * (count - page):
                            raise RuntimeError("Invalid page layout")
                        if expected is not None and page != expected:
                            raise RuntimeError("Cursor changed after reconnect")
                        first = page
                        with cursor.fetch_record_batch() as batches:
                            for batch in batches:
                                if page >= count or batch.num_rows != struct.unpack_from(
                                        ">i", layout, 8 + 4 * (page - first))[0]:
                                    raise RuntimeError("ADBC batch boundaries changed")
                                in_callback = True
                                consume(request_id, page, batch)
                                in_callback = False
                                pending = page
                                expected = page = acknowledge(page)
                                pending = None
                        if page != count:
                            raise RuntimeError("Incomplete ADBC result")
                        return page
        except (flight.FlightUnavailableError, flight.FlightTimedOutError, OSError,
                adbc.OperationalError, adbc.InterfaceError):
            if in_callback or attempt + 1 == attempts:
                raise
            time.sleep(random.uniform(0.05, min(2.0, 0.2 * 2 ** attempt)))
