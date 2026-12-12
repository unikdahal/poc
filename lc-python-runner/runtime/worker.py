"""Guest code. All results, including these protocol bytes, are untrusted."""
import importlib
import json
import os
import re
import struct
import sys

import pyarrow as pa


def data_type(name):
    decimal = re.fullmatch(r"decimal\((\d+),(\d+)\)", name)
    if decimal:
        return pa.decimal128(*map(int, decimal.groups()))
    return {
        "boolean": pa.bool_(), "byte": pa.int8(), "short": pa.int16(),
        "integer": pa.int32(), "long": pa.int64(), "float": pa.float32(),
        "double": pa.float64(), "string": pa.string(), "binary": pa.binary(),
        "date": pa.date32(), "timestamp": pa.timestamp("us", tz="UTC"),
        "timestamp_ntz": pa.timestamp("us"),
    }[name]


def batch_from(stream):
    with pa.ipc.open_stream(stream) as reader:
        batch = reader.read_next_batch()
        if next(reader, None) is not None:
            raise ValueError("expected one batch per chunk")
        return batch


def chunks(stream, reply):
    while True:
        command = stream.read(1)
        if command == b"E":
            return
        if command != b"B":
            raise ValueError("expected group chunk")
        batch = batch_from(stream)
        reply.write(b"+")
        reply.flush()
        yield batch


def respond(reply, schema, result, rows):
    if isinstance(result, dict):
        if list(result) != schema.names:
            raise ValueError("wrong result fields or order")
        result = pa.RecordBatch.from_pydict(result, schema=schema)
    if not isinstance(result, pa.RecordBatch):
        raise TypeError("return a pyarrow.RecordBatch or a dict of columns")
    if not result.schema.equals(schema, check_metadata=False):
        # RecordBatch.from_arrays infers all fields nullable. Check values below.
        if result.schema.names != schema.names or result.schema.types != schema.types:
            raise TypeError(f"expected {schema}, got {result.schema}")
    if result.num_rows != rows:
        raise ValueError(f"expected {rows} rows, got {result.num_rows}")
    reply.write(struct.pack("!i", rows))
    bitmap_size = (rows + 7) // 8
    for field, array in zip(schema, result.columns):
        if not field.nullable and array.null_count:
            raise ValueError(f"unexpected null in {field.name}")
        if array.offset:
            array = pa.concat_arrays([array])  # rebase slices, including validity bits
        buffers = array.buffers()
        validity = buffers[0]
        reply.write(b"\xff" * bitmap_size if validity is None else validity.slice(0, bitmap_size))
        if len(buffers) == 3:
            offsets = buffers[1].slice(0, (rows + 1) * 4)
            reply.write(offsets)
            size = struct.unpack_from("<i", offsets, rows * 4)[0]
        else:
            size = (rows * field.type.bit_width + 7) // 8
        if size:
            reply.write(buffers[-1].slice(0, size))
    reply.flush()


def run(stream, reply):
    request = json.loads(stream.readline(1024 * 1024))
    if request["v"] != 1:
        raise ValueError("unsupported protocol")
    module, name = request["name"].split(".")
    fn = getattr(importlib.import_module(module), name)
    schema = pa.schema([pa.field(f["name"], data_type(f["type"]), f["nullable"])
                        for f in request["output"]["fields"]])
    while True:
        command = stream.read(1)
        if command in (b"", b"Q"):
            return
        if command == b"B" and not request["summary"]:
            batch = batch_from(stream)
            respond(reply, schema, fn(batch), batch.num_rows)
        elif command == b"G" and request["summary"]:
            group = chunks(stream, reply)
            result = fn(group)
            # Functions such as first() need not consume the entire group.
            for _ in group:
                pass
            respond(reply, schema, result, 1)
        else:
            raise ValueError("unexpected worker command")


if __name__ == "__main__":
    # Both Python print and native writes to fd 1 go to diagnostics.
    with os.fdopen(os.dup(1), "wb") as protocol:
        os.dup2(2, 1)
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "modules"))
        run(sys.stdin.buffer, protocol)
