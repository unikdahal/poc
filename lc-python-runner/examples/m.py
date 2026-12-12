import pyarrow as pa
import pyarrow.compute as pc


def score(batch):
    x = pc.cast(batch.column(0), pa.int64())
    return {"x": pc.add(x, 1), "valid": pc.greater(x, 1),
            "label": pc.cast(x, pa.string())}


def combine(batch):
    return {"x": pc.add(batch.column(0), batch.column(1))}


def width(batch):
    return {"x": [batch.num_columns] * batch.num_rows}


def total(batches):
    value = 0
    for batch in batches:
        value += pc.sum(batch.column(0)).as_py() or 0
    return {"x": [value]}


def first(batches):
    return {"x": [next(batches).column(0)[0].as_py()]}


def bad(batch):
    print("before failure", flush=True)
    raise RuntimeError("function failed")


def wrong(batch):
    return {"x": []}


def echo(batch):
    return {"x": batch.column(0)}


def sleep(batch):
    import time
    time.sleep(600)


def fields(batch):
    return {"x": batch.column(0), "text": batch.column(1),
            "flag": batch.column(2), "amount": batch.column(3)}


def scrubbed(batch):
    import struct
    values = batch.column(0)
    # Even direct buffer inspection must not reveal stale fixed-width null slots.
    for i, value in enumerate(values):
        if not value.is_valid:
            assert struct.unpack_from("<q", values.buffers()[1], i * 8)[0] == 0
    return {"x": values}
