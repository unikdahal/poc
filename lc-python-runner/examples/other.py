import pyarrow.compute as pc


def double(batch):
    return {"x": pc.multiply(batch.column(0), 2)}
