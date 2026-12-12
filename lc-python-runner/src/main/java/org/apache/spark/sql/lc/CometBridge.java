package org.apache.spark.sql.lc;

import org.apache.comet.shaded.arrow.vector.VectorSchemaRoot;
import org.apache.comet.shaded.arrow.vector.types.pojo.Schema;
import org.apache.spark.sql.comet.execution.arrow.ArrowWriter;
import org.apache.spark.sql.comet.util.Utils;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;

// Comet 1.2 relocates Arrow in JVM descriptors but leaves its ScalaSignature unshaded.
// Compile these calls against the actual descriptors, never cast one Arrow vector to another.
public final class CometBridge {
    public static Schema schema(StructType type) {
        return Utils.toArrowSchema(type, "UTC");
    }

    public static void copy(ColumnarBatch batch, int start, int count, VectorSchemaRoot target) {
        ArrowWriter writer = ArrowWriter.create(target, count);
        writer.writeColumns(batch, start, count);
        writer.finish();
    }

    public static long allocatedBytes() {
        return org.apache.comet.package$.MODULE$.CometArrowAllocator().getAllocatedMemory();
    }
}
