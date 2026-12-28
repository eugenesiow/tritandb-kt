// Generates golden files for the Rust port (crates/tritan-codec/tests/legacy_golden.rs).
// Compiled with kotlinc 1.1.3 together with BufferWriter.kt, Compressor.kt and
// CompressorFlatChunk.kt, and run on JDK 8. See .github/workflows/legacy-golden.yml.
//
// For each case it writes <case>.input ("columns N", then "ts hex hex ...") and <case>.tsc plus
// <case>.tsc.idx, produced by the unmodified legacy CompressorFlatChunk with a chunk size larger
// than the data (a single block).

import com.tritandb.engine.tsc.CompressorFlatChunk
import java.io.File

var seed = 0x2545F4914F6CDD1DL
fun nextRand(): Long { seed = seed * 6364136223846793005L + 1442695040888963407L; return seed ushr 11 }
fun bits(d: Double): Long = java.lang.Double.doubleToRawLongBits(d)

fun gen(dir: File, name: String, columns: Int, n: Int, row: (Int) -> Pair<Long, LongArray>) {
    val rows = (0 until n).map(row)
    val sb = StringBuilder("columns $columns\n")
    for ((ts, vals) in rows) {
        sb.append(ts)
        for (v in vals) sb.append(' ').append(java.lang.Long.toHexString(v))
        sb.append('\n')
    }
    File(dir, "$name.input").writeText(sb.toString())
    val c = CompressorFlatChunk(File(dir, "$name.tsc").path, columns, 1 shl 24)
    for ((ts, vals) in rows) c.addRow(ts, vals.toList())
    c.close()
}

fun main(args: Array<String>) {
    val dir = File(args[0]); dir.mkdirs()
    val t0 = 1496331968000L
    gen(dir, "periodic_1col", 1, 1000) { i -> Pair(t0 + i * 1000L, longArrayOf(bits(20.0 + (i % 7) * 0.5))) }
    gen(dir, "jitter_ms_3col", 3, 2000) { i ->
        Pair(t0 + i * 1000L + (nextRand() % 50) - 25,
             longArrayOf(bits(20.0 + (nextRand() % 1000) / 100.0), bits(55.5), bits((nextRand() % 100000) / 7.0)))
    }
    var t = t0
    gen(dir, "uneven_buckets_2col", 2, 1500) { i ->
        t += when (i % 5) { 0 -> 0L; 1 -> 7L; 2 -> 5_000_000L; 3 -> 3_000_000_000L; else -> 100_000_000_000L }
        Pair(t, longArrayOf(bits(i * 0.1), bits(-i * 1.0e-3)))
    }
    val specials = doubleArrayOf(0.0, -0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
        java.lang.Double.MIN_VALUE, java.lang.Double.MAX_VALUE, 1.0, -1.0, 3.141592653589793)
    gen(dir, "special_values_2col", 2, 500) { i ->
        Pair(t0 + i * 10L, longArrayOf(bits(specials[i % specials.size]), nextRand() xor (nextRand() shl 11)))
    }
    gen(dir, "out_of_order_1col", 1, 800) { i ->
        Pair(t0 + i * 100L - (if (i % 9 == 0) 250L else 0L), longArrayOf(bits(Math.sin(i / 10.0))))
    }
    gen(dir, "constant_4col", 4, 300) { i -> Pair(t0 + i * 60_000L, longArrayOf(bits(1.0), bits(2.0), bits(3.0), bits(4.0))) }
    gen(dir, "single_row", 3, 1) { _ -> Pair(t0, longArrayOf(bits(1.5), bits(2.5), bits(3.5))) }
}
