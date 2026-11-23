package io.github.p2pact

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import java.util.PriorityQueue
import kotlin.random.Random

class DeliveryTest {
    private class InFlight(val at: Long, val to: Int, val plain: ByteArray)

    /** run moves messages between two delivery states over an emulated link with loss and jitter. */
    private fun run(loss: Double, reliable: Boolean, msgs: List<Pair<Long, ByteArray>>, seed: Int = 1): List<Pair<Long, ByteArray>> {
        val rnd = Random(seed)
        val a = Delivery()
        val b = Delivery()
        a.reliable = reliable
        b.reliable = reliable
        for ((st, m) in msgs) a.push(m, false, st)
        val got = ArrayList<Pair<Long, ByteArray>>()
        val wire = PriorityQueue<InFlight>(compareBy { it.at })
        var now = SEC
        val end = now + 120 * SEC
        while (now < end && got.size < msgs.size) {
            for ((i, d) in listOf(a, b).withIndex()) {
                while (true) {
                    val p = d.nextPacket(now, false) ?: break
                    if (rnd.nextDouble() >= loss) wire.add(InFlight(now + 10 * MS + rnd.nextLong(5 * MS), 1 - i, p.plain))
                }
            }
            while (wire.isNotEmpty() && wire.peek().at <= now) {
                val f = wire.poll()
                val ok = if (f.to == 1) b.receive(now, f.plain) { m, _, st -> got.add(st to m) } else a.receive(now, f.plain) { _, _, _ -> }
                assertTrue(ok)
            }
            now += MS
        }
        return got
    }

    private fun message(i: Int, size: Int) = ByteArray(size) { (i * 31 + it).toByte() }

    @Test
    fun inOrderWithoutLoss() {
        val msgs = (1..50).map { 0L to message(it, 100 + it * 97) }
        val got = run(0.0, false, msgs)
        assertEquals(msgs.size, got.size)
        for (i in msgs.indices) assertArrayEquals(msgs[i].second, got[i].second)
    }

    @Test
    fun lossAndLongMessages() {
        val msgs = (1..30).map { (it % 3).toLong() to message(it, if (it % 5 == 0) 40_000 else 300) }
        val got = run(0.2, false, msgs)
        assertEquals(msgs.size, got.size)
        for (st in 0L..2L) { // each stream in the order sent
            val want = msgs.filter { it.first == st }.map { it.second.hex() }
            assertEquals(want, got.filter { it.first == st }.map { it.second.hex() })
        }
    }

    @Test
    fun reliableRoad() {
        val msgs = (1..20).map { 1L to message(it, 5000) }
        assertEquals(msgs.size, run(0.0, true, msgs).size)
    }

    @Test
    fun ackRangesFitTheBudget() {
        val d = Delivery()
        // every other part arrives: many ranges above the first gap
        for (seq in 2L..400L step 2) {
            val b = Bytes()
            b.byte(F_MSG)
            b.uvarint(seq)
            b.bytes(byteArrayOf(1))
            d.receive(SEC, b.toByteArray()) { _, _, _ -> }
        }
        val p = d.nextPacket(SEC, true)!!.plain
        assertTrue(p.size <= 1 + ACK_BUDGET)
        val r = VarReader(p, 1)
        assertEquals(0L, r.uvarint()) // nothing in order yet
        assertTrue(r.uvarint() > 5)
    }

    @Test
    fun resetRenumbersFromOne() {
        val a = Delivery()
        a.push(ByteArray(10), false, 2)
        a.nextPacket(SEC, false)
        a.push(ByteArray(10), false, 2)
        a.reset()
        assertEquals(2, a.queue.size)
        assertEquals(1L, a.queue[0].seq)
        assertEquals(1L, a.queue[0].num)
        assertEquals(2L, a.queue[1].num)
    }

    @Test
    fun malformedIsRefused() {
        val d = Delivery()
        assertEquals(false, d.receive(SEC, ByteArray(0)) { _, _, _ -> })
        assertEquals(false, d.receive(SEC, byteArrayOf(F_ACK.toByte(), 0x80.toByte())) { _, _, _ -> })
    }

    /**
     * The other device restarted: our unacknowledged calls go again, renumbered; replies to its
     * old calls are dropped (they would answer its new calls with the same ids), and the path is
     * measured afresh.
     */
    @Test
    fun resetDropsReplies() {
        val a = Delivery()
        a.push("call".toByteArray(), false, 1)
        a.push("reply".toByteArray(), false, 2, reply = true)
        a.push("queued reply".toByteArray(), false, 2, reply = true)
        a.nextPacket(SEC, false)
        a.nextPacket(SEC, false)
        a.srtt = 80 * MS; a.minRTT = 60 * MS; a.bw = 1e6; a.cwnd = 100.0
        a.reset()
        assertEquals(1, a.queue.size)
        assertEquals("call", String(a.queue[0].data))
        assertEquals(1L, a.queue[0].seq)
        assertEquals(1L, a.queue[0].num)
        assertEquals(2L, a.next)
        assertEquals(0L, a.srtt)
        assertEquals(0L, a.minRTT)
        assertEquals(0.0, a.bw, 0.0)
        assertEquals(CWND_START, a.cwnd, 0.0)
    }

    /**
     * A lost part with more than GOT_MAX parts sent after it: the receiver must still take the
     * part its gap waits for, and the sender must not run GOT_MAX past it. Before, the receiver
     * bounded the number of parts held above the gap: once GOT_MAX arrived it dropped every copy
     * of the missing part, and delivery stopped for good while the session stayed alive.
     */
    @Test
    fun gapPastGotMax() {
        val a = Delivery()
        val b = Delivery()
        a.reliable = true // like TCP: no fast retransmit, the gap waits for the timer
        val n = GOT_MAX + 2000
        for (i in 0 until n) a.push("m$i".toByteArray(), false, 0)
        val got = ArrayList<String>()
        var now = SEC
        var dropped = false
        var step = 0
        while (step++ < 20000 && got.size < n) {
            now += 5 * MS
            for (i in 0 until 256) {
                val p = a.nextPacket(now, false) ?: break
                if (!dropped) { // the first copy of part 1 is lost
                    dropped = true
                    continue
                }
                assertTrue(b.receive(now, p.plain) { m, _, _ -> got.add(String(m)) })
                assertTrue("receiver holds ${b.got.size} parts", b.got.size <= GOT_MAX + 1)
            }
            while (true) {
                val p = b.nextPacket(now, true) ?: break
                if (p.plain.size <= 1) break
                a.receive(now, p.plain) { _, _, _ -> }
                if (b.ackDue == 0L) break
            }
        }
        assertEquals("recvAck=${b.recvAck} got=${b.got.size} inflight=${a.inflight.size} queue=${a.queue.size}", n, got.size)
        for ((i, m) in got.withIndex()) assertEquals("m$i", m)
    }

    /**
     * The receiver alone (an old sender runs ahead): the part at recvAck is taken even with
     * GOT_MAX-1 parts held above it, and a part GOT_MAX past it is dropped.
     */
    @Test
    fun receiveWindow() {
        val a = Delivery()
        val b = Delivery()
        a.reliable = true
        for (i in 0 until GOT_MAX + 1) a.push(byteArrayOf(i.toByte()), false, 0)
        val pkts = ArrayList<ByteArray>()
        val now = SEC
        while (pkts.size < GOT_MAX + 1) {
            val p = a.nextPacket(now, false)
            if (p == null) { // the window: let everything sent so far count as acked
                a.inflight.clear()
                a.inflightBytes = 0
                continue
            }
            pkts.add(p.plain)
        }
        var n = 0
        for (p in pkts.drop(1)) b.receive(now, p) { _, _, _ -> n++ }
        assertEquals("held ${b.got.size}, recvAck ${b.recvAck}", GOT_MAX - 1, b.got.size)
        assertEquals(1L, b.recvAck)
        b.receive(now, pkts[0]) { _, _, _ -> n++ }
        assertEquals((GOT_MAX + 1).toLong(), b.recvAck)
        assertEquals(GOT_MAX, n)
    }

    /**
     * A timeout fired by a queue, not a loss: the ack of the first copy comes just after the
     * retransmission. It must not mark the parts sent between the copies lost, and it is a
     * round-trip sample, so the timer catches up with the queue (spec §5).
     */
    @Test
    fun ackOfAnEarlierCopyAfterATimeout() {
        val a = Delivery()
        val b = Delivery()
        val t0 = SEC
        fun exchange(at: Long, vararg pkts: ByteArray) {
            for (p in pkts) b.receive(at, p) { _, _, _ -> }
            val ack = b.nextPacket(at, true)!!.plain
            a.receive(at + MS, ack) { _, _, _ -> }
        }
        a.push("first".toByteArray(), false, 1) // a round-trip sample: 60 ms
        exchange(t0 + 59 * MS, a.nextPacket(t0, false)!!.plain)
        assertEquals(60 * MS, a.minRTT)
        val sent = t0 + 100 * MS
        val pkts = ArrayList<ByteArray>()
        for (i in 0 until 5) {
            a.push("queued".toByteArray(), false, 1)
            pkts.add(a.nextPacket(sent, false)!!.plain)
        }
        val at = sent + a.timeout(a.inflight[2]!!, 0)
        assertTrue("no retransmission on timeout", a.nextPacket(at, false)!!.retry)
        val srtt = a.srtt
        exchange(at + MS, pkts[0]) // the first copy, late behind a queue
        assertEquals(null, a.inflight[2L])
        for ((seq, p) in a.inflight) assertTrue("part $seq taken as lost", p.sent != 0L)
        assertTrue("no round-trip sample from the ack", a.srtt > srtt)
    }
}
