package io.github.p2pact

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test
import java.util.concurrent.CopyOnWriteArrayList

/**
 * The other device is heard (it sends keepalives) but the acks of our parts do not get through, so
 * the old "no word for 10 s" rule never fires. After 10 s without progress the pair is reset: a new
 * boot id for that device, a new session, numbering from 1 on both sides — and delivery goes on.
 */
class StallResetTest : NetTestBase() {
    @Test
    fun stalledPairIsResetAndDeliveryGoesOn() {
        val a = node("Phone")
        val b = node("Mac")
        val logs = CopyOnWriteArrayList<String>()
        a.onLog = { logs.add(it) }
        pair(a, b)
        echo(a, b, "before".toByteArray())

        val boot0 = a.bootOutFor(b.id.addr)
        val shakes = a.handshakes
        a.loseAcksFrom(b.id.addr)
        // the call goes and its result comes back (the device is heard), but the part is never acknowledged
        echo(a, b, "stuck".toByteArray())

        val end = System.currentTimeMillis() + 30_000
        while (a.handshakes == shakes && System.currentTimeMillis() < end) Thread.sleep(50)
        if (a.handshakes == shakes) fail("no new session after a stall; log: $logs")
        assertTrue("stall reset logged: $logs", logs.any { it.contains("stall reset") })
        assertNotEquals("a new boot id for the device", boot0, a.bootOutFor(b.id.addr))
        assertNotEquals(0L, a.bootOutFor(b.id.addr))

        // delivery goes on in both directions, and the pair is not reset again meanwhile
        echo(a, b, "after".toByteArray())
        echo(b, a, "back".toByteArray())
        eventually("nothing left unacknowledged") { a.pendingTo(b.id.addr) == 0 }
        assertEquals("one reset", 1, logs.count { it.contains("stall reset") })
    }
}
