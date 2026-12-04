package io.github.p2pact

import java.io.File
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.FutureTask
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger

private const val TS_SKEW = 120 * SEC // an older handshake start is a replay: drop it
private const val INIT_EVERY = SEC // handshake retry while unanswered
private const val AUTO_CONNECT = 30 * SEC // how often to try known devices without a session
private const val ALIVE_FOR = 60 * SEC // a road is alive if something arrived on it within this time
private const val SESSION_IDLE = 180 * SEC

/** keepaliveGap: how long a live road may stay quiet before a keepalive goes on it; tests shorten it. */
@Volatile internal var keepaliveGap = 25 * SEC

/** probeEvery: how often the direct roads are tried while a session runs over a relay or an application road (spec §7); tests shorten it. */
@Volatile internal var probeEvery = 30 * SEC

/** observeEvery: how often we ask the relay what address it sees us at (NAT hole punching); tests shorten it. */
@Volatile internal var observeEvery = 25 * SEC

/** reflexiveStale: a reflexive address the relay has not confirmed for this long is dropped (3 missed answers and some); tests shorten it. */
@Volatile internal var reflexiveStale = 80 * SEC

/** punchGap and punchFor: a punch burst sends a keepalive to every UDP address of the device every gap, for this long. */
@Volatile internal var punchGap = 200 * MS
@Volatile internal var punchFor = 3 * SEC

/** Error codes (spec §6). */
object Errors {
    const val NO_METHOD = 1
    const val BAD_ARGS = 2
    const val NOT_FOUND = 3
    const val FORBIDDEN = 4
    const val FAILED = 5
    const val NOT_DELIVERED = 6
}

/** P2pactError is a call error (spec §6): a code and a text. */
class P2pactError(val code: Int, text: String) : Exception(text)

/**
 * Handler is a tool method: decoded CBOR arguments → result values (or a thrown P2pactError). A
 * handler that would wait long returns [later] instead, so its stream goes on (spec §6).
 */
fun interface Handler {
    fun handle(peer: String, args: List<Any?>): List<Any?>
}

/** Later is a reply taken out of the stream's turn: see [later]. It holds no result values. */
class Later internal constructor(val reply: CompletionStage<List<Any?>>) : AbstractList<Any?>() {
    override val size get() = 0
    override fun get(index: Int): Any? = throw IndexOutOfBoundsException("a reply given later")
}

/**
 * later answers a call later (spec §6): a handler returns later(reply), its turn on the stream
 * ends there, so the stream's next calls and events run (a cancel among them), and the call's
 * result or error goes when reply completes — unless the caller restarted meanwhile.
 *
 *     node.handle(1, 1) { peer, args -> later(CompletableFuture.supplyAsync { runTurn(args) }) }
 */
fun later(reply: CompletionStage<List<Any?>>): List<Any?> = Later(reply)

/** DictState tells what compresses messages to a device (see [Node.dictState]). */
data class DictState(val own: ByteArray?, val using: ByteArray?, val training: Boolean)

private class Session(
    val peer: String,
    val local: Long,
    val remote: Long,
    val send: CipherState,
    val recv: CipherState,
    var lastRecv: Long,
) {
    var sendN = 0L
    val win = Window()
}

private class PendingHs(
    val pair: Boolean,
    val hs: Handshake,
    val at: Long,
    val peer: String = "", // known device: to whom
    val invite: Invite? = null, // pairing: their invite (we join) or ours (they join)
    val done: CompletableFuture<Peer>? = null,
    val remoteIdx: Long = 0, // pairing, we respond: the joiner's index
    val wants: List<Grant>? = null, // pairing, we join: what we ask to use on the inviting device (spec §2)
) {
    // data that overtook the handshake reply (reordering): run once the session is up
    val early = ArrayList<Pair<ByteArray, Endpoint>>()
}

private class EpState(val ep: Endpoint) {
    var lastRecv = 0L
    var lastSend = 0L
    var session = 0L // our index of the session its last packet belonged to
}

private class Inbound(val msg: ByteArray, val zip: Boolean, val stream: Long)

private class PeerState(val addr: String) {
    val st = Delivery()
    val eps = HashMap<String, EpState>()
    var lastTS = 0L // timestamp of the last accepted handshake start
    var boot = 0L // the other device's boot id (from the handshake)
    var heard = false // it knows our boot id: sent us session data or answered our handshake
    var bootOut = 0L // the boot id we tell this device instead of our own after a stall reset (0 — our own)
    var stallAt = 0L // when we last reset the pair for a stall (0 — never)
    var lastInit = 0L
    var lastProbe = 0L // the direct roads were last tried while the session ran over a relay or an application road
    val calls = HashMap<Long, CompletableFuture<List<Any?>>>()
    var callID = 0L
    var dicts: List<ByteArray> = emptyList() // its dictionaries (ids), by slot — from its hello and 0.5
    var lacks = ArrayList<ByteArray>() // it asked us for these, so it lacks them until it announces again
    val waiting = ArrayDeque<Inbound>() // waiting for a dictionary (spec §5): run in order once it arrives
    var waitSince = 0L // when the head of waiting started to wait (unhold)
    var askingInfo = false // our 0.2 info call is on its way (askInfo)
    var askedInfo = 0L
    var fetching = false
    var named: Map<String, ToolRef> = emptyMap() // its named tools, from its hello (spec §8)
    var fixed: Map<Int, Int>? = null // its tools of the spec, {tool: version} from its hello; null — no hello yet
    var tried = ArrayList<ByteArray>() // dictionaries of its list we asked it for and did not get
    val sysCalls = HashSet<Long>() // our calls of tool 0: their results are not conversation
    val inbox = HashMap<Long, Inbox>() // calls and events waiting for their turn, per stream
    var forwards: List<String> = emptyList() // the devices it forwards to for us, from its hello (spec §3)

    /** initGap: retry a handshake after three measured round trips (250 ms – 2 s), else 1 s. */
    fun initGap(): Long = if (st.srtt == 0L) INIT_EVERY else (3 * st.srtt).coerceIn(250 * MS, 2 * SEC)
}

/** Inbox runs a stream's calls and events one at a time, in the order they came (spec §6). */
private class Inbox {
    val q = ArrayDeque<() -> Unit>()
    var running = false
}

private fun daemon(name: String) = ThreadFactory { r -> Thread(r, name).apply { isDaemon = true } }

/** goos is the operating system as p2pact-go names it (android and ios are phones). */
internal fun goos(): String {
    if (System.getProperty("java.vm.name")?.contains("Dalvik") == true ||
        System.getProperty("java.vendor")?.contains("Android") == true
    ) return "android"
    val os = (System.getProperty("os.name") ?: "").lowercase()
    return when {
        os.startsWith("mac") || os.contains("darwin") -> "darwin"
        os.startsWith("windows") -> "windows"
        os.contains("linux") -> "linux"
        os.contains("freebsd") -> "freebsd"
        else -> os.ifEmpty { "unknown" }
    }
}

/**
 * Node is a device in a P2PACT network (spec §1–§8): pairing, sessions over any road, delivery,
 * messages and compression. All protocol state lives on one thread (the node's loop); roads
 * receive on their own threads and hand packets to it. Calls and events run on a worker pool:
 * those of one device on one stream one at a time, in the order sent, other streams in
 * parallel (spec §6); service calls (tool 0) at once. Other callbacks run on one callback
 * thread, training and history writes on their own threads: the sending path never waits for
 * them.
 */
class Node(
    dir: File,
    val name: String,
    private val timing: LearnTiming = LearnTiming(),
    /** Where the device keys are kept; null: dir/net-key.json. */
    identityStore: IdentityStore? = null,
) {
    private val dir = dir.also { it.mkdirs() }
    val id: Identity = Identity.load(dir, identityStore ?: FileIdentityStore(dir))
    val trust = Trust(dir)

    /**
     * onEvent receives tool events (except tool 0) from known devices: in the order sent on each
     * stream, one at a time, together with that stream's calls (spec §6), on a worker thread.
     */
    @Volatile var onEvent: ((peer: String, tool: Int, event: Int, args: List<Any?>) -> Unit)? = null
    /** onPaired is called after pairing (on either side). */
    @Volatile var onPaired: ((Peer) -> Unit)? = null
    /**
     * onWants is called on the inviting device when a newcomer has paired (spec §2), with what it
     * asks to use (everything, if it did not say): the application shows it to its person and
     * returns what the newcomer is granted, or null to refuse (the newcomer is forgotten). It runs
     * on a worker thread and may wait for the person; the newcomer can use nothing meanwhile.
     * [onPaired] follows when it accepts. null — the newcomer gets what it asked for.
     */
    @Volatile var onWants: ((p: Peer, wants: List<Grant>) -> List<Grant>?)? = null
    /** onGranted is called when a known device tells what we may use of its tools (event 0.6). */
    @Volatile var onGranted: ((peer: String, grants: List<Grant>) -> Unit)? = null
    /** onHello is called when a known device sends its hello. */
    @Volatile var onHello: ((String) -> Unit)? = null
    /**
     * onLog receives diagnostic lines: pair resets after a stall, and why incoming parts and
     * packets were dropped (at most one line a 10 s per reason). On the callback thread.
     */
    @Volatile var onLog: ((String) -> Unit)? = null
    /** onHeld is called when messages from a device waited too long for a dictionary or its list, or were compressed with a dictionary the sender has dropped since, and were dropped. */
    @Volatile var onHeld: ((peer: String, held: Int) -> Unit)? = null
    /** allowDict decides whether a known device may fetch a dictionary (0.5); null — all may. */
    @Volatile var allowDict: ((peer: String, id: ByteArray) -> Boolean)? = null
    /** noCompression turns compression off for what we send (benchmarks, debugging). */
    @Volatile var noCompression = false
    /** noLearning: do not train our own dictionaries (spec §5). */
    @Volatile var noLearning = false
    /** kind is what this device is for ([Kind]), told in pairing and the hello (spec §1). */
    @Volatile var kind = Kind.UNKNOWN
    /** closeWaitMs bounds how long close waits for call and event handlers in flight. */
    @Volatile var closeWaitMs = 5000L
    /** forwardRate: bytes a second we forward in one direction of a pair we forward for ([allowForward]); 0 — [DEFAULT_FORWARD_RATE]. */
    @Volatile var forwardRate = 0

    private val vias = HashMap<String, ViaRoad>() // roads through forwarders, by forwarder (spec §3)
    private val fwdBuckets = HashMap<String, FwdBucket>() // rate limit per forwarded direction ("from>to")
    private val fwdCount = java.util.concurrent.atomic.AtomicLong()
    private val fwdDropped = java.util.concurrent.atomic.AtomicLong()
    /** forwardTap sees what we forward (tests). */
    @Volatile internal var forwardTap: ((from: String, to: String, pkt: ByteArray) -> Unit)? = null

    private val loop = ScheduledThreadPoolExecutor(1, daemon("p2pact-node"))
    private val workers: ExecutorService = Executors.newCachedThreadPool(daemon("p2pact-handler"))
    private val callbacks: ExecutorService = Executors.newSingleThreadExecutor(daemon("p2pact-callback"))
    private val io: ExecutorService = Executors.newSingleThreadExecutor(daemon("p2pact-io"))
    private val trainer: ExecutorService = Executors.newSingleThreadExecutor { r ->
        Thread(r, "p2pact-train").apply { isDaemon = true; priority = Thread.MIN_PRIORITY }
    }
    @Volatile private var loopThread: Thread? = null

    private val boot = u32(randomBytes(4), 0).let { if (it == 0L) 1L else it }
    private var udp: UdpRoad? = null
    private var tcp: TcpRoad? = null
    private var ownRelay: RelayHint? = null
    private val relays = HashMap<String, RelayRoad>() // by server address
    private val apps = LinkedHashSet<AttachedRoad>() // roads the application provides
    private var advertise: Hints? = null
    private var hintsSent: ByteArray? = null // our addresses as last announced (reannounce)
    private var hintsAt = 0L
    // NAT hole punching: the address the relay sees us at, observe requests in flight, punch bursts running
    private var reflexive: String? = null
    private var lastObserve = 0L
    private var observeForce = true // ask at the next chance, not in observeEvery
    private var observeGot = 0L // the relay last answered
    private val observing = HashMap<String, Pair<String, Long>>() // nonce (hex) → relay address as resolved, sent at
    private class Burst(var next: Long, val end: Long)
    private val bursts = HashMap<String, Burst>() // by device
    private val burstCount = AtomicInteger()

    /** punchBursts counts the bursts started (tests). */
    internal val punchBursts: Int get() = burstCount.get()

    /** forceIndirect makes every session count as not on a direct road (tests: two nodes on loopback are always direct). */
    @Volatile internal var forceIndirect = false

    /** reflexiveAddr is the address the relay sees us at, null — not learnt (tests). */
    internal val reflexiveAddr: String? get() = onLoop { reflexive }

    /** announcedHints are the hints we give the devices (tests). */
    internal fun announcedHints(): Hints = onLoop { hints() }

    private val sessions = HashMap<Long, Session>() // by our index
    private val current = HashMap<String, Session>() // the best session with a device
    private val hs = HashMap<Long, PendingHs>()
    private val invites = HashMap<String, Invite>() // our invites by id (hex)
    // invites made for programs (pluginInvite) and the grants their install gave
    private val inviteGrants = HashMap<String, List<Grant>>()
    private var loc: StreamRoad? = null // the local socket road (Local.kt)
    private var localPath: String? = null // the socket we listen on, or dial
    private val peers = HashMap<String, PeerState>()
    private val handlers = HashMap<Pair<Int, Int>, Handler>()
    // named tools: name → number and back, versions
    // grants: methods that check the level themselves, methods marked read
    private val levelHandlers = HashMap<Pair<Int, Int>, LevelHandler>()
    private val readMethods = HashSet<Pair<Int, Int>>()
    private val toolHandlers = HashMap<Int, ToolHandler>() // one handler for all methods of a tool (handleToolAll)
    private val names = HashMap<String, Int>()
    private val aliases = HashMap<String, String>() // a former name → the tool's name now (aliasTool)
    private val numbers = HashMap<Int, String>()
    private val versions = HashMap<Int, Int>()
    private val resetAt = HashMap<String, Long>()
    private val dicts = DictStore(dir, io).also { s ->
        s.listedBy = { d -> peers[d.peer]?.let { ps -> hasId(ps.dicts, d.id) } == true } // on the loop, as every change of the store
    }
    private val learner = Learner(dir, dicts, timing, io, trainer, ::post) { d -> addDictLocal(d) }
    private var woken = false
    private var paused = false // the device sleeps (setPaused): nothing is sent, nothing is taken in
    @Volatile private var closed = false
    private var lastTs = 0L
    private val handshakeCount = AtomicInteger()

    /** handshakes counts sessions set up (tests: a network change needs no new one). */
    val handshakes: Int get() = handshakeCount.get()

    init {
        loop.execute { loopThread = Thread.currentThread() }
        handle(0, 1) { _, _ -> emptyList() } // ping
        handle(0, 2) { peer, _ -> onLoop { info(peer) } }
        handle(0, 5) { peer, args -> dictHandler(peer, args) }
        handle(0, 6) { peer, _ -> listOf(grantsWire(grants(peer) ?: emptyList())) } // what the caller may use here
    }

    // --- the loop ---

    private fun post(f: () -> Unit) {
        if (closed) return
        try {
            loop.execute {
                try { f() } catch (e: Exception) { /* a malformed input is dropped */ }
            }
        } catch (e: java.util.concurrent.RejectedExecutionException) {
        }
    }

    /** onLoop runs f on the node's thread and waits for it. */
    private fun <T> onLoop(f: () -> T): T {
        if (Thread.currentThread() === loopThread) return f()
        val t = FutureTask(f)
        loop.execute(t)
        return try {
            t.get()
        } catch (e: java.util.concurrent.ExecutionException) {
            throw e.cause ?: e
        }
    }

    private fun receiveFromRoad(pkt: ByteArray, from: Endpoint) = post { receive(pkt, from) }

    /** listenUdp opens the main road on an address ("0.0.0.0:48730", "127.0.0.1:0"). */
    fun listenUdp(addr: String) {
        val u = UdpRoad(addr, ::receiveFromRoad)
        onLoop { udp = u }
    }

    /** rebindUdp handles a network change: listen again and tell known devices at once. Sessions stay. */
    fun rebindUdp(addr: String) {
        val u = UdpRoad(addr, ::receiveFromRoad)
        val old = onLoop {
            val old = udp
            udp = u
            reflexive = null // the new socket has another mapping: ask again
            observeForce = true
            observing.clear()
            val now = Clock.nanos()
            for ((peer, ps) in peers) {
                for ((k, e) in ps.eps.entries.toList()) {
                    if (old != null && e.ep.road === old) {
                        ps.eps.remove(k)
                        val ne = EpState(Endpoint(u, e.ep.addr)).also { it.lastRecv = e.lastRecv }
                        ps.eps[ne.ep.key] = ne
                    }
                }
                current[peer]?.let { sendData(now, peer, ps, it, keepalive(), true) }
            }
            old
        }
        old?.close()
    }

    /** listenTcp opens the fallback road; "" — dial only (a phone behind a carrier NAT can still reach a computer). */
    fun listenTcp(addr: String) {
        val t = TcpRoad(addr, ::receiveFromRoad)
        onLoop { tcp = t }
    }

    val udpRoad: UdpRoad? get() = onLoop { udp }
    val tcpRoad: TcpRoad? get() = onLoop { tcp }

    /**
     * listenLocal opens the local socket at path (spec §3): a Unix domain socket readable and
     * writable by our OS user only (mode 0600). An old socket file nobody listens on is replaced.
     * Needs Java 16+: on a runtime without Unix sockets (Android) it throws
     * [UnsupportedOperationException] (see [localSocketsSupported]).
     */
    fun listenLocal(path: String) {
        require(path.isNotEmpty()) { "no socket path" }
        onLoop {
            check(loc == null) { "the local socket is already in use" }
            loc = LocalRoad.listen(path, ::receiveFromRoad)
            localPath = path
        }
    }

    /**
     * useLocal makes the node reach a device on this computer over its local socket at path:
     * [join] and the session use it. The node does not listen. Same runtime needs as [listenLocal].
     */
    fun useLocal(path: String) {
        require(path.isNotEmpty()) { "no socket path" }
        onLoop {
            check(loc == null) { "the local socket is already in use" }
            loc = LocalRoad.dialer(::receiveFromRoad)
            localPath = path
        }
    }

    /** localPath is the path of the local socket: the one we listen on, or the one we dial (null — none). */
    fun localPath(): String? = onLoop { localPath }

    /** isLocal reports a packet that came over our local socket. */
    private fun isLocal(from: Endpoint) = loc != null && from.road === loc

    /**
     * pluginInvite makes the invite for a program the device starts (spec §2): single use, no
     * hints (the program reaches the device over the local socket), valid for ttlMs, and the
     * program is granted exactly grants — the install gave them, nobody is asked. The program
     * must pair with kind [Kind.PLUGIN] over the local socket; it is never added to the family and
     * never reached over another road.
     */
    fun pluginInvite(ttlMs: Long, grants: List<Grant>): Invite = onLoop {
        val inv = Invite(id.key.public, name, randomBytes(32), System.currentTimeMillis() + ttlMs, Hints())
        invites[inv.id.hex()] = inv
        inviteGrants[inv.id.hex()] = cleanGrants(grants)
        inv
    }

    /**
     * pluginEnv is [pluginInvite] and the environment to start the program with, "NAME=value":
     * P2PACT_SOCKET and P2PACT_INVITE. The node must listen on its local socket.
     */
    fun pluginEnv(ttlMs: Long, grants: List<Grant>): List<String> {
        val path = localPath()
        check(path != null) { "the node does not listen on a local socket" }
        return listOf("$ENV_SOCKET=$path", "$ENV_INVITE=${pluginInvite(ttlMs, grants)}")
    }

    /** setRelay sets our relay: used for pairing and pair channels. */
    fun setRelay(h: RelayHint?) = onLoop {
        ownRelay = h
        observeForce = true // ask it where it sees us now
        observe(Clock.nanos())
    }

    /** setAdvertise announces these hints instead of our own addresses; null — our own again. */
    fun setAdvertise(h: Hints?) = onLoop { advertise = h }

    /** start runs the service loop: delivery, retransmission, keepalives, connecting to known devices. */
    fun start() {
        loop.scheduleWithFixedDelay({ safe { pump(Clock.nanos()) } }, 20, 20, TimeUnit.MILLISECONDS)
        loop.scheduleWithFixedDelay({ safe { maintain(Clock.nanos()) } }, 1000, 1000, TimeUnit.MILLISECONDS)
        loop.scheduleWithFixedDelay({ safe { learner.tick() } }, timing.tickMs, timing.tickMs, TimeUnit.MILLISECONDS)
    }

    private inline fun safe(f: () -> Unit) {
        try { f() } catch (e: Exception) { }
    }

    fun close() {
        if (closed) return
        try {
            onLoop {
                closed = true
                learner.closed = true
                udp?.close()
                tcp?.close()
                for (r in relays.values) r.close()
                for (a in apps.toList()) a.detach()
                loc?.close()
                for (ps in peers.values) for (c in ps.calls.values) c.completeExceptionally(IllegalStateException("node closed"))
                for (h in hs.values) h.done?.completeExceptionally(IllegalStateException("node closed"))
            }
        } catch (e: Exception) {
        }
        loop.shutdown()
        workers.shutdown()
        callbacks.shutdown()
        trainer.shutdownNow()
        io.shutdown()
        awaitHandlers()
        try { io.awaitTermination(2, TimeUnit.SECONDS) } catch (e: InterruptedException) { }
        trust.flush()
    }

    /**
     * awaitHandlers waits for call and event handlers and callbacks in flight, so that none runs
     * after close returns; what was queued behind them does not run. A handler that is still
     * running after closeWaitMs is interrupted and not waited for. Close called from a handler
     * or a callback does not wait for itself.
     */
    private fun awaitHandlers() {
        val me = Thread.currentThread().name
        if (me == "p2pact-handler" || me == "p2pact-callback") return
        val deadline = System.nanoTime() + closeWaitMs * 1_000_000
        try {
            for (ex in listOf(workers, callbacks)) {
                val left = deadline - System.nanoTime()
                if (left <= 0 || !ex.awaitTermination(left, TimeUnit.NANOSECONDS)) {
                    System.err.println("p2pact: close: a handler still runs after ${closeWaitMs} ms; not waiting for it")
                    workers.shutdownNow()
                    callbacks.shutdownNow()
                    return
                }
            }
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
        }
    }

    /**
     * setPaused pauses the node (true) or resumes it: for a computer going to sleep, so that
     * nothing the node does on the network wakes it. While paused the node sends nothing at all and
     * takes in nothing: relay connections close, TCP connections close and new ones are refused
     * (the listener stays, so the port and the hints do not change), the UDP socket stays open but
     * silent, roads the application attached stay attached but get nothing to send. No keepalives,
     * no probes, no reconnects. What the application sends meanwhile is queued and calls keep their
     * timeouts. Other devices see a device that is unreachable.
     *
     * On resume the node speaks first: it rejoins its relay channels, sends a keepalive to every
     * device it has a session with (on all its roads) and starts a handshake with every other
     * known device, then sends what was queued. Calling it twice with the same value does nothing;
     * after [close] it does nothing.
     */
    fun setPaused(on: Boolean) {
        if (closed) return
        try {
            onLoop { if (!closed) pause(on) }
        } catch (e: java.util.concurrent.RejectedExecutionException) {
            // closed meanwhile
        }
    }

    /** relayChannels counts the relay channels open (tests). */
    internal val relayChannels: Int get() = onLoop { relays.values.sumOf { it.open } }

    private fun pause(on: Boolean) {
        if (paused == on) return
        paused = on
        tcp?.pause(on)
        if (on) {
            for (r in relays.values) r.close()
            for (a in apps) a.drop()
            bursts.clear()
            observing.clear()
            return
        }
        observeForce = true // ask the relay at once: the mapping may have changed in the sleep
        val now = Clock.nanos()
        ownRelay?.let { h -> for (k in invites.keys) relay(h).join(k, "a") }
        for (p in trust.list()) {
            joinPair(p)
            peerState(p.addr)?.lastInit = 0 // the handshakes below go now, not after AUTO_CONNECT
        }
        for ((peer, ps) in peers) current[peer]?.let { sendData(now, peer, ps, it, keepalive(), true) }
        pump(now)
        maintain(now)
    }

    /**
     * handle registers method tool.method. Calls of one device on one stream run one at a time,
     * in the order sent, together with its events there (spec §6); other streams do not wait. A
     * handler that waits long returns [later], so that the stream goes on without it.
     */
    fun handle(tool: Int, method: Int, h: Handler) = onLoop { handlers[tool to method] = h }

    // --- grants (spec §8.1) ---

    /**
     * handleLevel registers method tool.method like [handle], for a handler that checks the level
     * itself (see [LevelHandler]).
     */
    fun handleLevel(tool: Int, method: Int, h: LevelHandler) = onLoop { levelHandlers[tool to method] = h }

    /** markRead declares methods of a tool as read: a device with read on the tool may call them. The others are write. */
    fun markRead(tool: Int, vararg methods: Int) = onLoop { for (m in methods) readMethods.add(tool to m) }

    private fun requiredLevel(tool: Int, method: Int): Int =
        if (levelHandlers.containsKey(tool to method) || readMethods.contains(tool to method) ||
            (toolHandlers.containsKey(tool) && !handlers.containsKey(tool to method))) LEVEL_READ else LEVEL_WRITE

    /** grants is what we let a device use of ours (null — an unknown device). */
    fun grants(peer: String): List<Grant>? = trust.get(peer)?.allowed()

    /** grantedBy is what a device lets us use of its tools, as it told us (event 0.6); the default if it never did. */
    fun grantedBy(peer: String): List<Grant>? = trust.get(peer)?.offered()

    /** level is the level a device has on one of our tools, by name (counting its aliases, [aliasTool]). */
    fun level(peer: String, tool: String): Int = trust.get(peer)?.let { levelIn(it.grants, tool) } ?: 0

    /**
     * levelIn is the level a list of grants gives on a tool, counting its aliases ([aliasTool]):
     * [grantLevel] for a tool known by more than one name.
     */
    fun levelIn(grants: List<Grant>?, tool: String): Int = onLoop { grantLevelOf(grants, tool) }

    /** grantLevelOf is [grantLevel] over a tool's names: the highest level the grants give on any of them. */
    private fun grantLevelOf(grants: List<Grant>?, name: String): Int =
        toolNamesOf(name).maxOf { grantLevel(grants, it) }

    /** toolNamesOf is a tool name with its aliases: the tool's name now first, then its former ones. */
    private fun toolNamesOf(name: String): List<String> {
        val canonical = aliases[name] ?: name
        return listOf(canonical) + aliases.filterValues { it == canonical }.keys
    }

    /**
     * setGrants replaces what a trusted device may use (an empty list revokes everything), keeps
     * it with the trust and tells the device with event 0.6.
     */
    fun setGrants(peer: String, grants: List<Grant>) {
        val clean = cleanGrants(grants)
        require(trust.setGrants(peer, clean)) { "unknown device" }
        event(peer, 0, 6, grantsWire(clean))
    }

    /** grant changes one entry: the device gets level on the tool ([LEVEL_READ], [LEVEL_WRITE]); level 0 removes the entry. */
    fun grant(peer: String, tool: String, level: Int) {
        val p = trust.get(peer) ?: throw IllegalArgumentException("unknown device")
        setGrants(peer, p.allowed().filter { it.tool != tool } + (if (level > 0) listOf(Grant(tool, level)) else emptyList()))
    }

    /** revokeGrants takes everything away from a device but tool 0: it stays trusted and in session. */
    fun revokeGrants(peer: String) = setGrants(peer, emptyList())

    // --- named tools (spec §8) ---

    /**
     * registerTool gives a tool of ours a name and picks its number: the first one from 64 up that
     * no other tool of ours uses. The same name gets the same number for the rest of the run. The
     * number is announced in the hello's named map, and the devices in session get the new hello
     * at once. Other devices may number the same name differently: callers use [toolNumber].
     */
    fun registerTool(name: String, version: Int = 1): Int {
        require(validToolName(name)) { "bad tool name: $name" }
        return onLoop {
            val known = names[name]
            if (known != null) {
                if (versions[known] != version) {
                    versions[known] = version
                    reannounceTools()
                }
                return@onLoop known
            }
            var num = FIRST_NAMED_TOOL
            while (numbers.containsKey(num) || handlers.keys.any { it.first == num }) num++
            names[name] = num
            numbers[num] = name
            versions[num] = version
            reannounceTools()
            num
        }
    }

    private fun reannounceTools() {
        for (peer in current.keys.toList()) sendInfo(peer)
    }

    /** handleTool registers method of the named tool (registered at version 1 if it is not yet): [handle] by name. */
    fun handleTool(name: String, method: Int, h: Handler) {
        val num = FIXED_TOOLS[name] ?: registerTool(name, 1)
        handle(num, method, h)
    }

    /**
     * handleToolAll serves every method of the named tool with h (the tool is registered at version 1
     * if it is not yet). The node only requires read on the tool; what each method needs is for h
     * to check. Methods registered one by one with [handle] keep their own handlers. For a device
     * that hosts another program's tool (spec §8.2), or one that serves a tool of the spec (a name
     * of [fixedTool], such as "p2pact.term") itself: it is announced under its fixed number.
     */
    fun handleToolAll(name: String, h: ToolHandler) {
        val fixed = fixedTool(name)
        if (fixed != null) {
            onLoop {
                toolHandlers[fixed] = h
                reannounceTools()
            }
            return
        }
        val num = registerTool(name, 1)
        onLoop { toolHandlers[num] = h }
    }

    /**
     * unregisterTool takes a tool back: it leaves the hello (sent again to the devices in
     * session) and its handlers are dropped. Registering a name again may give another number.
     * For a tool of the spec, its handlers are dropped and it leaves the hello.
     */
    fun unregisterTool(name: String) = onLoop {
        val fixed = fixedTool(name)?.takeIf { it != 0 }
        val num = fixed ?: names.remove(name) ?: return@onLoop
        if (fixed == null) {
            numbers.remove(num)
            versions.remove(num)
        }
        toolHandlers.remove(num)
        handlers.keys.removeAll { it.first == num }
        levelHandlers.keys.removeAll { it.first == num }
        readMethods.removeAll { it.first == num }
        reannounceTools()
    }

    /** peerTools lists the named tools a device announced in its hello, sorted by name. */
    fun peerTools(peer: String): List<String> = onLoop { peers[peer]?.named?.keys?.sorted() ?: emptyList() }

    /** toolName is the name of a tool of ours by its number (null — it has none: a number of the implementation's own). */
    fun toolName(tool: Int): String? = onLoop { toolNameOf(tool) }

    private fun toolNameOf(tool: Int): String? = FIXED_TOOLS.entries.firstOrNull { it.value == tool }?.key ?: numbers[tool]

    /**
     * toolNumber resolves a tool name to the number the device announced for it in its hello (spec
     * §8); the tools of the spec have their fixed numbers. null — the device has not announced it
     * (or we have not heard its hello yet).
     */
    fun toolNumber(peer: String, name: String): Int? {
        FIXED_TOOLS[name]?.let { return it }
        return onLoop { peers[peer]?.named?.get(name)?.number }
    }

    /** peerToolName is the name of a tool of a device by the number it announced: what an onEvent handler needs (null — unnamed). */
    fun peerToolName(peer: String, tool: Int): String? {
        FIXED_TOOLS.entries.firstOrNull { it.value == tool }?.let { return it.key }
        return onLoop { peers[peer]?.named?.entries?.firstOrNull { it.value.number == tool }?.key }
    }

    /** callTool is [call] by tool name: the number is the device's own. */
    fun callTool(peer: String, name: String, method: Int, vararg args: Any?, timeoutMs: Long = 0): CompletableFuture<List<Any?>> =
        callToolOn(peer, 0, name, method, *args, timeoutMs = timeoutMs)

    /**
     * aliasTool declares [alias] a former name of the tool [canonical] (spec §8.1): a device may
     * serve one tool under both names, the name of the spec (say "p2pact.term", tool 5) and the one
     * it had before (say "dev.nomadcode.term", a named tool from 64 up). Grants on either name
     * count for both: a call or an event of either gets the highest level granted on any of them
     * ([levelIn]). It is also what [callTool] by canonical falls back to on a device that announces
     * only the alias. The alias is served as any named tool: register its handlers
     * ([handleToolAll], [handleTool]) — the same as canonical's — and answer and send events under
     * the number it was called by.
     */
    fun aliasTool(alias: String, canonical: String) {
        require(validToolName(alias)) { "bad alias: $alias" }
        require(fixedTool(canonical) != null || validToolName(canonical)) { "bad tool name: $canonical" }
        onLoop {
            val c = aliases[canonical] ?: canonical // an alias of an alias names the same tool
            require(alias != c) { "a tool is not its own alias: $alias" }
            aliases[alias] = c
        }
    }

    /** peerHasTool reports whether a device announced the tool in its last hello: a tool of the spec in its {tool: version}, a named one in its named map. false before its hello. */
    fun peerHasTool(peer: String, name: String): Boolean = onLoop { peerHasToolOf(peer, name) }

    private fun peerHasToolOf(peer: String, name: String): Boolean {
        val ps = peers[peer] ?: return false
        FIXED_TOOLS[name]?.let { return ps.fixed?.containsKey(it) == true }
        return ps.named.containsKey(name)
    }

    /** A resolved tool of a device: the [number] to call it by and the [name] it goes under there. */
    data class ResolvedTool(val number: Int, val name: String)

    /**
     * resolveTool is the number to call a tool on a device by, and the name it goes under there:
     * the name itself if the device announced it, else an alias of it ([aliasTool]) the device
     * announced — a device that knows the tool only by its former name — else, for a tool of the
     * spec, its fixed number (the device's hello has not come, or it does not list the tool). null
     * — a named tool the device has not announced under any of its names.
     */
    fun resolveTool(peer: String, name: String): ResolvedTool? = onLoop {
        val names = listOf(name) + toolNamesOf(name).filter { it != name } // asked by an alias: try it first
        for (nm in names) {
            if (!peerHasToolOf(peer, nm)) continue
            return@onLoop ResolvedTool(FIXED_TOOLS[nm] ?: peers[peer]!!.named.getValue(nm).number, nm)
        }
        FIXED_TOOLS[name]?.let { ResolvedTool(it, name) }
    }

    /** callToolOn is [callOn] by tool name. */
    fun callToolOn(peer: String, stream: Long, name: String, method: Int, vararg args: Any?, timeoutMs: Long = 0): CompletableFuture<List<Any?>> {
        val num = resolveTool(peer, name)?.number
            ?: return CompletableFuture<List<Any?>>().also {
                it.completeExceptionally(P2pactError(Errors.NO_METHOD, "the device has no tool $name"))
            }
        return callOn(peer, stream, num, method, *args, timeoutMs = timeoutMs)
    }

    /** namedTools is the hello's named map: {name: [tool, version]}. */
    private fun namedTools(): Map<String, List<Int>> =
        names.entries.associate { (name, num) -> name to listOf(num, versions[num] ?: 1) }

    // --- pairing ---

    /** invite creates an invite valid for ttlMs; pairing is accepted on all our roads. */
    fun invite(ttlMs: Long): Invite = onLoop {
        val inv = Invite(id.key.public, name, randomBytes(32), System.currentTimeMillis() + ttlMs, hints())
        invites[inv.id.hex()] = inv
        if (!paused) ownRelay?.let { relay(it).join(inv.id.hex(), "a") } // paused: joined on resume
        inv
    }

    /** join pairs using an invite, trying all its hints until one answers. */
    fun joinAsync(inv: Invite, timeoutMs: Long = 30_000, wants: List<Grant>? = null): CompletableFuture<Peer> {
        val done = CompletableFuture<Peer>()
        post {
            val eps = ArrayList<Endpoint>()
            udp?.let { u -> inv.hints.udp.forEach { eps.add(Endpoint(u, it)) } }
            tcp?.let { t -> inv.hints.tcp.forEach { eps.add(Endpoint(t, it)) } }
            var r: RelayRoad? = null
            inv.hints.relay?.let {
                r = relay(it)
                eps.add(Endpoint(r!!, inv.id.hex()))
            }
            // a device on this computer, over its socket
            val lr = loc
            val lp = localPath
            if (lr != null && lp != null) eps.add(Endpoint(lr, lp))
            // a link the application opened to a device it has not named
            val owner = Crypto.address(inv.key)
            for (a in apps) if (a.peer == null || a.peer == owner) eps.add(a.endpoint)
            if (eps.isEmpty()) {
                done.completeExceptionally(IllegalStateException("the invite has no road we can use"))
                return@post
            }
            val deadline = Clock.nanos() + timeoutMs * MS
            var local = 0L
            fun attempt() {
                hs.remove(local)
                if (done.isDone) return
                if (Clock.nanos() > deadline) {
                    done.completeExceptionally(TimeoutException("pairing timed out"))
                    return
                }
                val h = Handshake(Pattern.XXpsk2, true, PROLOGUE.toByteArray(), id.key, psk = inv.secret)
                val msg1 = h.writeMessage()
                local = newIndex()
                hs[local] = PendingHs(true, h, Clock.nanos(), invite = inv, done = done, wants = wants)
                val pkt = cat(byteArrayOf(P_PAIR1.toByte()), inv.id, be32(local), msg1)
                if (!paused) { // paused: try again on the next round
                    r?.join(inv.id.hex(), "b") // again after a pause closed it
                    for (e in eps) e.road.send(e.addr, pkt)
                }
                loop.schedule({ post { attempt() } }, INIT_EVERY / MS, TimeUnit.MILLISECONDS)
            }
            done.whenComplete { _, _ -> post { hs.remove(local); r?.leave(inv.id.hex()) } }
            attempt()
        }
        return done
    }

    /** join pairs using an invite and waits for it. */
    fun join(inv: Invite, timeoutMs: Long = 30_000, wants: List<Grant>? = null): Peer = try {
        joinAsync(inv, timeoutMs, wants).get()
    } catch (e: java.util.concurrent.ExecutionException) {
        throw e.cause ?: e
    }

    /**
     * joinWants is [join] asking for permissions (spec §2, `wants`): what we want to use on the
     * inviting device. Its person may narrow it; the result comes back as event 0.6 ([grantedBy],
     * [onGranted]). Until the first 0.6 the device grants us nothing.
     * null in [join] — we ask for everything, as between one person's own devices (everything until told).
     */
    fun joinWants(inv: Invite, wants: List<Grant>, timeoutMs: Long = 30_000): Peer = join(inv, timeoutMs, wants)

    /**
     * PairInfo is the pairing handshake payload [name, boot, hints, signing key, os, kind]: the
     * last is optional and a shorter payload (an older device) leaves it zero; more elements than
     * we know are ignored.
     */
    internal class PairInfo(
        val name: String, val boot: Long, val hints: Hints, val signKey: ByteArray?, val os: String?, val kind: Int,
        val wants: List<Grant>?, // what the newcomer asks to use (spec §2); null — it did not say, which is everything
    )

    internal fun parsePair(payload: ByteArray): PairInfo {
        val a = try { Cbor.decode(payload).asList() } catch (e: Exception) { null } ?: emptyList()
        return PairInfo(a.getOrNull(0).asString() ?: "", a.getOrNull(1).asLong() ?: 0, Hints.fromWire(a.getOrNull(2)),
            a.getOrNull(3).asBytes(), a.getOrNull(4).asString(), a.getOrNull(5).asInt() ?: Kind.UNKNOWN,
            if (a.size > 6) parseGrants(a[6]) else null)
    }

    /**
     * pairPayload is our payload; wants are what we ask to use (null — not asking, the field is
     * left out, and so is the kind if we do not say one: an older device gets what it knows).
     */
    internal fun pairPayload(wants: List<Grant>? = null): ByteArray {
        val a = arrayListOf<Any?>(name, boot, hints().toWire(), id.sign.public, goos())
        if (kind != Kind.UNKNOWN || wants != null) a.add(kind)
        if (wants != null) a.add(grantsWire(cleanGrants(wants)))
        return Cbor.encode(a)
    }

    /** befriend adds a device known from the family book without pairing: the pair secret comes from both keys. */
    fun befriend(p: Peer) {
        require(p.kind != Kind.PLUGIN) { "a plugin is never in the family" }
        require(p.key.size == 32 && Crypto.address(p.key) == p.addr) { "key does not match address" }
        val old = trust.get(p.addr)
        if (old != null) {
            trust.put(old.copy(name = p.name, signKey = p.signKey, os = p.os, kind = if (p.kind != Kind.UNKNOWN) p.kind else old.kind))
            return
        }
        trust.put(p.copy(pairSecret = id.shared(p.key, "family-pair")))
    }

    /** forget drops a known device: we stop answering it. Our conversation's dictionaries and history go too. */
    fun forget(addr: String) = onLoop {
        dicts.forget(addr)
        learner.forget(addr)
        peers.remove(addr)?.let { ps -> for (c in ps.calls.values) c.completeExceptionally(IllegalStateException("device forgotten")) }
        current.remove(addr)?.let { sessions.remove(it.local) }
        val fw = trust.get(addr)?.forward ?: emptyList() // the devices we forwarded to it for: they learn it is withdrawn
        trust.remove(addr)
        for (a in fw) hello(a)
    }

    // --- calls and events ---

    /**
     * call invokes tool.method on a known device and completes with the result elements. It
     * goes on stream 0: in order with every other stream-0 message. timeoutMs 0 — no timeout.
     */
    fun call(peer: String, tool: Int, method: Int, vararg args: Any?, timeoutMs: Long = 0): CompletableFuture<List<Any?>> =
        callOn(peer, 0, tool, method, *args, timeoutMs = timeoutMs)

    /**
     * callOn is call on a stream: in order with the stream's other messages, independent of other
     * streams (a loss on one does not hold up the rest). One stream per chat is natural; the
     * result comes back on the same stream.
     */
    fun callOn(peer: String, stream: Long, tool: Int, method: Int, vararg args: Any?, timeoutMs: Long = 0): CompletableFuture<List<Any?>> {
        val f = CompletableFuture<List<Any?>>()
        val msgArgs = args.toList()
        post {
            val ps = peerState(peer)
            if (ps == null) {
                f.completeExceptionally(IllegalArgumentException("unknown device"))
                return@post
            }
            val cid = ++ps.callID
            ps.calls[cid] = f
            if (tool == 0) ps.sysCalls.add(cid)
            f.whenComplete { _, _ -> post { ps.calls.remove(cid); ps.sysCalls.remove(cid) } }
            if (timeoutMs > 0) loop.schedule({ f.completeExceptionally(TimeoutException("call timed out")) }, timeoutMs, TimeUnit.MILLISECONDS)
            push(ps, Cbor.encode(listOf<Any?>(0, cid, tool, method) + msgArgs), stream, tool != 0)
        }
        if (closed) f.completeExceptionally(IllegalStateException("node closed"))
        return f
    }

    /** event sends event tool.event to a known device on stream 0 (in order, like calls). */
    fun event(peer: String, tool: Int, event: Int, vararg args: Any?) = eventOn(peer, 0, tool, event, *args)

    /** eventOn is event on a stream (see callOn). */
    fun eventOn(peer: String, stream: Long, tool: Int, event: Int, vararg args: Any?) {
        val msg = Cbor.encode(listOf<Any?>(3, tool, event) + args.toList())
        onLoop {
            val ps = peerState(peer) ?: throw IllegalArgumentException("unknown device")
            // a tool's events go only to devices with at least read on it (spec §8.1)
            if (tool != 0 && grantLevelOf(trust.get(peer)?.grants, toolNameOf(tool) ?: "") < LEVEL_READ) return@onLoop
            push(ps, msg, stream, tool != 0)
        }
    }

    /**
     * afterEvents completes when everything already received from the device on the stream (its
     * events and calls) has run through [onEvent] and the handlers. A call's result completes as
     * it arrives, ahead of the events queued before it: a client that must have all of them
     * (a chat's history before the answer to `session/load`) waits for this after the result.
     */
    fun afterEvents(peer: String, stream: Long = 0): CompletableFuture<Unit> {
        val f = CompletableFuture<Unit>()
        post {
            val ps = peerState(peer)
            if (ps == null) f.complete(Unit) else enqueue(ps, stream) { f.complete(Unit) }
        }
        if (closed) f.complete(Unit)
        return f
    }

    /** sendInfoForTest sends our hello again (tests: a changed kind, tools). */
    internal fun sendInfoForTest(peer: String) = onLoop { sendInfo(peer) }

    /** deliverForTest handles a message as if the device had sent it on stream 0 (tests). */
    internal fun deliverForTest(peer: String, msg: ByteArray) = onLoop { message(peer, msg, 0) }

    /** addDictForTest stores a dictionary as the node would (a pair's one too) and announces it (tests). */
    internal fun addDictForTest(d: Dict) = onLoop { addDictLocal(d) }

    /** heldForTest is how many messages from peer wait for a dictionary or its list (tests). */
    internal fun heldForTest(peer: String): Int = onLoop { peers[peer]?.waiting?.size ?: 0 }

    /** paths lists live roads to a known device: udp, tcp, relay:<address>. */
    fun paths(peer: String): List<String> = onLoop {
        val ps = peers[peer] ?: return@onLoop emptyList()
        val now = Clock.nanos()
        ps.eps.values.filter { now - it.lastRecv <= ALIVE_FOR }.map { it.ep.road.name }.distinct()
    }

    /** info is the hello (spec §6, 0.2): [name, os, implementation, {tool: version}, [dictionaries], hints, kind]. */
    private fun info(peer: String): List<Any?> {
        val tools = LinkedHashMap<Any?, Any?>()
        // tools whose handlers check the caller's level are tools too
        for (k in handlers.keys + levelHandlers.keys) if (k.first != 0 && !numbers.containsKey(k.first)) tools[k.first] = 1
        for (t in toolHandlers.keys) if (t != 0 && !numbers.containsKey(t)) tools[t] = 1
        val info = listOf(name, goos(), "p2pact-kotlin", tools, dicts.ids(peer), hints().toWire(), kind, namedTools())
        val fw = forwardsOf(peer).mapNotNull { addrBytes(it) } // whom we forward to for it (spec §3)
        return if (fw.isEmpty()) info else info + listOf(fw)
    }

    private fun hints(): Hints {
        advertise?.let {
            val h = if (it.relay == null && ownRelay != null) it.copy(relay = ownRelay) else it
            return h.copy(udp = withReflexive(h.udp))
        }
        return Hints(udp = withReflexive(udp?.localAddrs() ?: emptyList()), tcp = tcp?.localAddrs() ?: emptyList(), relay = ownRelay)
    }

    /** withReflexive adds the address our relay sees us at to UDP addresses, unless it is there (advertised hints too: it is where our socket is reached). */
    private fun withReflexive(udpAddrs: List<String>): List<String> {
        val refl = reflexive
        return if (refl == null || udp == null || ownRelay == null || refl in udpAddrs) udpAddrs else udpAddrs + refl
    }

    // --- receiving ---

    private fun receive(pkt: ByteArray, from: Endpoint) {
        // paused: what came is dropped unanswered, its sender sends it again after we resume
        if (pkt.size < 5 || closed || paused) return
        val now = Clock.nanos()
        try {
            when (pkt[0].toInt()) {
                P_DATA -> onData(now, pkt, from)
                P_INIT -> onInit(now, pkt, from)
                P_RESP -> onResp(now, pkt, from)
                P_PAIR1 -> onPair1(now, pkt, from)
                P_PAIR2 -> onPair2(now, pkt, from)
                P_PAIR3 -> onPair3(now, pkt, from)
                P_OBSERVE -> onObserve(now, pkt, from)
                P_RESET -> {
                    val idx = u32(pkt, 1)
                    for (s in sessions.values.toList()) {
                        if (s.remote == idx) {
                            sessions.remove(s.local)
                            if (current[s.peer] === s) current.remove(s.peer)
                        }
                    }
                }
            }
        } catch (e: NoiseException) {
            // a stranger or a damaged packet: silence
        } catch (e: RuntimeException) {
        }
    }

    private fun onData(now: Long, pkt: ByteArray, from: Endpoint) {
        if (pkt.size < DATA_HEADER + 16) {
            dropLog.note(now, "data-short:${from.key}") { "data packet of ${pkt.size} bytes from ${from.key}" }
            return
        }
        val idx = u32(pkt, 1)
        val s = sessions[idx]
        if (s == null) {
            // our handshake is still waiting for its reply, and data from the new session
            // overtook it: hold the data instead of resetting the session
            val h = hs[idx]
            if (h != null && !h.pair && h.early.size < 16) {
                h.early.add(pkt to from)
                return
            }
            val k = from.key
            dropLog.note(now, "data-unknown-session:$k") { "data for unknown session $idx from $k (answered with a reset)" }
            if (now - (resetAt[k] ?: 0L) >= 5 * SEC) {
                resetAt[k] = now
                from.road.send(from.addr, cat(byteArrayOf(P_RESET.toByte()), be32(idx)))
            }
            return
        }
        val cnt = u32(pkt, 5)
        val plain = s.recv.decryptAt(cnt, pkt.copyOf(DATA_HEADER), pkt, DATA_HEADER)
        if (plain == null) {
            dropLog.note(now, "data-decrypt:${s.peer}") { "${s.peer.take(8)} decryption failed: session ${s.local}, packet $cnt, ${pkt.size} bytes" }
            return
        }
        if (!s.win.accept(cnt)) {
            dropLog.note(now, "data-replay:${s.peer}") { "${s.peer.take(8)} packet $cnt of session ${s.local} is a repeat or too old" }
            return
        }
        s.lastRecv = now
        if (current[s.peer] == null) current[s.peer] = s
        val ps = peerState(s.peer) ?: return
        ps.heard = true
        // a packet on a better road than the one in use (a probe, spec §7) is answered on it: the
        // other side hears the road too, and both move to it
        val c = candidates(s.peer, ps, now, false)
        val better = c.size == 1 && roadRank(from.road) < roadRank(c[0].ep.road)
        seen(ps, from, now, s.local)
        if (better) sealTo(s, ps.eps[from.key]!!, now, keepalive())
        ps.st.receive(now, plain) { m, z, st -> inbound(s.peer, m, z, st) }
        if (ps.st.ackDue != 0L && now >= ps.st.ackDue) wake() // an ack is due now
    }

    /** onInit: a known device starts a session (Noise_IK) with data in the first packet (spec §4.2). */
    private fun onInit(now: Long, pkt: ByteArray, from: Endpoint) {
        val h = Handshake(Pattern.IK, false, PROLOGUE.toByteArray(), id.key)
        val payload = h.readMessage(pkt.copyOfRange(5, pkt.size))
        if (payload.size < 12) return
        val peer = Crypto.address(h.rs!!)
        val known = trust.get(peer) ?: return // silence to strangers
        if (known.kind == Kind.PLUGIN && !isLocal(from)) return // a plugin is reachable over the local socket only (spec §2)
        val ps = peerState(peer) ?: return
        val ts = u64(payload, 0)
        val age = System.currentTimeMillis() * MS - ts
        if (ts <= ps.lastTS || age > TS_SKEW || age < -TS_SKEW) return // a replay of an old start
        ps.lastTS = ts
        val local = newIndex()
        val resp = h.writeMessage(be32(bootFor(ps)))
        val (c1, c2) = h.ciphers ?: return
        val s = Session(peer, local, u32(pkt, 1), c2, c1, now)
        sessions[local] = s
        current[peer] = s
        handshakeCount.incrementAndGet()
        seen(ps, from, now, s.local)
        bootOf(ps, u32(payload, 8))
        from.road.send(from.addr, cat(byteArrayOf(P_RESP.toByte()), be32(s.remote), be32(local), resp))
        if (from.road is RelayRoad || from.road is AttachedRoad || from.road is ViaRoad) startBurst(now, peer) // trigger c
        // data in the first packet; from a device that has not heard our boot id it may be
        // numbered for our previous boot, to be renumbered once it gets our reply: drop it
        // unacknowledged, it comes again in the session (spec §4.2)
        if (payload.size > 12 && ps.heard) {
            ps.st.receive(now, payload.copyOfRange(12, payload.size)) { m, z, st -> inbound(peer, m, z, st) }
        }
        sendInfo(peer)
    }

    private fun onResp(now: Long, pkt: ByteArray, from: Endpoint) {
        if (pkt.size < 9) return
        val local = u32(pkt, 1)
        val h = hs[local] ?: return
        if (h.pair) return
        val payload = h.hs.readMessage(pkt.copyOfRange(9, pkt.size))
        val (c1, c2) = h.hs.ciphers ?: return
        if (payload.size < 4) return
        hs.remove(local)
        val s = Session(h.peer, local, u32(pkt, 5), c1, c2, now)
        sessions[local] = s
        current[h.peer] = s
        handshakeCount.incrementAndGet()
        val ps = peerState(h.peer) ?: return
        ps.heard = true
        seen(ps, from, now, s.local)
        bootOf(ps, u32(payload, 0))
        if (from.road is RelayRoad || from.road is AttachedRoad || from.road is ViaRoad) startBurst(now, h.peer) // trigger c
        sendInfo(h.peer)
        for ((p, f) in h.early) onData(now, p, f)
    }

    /** onPair1: someone joins with our invite (Noise_XXpsk2, we respond). */
    private fun onPair1(now: Long, pkt: ByteArray, from: Endpoint) {
        if (pkt.size < 21) return
        val inv = invites[pkt.copyOfRange(1, 17).hex()] ?: return
        if (System.currentTimeMillis() > inv.exp) return
        val h = Handshake(Pattern.XXpsk2, false, PROLOGUE.toByteArray(), id.key, psk = inv.secret)
        h.readMessage(pkt.copyOfRange(21, pkt.size))
        val msg2 = h.writeMessage(pairPayload())
        val local = newIndex()
        val remoteIdx = u32(pkt, 17)
        hs[local] = PendingHs(true, h, now, invite = inv, remoteIdx = remoteIdx)
        from.road.send(from.addr, cat(byteArrayOf(P_PAIR2.toByte()), be32(remoteIdx), be32(local), msg2))
    }

    /** onPair2: we are joining; the invite owner answered. */
    private fun onPair2(now: Long, pkt: ByteArray, from: Endpoint) {
        if (pkt.size < 9) return
        val local = u32(pkt, 1)
        val h = hs[local] ?: return
        if (!h.pair || h.done == null) return
        val payload = try { h.hs.readMessage(pkt.copyOfRange(9, pkt.size)) } catch (e: NoiseException) { return } // wrong secret or a stranger
        val inv = h.invite!!
        if (!same(h.hs.rs!!, inv.key)) {
            hs.remove(local)
            h.done.completeExceptionally(IllegalStateException("device key does not match the invite"))
            return
        }
        val pp = parsePair(payload)
        val msg3 = h.hs.writeMessage(pairPayload(h.wants))
        val (c1, c2) = h.hs.ciphers ?: return
        hs.remove(local)
        val peer = Crypto.address(inv.key)
        val wh = pp.hints
        val hints = Hints(
            udp = wh.udp.ifEmpty { inv.hints.udp }, tcp = wh.tcp.ifEmpty { inv.hints.tcp }, relay = wh.relay ?: inv.hints.relay,
        )
        val p = Peer(peer, inv.key, pp.name, inv.secret, hints, signKey = pp.signKey, os = pp.os, kind = pp.kind, local = isLocal(from),
            granted = if (h.wants != null) emptyList() else null) // asked: nothing until the first 0.6 (spec §2)
        trust.put(p)
        val s = Session(peer, local, u32(pkt, 5), c1, c2, now)
        sessions[local] = s
        current[peer] = s
        val ps = peerState(peer) ?: return
        seen(ps, from, now, s.local)
        if (from.road is RelayRoad || from.road is AttachedRoad || from.road is ViaRoad) startBurst(now, peer) // trigger c
        bootOf(ps, pp.boot)
        from.road.send(from.addr, cat(byteArrayOf(P_PAIR3.toByte()), be32(s.remote), msg3))
        paired(trust.get(peer) ?: p)
        h.done.complete(trust.get(peer) ?: p)
    }

    /** onPair3: the joiner confirmed; pairing is complete. */
    private fun onPair3(now: Long, pkt: ByteArray, from: Endpoint) {
        val local = u32(pkt, 1)
        val h = hs[local] ?: return
        if (!h.pair || h.done != null) return
        val payload = h.hs.readMessage(pkt.copyOfRange(5, pkt.size))
        val (c1, c2) = h.hs.ciphers ?: return
        val inv = h.invite!!
        val pp = parsePair(payload)
        val preset = inviteGrants[inv.id.hex()]
        val forProgram = preset != null
        // a plugin pairs over the local socket only, with an invite made for programs (spec §2)
        if ((pp.kind == Kind.PLUGIN || forProgram) && (pp.kind != Kind.PLUGIN || !isLocal(from))) return
        hs.remove(local)
        invites.remove(inv.id.hex()) // single use
        ownRelay?.let { relay(it).leave(inv.id.hex()) }
        val key = h.hs.rs!!.copyOf()
        val peer = Crypto.address(key)
        var p =Peer(peer, key, pp.name, inv.secret, pp.hints, signKey = pp.signKey, os = pp.os, kind = pp.kind, via = inv.id.hex())
        // what the newcomer may use (spec §2): without wants it asks for everything and keeps the
        // default; with them, and no onWants to narrow them, it gets what it asked. With onWants
        // the application decides: until it does the newcomer may use nothing.
        pp.wants?.let { p = p.copy(grants = cleanGrants(it)) }
        var decide = onWants
        if (decide != null) p = p.copy(grants = emptyList())
        if (preset != null) { // the install gave the grants: nobody is asked
            decide = null
            p = p.copy(grants = cleanGrants(preset))
        }
        if (pp.kind == Kind.PLUGIN) p = p.copy(hints = Hints()) // reachable over the local socket only
        inviteGrants.remove(inv.id.hex())
        trust.put(p)
        // the joiner was the initiator; we are the responder
        val s = Session(peer, local, h.remoteIdx, c2, c1, now)
        sessions[local] = s
        current[peer] = s
        val ps = peerState(peer) ?: return
        seen(ps, from, now, s.local)
        if (from.road is RelayRoad || from.road is AttachedRoad || from.road is ViaRoad) startBurst(now, peer) // trigger c
        bootOf(ps, pp.boot)
        val ask = decide
        if (ask != null) {
            val wants =cleanGrants(pp.wants ?: defaultGrants())
            val newcomer = trust.get(peer) ?: p
            sendInfo(peer)
            execute {
                val grants = try { ask(newcomer, wants) } catch (e: Exception) { null }
                if (grants == null) { // refused: the newcomer is forgotten
                    forget(peer)
                } else {
                    try { setGrants(peer, grants) } catch (e: IllegalArgumentException) { return@execute }
                    val cb = onPaired
                    val now2 = trust.get(peer)
                    if (cb != null && now2 != null) callbacks.execute { cb(now2) }
                }
            }
            return
        }
        paired(trust.get(peer) ?: p)
    }

    private fun paired(p: Peer) {
        sendInfo(p.addr)
        onPaired?.let { cb -> callbacks.execute { cb(p) } }
    }

    /** bootOf records the other device's boot id; a change means its receiving restarted. */
    private fun bootOf(ps: PeerState, boot: Long) {
        if (ps.boot != 0L && ps.boot != boot) ps.st.reset()
        ps.boot = boot
    }

    /** sendInfo sends our hello: name, where to find us and our dictionaries (event 0.2). */
    private fun sendInfo(peer: String) {
        val ps = peerState(peer) ?: return
        hintsSent = Cbor.encode(hints().toWire()) // what the devices know of us (reannounce)
        push(ps, Cbor.encode(listOf<Any?>(3, 0, 2) + info(peer)), 0, false)
        grantsEvent(peer, ps)
    }

    /**
     * grantsEvent tells the device what it may use, unless we never set it (the default it assumes).
     * A newcomer that asked has an explicit set, even ["*", 2]: it waits for this event (spec §2).
     */
    private fun grantsEvent(peer: String, ps: PeerState) {
        val g = trust.get(peer)?.grants ?: return
        push(ps, Cbor.encode(listOf<Any?>(3, 0, 6, grantsWire(g))), 0, false)
    }

    /** message handles a reassembled message (spec §6). */
    private fun message(peer: String, msg: ByteArray, stream: Long) {
        val a = try { Cbor.decode(msg).asList() } catch (e: Exception) { null }
        if (a == null || a.size < 2) {
            dropLog.note(Clock.nanos(), "message-malformed:$peer") { "${peer.take(8)} message of ${msg.size} bytes is not a list of 2+ items" }
            return
        }
        val ps = peerState(peer) ?: return
        when (a[0].asLong()) {
            0L -> { // call
                if (a.size < 4) return
                val cid = a[1].asLong() ?: return
                val tool = a[2].asInt() ?: return
                val method = a[3].asInt() ?: return
                if (tool != 0) hear(peer, msg)
                var h = handlers[tool to method]
                var level = 0
                var forbidden = false
                if (tool != 0) { // grants (spec §8.1): tool 0 is always allowed
                    level = grantLevelOf(trust.get(peer)?.grants, toolNameOf(tool) ?: "")
                    forbidden = level < requiredLevel(tool, method)
                }
                val lh = levelHandlers[tool to method]
                val th = toolHandlers[tool]
                if (lh != null && !forbidden) {
                    val lv = level
                    h = Handler { p, args -> lh.handle(p, lv, args) }
                }
                if (h == null && th != null && !forbidden) {
                    val lv = level
                    h = Handler { p, args -> th.handle(p, lv, method, args) }
                }
                val args = a.subList(4, a.size)
                val boot = ps.boot
                fun reply(res: List<Any?>?, err: Throwable?) {
                    val e = if (err is java.util.concurrent.CompletionException && err.cause != null) err.cause else err
                    val out: List<Any?> = when (e) {
                        null -> listOf<Any?>(1, cid) + res.orEmpty()
                        is P2pactError -> listOf(2, cid, e.code, e.message ?: "")
                        else -> listOf(2, cid, Errors.FAILED, e.message ?: e.toString())
                    }
                    val b = Cbor.encode(out)
                    post {
                        // the result goes back on the call's stream, unless the caller restarted meanwhile
                        val p = peerState(peer)
                        if (p != null && (boot == 0L || p.boot == boot)) {
                            // a hello, like the event: never compressed (spec §5)
                            if (tool == 0 && method == 2) { p.st.push(b, false, stream, true); wake() }
                            else push(p, b, stream, tool != 0, reply = true)
                        }
                    }
                }
                val run: () -> Unit = {
                    if (forbidden) {
                        reply(null, P2pactError(Errors.FORBIDDEN, "forbidden"))
                    } else if (h == null) {
                        reply(null, P2pactError(Errors.NO_METHOD, "no such method"))
                    } else {
                        val res = try { h.handle(peer, args) } catch (e: Exception) { reply(null, e); null }
                        // a reply given later: the turn ends here, the reply goes when it is ready
                        if (res is Later) res.reply.whenComplete { r, e -> reply(r, e) }
                        else if (res != null) reply(res, null)
                    }
                }
                // service calls (a dictionary, a ping) never wait behind a slow handler
                if (tool == 0) execute(run) else enqueue(ps, stream, run)
            }
            1L, 2L -> { // result, error
                val cid = a[1].asLong() ?: return
                val f = ps.calls[cid] ?: return
                if (!ps.sysCalls.contains(cid)) hear(peer, msg)
                ps.calls.remove(cid)
                if (a[0] == 1L) {
                    f.complete(a.subList(2, a.size))
                } else {
                    f.completeExceptionally(P2pactError(a.getOrNull(2).asInt() ?: Errors.FAILED, a.getOrNull(3).asString() ?: ""))
                }
            }
            3L -> { // event
                if (a.size < 3) return
                val tool = a[1].asInt() ?: return
                val ev = a[2].asInt() ?: return
                if (tool == 0 && ev == 2 && a.size >= 9) { // hello: name, hints, dictionaries
                    val oldUdp = trust.get(peer)?.hints?.udp ?: emptyList()
                    trust.setHints(peer, a[3].asString() ?: "", a[4].asString() ?: "", Hints.fromWire(a[8]))
                    if ((trust.get(peer)?.hints?.udp ?: emptyList()) != oldUdp) punchUnlessDirect(peer) // trigger b
                    if (a.size >= 10) a[9].asInt()?.let { trust.setKind(peer, it) }
                    ps.named = if (a.size >= 11) parseNamed(a[10]) else emptyMap()
                    ps.fixed = parseFixed(a[6])
                    ps.dicts = idsOf(a[7])
                    ps.lacks = ArrayList()
                    ps.tried = ArrayList()
                    fetchNew(peer, ps)
                    drain(peer, ps)
                    heardForwards(peer, ps, a.getOrNull(11))
                    onHello?.let { cb -> callbacks.execute { cb(peer) } }
                    return
                }
                if (tool == 0 && ev == EV_FORWARD) { // carry a packet to another device (spec §3)
                    forward(peer, a.subList(3, a.size))
                    return
                }
                if (tool == 0 && ev == EV_FORWARDED) { // a packet another device sent us through this one
                    forwarded(peer, a.subList(3, a.size))
                    return
                }
                if (tool == 0 && ev == 6 && a.size >= 4) { // what we may use of its tools
                    parseGrants(a[3])?.let { g ->
                        trust.setGranted(peer, g)
                        onGranted?.let { cb -> callbacks.execute { cb(peer, g) } }
                    }
                    return
                }
                if (tool == 0 && ev == 5 && a.size >= 4) { // the dictionary list changed
                    ps.dicts = idsOf(a[3])
                    ps.lacks = ArrayList()
                    ps.tried = ArrayList()
                    fetchNew(peer, ps)
                    drain(peer, ps)
                    return
                }
                if (tool != 0) hear(peer, msg)
                val cb = onEvent ?: return
                val args = a.subList(3, a.size)
                enqueue(ps, stream) { cb(peer, tool, ev, args) }
            }
        }
    }

    /** parseNamed reads the hello's {name: [tool, version]}; a malformed entry is skipped. */
    private fun parseFixed(v: Any?): Map<Int, Int> {
        val m = v as? Map<*, *> ?: return emptyMap()
        val out = HashMap<Int, Int>()
        for ((k, e) in m) out[k.asInt() ?: continue] = e.asInt() ?: continue
        return out
    }

    private fun parseNamed(v: Any?): Map<String, ToolRef> {
        val m = v as? Map<*, *> ?: return emptyMap()
        val out = HashMap<String, ToolRef>()
        for ((k, e) in m) {
            val l = e.asList() ?: continue
            val name = k as? String ?: continue
            out[name] = ToolRef(l.getOrNull(0).asInt() ?: continue, l.getOrNull(1).asInt() ?: continue)
        }
        return out
    }

    private fun execute(f: () -> Unit) {
        try {
            workers.execute(f)
        } catch (e: java.util.concurrent.RejectedExecutionException) { // closed
        }
    }

    /**
     * enqueue runs f behind the stream's earlier calls and events. Each stream has its own turn
     * on the worker pool while it has work: a slow handler holds up its stream only.
     */
    private fun enqueue(ps: PeerState, stream: Long, f: () -> Unit) {
        val ib = ps.inbox.getOrPut(stream) { Inbox() }
        ib.q.addLast(f)
        if (ib.running) return
        ib.running = true
        runNext(ps, stream, ib)
    }

    private fun runNext(ps: PeerState, stream: Long, ib: Inbox) {
        val f = ib.q.removeFirstOrNull()
        if (f == null || closed) {
            ib.running = false
            if (ps.inbox[stream] === ib) ps.inbox.remove(stream)
            return
        }
        execute {
            try {
                f()
            } catch (e: Exception) { // a failing callback does not stop its stream
            } finally {
                post { runNext(ps, stream, ib) }
            }
        }
    }

    // --- sending ---

    private fun peerState(peer: String): PeerState? {
        peers[peer]?.let { return it }
        if (trust.get(peer) == null) return null
        return PeerState(peer).also {
            it.st.drops.sink = { m -> log("${peer.take(8)} $m") }
            peers[peer] = it
        }
    }

    private val dropLog = DropLog { m -> log(m) }

    /** loseAcksFrom makes us ignore the acks of a device until the pair is reset (tests: it keeps sending, but nothing of ours is acknowledged). */
    internal fun loseAcksFrom(peer: String) = onLoop { peers[peer]?.st?.ignoreAcks = true }

    /** pendingTo is the number of our parts for a device not acknowledged yet (tests). */
    internal fun pendingTo(peer: String): Int = onLoop { peers[peer]?.st?.let { it.inflight.size + it.queue.size } ?: 0 }

    /** bootOutFor is the boot id we tell a device (tests). */
    internal fun bootOutFor(peer: String): Long = onLoop { peers[peer]?.let { bootFor(it) } ?: 0L }

    private fun log(msg: String) {
        val cb = onLog ?: return
        try { callbacks.execute { cb(msg) } } catch (e: java.util.concurrent.RejectedExecutionException) { }
    }

    /** bootFor is the boot id we tell this device: the one chosen at a stall reset, else our own. */
    private fun bootFor(ps: PeerState): Long = if (ps.bootOut != 0L) ps.bootOut else boot

    /**
     * stallReset does for one device what a restart of ours would: a new boot id for it, a reset
     * of delivery, a new session. It sees the boot id change, resets its side and both count
     * from 1 (spec §4.2). Nothing changes on the wire.
     */
    private fun stallReset(now: Long, peer: String, ps: PeerState) {
        var nb: Long
        do { nb = u32(randomBytes(4), 0) } while (nb == 0L || nb == bootFor(ps))
        val inflight = ps.st.inflight.size
        val sinceProgress = (now - ps.st.lastProgress) / SEC
        ps.bootOut = nb
        ps.stallAt = now
        ps.heard = false // it has not heard this boot id yet: its first data is dropped until it has
        ps.st.reset()
        sessions.entries.removeIf { it.value.peer == peer } // data of an old session would carry the old numbers
        current.remove(peer)
        hs.entries.removeIf { !it.value.pair && it.value.peer == peer }
        ps.lastInit = 0
        log("${peer.take(8)} stall reset: $inflight parts unacknowledged for ${sinceProgress}s while the device is heard; new boot id for it")
        wake()
    }

    private fun seen(ps: PeerState, from: Endpoint, now: Long, session: Long) {
        val e = ps.eps.getOrPut(from.key) { EpState(from) }
        e.lastRecv = now
        e.session = session
    }

    /** candidates picks where to send: the best live road; with none alive or on retransmission, all hints too. */
    private fun candidates(peer: String, ps: PeerState, now: Long, all: Boolean): List<EpState> {
        var alive = ps.eps.values.filter { now - it.lastRecv <= ALIVE_FOR }
        // prefer roads the current session was heard on: earlier sessions may have used roads that are gone now
        val cur = current[peer]
        if (cur != null && !all) {
            val mine = alive.filter { it.session == cur.local }
            if (mine.isNotEmpty()) alive = mine
        }
        if (alive.isNotEmpty() && !all) {
            // the road heard from last; a better kind only if heard within half a second of it (spec §7)
            var best = alive.maxByOrNull { it.lastRecv }!!
            for (e in alive) if (roadRank(e.ep.road) < roadRank(best.ep.road) && best.lastRecv - e.lastRecv < 500 * MS) best = e
            return listOf(best)
        }
        val out = ArrayList(alive)
        val p = trust.get(peer) ?: return out
        fun add(ep: Endpoint) {
            val e = ps.eps.getOrPut(ep.key) { EpState(ep) }
            if (out.none { it === e }) out.add(e)
        }
        val lr = loc
        val lp = localPath
        if (p.local && lr != null && lp != null) add(Endpoint(lr, lp)) // the device we dial on this computer
        if (p.kind == Kind.PLUGIN) return out // reachable over the local socket only, on the connection it opened
        udp?.let { u -> p.hints.udp.forEach { add(Endpoint(u, it)) } }
        tcp?.let { t -> p.hints.tcp.forEach { add(Endpoint(t, it)) } }
        pairRelay(p)?.let { add(Endpoint(it, p.relayChannel)) }
        for (a in apps) if (a.peer == peer) add(a.endpoint) // a road the application opened to this device
        // devices that forward to it for us (spec §3)
        for ((x, xs) in peers) if (x != peer && current[x] != null && peer in xs.forwards) add(Endpoint(via(x), peer))
        // a road via a third device takes retransmissions only while no other road is live: every
        // packet on it costs the forwarder (spec §7)
        if (alive.any { it.ep.road !is ViaRoad }) out.removeAll { it.ep.road is ViaRoad }
        return out
    }

    /**
     * roadRank orders kinds of roads (spec §7): UDP, TCP, a relay, then a road the application
     * provides or a road via a third device.
     */
    private fun roadRank(r: Road): Int = if (r is AttachedRoad || r is ViaRoad) 3 else when (r.name) { "udp" -> 0; "tcp", "local" -> 1; else -> 2 }

    /** sealTo sends packet content on one endpoint only (a keepalive, a probe). */
    private fun sealTo(s: Session, e: EpState, now: Long, plain: ByteArray) {
        if (paused) return
        if (e.ep.road.send(e.ep.addr, seal(s, plain))) e.lastSend = now
    }

    /**
     * probe tries the direct roads to a device while the session runs over a relay or a road the
     * application provides (spec §7): a keepalive to every UDP and TCP address known for it, every
     * [probeEvery]. The one that answers is live, and being better it takes over.
     */
    private fun probe(now: Long, peer: String, ps: PeerState, s: Session) {
        if (now - ps.lastProbe < probeEvery) return
        val c = candidates(peer, ps, now, false)
        if (c.size != 1 || roadRank(c[0].ep.road) < 2) return
        ps.lastProbe = now
        for (e in candidates(peer, ps, now, true)) if (roadRank(e.ep.road) < 2) sealTo(s, e, now, keepalive())
    }

    // --- via a third device (spec §3, Forward.kt) ---

    /**
     * ViaRoad is the road to other devices through forwarder x: send wraps a packet into event 0.7
     * to x; what x hands over (0.8) arrives on it. Its address is the device at the other end.
     */
    private inner class ViaRoad(val x: String) : Road {
        override val name = "via:$x"

        override fun send(addr: String, pkt: ByteArray): Boolean { // on the loop, like every road's send
            if (pkt.size > MAX_ROAD_PACKET) return false
            val raw = addrBytes(addr) ?: return false
            val ps = peers[x] ?: return false
            if (!direct(ps, Clock.nanos()) || ps.st.queue.size >= FORWARD_QUEUE) return false
            ps.st.push(Cbor.encode(listOf<Any?>(3, 0, EV_FORWARD, raw, pkt)), false, forwardStream(raw))
            wake()
            return true
        }
    }

    private fun via(x: String): ViaRoad = vias.getOrPut(x) { ViaRoad(x) }

    /**
     * direct: we are in session with the device and have a live road to it that is not via a third
     * device. Forwarding takes one hop only — no chains, no loops.
     */
    private fun direct(ps: PeerState, now: Long): Boolean =
        current[ps.addr] != null && ps.eps.values.any { it.ep.road !is ViaRoad && now - it.lastRecv <= ALIVE_FOR }

    /**
     * allowForward opts this device in (on) or out as a forwarder between two devices it trusts
     * (spec §3): one consent for both directions, kept with the trusted list. Both devices learn it
     * from our hello, sent again to them at once.
     */
    fun allowForward(a: String, b: String, on: Boolean): Unit = onLoop {
        require(a != b && a != id.addr && b != id.addr) { "forwarding needs two other devices" }
        val pa = trust.get(a) ?: throw IllegalArgumentException("unknown device")
        val pb = trust.get(b) ?: throw IllegalArgumentException("unknown device")
        require(pa.kind != Kind.PLUGIN && pb.kind != Kind.PLUGIN) { "a plugin is reachable over the local socket only" }
        fun set(p: Peer, other: String): Boolean {
            val list = (p.forward - other).let { if (on) (it + other).sorted() else it }
            if (list == p.forward) return false
            trust.setForward(p.addr, list)
            return true
        }
        if (set(pa, b)) hello(a)
        if (set(pb, a)) hello(b)
    }

    /** forwards lists the devices we forward to for a known device ([allowForward]). */
    fun forwards(peer: String): List<String> = onLoop { forwardsOf(peer) }

    private fun forwardsOf(peer: String): List<String> =
        trust.get(peer)?.forward?.filter { it != peer && trust.get(it) != null } ?: emptyList()

    /** forwarders lists the devices that forward for us to peer: their hellos list it. */
    fun forwarders(peer: String): List<String> = onLoop {
        peers.filter { (x, xs) -> x != peer && peer in xs.forwards }.keys.sorted()
    }

    /** forwardStats: packets this device forwarded for others, and those it dropped. */
    fun forwardStats(): Pair<Long, Long> = fwdCount.get() to fwdDropped.get()

    /** hello sends our hello again to a device in session (what we forward for it changed). */
    private fun hello(peer: String) {
        if (current[peer] == null) return
        val ps = peerState(peer) ?: return
        push(ps, Cbor.encode(listOf<Any?>(3, 0, 2) + info(peer)), 0, false)
    }

    /** heardForwards takes the list a hello gave; a device newly reachable through it gets a handshake at once. */
    private fun heardForwards(x: String, ps: PeerState, v: Any?) {
        val old = ps.forwards
        ps.forwards = (v.asList() ?: emptyList()).mapNotNull { (it as? ByteArray)?.takeIf { b -> b.size == 16 }?.let(::addrText) }
            .filter { it != x && it != id.addr } // trust is checked on use
        val now = Clock.nanos()
        for (a in ps.forwards) {
            if (a in old || current[a] != null) continue
            val pa = peerState(a) ?: continue
            pa.lastInit = 0
            startInit(now, a, pa, if (pa.st.idle()) null else pa.st.nextPacket(now, false)?.plain)
        }
    }

    /** forward: device from asks us to carry a packet to another device (event 0.7); what we may not or cannot forward is dropped silently. */
    private fun forward(from: String, args: List<Any?>) {
        val to = args.getOrNull(0) as? ByteArray
        val pkt = args.getOrNull(1) as? ByteArray
        if (to == null || pkt == null || to.size != 16 || pkt.size < 5 || pkt.size > MAX_ROAD_PACKET) {
            fwdDropped.incrementAndGet()
            return
        }
        val now = Clock.nanos()
        val dest = addrText(to)
        val pf = trust.get(from)
        val pd = if (dest == from || dest == id.addr || pf == null || dest !in pf.forward) null else peerState(dest)
        val ps = peers[from]
        if (pd == null || ps == null || !direct(ps, now) || !direct(pd, now) || pd.st.queue.size >= FORWARD_QUEUE) {
            fwdDropped.incrementAndGet()
            return
        }
        val src = addrBytes(from) ?: return
        val msg = Cbor.encode(listOf<Any?>(3, 0, EV_FORWARDED, src, pkt))
        if (!fwdOffer("$from>$dest", FwdPending(dest, msg, forwardStream(src), pkt.size), now)) {
            fwdDropped.incrementAndGet()
            return
        }
        forwardTap?.invoke(from, dest, pkt)
    }

    private fun fwdRate(): Double = (if (forwardRate > 0) forwardRate else DEFAULT_FORWARD_RATE).toDouble()

    /** fwdOfferForTest offers a packet of size bytes for a known device to the shaper (tests). */
    internal fun fwdOfferForTest(dir: String, to: String, size: Int, now: Long): Boolean = onLoop {
        peerState(to)
        fwdOffer(dir, FwdPending(to, byteArrayOf(1), 1, size), now)
    }

    /** fwdOffer forwards p now, or queues it behind its direction's rate; false — dropped. */
    private fun fwdOffer(dir: String, p: FwdPending, now: Long): Boolean {
        val b = fwdBuckets.getOrPut(dir) { FwdBucket(FORWARD_BURST.toDouble(), now) }
        b.refill(now, fwdRate())
        if (b.q.isEmpty() && b.tokens >= p.size) {
            b.tokens -= p.size
            fwdSend(p)
            return true
        }
        if (b.queued + p.size > FORWARD_BURST) return false
        b.q.addLast(p)
        b.queued += p.size
        return true
    }

    /** fwdRelease forwards what waited for its direction's rate (with every pump). */
    internal fun fwdReleaseForTest(now: Long) = onLoop { fwdRelease(now) }

    private fun fwdRelease(now: Long) {
        val it = fwdBuckets.entries.iterator()
        while (it.hasNext()) {
            val b = it.next().value
            if (b.q.isEmpty()) {
                if (now - b.at > 60 * SEC) it.remove() // full again long ago
                continue
            }
            b.refill(now, fwdRate())
            while (b.q.isNotEmpty() && b.tokens >= b.q.first().size) {
                val p = b.q.removeFirst()
                b.queued -= p.size
                b.tokens -= p.size
                fwdSend(p)
            }
        }
    }

    private fun fwdSend(p: FwdPending) {
        val pd = peers[p.to] ?: return
        pd.st.push(p.msg, false, p.stream)
        fwdCount.incrementAndGet()
        wake()
    }

    /**
     * forwarded: forwarder x hands over a packet another device sent us through it (event 0.8). It
     * is handled as arriving on the road via x — only from a device x told us it forwards to, and
     * only over a road to x that is not via a third device.
     */
    private fun forwarded(x: String, args: List<Any?>) {
        val src = args.getOrNull(0) as? ByteArray ?: return
        val pkt = args.getOrNull(1) as? ByteArray ?: return
        if (src.size != 16 || pkt.size < 5 || pkt.size > MAX_ROAD_PACKET) return
        val from = addrText(src)
        val xs = peers[x] ?: return
        if (from == x || from == id.addr || from !in xs.forwards || trust.get(from) == null || !direct(xs, Clock.nanos())) return
        receive(pkt, Endpoint(via(x), from))
    }

    // --- NAT hole punching ---

    /** liveDirect: the session with the device runs on a live UDP or TCP road. */
    private fun liveDirect(peer: String, ps: PeerState, now: Long): Boolean {
        if (forceIndirect) return false
        val c = candidates(peer, ps, now, false)
        return c.size == 1 && now - c[0].lastRecv <= ALIVE_FOR && (c[0].ep.road.name == "udp" || c[0].ep.road.name == "tcp")
    }

    private fun punchUnlessDirect(peer: String) {
        if (closed || paused) return
        val ps = peerState(peer) ?: return
        val now = Clock.nanos()
        if (current[peer] == null || liveDirect(peer, ps, now)) return
        startBurst(now, peer)
    }

    /** startBurst begins a punch burst to the device: for [punchFor], a keepalive every [punchGap] to each UDP address in its hints. */
    private fun startBurst(now: Long, peer: String) {
        if (paused || closed) return
        burstCount.incrementAndGet()
        bursts[peer] = Burst(now, now + punchFor)
    }

    /** burstStep sends the keepalives that are due; a burst ends after [punchFor]. */
    private fun burstStep(now: Long) {
        if (bursts.isEmpty()) return
        for ((peer, b) in bursts.entries.toList()) {
            if (now >= b.end) { bursts.remove(peer); continue }
            if (now < b.next) continue
            b.next = now + punchGap
            val s = current[peer]
            val ps = peers[peer]
            val u = udp
            val p = trust.get(peer)
            if (s == null || ps == null || u == null || p == null) { bursts.remove(peer); continue }
            for (a in p.hints.udp) {
                val e = ps.eps.getOrPut(Endpoint(u, a).key) { EpState(Endpoint(u, a)) }
                sealTo(s, e, now, keepalive())
            }
        }
    }

    /**
     * observe asks our relay which address it sees us at, from the UDP socket the UDP road uses: every [observeEvery],
     * or at once when [observeForce] is set (relay set, socket changed, resumed) — but not more than once a second.
     * A reflexive address the relay has not confirmed for [reflexiveStale] is dropped (another network, an old relay).
     */
    private fun observe(now: Long) {
        if (paused || closed) return
        val u = udp ?: return
        val h = ownRelay ?: return
        val gap = now - lastObserve
        if (gap < minOf(SEC, observeEvery) || (!observeForce && gap < observeEvery)) return
        if (reflexive != null && now - observeGot > reflexiveStale) setReflexive(now, null)
        observeForce = false
        lastObserve = now
        observing.values.removeIf { now - it.second > 60 * SEC }
        val to = u.resolve(h.addr) ?: return
        val nonce = randomBytes(16)
        observing[nonce.hex()] = to to now
        u.send(to, encodeObserve(nonce))
    }

    /** onObserve takes the relay's reply: only for a request of ours and from the address it went to. */
    private fun onObserve(now: Long, pkt: ByteArray, from: Endpoint) {
        if (from.road !== udp) return
        val o = decodeObserveReply(pkt) ?: return
        val (relayAddr, _) = observing[o.nonce.hex()] ?: return
        if (relayAddr != from.addr) return
        observing.remove(o.nonce.hex())
        observeGot = now
        setReflexive(now, joinHostPort(o.ip, o.port))
    }

    /** setReflexive records our address as the relay sees it (null — forget it); a change is announced at once, and a new address starts bursts. */
    private fun setReflexive(now: Long, addr: String?) {
        if (addr == reflexive) return
        reflexive = addr
        hintsAt = 0
        reannounce(now) // the hello carries it
        if (addr == null) return
        for ((peer, ps) in peers) { // trigger a
            if (current[peer] == null || liveDirect(peer, ps, now)) continue
            startBurst(now, peer)
        }
    }

    // --- application roads ---

    /**
     * attachRoad attaches a road the application provides (spec §3): Bluetooth LE GATT, a serial
     * line, a pipe. peer is the device it reaches, when the application knows it (it found that
     * device's Bluetooth advertisement, say): the node sends to it on this road like on its hints,
     * and starts a session over it at once if it has none. With peer null the road is bound by what
     * arrives on it: a handshake or session packet names the device, and the answers go back the
     * same way; until then it is offered for pairing ([join]). The road ranks below UDP, TCP and a
     * relay: it carries the session while nothing better is up, and the session moves to a better
     * road as soon as one answers (spec §7).
     */
    fun attachRoad(peer: String?, road: AppRoad, config: AppRoadConfig): AttachedRoad {
        require(config.mtu >= 1) { "an application road needs an MTU" }
        require(config.stream || config.mtu >= MAX_ROAD_PACKET) {
            "a datagram road must carry $MAX_ROAD_PACKET bytes; a smaller link that keeps order is a stream road"
        }
        if (peer != null && trust.get(peer) == null) throw IllegalArgumentException("unknown device")
        val a = AttachedRoad(road, config, peer, ::receiveFromRoad) { r -> post { detached(r) } }
        onLoop {
            apps.add(a)
            if (peer != null) appAttached(Clock.nanos(), a)
        }
        return a
    }

    /**
     * appAttached starts using a road the application attached for a device: a keepalive over it
     * when there is a session (so the other side binds it too), a handshake when not.
     */
    private fun appAttached(now: Long, a: AttachedRoad) {
        if (paused) return // it is offered on resume, with the other roads
        val peer = a.peer ?: return
        val ps = peerState(peer) ?: return
        val e = ps.eps.getOrPut(a.endpoint.key) { EpState(a.endpoint) }
        val s = current[peer]
        if (s != null) {
            sealTo(s, e, now, keepalive())
            return
        }
        ps.lastInit = 0
        startInit(now, peer, ps, if (ps.st.idle()) null else ps.st.nextPacket(now, false)?.plain)
    }

    private fun detached(a: AttachedRoad) {
        apps.remove(a)
        for (ps in peers.values) ps.eps.entries.removeIf { it.value.ep.road === a }
    }

    /** pairRelay picks the pair's relay: the one of the lower address, else the other's. */
    private fun pairRelay(p: Peer): RelayRoad? {
        val mine = ownRelay
        val theirs = p.hints.relay
        val (first, second) = if (p.addr < id.addr) theirs to mine else mine to theirs
        val h = first ?: second ?: return null
        return relay(h)
    }

    private fun relay(h: RelayHint): RelayRoad = relays.getOrPut(h.addr) { RelayRoad(h, ::receiveFromRoad) }

    private fun sendData(now: Long, peer: String, ps: PeerState, s: Session, plain: ByteArray, all: Boolean) {
        if (paused) return
        val pkt = seal(s, plain)
        for (e in candidates(peer, ps, now, all)) if (e.ep.road.send(e.ep.addr, pkt)) e.lastSend = now
    }

    private fun seal(s: Session, plain: ByteArray): ByteArray {
        val hdr = cat(byteArrayOf(P_DATA.toByte()), be32(s.remote), be32(s.sendN))
        val pkt = cat(hdr, s.send.encryptAt(s.sendN, hdr, plain))
        s.sendN++
        return pkt
    }

    /** startInit starts a session with a known device (Noise_IK); first is first-packet data. */
    private fun startInit(now: Long, peer: String, ps: PeerState, first: ByteArray?) {
        val p = trust.get(peer) ?: return
        if (paused || now - ps.lastInit < ps.initGap()) return
        ps.lastInit = now
        // keep the last few unanswered starts: a reply to any of them opens the session
        val pending = hs.entries.filter { !it.value.pair && it.value.peer == peer }.sortedBy { it.value.at }.map { it.key }.toMutableList()
        while (pending.size >= 3) hs.remove(pending.removeAt(0))
        val h = Handshake(Pattern.IK, true, PROLOGUE.toByteArray(), id.key, rs = p.key)
        lastTs = maxOf(lastTs + 1, System.currentTimeMillis() * MS) // strictly newer than the last start
        val msg1 = h.writeMessage(cat(be64(lastTs), be32(bootFor(ps)), first ?: ByteArray(0)))
        val local = newIndex()
        hs[local] = PendingHs(false, h, now, peer = peer)
        val pkt = cat(byteArrayOf(P_INIT.toByte()), be32(local), msg1)
        for (e in candidates(peer, ps, now, true)) if (e.ep.road.send(e.ep.addr, pkt)) e.lastSend = now
    }

    private fun wake() {
        if (woken || closed) return
        woken = true
        post {
            woken = false
            pump(Clock.nanos())
        }
    }

    /** pump sends what is queued and what is due for retransmission. */
    private fun pump(now: Long) {
        if (paused) return // nothing goes, and no timer counts a try: delivery resumes where it stopped
        fwdRelease(now)
        burstStep(now)
        for ((peer, ps) in peers) {
            val s = current[peer]
            if (s == null) {
                // take a part for the first packet only when a handshake really goes out (a
                // restarted device drops it unacknowledged until it has heard us: spec §4.2)
                if (!ps.st.idle() && now - ps.lastInit >= ps.initGap() && trust.get(peer) != null) {
                    startInit(now, peer, ps, ps.st.nextPacket(now, false)?.plain)
                }
                continue
            }
            // nothing for 10 s while retransmitting: the session looks dead, start a new one
            if (!ps.st.idle() && now - s.lastRecv > 10 * SEC && ps.st.stuck()) {
                current.remove(peer)
                continue
            }
            // the device is heard but nothing of ours is acknowledged: its state of our delivery
            // does not match ours. Reset the pair, at most once in STALL_RESET_GAP
            if (ps.st.stalled(now) && (ps.stallAt == 0L || now - ps.stallAt >= STALL_RESET_GAP)) {
                stallReset(now, peer, ps)
                continue
            }
            val c = candidates(peer, ps, now, false)
            if (c.size == 1) {
                val r = c[0].ep.road
                // a road via a third device may drop (the forwarder's limits): a window applies, as on UDP
                ps.st.reliable = if (r is AttachedRoad) r.config.stream else r.name != "udp" && r !is ViaRoad
                ps.st.link = if (r is AttachedRoad) r.rate else 0.0
            }
            var i = 0
            while (true) {
                if (i++ == 256) { // a burst at a time; the rest on the next wake
                    wake()
                    break
                }
                val next = ps.st.nextPacket(now, false) ?: break
                sendData(now, peer, ps, s, next.plain, next.retry)
            }
            for (e in ps.eps.values) { // keepalive on every quiet road
                if (now - e.lastRecv <= ALIVE_FOR && now - e.lastSend >= keepaliveGap) {
                    if (e.ep.road.send(e.ep.addr, seal(s, keepalive()))) e.lastSend = now
                }
            }
        }
    }

    /** maintain runs every second: connect to known devices, keep relay channels, clean up. */
    private fun maintain(now: Long) {
        if (paused) return
        for (p in trust.list()) {
            val ps = peerState(p.addr) ?: continue
            joinPair(p)
            val s = current[p.addr]
            if (s == null && now - ps.lastInit >= AUTO_CONNECT) startInit(now, p.addr, ps, null)
            if (s != null) probe(now, p.addr, ps, s)
        }
        unhold(now)
        observe(now)
        reannounce(now)
        sessions.entries.removeIf { (_, s) -> current[s.peer] !== s && now - s.lastRecv > SESSION_IDLE }
        hs.entries.removeIf { now - it.value.at > 60 * SEC }
        val wall = System.currentTimeMillis()
        for ((k, inv) in invites.entries.toList()) {
            if (wall > inv.exp) {
                invites.remove(k)
                inviteGrants.remove(k)
                ownRelay?.let { relay(it).leave(k) }
            }
        }
    }

    /** joinPair keeps the pair's relay channel open. */
    private fun joinPair(p: Peer) {
        pairRelay(p)?.join(p.relayChannel, if (p.addr < id.addr) "b" else "a")
    }

    private fun newIndex(): Long {
        while (true) {
            val i = u32(randomBytes(4), 0)
            if (i != 0L && !sessions.containsKey(i) && !hs.containsKey(i)) return i
        }
    }

    // --- compression (spec §5) ---

    /**
     * push queues a message, compressed when worth it: with our dictionary for this device, else
     * the newest one it also has. The slot refers to our list at send time: the list changes only
     * through event 0.5, which travels in the same order as messages. talk: the message is
     * conversation (not tool 0), so it goes to the history.
     */
    private fun push(ps: PeerState, msg: ByteArray, stream: Long, talk: Boolean, reply: Boolean = false) {
        if (noCompression || bootstrap(msg)) {
            ps.st.push(msg, false, stream, reply)
        } else {
            val (d, slot) = dicts.pick(ps.addr, ps.dicts, ps.lacks)
            val z = compress(msg, d, slot)
            if (talk && !noLearning) learner.talk(ps.addr, msg, d, z)
            if (z != null) ps.st.push(z, true, stream, reply) else ps.st.push(msg, false, stream, reply)
        }
        wake()
    }

    /** hear queues a conversation message we got from the device for the history. */
    private fun hear(peer: String, msg: ByteArray) {
        if (!noCompression && !noLearning) learner.hear(peer, msg)
    }

    /**
     * inbound decompresses a reassembled message and runs it in order. A missing dictionary is not
     * an error: we hold the message and everything after it and ask the sender for it; if we do
     * not know the sender's list yet (it restarted), we wait for its hello. While waiting, only
     * results of our calls, hellos and dictionary lists run out of order.
     */
    private fun inbound(peer: String, msg: ByteArray, zip: Boolean, stream: Long) {
        val ps = peerState(peer) ?: return
        if (ps.waiting.isNotEmpty()) {
            val r = unzip(ps, msg, zip)
            if (r is Unzip.Plain && outOfOrder(r.msg)) {
                message(peer, r.msg, stream)
                drain(peer, ps)
                return
            }
        }
        if (ps.waiting.isEmpty()) ps.waitSince = Clock.nanos()
        ps.waiting.addLast(Inbound(msg, zip, stream))
        drain(peer, ps)
    }

    /**
     * unhold: held messages do not wait forever (spec §5) — after HOLD_ASK we ask again (the hello,
     * the dictionary); after HOLD_DROP they are dropped (the sender resends what matters) and the
     * lists are learnt anew.
     */
    private fun unhold(now: Long) {
        // a copy: a message run here may add a device (a packet through a forwarder, spec §3)
        for ((peer, ps) in peers.entries.toList()) {
            if (ps.waiting.isEmpty()) continue
            val held = now - ps.waitSince
            when {
                held >= holdDrop -> {
                    val k = ps.waiting.size
                    ps.waiting.clear()
                    ps.fetching = false; ps.askingInfo = false
                    ps.dicts = emptyList(); ps.lacks = ArrayList(); ps.tried = ArrayList()
                    sendInfo(peer)
                    onHeld?.let { cb -> io.execute { cb(peer, k) } }
                }
                held >= holdAsk -> if (ps.dicts.isEmpty()) askInfo(peer, ps) else { ps.tried = ArrayList(); drain(peer, ps) }
            }
        }
    }

    /**
     * reannounce: our addresses changed (another network, an advertised address) — tell the devices
     * in session at once with our hello, not at the next handshake (as p2pact-go).
     */
    private fun reannounce(now: Long) {
        if (now - hintsAt < 5 * SEC) return
        hintsAt = now
        val sent = hintsSent ?: return
        val cur = Cbor.encode(hints().toWire())
        if (cur.contentEquals(sent)) return
        for (peer in current.keys.toList()) sendInfo(peer)
    }

    /** askInfo asks the device for its hello (0.2 info) when we hold its messages without its list. */
    private fun askInfo(peer: String, ps: PeerState) {
        val now = Clock.nanos()
        if (ps.askingInfo || now - ps.askedInfo < 10 * SEC) return
        ps.askingInfo = true; ps.askedInfo = now
        call(peer, 0, 2, timeoutMs = 30_000).whenComplete { res, err ->
            post {
                ps.askingInfo = false
                if (err != null || res == null || res.size < 5 || ps.dicts.isNotEmpty() || peers[peer] !== ps) return@post
                ps.dicts = idsOf(res[4])
                fetchNew(peer, ps)
                drain(peer, ps)
            }
        }
    }

    /** drain runs waiting messages in order until one cannot be decoded yet. */
    private fun drain(peer: String, ps: PeerState) {
        while (ps.waiting.isNotEmpty()) {
            val w = ps.waiting.first()
            when (val r = unzip(ps, w.msg, w.zip)) {
                Unzip.Missing -> {
                    val did = ps.dicts[(w.msg[0].toInt() and 0xff) - 1]
                    if (did.isNotEmpty()) {
                        if (!hasId(ps.tried, did)) fetchDict(peer, ps, did) // one we could not get: unhold asks again, then drops
                        return
                    }
                    ps.waiting.removeFirst() // a free slot: the sender dropped that dictionary, the message cannot be read
                    onHeld?.let { cb -> io.execute { cb(peer, 1) } }
                }
                Unzip.NoList -> { askInfo(peer, ps); return } // wait for a hello or 0.5, and ask for it
                Unzip.Bad -> ps.waiting.removeFirst()
                is Unzip.Plain -> {
                    ps.waiting.removeFirst()
                    message(peer, r.msg, w.stream)
                }
            }
        }
    }

    private sealed class Unzip {
        class Plain(val msg: ByteArray) : Unzip()
        object Missing : Unzip() // we lack the dictionary in that slot
        object NoList : Unzip() // the slot is beyond the list we know
        object Bad : Unzip()
    }

    private fun unzip(ps: PeerState, msg: ByteArray, zip: Boolean): Unzip {
        if (!zip) return Unzip.Plain(msg)
        if (msg.isEmpty()) return Unzip.Bad
        var d: Dict? = null
        val slot = msg[0].toInt() and 0xff
        if (slot > 0) {
            if (slot > ps.dicts.size) return Unzip.NoList
            d = dicts.get(ps.dicts[slot - 1], ps.addr) ?: return Unzip.Missing
        }
        return try { Unzip.Plain(decompress(msg, d)) } catch (e: Exception) { Unzip.Bad }
    }

    /** fetchNew asks the device for the newest dictionary in its list that we lack: so it can compress with it. */
    private fun fetchNew(peer: String, ps: PeerState) {
        val did = ps.dicts.firstOrNull { it.isNotEmpty() && dicts.get(it, peer) == null && !hasId(ps.tried, it) } ?: return
        fetchDict(peer, ps, did)
    }

    /**
     * fetchDict asks the device for dictionary id (0.5 dict): one it compressed a waiting message
     * with, or a new one in its list. What we get belongs to the pair with it.
     */
    private fun fetchDict(peer: String, ps: PeerState, did: ByteArray) {
        if (ps.fetching) return
        ps.fetching = true
        fun attempt(tryN: Int) {
            call(peer, 0, 5, did, timeoutMs = 30_000).whenComplete { res, err ->
                post {
                    val raw = if (err == null) res?.getOrNull(0).asBytes() else null
                    var d: Dict? = if (raw != null && same(dictId(raw), did)) {
                        try { Dict(raw, peer, false) } catch (e: Exception) { null }
                    } else null
                    if (d == null && tryN < 2 && !closed && peers[peer] === ps) {
                        attempt(tryN + 1)
                        return@post
                    }
                    ps.fetching = false
                    if (closed || peers[peer] !== ps) return@post // forgotten meanwhile
                    if (d != null && !addDictLocal(d)) d = null // could not store it: do not ask again and again
                    // not dropped at once even if a message waits for it: it stays held, unhold asks
                    // again after holdAsk and drops it after holdDrop, telling the application (onHeld)
                    if (d == null) ps.tried.add(did)
                    drain(peer, ps)
                    fetchNew(peer, ps)
                }
            }
        }
        attempt(0)
    }

    /**
     * dictHandler serves 0.5 dict [id] → dictionary bytes, only one the asker may see. A device that
     * asks lacks it, so we stop compressing with it for that device (this reply included) until it
     * announces again.
     */
    internal fun dictHandler(peer: String, args: List<Any?>): List<Any?> {
        val did = args.getOrNull(0).asBytes() ?: throw P2pactError(Errors.BAD_ARGS, "dictionary id required")
        allowDict?.let { if (!it(peer, did)) throw P2pactError(Errors.FORBIDDEN, "dictionary is for the family only") }
        val d = onLoop {
            peers[peer]?.lacks?.add(did)
            dicts.get(did, peer)
        } ?: throw P2pactError(Errors.NOT_FOUND, "no such dictionary")
        return listOf(d.raw)
    }

    /** addDict stores a new (newest) common dictionary — [CommonDict.raw], say — and announces it (event 0.5). */
    fun addDict(raw: ByteArray) {
        val d = Dict(raw)
        if (!onLoop { addDictLocal(d) }) throw java.io.IOException("could not store the dictionary")
    }

    /**
     * addDictLocal stores a dictionary and announces the new list to the devices that see it: all
     * for a common one, the pair's device for its own. Only over a live session: a new one starts
     * with our hello, which carries the list.
     */
    private fun addDictLocal(d: Dict): Boolean {
        try {
            dicts.add(d)
        } catch (e: Exception) {
            return false
        }
        for (p in trust.list()) {
            if (!d.visible(p.addr) || current[p.addr] == null) continue
            peerState(p.addr)?.st?.push(Cbor.encode(listOf(3, 0, 5, dicts.ids(p.addr))), false, 0)
        }
        wake()
        return true
    }

    /** dictIds lists the dictionary ids peer sees, by slot (an empty id — a free slot). */
    fun dictIds(peer: String): List<ByteArray> = onLoop { dicts.ids(peer) }

    /**
     * dictState tells what compresses messages to peer: own — our newest dictionary trained for it
     * (null — none yet), using — the one used now (null — none, plain zstd), training — a new one
     * is due or being trained, or messages wait to be learnt.
     */
    fun dictState(peer: String): DictState = onLoop {
        val ps = peers[peer]
        DictState(
            own = dicts.own(peer)?.id,
            using = ps?.let { dicts.pick(peer, it.dicts, it.lacks).first?.id },
            training = learner.training(peer),
        )
    }

    /** historySize is how much of what we sent and got the history of peer holds (tests). */
    internal fun historySize(peer: String): Pair<Int, Int> = onLoop { learner.historySize(peer) }

    internal fun learnTick() = onLoop { learner.tick() }

    /** dropSession forgets the session with peer and makes what is in flight due at once (tests). */
    internal fun dropSession(peer: String) = onLoop {
        current.remove(peer)
        peers[peer]?.st?.inflight?.values?.forEach { it.sent = 0 }
        wake()
    }
}

private fun idsOf(v: Any?): List<ByteArray> = v.asList()?.mapNotNull { it as? ByteArray } ?: emptyList()

/** outOfOrder: results and errors of our calls, hellos and dictionary lists may skip the queue. */
/**
 * bootstrap: a hello or a dictionary list ([3, 0, 2|5, …]) carries what the receiver needs to
 * decompress, so it always goes uncompressed — a device that restarted must be able to read it.
 */
/** Held messages (spec §5): ask again after holdAsk, drop after holdDrop; tests shorten them. */
@Volatile internal var holdAsk = 15 * SEC
@Volatile internal var holdDrop = 120 * SEC

internal fun bootstrap(m: ByteArray): Boolean =
    m.size > 3 && m[1].toInt() == 3 && m[2].toInt() == 0 && (m[3].toInt() == 2 || m[3].toInt() == 5)

private fun outOfOrder(m: ByteArray): Boolean {
    if (m.size < 2) return false
    return m[1].toInt() == 1 || m[1].toInt() == 2 || (m.size > 3 && m[1].toInt() == 3 && m[2].toInt() == 0 && (m[3].toInt() == 2 || m[3].toInt() == 5)) ||
        forwardMsg(m)
}
