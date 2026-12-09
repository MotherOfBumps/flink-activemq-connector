# Evidence

Raw results of the spikes behind SPEC.md, run on 9 December 2026 with the Scala CLI and JDK 21. Each folder holds the sources and a RESULTS.txt.

## serializer-evolution-scala213

```
Scala 2.13.17, flink-scala-api-2 2.3.3, flink-core 2.2.1, GraalVM JDK 21 (run 2026-12-09)

v1 write
  wrote ref            CoproductTypeInformation     Instrument(I1,GBP), Counterparty(C1,Acme)
  wrote position       CaseClassTypeInfo            Position(EntityId(E1),10,500)
  wrote versionOfPos   CaseClassTypeInfo            EntityVersion(Some(Position(EntityId(E1),10,500)),10,0), EntityVersion(None,11,12)
  wrote versionOfRef   CaseClassTypeInfo            EntityVersion(Some(Counterparty(C2,Beta)),5,0)
  subtype order on the wire: Counterparty, Instrument          (declared: Instrument, Counterparty)

== scala 2.13 reads with v1 (unchanged model)
  ref            COMPATIBLE_AS_IS -> Instrument(I1,GBP), Counterparty(C1,Acme)
  position       COMPATIBLE_AS_IS -> Position(EntityId(E1),10,500)
  versionOfPos   COMPATIBLE_AS_IS -> EntityVersion(Some(Position(EntityId(E1),10,500)),10,0), EntityVersion(None,11,12)
  versionOfRef   COMPATIBLE_AS_IS -> EntityVersion(Some(Counterparty(C2,Beta)),5,0)
== scala 2.13 reads with v2a (sealed member Analytics appended; Position gains note: String = "none")
  ref            INCOMPATIBLE -> (not read)
  position       COMPATIBLE_AFTER_MIGRATION -> Position(EntityId(E1),10,500,none)
  versionOfPos   COMPATIBLE_AFTER_MIGRATION -> EntityVersion(Some(Position(EntityId(E1),10,500,none)),10,0), EntityVersion(None,11,12)
  versionOfRef   INCOMPATIBLE -> (not read)
  subtype order on the wire: Analytics, Counterparty, Instrument
== scala 2.13 reads with v2c (Position declared (id, qty, version) instead of (id, version, qty))
  position       COMPATIBLE_AS_IS -> Position(EntityId(E1),10,500)      i.e. qty=10, version=500: the two values swapped
  versionOfPos   COMPATIBLE_AS_IS -> EntityVersion(Some(Position(EntityId(E1),10,500)),10,0), EntityVersion(None,11,12)

neg/Neg.scala (case class with a field of a plain class and no TypeInformation) - compile error:
  magnolia: could not find org.apache.flinkx.api.semiauto.Typeclass[proto.neg.Handle]
    in parameter 'handle' of product type proto.neg.Holder

Notes
  - 2.13 derivation needs org.scala-lang:scala-reflect on the classpath, and a TypeTag for generic case classes:
      implicit def typeInfo[T: TypeInformation: TypeTag]: TypeInformation[EntityVersion[T]] = deriveTypeInformation
  - Cross-version (state written here, restored by Scala 3 with the same model, ids as plain case classes there):
      ref INCOMPATIBLE, position COMPATIBLE_AS_IS, versionOfPos COMPATIBLE_AS_IS, versionOfRef INCOMPATIBLE
      Scala 3 wire order: Instrument, Counterparty (declaration order)
  - Scala 3 cannot derive TypeInformation for a value class (no Mirror for `extends AnyVal`).
```

## serializer-evolution-scala3

```
== v2a
  ref            INCOMPATIBLE -> (not read)
  position       COMPATIBLE_AFTER_MIGRATION -> Position(E1,10,500,none)
  versionOfPos   COMPATIBLE_AFTER_MIGRATION -> EntityVersion(Some(Position(E1,10,500,none)),10,0), EntityVersion(None,11,12)
  versionOfRef   INCOMPATIBLE -> (not read)
== v2b
  ref            INCOMPATIBLE -> (not read)
  position       COMPATIBLE_AS_IS -> Position(E1,10,500)
  versionOfPos   COMPATIBLE_AS_IS -> EntityVersion(Some(Position(E1,10,500)),10,0), EntityVersion(None,11,12)
  versionOfRef   INCOMPATIBLE -> (not read)
== v2c
  ref            INCOMPATIBLE -> (not read)
  position       COMPATIBLE_AS_IS -> Position(E1,10,500)
  versionOfPos   COMPATIBLE_AS_IS -> EntityVersion(Some(Position(E1,10,500)),10,0), EntityVersion(None,11,12)
  versionOfRef   INCOMPATIBLE -> (not read)
== v2d
  ref            RESTORE FAILED: org.apache.flink.util.FlinkRuntimeException: java.lang.ClassNotFoundException: proto.model.Ref$Counterparty
  position       COMPATIBLE_AS_IS -> Position(E1,10,500)
  versionOfPos   COMPATIBLE_AS_IS -> EntityVersion(Some(Position(E1,10,500)),10,0), EntityVersion(None,11,12)
  versionOfRef   RESTORE FAILED: org.apache.flink.util.FlinkRuntimeException: java.lang.ClassNotFoundException: proto.model.Ref$Counterparty
```

## config-validation

```
Scala 2.13.17, pureconfig 0.17.12 (core + generic), cats-core 2.13.0 (run 2026-12-09)
== well-formed and valid
  OK JobConfig(List(PlaneConfig(instrument,AmpsQueryConfig(refs,List(refs-archive),8),BootstrapConfig(256,30 seconds))))
== structurally wrong: a missing field and a wrong type, reported together
  INVALID planes.0.amps: Key not found: 'fallback-topics'.
  INVALID planes.0.amps.issuer-threads: Expected type NUMBER. Found STRING instead.
== well-formed but invalid: every rule reported in one pass
  INVALID planes[0].amps.fallback-topics: duplicates: refs
  INVALID planes[0].amps.issuer-threads: must be >= 1, got 0
  INVALID planes[0].bootstrap.max-in-flight-queries: must be >= 1, got 0
  INVALID planes[0].bootstrap.query-timeout: must be > 0, got 0 seconds
  INVALID planes.ref-type: duplicates: instrument
```

## engine-virtual-time

```
Scala 2.13.17, cats-effect 3.7.1 + cats-effect-testkit 3.7.1 (run 2026-12-09)
300 keys, 8 in flight, 150 ms per query, 400 ms deadline, on TestControl's virtual clock
  deadline around the permit    16 of 300 onboarded, virtual   400 ms, real  518 ms
  deadline inside the permit   300 of 300 onboarded, virtual  5700 ms, real   95 ms
(The real engine, load-tested in November 2026 with the same parameters: 16 of 300 in 2 minutes without the
transport-declared limit, 300 of 300 in 6 seconds with it.)
```

## cats-effect-source-reader

```
cats-effect shell inside a real Flink source reader (run 2026-12-09)
Flink 2.3.0 (local MiniCluster), flink-scala-api 2.3.3, Scala 2.13.17, cats-effect 3.7.1, GraalVM JDK 21.
Fake AMPS-style client: parks the calling thread on a lock/condition (1 s slices) until an ack arrives
after 3 ms; lost acks never arrive; its own command timeout is 10 s.
Run: scala run . -M spike.Spike -- failover | throughput | cancel ; scala run . -M spike.EngineTests ; scala run . -M spike.Bench

ENGINE ON A VIRTUAL CLOCK (TestControl, same Engine[F[_]: Temporal] code the reader runs)
  PASS 300 keys, 8 permits, 150 ms each: deadline inside the permit   onboarded 300, attempts 300, virtual 5701 ms
  PASS a key whose first 2 acks are lost: deadline, backoff, retry    onboarded 1, attempts 3, virtual 1551 ms
  PASS 100 of 300 keys restored as onboarded: only 200 queried       attempts 200, handed off 200
  3 of 3 passed in 696 ms of real time

FAILOVER (3,000 keys; downstream 2 ms per row so the 256-row hand-off stays full; failure injected
right after checkpoint 3 completes; restart from it)
== checkpoint the keys already emitted (mailbox side)
  distinct keys reaching the sink 3000 of 3000, records 3002 (2 duplicates)
  reader 1: emitted 108; snapshots 3 (last 106 keys); close 207 ms; its threads left after close 0
  reader 2: runtime threads alive at start 0; restored 106; emitted 2894; max snapshot 1820 us
== checkpoint the engine's onboarded set (effect side, via Dispatcher.unsafeRunSync on the mailbox thread)
  distinct keys reaching the sink 2745 of 3000: 255 LOST
  reader 3: emitted 248; snapshots 3 (last 503 keys: 255 of them still in the hand-off queue); max snapshot 9026 us
  reader 4: runtime threads alive at start 0; restored 503; max snapshot 19562 us

THROUGHPUT (20,000 keys, 8 in flight, ack after 3 ms)
  outside Flink: mean client call 3.6-3.8 ms, so the realistic ceiling is ~2,160 keys/s (8 / 3.7 ms)
    interruptible query, interruptible hand-off     1745 keys/s
    interruptible query, fast-path hand-off         1951 keys/s
    blocking query, fast-path hand-off              1860 keys/s
    interruptible, fast-path, 4 compute threads     1946 keys/s
  inside Flink, first row to last:
    interruptible hand-off                          1547 keys/s
    fast-path hand-off                              1872 keys/s over 10.7 s; wall incl. cluster start 14.1 s
  max snapshot (mailbox side, 20,000 keys) 6562 us; close 96 ms; threads left 0

LOST ACKS THEN CANCEL (5,000 keys, every 5th key never acked, 500 ms deadline, retries forever, cancel at 3 s)
== IO.interruptible
  119 keys onboarded; cancel took 674 ms; reader close 346 ms; 202 client calls (52 started during close);
  50 interrupted; client timeouts 0; threads left 0
== IO.blocking
  24 keys onboarded; cancel took 7495 ms; reader close 7170 ms; client timeouts 8 (the 500 ms deadline could not
  interrupt the parked calls, so 8 lost keys held all 8 permits until the client's own 10 s timeout); threads left 0

GENERIC STATE EXAMPLE (example/GenericStateExample.scala, Flink 2.3.0, generic types disabled)
  state type information: example.EntityVersion(entity: Option[example.Position(id: String, version: Long, quantity: Long)], asOfEpochMillis: Long, deletedAsOfEpochMillis: Long)
  operator opened 2 times (1 = no restore); injected failure fired: true
  keys with a wrong final version: none

NOT COVERED
  - The real AMPS client's reaction to a thread interrupt during its ack wait (needs a server).
  - A class-loader leak check with a real user-code class loader (MiniCluster loads job classes from the
    application class path); thread termination was the proxy, and every run ended with 0 runtime threads.
  - Parallelism above 1 for the source.
  - Note: IORuntime.createWorkStealingComputeThreadPool's 5-argument overload is deprecated since 3.5.0;
    production code should use the current overload.
```

## operator-core-delta

```
The snapshot delta's logic as a pure core (run 2026-12-09)
Scala 2.13.17, ScalaCheck 1.20.0; the Flink shell (DeltaShell.scala) compiles against Flink 2.3.0 but was not run.
Run: scala run . -M opcore.DeltaProps

The snapshot delta's behaviour, as properties of its pure core (1,000 generated cases each):
  PASS the change stream rebuilds every snapshot
  PASS unchanged rows emit nothing
  PASS row order within a snapshot does not matter
  PASS replaying the latest snapshot changes nothing
  FAIL replaying ANY earlier snapshot straight into the delta changes nothing   (after 19 cases)
       counterexample: five snapshots; E2 present in the first three, absent from the last two, so it is
       swept at the fourth release and its tombstone purged at the fifth; replaying the FIRST snapshot then
       re-creates E2 as new. The delta alone resists stale days for one release cycle only; the gate, which
       drops days at or before its last completed one, is what protects it beyond that.
Laws for the contracts the job supplies:
  PASS change detector ignores version()
  PASS terminal marker keeps the id, stamps the release, marks terminal
  PASS state survives the wire form
The same law against a detector that wrongly compares version() too:
  FAIL change detector ignores version()   (first case: two copies differing only in version reported as changed)
Cost of the pure decision per row: 4.8 ns (10 million calls, after warm-up)
```
