# Spec: migrate the entity-enrichment framework to Scala 2.13

Version 1.0, 9 December 2026. Status: approved for Phase 0 and Phase 1; Phases 2 to 4 wait on the open decisions in section 9.

## How to use this spec

You are an engineering agent starting this migration. Read the whole spec before changing anything. Then:

1. Work phase by phase, task by task, in the order of section 7. Do not start a phase until the previous phase's exit criteria pass.
2. Treat each task's **Done when** list as its acceptance test. Run the verification it names and report the output.
3. Obey section 8 (Do not) without exception. Each item there is backed by a measured failure.
4. When a task depends on an open decision in section 9 that is not yet made, stop and ask the owner. Do not choose for them.
5. Names below are the framework's reference names. Your codebase may use different ones; map them by role and say which mapping you used.

## 1. Context

The framework is a Flink 2.x streaming framework, written in Java, that builds enriched entities. It:

- turns daily full snapshots (files with a header and a count trailer, or a framed message stream with begin, rows and an end carrying a count) into change events, releasing removals only for snapshots whose completeness is verified;
- consolidates each entity's versions (last write wins on a version clock);
- resolves reference data on demand: when an entity references a key, an interest event drives a bootstrap query (HTTP, AMPS or Redis) and a live feed keeps the value current;
- assembles enriched entities from the entity and its resolved references.

| Module | Holds |
| --- | --- |
| core | Domain model, the operators (consolidator, resolver, view assembler), snapshot sources (gate, delta, assembler, file formats, stream builder), the bootstrap source and discovery engine, the reference-query SPI, the wiring kit (bindings, registry, checked union) |
| amps | 60East AMPS transport: SOW reference query with an issuer pool, interest sink and subscription, control-topic codec, snapshot-stream deserialization schema |
| redis | Lettuce reference query |

Size when last measured: about 10,000 lines of main code and 454 tests. State is kept Kryo-free with hand-written `TypeInformation` and serializers (about 1,200 lines) and POJO or record state, which Flink evolves by field name.

The team prefers Scala. The analysis behind this spec found four Scala-only gains: serializers derived at compile time, configuration errors accumulated in one pass, engine logic tested on a virtual clock, and typeclass-based wiring. It also found that the derived serializers evolve state by field position, not name; this spec's rules exist to contain that.

## 2. Goals

- **G1.** Rewrite the framework in Scala 2.13 with unchanged behaviour.
- **G2.** Replace hand-written state serializers with serializers derived by flink-scala-api, guarded by golden restore tests.
- **G3.** Validate job configuration with PureConfig and cats, reporting every error in one pass.
- **G4.** Restructure the discovery engine as a pure state machine with property tests, optionally driven by a cats-effect shell.
- **G5.** Model each job's reference types as a sealed family, with a name-tagged serializer for state.
- **G6.** Cut over once, with a planned state reset and a rehearsed runbook.

## 3. Non-goals

- Changing any semantics: last-write-wins rules, completeness gates, the interest lifecycle, retry classification.
- Scala 3. The target is the latest Scala 2.13.
- An effect system inside keyed operators.
- Changing any external wire format: AMPS topic messages, control-command JSON, interest messages.
- Performance work beyond the targets in R10.

## 4. Constraints and versions

| Item | Requirement |
| --- | --- |
| Scala | 2.13, latest patch (2.13.17 was used for the evidence) |
| JDK | 21 |
| Flink | 2.3.x in production; evidence ran on 2.3.0 and 2.2.1 |
| flink-scala-api | `org.flinkextended:flink-scala-api-2_2.13`, pinned at 2.3.3 or later. Earlier releases have state-restore bugs, including "restoring case classes with ≥ 10 fields can use the wrong defaults and fail (potentially silently)", fixed in 2.3.2 |
| Derivation on 2.13 | Needs `org.scala-lang:scala-reflect` and Magnolia on the classpath; generic case classes need a `TypeTag` in scope |
| Configuration | PureConfig 0.17.12 (core and generic), cats-core 2.13.x |
| Effect shell, if adopted | cats-effect 3.7.x with cats-effect-testkit for tests |
| Property tests | ScalaCheck |
| Kryo | `pipeline.generic-types: false` in every test; in production too unless a measured reason prevents it |
| Checkpoints | Aligned checkpoints stay mandatory for jobs carrying snapshot sources |
| Class loading | Flink 2.x ships no Scala in `lib/`, and `scala.` is still in its default parent-first list. Keep the Scala library and flink-scala-api in the job jar. If the deployment overrides the parent-first patterns, keep them on the same side of that boundary |

## 5. Decisions

Each decision cites its evidence in section 10.

**D1. Derive serializers with flink-scala-api, semi-automatically.**
- Concrete types: an `implicit val` in the companion, `deriveTypeInformation`.
- A parameterized state class: an implicit instance method in its companion. This is a typeclass instance, not an implicit conversion.
- Resolve every instance once in the framework builder, on the client, and pass it to operators as a plain constructor argument. The job supplies only its own types' instances and never sees the framework's state classes.
- Confirmed by the owner on 9 December 2026 (OD1).

```scala
final case class EntityVersion[T](entity: Option[T], asOfEpochMillis: Long, deletedAsOfEpochMillis: Long)
object EntityVersion {
  implicit def typeInfo[T: TypeInformation: TypeTag]: TypeInformation[EntityVersion[T]] = deriveTypeInformation
}

final class LatestVersionFunction[T](versionOf: T => Long, stateInfo: TypeInformation[EntityVersion[T]])
    extends KeyedProcessFunction[String, T, T] {
  @transient private var current: ValueState[EntityVersion[T]] = _
  override def open(openContext: OpenContext): Unit =
    current = getRuntimeContext.getState(new ValueStateDescriptor("entity-version", stateInfo))
}

object Framework {
  def latestVersions[T: TypeInformation: TypeTag](in: DataStream[T], keyOf: T => String, versionOf: T => Long): DataStream[T] =
    in.keyBy(keyOf).process(new LatestVersionFunction[T](versionOf, implicitly[TypeInformation[EntityVersion[T]]]))
}
```

This exact shape ran on Flink 2.3.0 with Kryo disabled and restored its state after a forced failover (E7).

**D2. State classes evolve by appending only.** Derived case-class serializers match fields by position. Add fields only at the end, each with a default. Never reorder, remove or change the type of a field. Renaming is harmless to the bytes but must be reviewed. Every state class gets a golden restore test (R4).

**D3. The reference-data union is a sealed family with a name-tagged serializer.** Each job declares `sealed trait Ref` with one case class per reference type, for exhaustive matching. Its serializer is written once in the framework. It writes the reference-type name as the tag, as today's union serializer does, so adding a reference type never breaks restore. Never store a derived coproduct in state: appending a member is refused on restore (E3).

**D4. Ids and sealed members are written to keep a later Scala 3 move possible.**
- Declare sealed members in alphabetical order: 2.13 orders them alphabetically on the wire, Scala 3 by declaration (E4).
- Ids: value classes (`final case class EntityId(value: String) extends AnyVal`) are accepted on 2.13. If a Scala 3 move is plausible, use plain case classes instead; Scala 3 cannot derive value classes.

**D5. The discovery engine is a functional core.** A pure `step(state, event): (state, commands)` with sealed `Event` and `Command` families, plus a thin interpreter. The cats-effect shell (OD3) is optional; if adopted it follows the five rules in R9.

**D6. Configuration is validated in two accumulating stages.** PureConfig reports every structural error, with paths. Then cats-core `EitherNec` with `parMapN` and `parTraverse` reports every semantic error. cats-effect is not needed for this. It runs in the job's `main` at submission; cats types never travel into operators.

**D7. Cut-over is a cold start.** Savepoints written by today's serializers cannot be restored by derived ones. Plan one state reset: every entity and reference flows once more, downstream accepts a full re-emission, and the interest topic is reconciled using the replay runbook.

**D8 (proposed; see OD6). Each operator's logic is a pure core inside a thin Flink shell.**
- The core is plain functions from the operator's state and one input (a row, a release or a timer) to a decision: what to write (keep, put or clear), what to emit, which timer to register, and an outcome the shell turns into metrics and traces.
- Contract breaches come back as values (`Left(Violation)`); the shell decides whether to fail.
- The job's contracts (version access, change detection, terminal marking, part assembly) are typeclasses with law tests, so a job's entity implements no framework interface.
- Logic may use sealed families freely. State is persisted in its flat case-class form and converted at the shell boundary, so D2 and D3 still govern what is stored.
- No effect types, monad transformers or free monads in per-record paths.

```scala
sealed trait KeyState[+T]
object KeyState {
  final case class Live[T](entity: T, seenAt: Long) extends KeyState[T]
  final case class Tombstoned[T](entity: T, seenAt: Long, deletedAt: Long) extends KeyState[T]
}
final case class Step[+T](write: Write[T], emitted: Option[T], timer: Option[Long], outcome: Outcome)

def onRow[T](state: Option[KeyState[T]], row: T, asOf: Long)(
    implicit V: Versioned[T], C: ChangeDetector[T]): Either[Violation, Step[T]]
def onRelease[T](state: Option[KeyState[T]], key: String, releasing: Long)(
    implicit V: Versioned[T], M: Terminal[T]): Either[Violation, Step[T]]
```

This is the snapshot delta, rewritten this way and tested (E13 to E15).

## 6. Requirements

Each requirement is testable; its acceptance criteria are the **Accept** lines.

- **R1 Behaviour parity.** Every scenario in today's test suite has a passing Scala equivalent, or is retired with a written reason. **Accept:** a parity table mapping all 454 tests; zero unexplained gaps.
- **R2 Kryo-free.** No `GenericTypeInfo` anywhere in any job graph. **Accept:** all tests run with `pipeline.generic-types: false`; a test walks every operator's state and output types and fails on a generic type. No call to `TypeInformation.of(classOf[...])`, and no `Class`-based state descriptor.
- **R3 Derived state.** Every framework state class is a case class with a derived serializer, except the union in D3 and any network-only envelope that needs a hand-built `TypeInformation`. **Accept:** hand-written `TypeSerializer` classes are limited to those exceptions, each listed in the design notes.
- **R4 Golden restore tests.** For each state class, a committed serializer snapshot plus sample bytes, restored in CI with the current classes and compared field by field. **Accept:** swapping two same-typed fields of any state class fails its test. The derived serializer itself reports "compatible as is" and silently swaps the values (E2), so only this test catches it.
- **R5 Union evolution.** **Accept:** state written with N reference types restores, value for value, with N+1 types and with the members re-declared in a different order.
- **R6 Configuration.** **Accept:** a configuration with K independent errors yields exactly K messages with paths in one run; the job refuses to start on any error; a valid file loads into case classes.
- **R7 Engine invariants**, as ScalaCheck properties over generated event sequences:
  - queries in flight never exceed the smaller of the configured cap and the transport's declared limit;
  - every issued attempt ends exactly once;
  - a deferred key has no deadline running;
  - a removed key is never issued again;
  - retries follow the policy.

  **Accept:** each property passes for at least 1,000 generated sequences.
- **R8 Virtual-clock tests**, if the effect shell is adopted. **Accept:** deadline, lost-ack retry with backoff, and restore tests run under `TestControl` with exact virtual timings, in under 2 seconds of real time.
- **R9 Source reader rules**, if the effect shell is adopted. Each rule has its own test:
  1. Checkpoint the keys the reader has emitted, tracked on the mailbox thread. **Accept:** a failover forced while the hand-off queue is full loses zero keys.
  2. Wrap every blocking client call in `IO.interruptible`. **Accept:** a call whose ack never arrives frees its permit within the deadline plus 100 ms.
  3. One runtime per reader, created in `start()` and shut down in `close()` after releasing the engine. **Accept:** zero runtime threads remain after `close()` and across a failover.
  4. Hand off with a non-blocking `offer`, falling back to `put` only when full. **Accept:** throughput as R10.
  5. Stop admitting work before cancelling. **Accept:** zero client calls start after `close()` begins.
- **R10 Throughput.** **Accept:** the bootstrap engine sustains at least 85% of permits ÷ measured mean call latency in an in-process benchmark. The evidence reached 87% inside Flink (E9).
- **R11 Mailbox thread.** `pollNext` and `snapshotState` never wait on the engine. **Accept:** maximum times reported; `snapshotState` cost measured against the size of the onboarded set.
- **R12 Cut-over.** **Accept:** a written runbook, one rehearsal in a non-production environment, and the downstream's acceptance of a full re-emission.
- **R13 Documentation.** **Accept:** every framework document's code samples are in Scala and compile.
- **R14 Operator cores**, if D8 is adopted. Each operator's decision functions are pure and covered by properties over generated inputs, at least 1,000 cases each:
  - snapshot delta: the change stream rebuilds every snapshot; unchanged rows emit nothing; row order does not matter; replaying the latest snapshot changes nothing;
  - gate: releases rise monotonically, at most one per day; a count mismatch never releases; under ABANDON the feed carries on; a day at or before the last completed one is never forwarded;
  - assembler: assembly ignores part order; duplicate sub-keys reject the group;
  - consolidator: last-write-wins ignores duplicates and arrival order for distinct versions;
  - resolver: a sequence of Requires and Releases emits exactly one ADD per 0→1 transition and one REMOVE per 1→0;
  - view assembler: an entity is writable exactly when every required slot is filled.

  Every job-supplied typeclass instance passes its laws: the change detector ignores `version()`; the terminal marker keeps the id, stamps the release and marks terminal; part assembly ignores order. **Accept:** all properties and laws pass, and each operator's Flink shell makes no decisions of its own.

## 7. Plan

### Phase 0: prerequisites (no code)

| Task | Do | Done when |
| --- | --- | --- |
| P0.1 | Confirm the artifact repository resolves flink-scala-api-2_2.13 2.3.3+, magnolia_2.13, scala-reflect 2.13.x, PureConfig, cats-core, cats-effect, ScalaCheck | Each resolves in a throwaway build |
| P0.2 | Check the Flink image: `for j in /opt/flink/lib/*.jar; do unzip -l "$j" \| grep -q 'scala/Predef' && echo "$j"; done` | No output |
| P0.3 | Test the real AMPS client: interrupt a thread parked on a command's ack | Returns within 1 s; the client issues the next command normally |
| P0.4 | Settle OD2 to OD5 with the owner | Written answers |
| P0.5 | Name the owner of the Scala code and of library upgrades | Named |

### Phase 1: configuration and validation (no state impact)

| Task | Do | Done when |
| --- | --- | --- |
| P1.1 | Add the Scala 2.13 build alongside Java (mixed compilation) | Existing tests still pass |
| P1.2 | Case classes for the job configuration; PureConfig readers (semi-automatic) | A valid file loads |
| P1.3 | Semantic rules as `EitherNec` validators combined with `parMapN` and `parTraverse` | R6 passes |
| P1.4 | Replace the first-error-wins checks and hand-rolled accumulation | No configuration path throws on its first error |

### Phase 2: the bootstrap engine

| Task | Do | Done when |
| --- | --- | --- |
| P2.1 | Sealed `Event`, `Command` and `Outcome` families; pure `step` | Compiles; old engine tests ported against it |
| P2.2 | ScalaCheck properties | R7 passes |
| P2.3 | Interpreter on the existing threaded shell, behind the current source | Today's bootstrap tests pass unchanged |
| P2.4 | If OD3 says yes: cats-effect shell in the source reader, per R9; `ReferenceQuery[F[_]]` with `IO.interruptible` adapters for blocking clients | R8, R9, R10, R11 pass |

### Phase 3: state-bearing operators (ships at the cut-over)

| Task | Do | Done when |
| --- | --- | --- |
| P3.1 | Golden restore harness: snapshot plus bytes per state class, restored and compared in CI | The harness fails on a deliberate field swap |
| P3.2 | Domain model as case classes and sealed families; id value classes | Compiles; R2 passes |
| P3.3 | Name-tagged union serializer, written once | R5 passes |
| P3.4 | Operators: consolidator, resolver, view assembler, snapshot gate, delta and assembler, with derived state per D1 and D2; if OD6 adopts D8, each as a pure core inside a thin shell, core first | R1 parity for these operators; R4 passes; R14 if D8 is adopted |
| P3.5 | Snapshot sources and the stream builder | R1 parity |
| P3.6 | Wiring kit: sealed family plus typeclass bindings; a missing binding fails compilation | A deliberately missing binding fails the build |
| P3.7 | Delete the hand-written serializers and the field-map coverage tests they needed | R3 passes |

### Phase 4: cut-over

| Task | Do | Done when |
| --- | --- | --- |
| P4.1 | Write the cold-start runbook, including interest-topic reconciliation | Reviewed by the owner |
| P4.2 | Rehearse in a non-production environment | Full re-emission observed and accepted downstream |
| P4.3 | Production cut-over in a planned window | Runbook followed; parity checks green |

Estimate: 11 to 18 engineer-weeks for one engineer fluent in Scala, cats and Flink, plus 1 to 2 for the effect shell. It excludes porting into another codebase by hand.

## 8. Do not

- Do not store a derived sealed-family serializer in state. Appending a member is refused on restore (E3).
- Do not reorder, remove or retype fields of a state class. The derived serializer matches by position and reports "compatible as is" while swapping values (E2).
- Do not wrap a client call that waits on a network ack in `IO.blocking`. Deadlines cannot interrupt it: in the evidence, lost acks held every permit for the client's own 10 s timeout (E10).
- Do not checkpoint the engine's own state from a source reader. Rows still queued for hand-off are lost on restore: 255 of 3,000 in the evidence (E8).
- Do not run cats-effect inside keyed operators, or share one runtime between readers or jobs.
- Do not resolve typeclass instances in `open()` on a TaskManager. Resolve them in the builder.
- Do not use implicit conversions (`implicit def f(a: A): B`).
- Do not use `TypeInformation.of(classOf[...])` or `Class`-based state descriptors. They fall back to Kryo silently (E5).
- Do not change external wire formats.
- Do not put effect types, monad transformers or free monads in per-record operator paths.
- Do not persist a sealed family used only for logic; store the flat form (D2, D3).

## 9. Open decisions (the owner decides)

- **OD1. Decided 9 December 2026:** generic state classes owned by the framework, as in D1.
- **OD2. Build tool.** Gradle's Scala plugin (keeps the current build, supports mixed compilation) or sbt.
- **OD3. Effect shell.** Adopt the cats-effect shell for the bootstrap source (P2.4), or keep the threaded interpreter. P0.3 must pass first.
- **OD4. Test framework.** JUnit 5, or MUnit or ScalaTest; ScalaCheck either way.
- **OD5. Kryo in production.** Whether `pipeline.generic-types: false` is set in production too.
- **OD6. Pure cores for operators (D8).** Adopt the pattern for every operator in Phase 3, or for the snapshot delta and gate first.

## 10. Evidence

All measured on 9 December 2026; sources and raw output are in `evidence/`.

| Id | Finding | Setup |
| --- | --- | --- |
| E1 | A missing serializer is a compile error naming the field and type | 2.13.17, flink-scala-api 2.3.3 |
| E2 | Case-class evolution is positional. A field appended with a default restores; two same-typed fields swapped restore "compatible as is" with the values swapped; a rename is carried by position; removal is refused (from the library source) | 2.13.17 and 3.3.8, Flink 2.2.1 serializer API |
| E3 | Appending a sealed member makes restore incompatible, although the docs say it is allowed. The coproduct snapshot uses Flink's strict arity check. Reordering or inserting is refused; removal fails with class not found | Same |
| E4 | 2.13 orders sealed members alphabetically on the wire, Scala 3 by declaration. 2.13 state with sealed families does not restore on Scala 3 | Cross-version run |
| E5 | `TypeInformation.of(classOf[X])` returns a generic (Kryo) type without error | Scala 3.3.8 |
| E6 | PureConfig reported 2 structural errors together, then cats reported 5 semantic errors in one pass | PureConfig 0.17.12, cats-core 2.13.0 |
| E7 | The D1 shape ran on Flink 2.3.0 with Kryo disabled; after a forced failover the state restored and all 20 keys ended correct | Flink 2.3.0 |
| E8 | Source reader on Flink 2.3.0. Checkpointing the emitted keys lost 0 of 3,000 keys after a failover; checkpointing the engine's set lost 255. Every restarted reader found 0 runtime threads left | Flink 2.3.0, cats-effect 3.7.1 |
| E9 | Throughput with 8 in flight: 1,872 keys/s in Flink against a realistic ceiling of about 2,160 (calls averaged 3.7 ms). A fast-path hand-off was 12% faster than always blocking | Same |
| E10 | Lost acks: with `IO.interruptible` cancel took 0.7 s; with `IO.blocking` the deadline could not interrupt, permits were held for 10 s, and cancel took 7.5 s. During `close()`, 52 queued queries started new calls before being cancelled | Same |
| E11 | The engine's `TestControl` tests ran with exact virtual timings (5,701 ms, 1,551 ms) in 0.7 s of real time | cats-effect-testkit 3.7.1 |
| E12 | The same engine logic on a virtual clock reproduced a real-engine load test: with the deadline around the permit, 16 of 300 keys onboarded; with it inside the permit, 300 of 300 | Same |
| E13 | The snapshot delta as a pure core: 4 behaviour properties passed over 1,000 generated snapshot sequences each; the decision costs 4.8 ns per row | Scala 2.13.17, ScalaCheck 1.20.0 |
| E14 | A fifth property failed after 19 cases: replaying a snapshot more than one release cycle old straight into the delta resurrects a purged key. The delta relies on the gate to drop old days; the property made that dependency explicit | Same |
| E15 | The law "the change detector ignores `version()`", documented but unchecked today, failed on its first case for a detector that also compares the version | Same |

## 11. Glossary

| Term | Meaning |
| --- | --- |
| Reference type (`refType`) | A kind of reference data, such as instrument or counterparty; its name is a persistent identifier |
| Interest | The set of reference keys some live entity currently refers to |
| Bootstrap | The first query for a newly interesting key |
| Discovery engine | The component that issues bootstrap queries under an in-flight cap, with deadlines and retries |
| Mailbox thread | The task thread that calls a source reader's `pollNext` and `snapshotState`; it must never block |
| Hand-off queue | The bounded queue between the engine and the reader's `pollNext` |
| Permit | One slot of the in-flight limit |
| Gate | The operator that verifies a snapshot's completeness and releases it with a watermark |
| Cold start | A deployment from empty state; every entity and reference flows once more |
