# Scala 2.13 migration spec: entity-enrichment framework on Flink 2.x

This branch holds only the spec; it is unrelated to the connector on `main`.

`SPEC.md` is a self-contained specification for migrating a Java Flink 2.x entity-enrichment framework to Scala 2.13 with flink-scala-api, PureConfig, cats and, optionally, cats-effect. It is written for spec-driven development: hand `SPEC.md` to an engineering agent and have it work through the phases in section 7.

- `SPEC.md`: context, goals, constraints, decisions, testable requirements, phased tasks, guardrails, open decisions, evidence.
- `evidence/RESULTS.md`: the measured results behind every decision.
- `evidence/spikes/`: runnable sources for each spike. Run with the Scala CLI, for example `scala run . -M spike.EngineTests` inside `cats-effect-source-reader/`.
