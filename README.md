# RxJS — Typed Dataflow Topology (TDT)

### A visual and type-based grammar for reactive workflows

Created by Hans Schenker with the help of OpenAI ChatGPT (GPT-6.2).

**Version 1.0 — 4 December 2026**

TDT combines intuitive stream cardinalities (0 / 1 / N), graphical dataflow topology, and our [Cω Type Notation](https://github.com/hansschenker/rxjs-type-notation) into one visual language for RxJS.

> The beginner reads the cardinalities. The experienced user reads the Cω types. Both look at the same diagram.

## 1. Motivation

RxJS becomes easier to learn when we first understand the architecture of the reactive workflow rather than memorize individual operators. The initial five patterns (Production, Transformation, Dynamic Expansion, Combination, Distribution) were extended with Consumption and Feedback. Buffering, Windowing and Flattening make the organization and higher-order nature of streams explicit.

TDT is intended as a teaching notation, not a replacement for TypeScript signatures, the Observable protocol, marble diagrams or a formal execution specification.

## 2. The canonical TDT format

Every diagram has four parts, in this order:

1. **Title** — the architectural intention, such as Buffering or Consumption.
2. **Cardinality** — immediately below the title: `0 → 1`, `1 → 1`, `N → 1`, `1 → N`, or a cycle annotation.
3. **Typed topology** — thin directional connections, with Cω labels on the Observable ports; branches and joins reveal the structure.
4. **Behavior** — a short sentence explaining the intention.

Use regular-weight port labels, restrained pink for primary flows and purple for inner or feedback connections. Collections are drawn as packages containing values; windows are drawn as inner stream lanes. Color is supplementary: labels and geometry carry the meaning.

### Visual reference atlas

![The ten TDT patterns: titles, cardinalities, typed connections and short descriptions](diagrams/tdt-atlas.svg)

## 3. Reading the type labels

| Symbol | Meaning |
| --- | --- |
| `∅` | No Observable port (not EMPTY, and not the mathematical empty-set type) |
| `T!` | An individual value of type T |
| `T*` | An Observable of T values |
| `R*` | An Observable of R values |
| `[T]` | A collection (an array in RxJS buffer operators) |
| `[T]*` | An Observable of collections |
| `(T*)*` | An Observable of Observables of T |
| `A* × B*` | Multiple separately typed Observable inputs |
| `(A × B)*` | One Observable emitting paired values |

The asterisk describes an Observable sequence that can emit zero, one, many or indefinitely many values; completion and error are distinct lifecycle signals, not elements implied by the type.

Cardinality counts **stream ports or explicitly shown connections**, not emissions. `1 → 1` applies equally to `T* → R*`, `T* → [T]*` and `T* → (T*)*`. A higher-order stream is still one outer Observable. The internal number of inner streams can vary over time.

A TDT diagram may represent a **description** (Observable ports and composition) or an **execution topology** (connections/subscriptions). Mark this distinction when relevant. Distribution and internal dynamic connections describe execution topology, not the literal function return types of operators.

## 4. The pattern catalogue

The first seven architectural activities are Produce, Transform, Combine, Distribute, Expand, Consume and Feed Back. Flattening, Buffering and Windowing are distinguished here as reusable typed structural patterns.

| Pattern | Cardinality | Typed topology | Intention |
| --- | --- | --- | --- |
| Production | 0 → 1 | `∅ → T*` | Establish a source |
| Transformation | 1 → 1 | `T* → R*` | Modify a dataflow |
| Combination | N → 1 | `A* × B* → (A × B)*` | Coordinate inputs (pairing example) |
| Distribution | 1 → N | `T* → T* × … × T*` | Distribute one shared execution |
| Dynamic Expansion | 1 → 1; internally 1 → N | `T* → (R*)*` | Describe inner Observables dynamically |
| Flattening | 1 → 1; internally N → 1 | `(T*)* → T*` | Connect to and combine inner executions |
| Buffering | 1 → 1 | `T* → [T]*` | Organize values into collections |
| Windowing | 1 → 1; internally 1 → N | `T* → (T*)*` | Organize values into substreams |
| Consumption | 1 → 0 | `T* → ∅` | Consume signals at a sink |
| Feedback | 1 → 1 + cycle (example) | `Action* → Model* → Action*` | Return results as subsequent inputs |

These are not ten mutually exclusive primitive graph operations. A workflow may compose several patterns, and some share the same external topology but differ in type or behavior.

### Production — 0 → 1

A Producer establishes a source description. A cold source starts its independent execution when subscribed to; a live source may produce independently of the subscription. Examples: `of`, `from`, `fromEvent`, `timer`, `interval`, `defer`.

### Transformation — 1 → 1

An upstream stream is modified by an operator. The type, values, cardinality of emissions, state, time or lifetime may change. Examples: `map`, `filter`, `scan`, `delay`, `take`.

### Combination — N → 1

A Static Combinator coordinates a fixed set of input Observable descriptions. Pairing operators such as `combineLatest` and `zip` can produce tuple values; `merge` and `concat` instead forward values from their sources. The tuple type in the atlas is an illustrative pairing, not the signature of every combinator.

### Distribution — 1 → N

A Distributor makes the notifications of one shared execution available to multiple connected consumers. Examples: `share`, `shareReplay`, `connectable`, and Subjects. `share()` itself returns one Observable; the N branches represent subscriber connections. Sharing is explicit, not inferred from multiple subscriptions to a cold source. Selective routing (e.g. `partition`) has a similar fan-out geometry but a different value-selection policy and does not automatically share a cold source.

### Dynamic Expansion — 1 → 1 (internally 1 → N)

A projection `T! → R*` describes inner Observables in response to source values. `map(f)` produces `(R*)*`. Whether and when an inner description executes depends on its connection policy; creating an inner description is not the same as subscribing to it.

### Flattening — 1 → 1 (internally N → 1)

A Dynamic Combinator connects to inner Observables according to an execution policy and forwards selected inner notifications through one output Observable.

| Operator | Policy |
| --- | --- |
| `mergeAll` / `mergeMap` | Allow overlap, subject to concurrency limit |
| `concatAll` / `concatMap` | Queue; connect sequentially |
| `switchAll` / `switchMap` | Only latest; unsubscribe from the previous inner |
| `exhaustAll` / `exhaustMap` | Ignore new work while busy |

Unsubscription tears down the connection; physical cancellation of underlying work depends on the producer's teardown implementation.

Conceptually, higher-order mapping consists of expansion followed by flattening:

```mermaid
flowchart LR
  A["T*"] --> P["Projection / expansion"]
  P --> H["(R*)*"]
  H --> F["Flattening policy"]
  F --> B["R*"]
```

This is a type-level decomposition, not an unconditional implementation equivalence. For example, `concatMap` can defer invoking the projection until capacity is available, whereas `map(f)` followed by `concatAll()` invokes it on every outer value immediately. `exhaustMap` does not invoke its projection for ignored values, unlike eager `map(f)` before `exhaustAll()`. Side effects, timing and errors may therefore differ.

### Buffering — 1 → 1

Collect source values in arrays and emit a package when the selected closing policy fires. Values inside the package become available downstream together.

### Windowing — 1 → 1 (internally 1 → N)

Emit an inner Observable when its window opens. Source values flow through active windows as they arrive; a subscriber must connect in time to receive them. Windows close according to the selected policy.

| Grouping policy | Buffer | Window |
| --- | --- | --- |
| Count | bufferCount | windowCount |
| Time | bufferTime | windowTime |
| Signal | buffer | window |
| Opening/closing signals | bufferToggle | windowToggle |
| Closing selector | bufferWhen | windowWhen |

**A Buffer collects the past. A Window exposes an unfolding present.**

This describes the usual delivery distinction, not identical completion/error behavior for all variants. Windows can overlap, leave gaps or be empty depending on configuration. Additional control streams are omitted in the catalogue diagrams to emphasize the primary source/output structure.

### Consumption — 1 → 0

The Consumer receives signals at a sink. Rendering, logging, storage and external effects give the workflow a purpose. `subscribe()` returns a Subscription, not an Observable; its teardown/lifetime remains important. `tap` is an intermediate observation operator, not a terminal sink.

### Feedback — 1 → 1 + cycle

A workflow output is transformed into a subsequent input. The atlas shows an Action/Model loop, with the feedback transformation explicitly indicated. A pure reducer's internal state recurrence (`scan`) need not be an explicit cycle of Observable connections. `expand`, explicit Subject-based loops, `repeat` and `retry` represent different kinds of recurrence, including lifecycle-driven resubscription.

Feedback requires deliberate reentrancy, termination, cancellation and scheduling policies. It must not be interpreted as an instruction to synchronously subscribe recursively without a guard.

## 5. Composition: a shopping cart workflow

The three fundamental activities — Production, Transformation and Consumption — describe the main workflow. Combination, Distribution, Dynamic Expansion and Feedback extend its architecture.

```mermaid
flowchart LR
  Click["UI intents · Action*"] --> M["merge"]
  F["Effect results · Action*"] --> M
  M --> S["scan(update, initialModel)"]
  S --> D["shareReplay"]
  D -->|"Model*"| V["Render / consume"]
  D -->|"Model*"| Q["Select inventory query"]
  Q -->|"Query*"| X["switchMap"]
  X -->|"Result*"| P["map to Action"]
  P --> F
```

The loop illustrates an architectural possibility, not a ready-to-run implementation: select and deduplicate inventory-query triggers so that processing a result does not itself trigger an endless request cycle. Choose a suitable error and teardown policy, and connect the workflow only at its intended boundaries.

## 6. What TDT does and does not specify

TDT makes **structure and type** immediately visible. It does not, on its own, prescribe:

- emission timing, group boundaries or event ordering;
- source production, subscription ownership or teardown;
- scheduler choice, concurrency or cancellation;
- sharing/replay reset policies;
- exact termination, error and reentrancy behavior.

Use the behavior sentence to identify the policy and a marble diagram, execution trace or formal specification for precise semantics. Distinguish ordinary value connections from control-signal inputs when a diagram expands beyond the primary stream topology.

## 7. Related notations and teaching projects

| Notation | Responsibility |
| --- | --- |
| [Cω Type Notation](https://github.com/hansschenker/rxjs-type-notation) | Type language |
| TDT | Architectural structure and typed connections |
| Marble diagrams | Temporal behavior |
| [ROB-SN](https://github.com/hansschenker/rxjs-operator-behavior-set-notation) | Formal behavioral specification |
| [Operator Supercards](https://github.com/hansschenker/rxjs-operator-supercard) | Integrated operator documentation |

TDT supports [RxJS — From Top to Bottom](https://github.com/hansschenker/rxjs-top-down-teaching): understand the business purpose, architecture, vocabulary, grammar, composition and execution.

**The diagram is the topology. The labels are the types. The arrows are the connections. The operators are the behavioral policies.**

## 8. Contributors and attribution

- Hans Schenker — original sketches, architectural intuition, teaching direction, and iterative refinement.
- OpenAI ChatGPT (GPT-6.2) — AI-assisted formalization, notation design, visualization, and documentation.

Developed collaboratively through an Idea → Iteration → Insight → Better Idea feedback loop. This is a project-level attribution, not an assertion that an AI has a GitHub account or legal authorship.
