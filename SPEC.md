# THOR V1 Orchestrator Specification


## Abstract

This document specifies the configuration language and execution model
for the THOR V1 Orchestration Engine (TOE). TOE accepts domain
names as input and routes them through a configurable graph of collector
and classifier services, accumulating evidence in a typed fact store
until a verdict is reached or all evidence is exhausted.

The configuration language is a KDL-based DSL and expresses the flow as an
ordered sequence of steps and evaluation gates. This human-facing
representation is compiled into a flat graph of isolated nodes, each
activating solely on the presence of required facts in the store and
the settlement status of other nodes. The execution engine is therefore
a stateless event loop: it reacts to fact-arrival events, checks node 
preconditions, and dispatches eligible work with no knowledge of steps,
gates, or pipeline structure at runtime.


## System overview

<img src="assets/thor_combined_overview.png" alt="THOR combined overview: a KFC config and the service catalog pass through the validator and compiler, producing the compiled flow (flow.json); the engine consumes events from Kafka, exchanges work with services, writes the fact store, and records a verdict." width="80%">

The figure's two bands are the two halves of the system, and the split
is structural, not temporal. The upper band — KFC editing, validation,
and compilation into a flat DAG artifact (see
[Compiled artifact](#compiled-artifact)) — is the **authoring
toolchain**: a mechanism outside the execution engine and the
operator-facing part of the system. The lower band is the **engine**: a
continuously running program that only ever consumes compiled artifacts.
Enlist requests and service results arrive as Kafka messages, the engine
writes facts to the fact store, dispatches ready nodes to services over
Kafka, and eventually records a verdict.

There is no "design time" the engine would know or care about. An
operator can author, validate, and deploy a new KFC revision at any
moment while the engine runs; the deployed artifact simply becomes the
version that newly enlisted domains are pinned to, while in-flight
domains finish on the version they started with (see
[Version pinning](#version-pinning)).

The second figure shows the intent of the V1 flow itself — the steps a
domain moves through:

<img src="assets/v1_staged_pipeline_standalone.png" alt="V1 staged pipeline: six steps from prefilter to AI agent chained left to right; each has a green OK exit where a domain leaves with an early verdict, orange arrows escalate suspicious domains to the next, more expensive step; below, a blue wedge shows domain volume shrinking while a red wedge shows cost per domain growing." width="80%">

Steps are ordered from cheap to expensive (prefilter, lexical, DNS/geo,
TLS/RDAP, HTML/DOM, AI agent), with gates between them letting most
domains exit early on a verdict. Domain volume shrinks along the
pipeline while per-domain cost grows, so only a small residue ever
reaches the most expensive steps.


## Terminology

The following terms are used precisely throughout this document.
Implementors and config authors should treat these definitions as
normative.

  ---------------- ------------------------------------------------------
  **flow**         A sequence of steps and evaluation gates that define
                   how a domain is processed.
  
  **fact**         A named, typed datum produced by a service and stored
                   in the fact store. Facts are immutable once written.

  **collection**   A fact whose value is an ordered list of homogeneous
                   values. The elements are values within one fact, not
                   facts of their own. A collection is written to the
                   store atomically as a whole (see Fact store).

  **fact store**   A per-domain key-value store mapping fact names (and
                   optional scope keys) to typed values. The
                   authoritative state of a domain at any point in
                   execution.

  **scope**        A key qualifying a fact to a sub-entity of the domain,
                   such as a specific IP address. Scoped facts are stored
                   as nested maps within the fact store.

  **task node**    A compiled unit of work corresponding to a single
                   service invocation. Has a precondition set (required
                   facts + upstream gate pass), a scope annotation, and a
                   produces list.

  **scatter node** A compiled group of task or scatter nodes that execute once per
                   element of a collection fact. Settles when all
                   instances across all elements have settled.

  **gate node**    A compiled barrier that waits for all its preceding
                   nodes to settle, evaluates a boolean condition over
                   the fact store, and emits either a pass-event or a
                   halt-event.

  **step**         An authoring construct grouping related run and
                   scatter directives. Has no runtime representation,
                   and dissolves during compilation.

  **settle**       A node reaching a terminal state: done, failed, or
                   skipped. Recorded in the `settled` map of the domain
                   document (see [Fact store](#fact-store)). A scatter
                   node settles when all its instances settle.

  **skip**         Terminal state indicating a node's required facts
                   were determined unavailable (not merely absent).
                   Propagates automatically to dependent nodes.

  **halt**         Terminal state for a flow. Emitted by a gate when
                    its condition evaluates true. All in-flight nodes are
                    cancelled (best-effort — see [Best-effort
                    cancelation](#best-effort-cancelation)), and a final
                    verdict is recorded.

  **exhausted**    Terminal state for a flow. No gate halted, no node is
                    running, and no node can ever become eligible again
                    (a `skipped` fact permanently blocks its direct
                    dependents — see [Skip propagation and
                    exhaustion](#skip-propagation-and-exhaustion)).


  **envelope**     The JSON wrapper shared by every Kafka message,
                   carrying `type`, `schema_version`, `correlation_id`,
                   `domain`, `occurred_at`, and an optional `id` (see
                   [Kafka Message Contracts](#kafka-message-contracts)).

  **correlation ID** The opaque identifier assigned at enlist and copied
                   verbatim onto every message of a domain's trail. A
                   single filter on it reconstructs the domain's complete
                   journey (see [Observability](#observability)).

  **finish event** The `domain.finish` message the engine produces once
                   a domain reaches a terminal state, after the terminal
                   store write is acknowledged. It triggers the copy of
                   the domain's facts into result storage and any
                   downstream alerts.

  **verdict threat** An optional threat-kind label (phishing, malware,
                   spam, ...) recorded with a verdict. Free-form in V1;
                   `null` when the flow does not classify further (see
                   [Fact store](#fact-store)).
  ---------------- ------------------------------------------------------


## Fact store

The fact store is a Redis-compatible key-value store used to store facts about each domain.
The store is strictly passive: it never emits events, and nothing in the system reacts
to store updates directly. All triggers in the system are Kafka messages — an enlist
request or a service result arriving on a topic. The engine is the sole writer of the
store: it consumes a message, writes the resulting facts, and re-evaluates the domain's
node preconditions as part of handling that same message. Store-generated notifications
(such as Redis keyspace notifications) must not be used as an eventing mechanism: they
are fire-and-forget, and a single lost notification would leave a domain frozen forever.

### Key scheme

Each domain owns exactly one key:

  ---------------- ------------------------------------------------------
  `thor:domain:{dn}`   The single JSON document holding all facts for one
                       domain. `dn` is the domain name as supplied at
                       enlist, normalized to lowercase; it is never
                       URL-encoded inside the key. Example key:
                       `thor:domain:example.com`.
  ---------------- ------------------------------------------------------

There are no per-fact keys and no lock keys. Per-domain serialization is
provided by Kafka partitioning (see [Kafka Message
Contracts](#kafka-message-contracts)), not by store locks. Storing one
JSON document per domain keeps collection writes atomic by construction —
a result is applied as one `SET` of the whole document — and matches the
nested, dot-addressable fact model used throughout this document (see
[Example 3](#3-of-using-iterator-blocks-in-gates)). Per-fact dotted keys
would force `MULTI`/`EXEC` transactions with conditional logic to make
collection writes atomic, which is harder and not needed at V1 scale. The
accepted tradeoff is a full-document read-modify-write per message; this
is safe because the engine is the sole writer and per-domain processing
is serialized. A flat dotted-key layout may be added later as a second
write path without changing the message contracts, but it is a V1
non-goal.

### Document shape

The document for one domain holds the base facts, engine bookkeeping
(settlement, terminal state, verdict), and all service-produced facts:

```jsonc
// thor:domain:example.com
{
  // base facts, written by the engine at enlist (see Base facts)
  "dn": "example.com",
  "origin": "feed:alexa",
  "args": { "mx": true, "source": "s3://inbound/x" },
  "enlisted_at": "2026-08-19T09:30:00Z",
  "flow_version": "h4x1",

  // node settlement map — engine bookkeeping. Keys are node ids
  // (e.g. "task:lex_clf_1", "gate:lex"). attempts and retry_log are
  // copied verbatim from the service result (see Service result).
  "settled": {
    "task:lex_clf_1": { "status": "done", "at": "2026-08-19T09:30:01Z", "attempts": 1 },
    "task:lex_clf_2": { "status": "failed", "at": "2026-08-19T09:30:02Z", "attempts": 1 },
    "gate:lex":       { "status": "done", "at": "2026-08-19T09:30:03Z", "attempts": 1 }
  },

  // terminal state. Written once when the flow halts or exhausts.
  "state": "halted",                  // "running" | "halted" | "exhausted"
  "verdict": "malicious",             // gate case value; "halted" default for
                                      // case-less gates; null for exhausted
  "verdict_threat": "phishing",       // optional threat-kind (phishing, malware,
                                      // spam, ...); null when the flow does not
                                      // classify further. Free-form string in V1,
                                      // may become an object (kind + confidence)
                                      // in a later schema version.
  "verdict_at": "2026-08-19T09:30:03Z",
  "verdict_gate": "gate:lex",         // gate id that emitted it; null for exhausted
  "verdict_case": "malicious",        // the gate's case property
  "verdict_flow_version": "h4x1",     // flow_version the verdict was evaluated under

  // gate pass marker facts (see Compilation, on_pass)
  "gate-pass:lex": true,

  // service-produced facts. The norm for collector-type services: each
  // external source gets its own top-level scope namespace, forming an
  // "all we know about this domain from <source>" dictionary.
  "dns": {
    "cname": { "value": "edge.example.net" },
    "ip_addresses": [
      { "ip": "192.168.1.1", "rtt": { "min": 300, "avg": 450, "max": 600 } },
      { "ip": "192.168.1.2", "rtt": { "min": 310, "avg": 460, "max": 610 } }
    ]
  },
  "rdap": {
    "registrar": "Example Registrar LLC",
    "created_at": "2010-05-04T00:00:00Z",
    "registrant": { "name": "John Doe", "email": "john@example.net" }
  },
  "whois": {
    "registrar": "Example Registrar LLC",
    "nameservers": ["ns1.example.net", "ns2.example.net"]
  },
  "tls": {
    "issuer": "Let's Encrypt",
    "valid_from": "2026-06-01T00:00:00Z",
    "valid_to": "2026-08-30T00:00:00Z"
  },

  // flat, unscoped classifier output
  "lex_clf_1": { "score": 0.92, "label": "malicious" }
}
```

### Rules

- **Immutability.** Facts are written once, never mutated in place. If a
  service's contract is violated — a second result carrying a fact that
  already exists — the engine drops the duplicate and logs a violation;
  it does not overwrite.
- **Atomic collection writes.** A collection is written atomically as a
  complete whole — it is either absent from the store or fully present,
  never partial. This follows from immutability, but it must be stated
  explicitly because scatter depends on it: a scatter node can only
  trigger on a complete collection, as it has no way of knowing when a
  partially written collection would be "done". Under the single-document
  layout this is automatic: a collection appears or is absent in exactly
  one `SET`.
- **Reserved namespaces.** `dn`, `origin`, `args`, `enlisted_at`,
  `flow_version`, `state`, `verdict*`, `settled`, and `gate-pass:*` are
  reserved for the engine. Services must not declare `provides-facts`
  that collide with them (validated at catalog compile time).

##### Scoping is the norm for collectors

- **Scoping is the norm for collectors.** Collector-type services (DNS,
  RDAP, WHOIS, TLS, HTML, ...) declare a `scope` in the catalog so their
  output forms a per-source dictionary: the scope path becomes the
  top-level namespace (`dns`, `rdap`, `whois`, `tls`, `html`, ...) and
  the `provides-facts` keys land under it. A scatter over
  `dns.ip_addresses` with a service scoped to `.` writes per-element
  facts under each element. Classifiers typically have no scope and
  write flat top-level facts.
- **Atomic document write.** Handling one message is read document →
  apply facts → write document. The document is the authoritative state
  of the domain at any point in execution (see
  [Terminology](#terminology)).
- **Typed fact space (open question).** The complete potential fact space
  for one domain COULD be typed ahead of time, as we know which services
  are available and what their output schema is, thanks to the service
  catalog. It is to be decided if such a strict typing is necessary or if
  a more flexible schema can be used.

### Base facts

Base facts are written by the engine at enlist time, before any node is
evaluated, and are therefore always available to every flow. KFC configs
and service contracts may reference them without declaring a producer.
They appear verbatim as top-level keys of the domain document (see
[Document shape](#document-shape)):

  ------------------ ----------------------------------------------------
  **dn**             The domain name being processed. Key: `dn`. Source:
                     the `domain` field of the enlist message.

  **origin**         Where the enlist request came from (feed name, API
                     caller, manual submission). Key: `origin`. Source:
                     `data.origin` of the enlist message.

  **args**           Free-form key-value arguments supplied with the
                     enlist request. An empty map when none were given.
                     Key: `args`. Source: `data.args` of the enlist
                     message. `args` is the only runtime channel for
                     domain-level parameters: unlike catalogue `arg`s,
                     which are baked into the compiled flow and are
                     therefore identical for every domain, `args` travel
                     with a single domain's enlistment. The engine merges
                     them into each dispatch's `data.args`, projected
                     onto the service's declared `arg`s and taking
                     precedence over flow-baked values (see [Service
                     boundary](#service-boundary)).

  **enlisted_at**    UTC timestamp of the enlistment. Key:
                     `enlisted_at`. Source: `occurred_at` of the enlist
                     message.

  **flow_version**   The compiled flow version this domain is pinned to
                     (see [Version pinning](#version-pinning)). Key:
                     `flow_version`. Source: the version currently
                     deployed at enlist time.
  ------------------ ----------------------------------------------------


## Lifecycle: skip, propagation, and exhaustion

A domain is a small state machine. It runs while at least one node can
still run, and it reaches a terminal state — `halted` or `exhausted` —
the moment no node can ever run again. This section is the normative
rule for those two transitions.

### Skip propagation

A task node settles `skipped` when its service reports
`outcome=skip`, and it writes no facts. The engine then propagates the
skip transitively over `wait_for_facts` edges only:

1. Take a node X that just settled `skipped` (or `failed` — the same
   rule applies to both).
2. For every fact F in X's `produces` (for a gate, also its `on_pass`
   fact), mark F permanently unavailable.
3. For every node Y whose `wait_for_facts` contains F, if Y is not yet
   settled, settle Y `skipped` as well (a node can never run if even
   one of its required facts is permanently unavailable), and recurse
   into step 2 with Y in place of X.

Propagation is **strict**: a single permanently-unavailable required
fact is enough to skip the dependent. There is no threshold, no
fallback, and no re-check of the node's other facts. A node that waits
on a gate `on_pass` fact therefore skips when that gate halts (the
halt records `state: halted` and the gate never writes `on_pass`),
which is exactly what stops the downstream pipeline on an early
verdict.

Gates do not start propagation on their own. A gate's skip happens
through the same rule as any other node (it waits on the preceding gate's
`on_pass`, never its condition keys), and a gate whose condition references a missing fact
evaluates that operator as false — see [Missing
facts](#missing-facts); the gate itself is not skipped because a fact
was missing.

A scatter node's propagation is per-instance. Each `.`-scoped child
instance is one unit; if one instance skips, only the facts it would
have written under its element become unavailable. The scatter itself
settles when all its instances settle, and a skip of one instance does
not affect the others. A service that consumes the whole collection
after the scatter must handle missing fields on individual elements
itself — the missing-fact rules below apply to whole keys, not to
fields inside a present collection.

### Exhaustion

A domain is **idle** after the engine has applied a message — fact
writes, gate evaluation, settlement updates — when none of the
following holds for any node in the flow:

- it is not settled, all its `wait_for_facts` keys are present, and
  all its `wait_for_settled` ids have settled,
- it is running (dispatched, result not yet consumed).

Both conditions of the first bullet are checked for every kind. They
are vacuously true where the array is empty — a gate has no
`wait_for_facts`, most tasks have no `wait_for_settled` — so the bullet
reduces to the fact check for a task and to the settlement check for a
gate. Stating them separately per kind would let an unsettled gate,
whose `wait_for_facts` is empty, count as runnable before its siblings
had settled.

When a domain is idle and no gate has halted it, the flow is
**exhausted**: the engine writes `state: exhausted`,
`verdict: null`, `verdict_gate: null`, `verdict_threat: null`,
`verdict_at`, and `verdict_flow_version`, acknowledges that store
write, and then produces the `domain.finish` event (see [Domain
finish](#domain-finish)). A domain is also exhausted when every
remaining unsettled node is transitively skipped — the propagation
walk above settles them all, after which no node can match any
eligibility rule.

The same check runs at every quiescent point — after every message is
fully handled (fact write + gate evaluation + settlements), not on a
timer. An idle domain whose gates have not halted is by definition
finished with all available evidence; there is nothing for a later
message to wake.

Early halt dominates exhaustion. If a gate halts in the same message
that would otherwise make the domain idle, the halt terminal write
wins and the domain finishes `halted`, not `exhausted`.

## Flow Configuration Syntax

The KDL Flow Configuration (KFC) is a human-readable domain-specific 
KDL-based configuration language for defining flow behavior. It reads
linearly top-down and helps to visualize the flow's structure and behavior
as a pipeline of steps, even though at runtime the flow is represented as a DAG.

KDL nodes can have arguments (text content in XML) and named properties (XML attributes), 
and they can also have child nodes (XML child elements). For the purposes of KFC,
where we operate with a specified subset of named KDL nodes with semantic meaning,
nodes with children are called *blocks*, while nodes without children are called *statements*.
This is to distinguish between "blocks of semantically grouped statements"
and the individual statements that represent an action to be taken.

KFC top level only allows blocks, and top-level blocks always use:
  - A positional freeform string argument to describe the block's purpose in the flow
  - Any number of named properties to configure the block's behavior, depending on the block type

All KDL type annotations (prefix parens) are optional in KFC as its nodes are tightly specified.
Unrecognized identifiers (block and statement names) and unrecognized properties are
compile-time errors. A typo in a block or statement name must fail validation loudly —
silently dropping a piece of the flow is never acceptable.

Comments are allowed by virtue of the KDL spec. Use double-slash `//` to comment.

### Types

In addition to standard KDL types, KFC currently prescribes the following types:
- `key` - a string key pointing to a specific fact in the store
  - keys are dot-separated path-like strings to navigate the store nesting
  - keys may start with a dot to indicate a relative path from the current context
  - relative keys are resolved against the current context, and `.` refers to the current item
  - keys can index collections using the dot syntax simply via numeric index
- `service` - a string key pointing to a service, validated against the catalog schema
- `const` - a string reference to a catalogue constant, in the form
  `service.constant` (see [Catalogue constants](#catalogue-constants)).
  Constants resolve to their declared value at compile time, so a
  `const` reference is valid anywhere a literal value is — including
  operator values like `gte=(const)lex_classifier.threshold`.

### Blocks

A *block* is a KDL node with child nodes, representing a group of statements
that are semantically grouped together and affected by the block's logic.
Blocks may or may not have arguments and properties before opening.

#### Step
The `step` top-level block represents a single step in the flow, with a freeform string argument
describing the step's purpose. Step currently takes no properties.

Step can collect:
  - `run` statements
  - nested `scatter` blocks

#### Gate
The `gate` block represents a conditional gate that can be used to halt the flow early.
It is itself an implicit logical `all` block (see [Logical Blocks](#logical-blocks)).
Its children together build up the gate's logical expression.

Gate takes these properties:
- `case`: string (optional) - the case this gate is evaluating, used to distinguish halt
  reasons. When the gate halts the flow, the value of `case` is recorded as the domain's
  verdict; a gate without `case` records the default verdict `halted`.

Gate can collect:
  - nested logical blocks (any, all, not)
  - `eval` statements

  -----------------------------------------------------------------------
  **OPEN** True branching (execute service A on success, service B
  on failure) is not expressible in the current config language. This is
  a known gap. An alt or on-failed construct is a possibility, but for
  now we believe it to be an unnecessary complexity.
  
  -----------------------------------------------------------------------

#### Scatter
The `scatter` block represents a scatter-gather pattern, where a set of statements are executed
in parallel for each item in the scattered collection and they are awaited to collect
their results and only then settle the scatter block itself.

Scatter requires an argument to set the collection to scatter over. The argument is of type `key`.

Scatter can collect:
  - `run` statements
  - nested `scatter` blocks (recommended to keep shallow)

### Logical Blocks

Logical blocks build up logical expressions for use in `gate` blocks. They are not valid
in other contexts. Their syntax is identical to other blocks.

All of them can collect:
  - `eval` statements
  - other nested logical blocks

#### Any
The `any` block represents a logical OR expression, where any one of its children can be true.
This block can optionally take a `key`-type argument to become an OR over a collection.

#### All
The `all` block represents a logical AND expression, where all of its children must be true.
This block can optionally take a `key`-type argument to become an AND over a collection.

#### Not
The `not` block represents a logical NOT expression, where the child must be false.

### Statements

Statements represent actions. Think of them as cli commands.

The syntax is defined using a cli-like help format.
- non-decorated parts are pre-defined
- `<...>` are required parts
- `[...]` are optional segments
- `(...)` represent type of the following part, assume any type if ommited

#### Run
The `run` statement designates a service to dispatch once its dependencies are satisfied.
Run can take any property=value pairs that the service accepts to pass them to it.

```
run (service)<service_name> [<property> ...]
```

#### Eval
The `eval` statement takes a `key` of a fact to evaluate against one or more `operator`s.

```
eval (key)<fact> (operator)<logical_operator> [(operator)<logical_operator> ...]
```

Eval can use the following `operator`s as properties:
- `eq` - equal to (any)value
- `ne` - not equal to (any)value
- `lt` - less than (number)value
- `lte` - less than or equal to (number)value
- `gt` - greater than (number)value
- `gte` - greater than or equal to (number)value
- `exists` - fact presence in the store equals (bool)value
- `in` - fact value is a member of the (key)value collection

An `eval` with no operator at all is a truthiness test: it is true when
the fact exists and its value is truthy (a non-false, non-null, non-zero,
non-empty value). It compiles to an operator-free
`{ "op": "eval", "key": "..." }` leaf — see [Conditions](#conditions) —
and inherits the missing-fact semantics below (a missing fact is false).

Aggregating operators (`sum`, `avg`, ...) are deliberately not provided.
That complexity belongs in a service, whose scalar result the simple
operators above can then evaluate.

#### Missing facts

A fact referenced by `eval` may be absent from the store — most commonly
because the service that provides it failed and its node settled as failed
or skipped. Every operator except `exists` evaluates to **false** when the
fact is missing: `eval lex_score_1 gt=0.9` is false when `lex_score_1`
never arrived. A missing fact never satisfies a condition. Use `exists`
when presence itself is the question.

  -----------------------------------------------------------------------
  **WARNING** Combined with `not`, missing-fact semantics can surprise
  you: `not { eval lex_score_1 gt=0.9 }` evaluates **true** when
  `lex_score_1` is missing, because the inner eval is false. If a `not`
  branch must only fire on facts that actually arrived, pair it with an
  explicit `eval lex_score_1 exists=#true` inside an enclosing `all`
  block.

  -----------------------------------------------------------------------

## Services and I/O Contracts

The orchestrator dispatches services when executing flow nodes. These services
are defined by the service catalog and run independently of the core engine.
They can scale horizontally and are designed to be stateless, communicating
via Kafka topics. The core engine uses them to fulfill the flow's requests.

A service's entire world is two messages — a dispatch in and a result
out — carried over the topics derived from its service name (see
[Topic derivation](#topic-derivation)). Services
never access the fact store: the dispatch message's `data.facts` is a
complete snapshot of the service's `requires-facts`, read from the store
by the engine, and the result message's `data.facts` is what the engine
writes back (see [Service boundary](#service-boundary) and [Kafka Message
Contracts](#kafka-message-contracts)).

Unlike the flow configuration, the service catalog is static and
does not change during runtime. The user cannot modify it without touching
the system code.

We can utilize the KFC-defined types to define available services
in the catalog as a KDL schema, reusing the same types for both.

The catalog is a KDL document whose top level consists only of `service`
blocks, one per service. The `service` block takes a service name as its
argument and declares the service's contract as its children.

### Catalogue syntax

The `service` node and its children, with types from the [Types](#types)
section (`key`, `service`, `const`) plus the KDL standard types:

```kdl
service "dns_collector" {
    requires-facts (key)dn
    provides-facts (collection)dns
    scope (key)dns
    arg (number)timeout 1000
    const (number)threshold 0.9
}

service "ip_collector" {
    requires-facts (key).ip
    provides-facts (number)risk
    provides-facts (string)label
    scope (key).
    timeout (number)10000
}
```

- **`service <name>`** — top-level block. `<name>` is the identifier a
  `run (service)<name>` references. Names are case-sensitive and must be
  unique across the catalog. The name also determines the service's
  Kafka topics (see [Topic derivation](#topic-derivation) below).
- **`requires-facts <fact> [...]`** — the facts the service needs as
  input before it runs. Each `<fact>` is a `key` naming a fact in the
  store. A fact may carry an optional KDL type annotation
  (`(collection)dns`); an unannotated fact defaults to type `string`.
  Annotations are advisory in V1 — the typed fact space is an open
  question (see [Fact store](#fact-store)).
- **`provides-facts <fact> [...]`** — the facts the service outputs to
  the store. Each `<fact>` is a `key` with the same optional type
  annotation, defaulting to `string`. Names must not collide with the
  reserved engine namespaces (`dn`, `origin`, `args`, `enlisted_at`,
  `flow_version`, `state`, `verdict*`, `settled`, `gate-pass:*`);
  a collision is a compile-time error (see [Reserved
  namespaces](#rules)).
- **`scope <path>`** — optional. `<path>` is a `key` dot path. Collector-
  type services declare a scope so their `provides-facts` land under a
  per-source namespace (`dns`, `rdap`, ...); a service dispatched inside
  a scatter over a collection is scoped to `.` and writes per-element
  facts under each element (see [Scoping](#rules)).
  A service without `scope` writes its facts flat at the top level —
  the norm for classifiers.
- **`arg (type?)<name> [default]`** — optional, any number. The
  arguments a `run` statement may pass to the service. `<name>` is the
  property name the `run` sets, and may carry an optional KDL type
  annotation (`arg (number)timeout`), matching the way `run
  (service)<name>` and `eval (key)<fact>` are written; a name without
  an annotation defaults to type `string`. An optional default value
  may follow in KDL syntax (`arg (number)timeout 1000`). A `run`
  passing an undeclared `arg`, or a value of the wrong type, is a
  compile-time error. When a `run` omits an `arg` that declares a
  default, the default is sent in the dispatch; an `arg` without a
  default that is omitted from the `run` is absent from the dispatch.
  The declarations also gate which domain-level args the service
  receives: the engine projects the domain's enlist `args` onto them,
  with domain values overriding flow values (see [Service
  boundary](#service-boundary)).
- **`const (type?)<name> <value>`** — optional, any number. A named
  constant the service publishes for use by flow gates. `<name>` and
  its optional type annotation are written exactly like `arg`; the
  value is required and given in KDL syntax (`const (number)threshold
  0.9`). Constants are the service-to-flow counterpart of `arg`: where
  an `arg` is a per-invocation input a `run` passes to the service, a
  `const` is a value the flow reads, so gates can reference
  service-intrinsic thresholds by name instead of hardcoding them (see
  [Catalogue constants](#catalogue-constants)).
- **`timeout (number)<ms>`** — required, exactly one. The engine-side
  deadline for one dispatch of this service, in milliseconds, measured
  from dispatch. On expiry the node settles `failed` (see [Timeout
  rule](#service-result)). There is no engine-wide default: the right
  deadline depends entirely on what the service does — a lexical
  scorer and an agent crawling a live web are orders of magnitude
  apart — so the catalogue author must state it explicitly. A service
  that needs no special deadline still declares one deliberately.

#### Services and collections

There is no per-element vs whole-collection service kind. A service
simply declares `requires-facts`; each entry is one key read from the
document as-is — a primitive, an object, or a whole `(collection)`
key delivered as one JSON list. How the service interprets a
collection's elements (including any per-element fields written under
them by scatter instances) is its own business. Skipped or failed
scatter instances leave elements without the fields they would have
written — the collection is still delivered whole, and the consuming
service must tolerate missing per-element data.

Declaring the dependency is not by itself enough to order the consumer
after the scatter. The collection key exists from the moment its
producing collector settles, which is *before* any scatter instance has
written a single per-element field, so a consumer gated only on
`wait_for_facts` would race the scatter and read the collection
un-enriched. The compiler closes this explicitly: a node whose
`requires-facts` names a collection that some scatter iterates (or an
ancestor of it) gets that scatter node added to its `wait_for_settled`
(see [Compilation rules](#compilation-rules-per-construct)). If a flow instead needs one verdict per element, the natural
expression is to `run` the classifier inside the same `scatter` block,
where its `requires-facts` are relative to the element (`.`) and it
receives one dispatch per element. The choice — run per element in
the scatter, or run once after it with the whole collection — is made
by where the flow author places the `run` statement. The engine
itself never flattens, gathers, or copies per-element facts into
flattened collections; facts exist only where their producer's scope
put them.

The correctness of the catalog is vital to ensure validity of the configured flow,
since the compiled nodes' dependencies (and by extension their execution order) 
are computed from the declared contracts. This model largely eliminates a whole
class of bugs that could occur at runtime and also reduces the KFC complexity.

#### Topic derivation

A service's Kafka topics are derived from its name, not declared. A
service `foo` consumes from `thor.dispatch.foo` and produces to
`thor.result.foo`, per the [Topic conventions](#topic-conventions)
table. The catalogue therefore contains no topic statements; adding a
service to the catalog and deploying it is all it takes to bring up its
topics.

#### Catalogue constants

A service's `const` children form its published constants. They are the
service-to-flow counterpart of `arg`: an `arg` is a per-invocation input
a `run` passes to the service, while a `const` is a value the flow
reads. This is what lets gates reference service-intrinsic thresholds
(`const (number)threshold 0.9` on `lex_classifier`) by name instead of
hardcoding them into the flow:

```kdl
eval lex_score gte=(const)lex_classifier.threshold
```

A `const` reference is a dot path `service.constant`, where `service`
must match a `service` block in the catalog and `constant` one of its
`const` names. References are resolved at compile time: the value is
inlined into the compiled gate condition in `flow.json`, so the runtime
engine never reads the catalogue. Because the compiled artifact's
`flow_version` is a content hash over the KFC and the catalogue
([Compilation](#compilation)), a changed constant yields a new version.
Constants never appear in dispatch messages — the service does not
consume its own constants; the flow's gates do.

#### Validation

The catalog is validated at compile time, before any flow references it:

- service names are unique and match a valid KDL identifier form
- `requires-facts` and `provides-facts` entries have a declared type or
  default to `string`
- `provides-facts` names avoid the reserved engine namespaces
- `scope` is a valid dot-path key
- every `arg` a flow's `run` passes is declared in the catalog, with a
  value of the declared type
- `const` names are unique within their service
- every `(const)` reference in a flow resolves to a declared constant,
  and its value matches the type the referencing operator expects (e.g.
  `gte` requires a number)
- every service declares exactly one `timeout`, a positive number of
  milliseconds up to and including 31,536,000,000 (365 days)

The catalog also drives KFC validation: since both are static, the
validator can run standalone (editor integration, CI lint) and complain
already while the KFC is being edited — about a `run` referencing a
service that doesn't exist in the catalog, or a service invoked before
its `requires-facts` could possibly be available. The same checks run as
the first phase of compilation, so an invalid flow never compiles.


## Kafka Message Contracts

All engine and service communication happens over Kafka. This section
defines the normative message shapes. Every message is a JSON envelope
with a `type` discriminator, a `schema_version`, and a type-specific
`data` object. Payloads are JSON in V1; binary encodings (Avro, protobuf)
are a deliberate non-goal.

### Envelope

  ---------------- ------------------------------------------------------
  **`id`**          Optional, producer-generated unique identifier
                    (uuid v7 or ULID). Kafka already gives every record a
                    native identity — its `(topic, partition, offset)`
                    and ingestion timestamp — so `id` is only needed when
                    a payload must carry its own identity outside the
                    topic (long-term storage, re-publishing). The
                    cross-message trail is `correlation_id`, never `id`
                    or offsets.

  **`type`**        Discriminator naming the message kind:
                    `domain.enlist`, `service.dispatch`,
                    `service.result`, `domain.finish`.

  **`schema_version`** Integer, per type. Bumped when a type's `data`
                    shape changes incompatibly. Consumers must be able to
                    handle a higher version than they know (forward
                    tolerance) or must reject loudly; silently
                    misinterpreting a newer payload is never acceptable.

  **`correlation_id`** Assigned at enlist; copied verbatim by every
                    service from its input envelope to its output
                    envelope. A single filter on it yields the complete
                    trail of one domain (see [Observability](#observability)).

  **`domain`**      The domain name being processed.

  **`occurred_at`** UTC timestamp of when the event happened (event time,
                    distinct from the broker's ingestion time).
  ---------------- ------------------------------------------------------

```jsonc
{
  "id": "evt_01J2...",             // optional — see "Native identity" above
  "type": "domain.enlist",
  "schema_version": 1,
  "correlation_id": "c_01J2...",
  "domain": "example.com",
  "occurred_at": "2026-08-19T09:30:00Z",
  "data": { /* type-specific */ }
}
```

**Kafka record key.** Every message on every topic uses the record key
`domain`. Kafka's partitioning then routes all messages for one domain to
the same partition, and a partition is consumed by exactly one engine
instance — per-domain ordering and serialization come natively, with no
store locks and no custom sharding. Scaling horizontally means adding
partitions and engine instances in the same consumer group; a single
engine instance is the degenerate one-partition case. This rule is
normative: the engine and all services must set the record key to the
`domain` field.

**Per-topic ordering caveat.** Per-domain ordering is guaranteed per
topic; ordering across topics (a dispatch on `thor.dispatch.{service}`
vs. the matching result on `thor.result.{service}`) is not. This is
tolerated by design: the late-result rule drops results that arrive after
a domain is terminal, and the finish event is produced only after the
terminal store write is acknowledged (see [Domain finish](#domain-finish)).

### Topic conventions

  ---------------- ------------------------------------------------------
  `thor.enlist`             `domain.enlist` messages (producer: API/feeds,
                            consumer: engine).

  `thor.dispatch.{service}` `service.dispatch` messages (producer:
                            engine, consumer: the named service).

  `thor.result.{service}`   `service.result` messages (producer: the
                            named service, consumer: engine).

  `thor.finish`             `domain.finish` messages (producer: engine,
                            consumers: result-storage DB copier, alerting,
                            feeds).
  ---------------- ------------------------------------------------------

Topic names are illustrative; the convention is that each service owns a
dispatch topic and a result topic, and the engine owns enlist and finish.

### Service boundary

**Services never access the fact store.** A service has no store
credentials and no store in its deployment, by design. Its entire world
is one dispatch message in and one result message out. The dispatch's
`data.facts` is a complete snapshot of the service's `requires-facts`,
read from the store by the engine; anything the service needs must be in
the message. The engine is the sole reader and writer of the store. This
rule is normative and must not be relaxed: if a service needs more input,
the flow's `requires-facts` contract (and thus the dispatch snapshot) is
what grows — never a store read.

**Domain args merge into the dispatch args.** The domain's `args` base
fact reaches services through the same `data.args` channel as flow args,
projected onto the service's declared `arg`s: a service receives a
domain arg only for the `arg` names it declares. Precedence, highest
first: the domain value (it is domain-specific), the flow `run` value,
the catalogue default, then absent. A domain arg whose value does not
match the declared `arg` type is dropped and logged as a contract
violation, falling through to the flow value or default. Domain args
are free-form at enlist, so the catalogue cannot validate their keys or
values ahead of time — the service's `arg` declarations are what make
them meaningful.

### Message types

#### 1. Domain enlist

**type:** `domain.enlist`
**topic:** `thor.enlist`

Produced by the API or a feed; consumed by the engine.

```jsonc
{
  "id": "evt_01J2...",
  "type": "domain.enlist",
  "schema_version": 1,
  "correlation_id": "c_01J2...",
  "domain": "example.com",
  "occurred_at": "2026-08-19T09:30:00Z",
  "data": {
    "origin": "feed:alexa",       // feed name, API caller, manual
    "args": { "mx": true }        // free-form key-value; empty {} when none
  }
}
```

On receipt the engine writes the base facts — `dn`, `origin`, `args`,
`enlisted_at` (from `occurred_at`), and `flow_version` (the currently
deployed version, pinning the domain, see
[Version pinning](#version-pinning)) — and then evaluates the graph.

#### 2. Service dispatch

**type:** `service.dispatch`
**topic:** `thor.dispatch.{service}`

Produced by the engine; consumed by the named service.

```jsonc
{
  "id": "evt_01J2...",
  "type": "service.dispatch",
  "schema_version": 1,
  "correlation_id": "c_01J2...",
  "domain": "example.com",
  "occurred_at": "2026-08-19T09:30:01Z",
  "data": {
    "node_id": "task:lex_clf_1",    // which compiled node dispatched this
    "index_path": [],              // required; outermost-to-innermost indexes
    "service": "lex_clf_1",
    "flow_version": "h4x1",         // pinned version of the dispatching domain
    "args": {                       // merged dispatch args: flow `run` values plus domain args
      "mx": true,                   // from the domain's enlist args — overrides any flow-baked value
      "threshold": 0.9              // flow `run` property (catalog `arg`), or the catalog default
    },
    "facts": {                      // COMPLETE input snapshot of the service's `requires-facts`,
      "dn": "example.com",          // keyed by fact name, read from the store by the engine.
      "lex_score_1": 0.87           // This is the service's ONLY input — see Service boundary.
    }
  }
}
```

This message is the service's entire input contract. Dispatch payload
size is bounded by the required-facts snapshot; for very large
collections the engine must apply a documented cap, dropping the dispatch
with a warning rather than silently omitting a `requires-facts`.

#### 3. Service result

**type:** `service.result`
**topic:** `thor.result.{service}`

Produced by the service; consumed by the engine.

```jsonc
{
  "id": "evt_01J2...",
  "type": "service.result",
  "schema_version": 1,
  "correlation_id": "c_01J2...",   // MUST equal the dispatch's correlation_id
  "domain": "example.com",
  "occurred_at": "2026-08-19T09:30:02Z",
  "data": {
    "node_id": "task:lex_clf_1",
    "index_path": [],              // MUST equal the dispatch index_path
    "flow_version": "h4x1",        // MUST equal the dispatch flow_version
    "service": "lex_clf_1",
    "outcome": "success",          // success | error | skip
    "facts": {                     // values keyed by the service's `provides-facts`
      "lex_score_1": 0.92,
      "lex_label_1": "malicious"
    },
    "error": null,                 // populated iff outcome=error; { code, message }
    "attempts": 3,                 // attempts the service made internally before this outcome
    "retry_log": [                 // optional; one entry per retried attempt
      { "code": "rate_limited", "wait_ms": 2000 }
    ]
  }
}
```

- **Message `data.facts` are the facts.** The engine writes them into the
  store under the node's scope; `provides-facts` names become fact keys.
  Collectors with a declared `scope` land under their per-source
  namespace (see [Scoping](#scoping-is-the-norm-for-collectors) in
  [Fact store](#fact-store)); unscoped classifiers land flat.
- **`outcome` semantics.** `outcome=skip` means the service determined a
  required fact was *unavailable* (not merely absent): the engine writes
  no facts and marks the node `skipped`. `outcome=error` means the engine
  writes no facts and marks the node `failed`. The missing-fact semantics
  of [Missing facts](#missing-facts) then apply to any `eval` referencing
  the facts the node was to provide.

##### Late-result rule

- **Late-result rule.** If the domain's `state` is already `halted` or
  `exhausted`, the engine consumes the message and drops it — no store
  write, no settlement change — and logs it for observability. This is
  the V1 cancelation mechanism: a halt stops new dispatches, and
  in-flight service work is left to finish with its result discarded.
  There is no cancel message type (see [Non-goals](#non-goals-v1)).
- **Duplicate-result rule.** If a fact carried by a result already exists
  in the store, the engine drops the duplicate and logs a contract
  violation. Facts are immutable; the store is never overwritten.
- **Retry metadata in the result.** A service may retry a transient
  failure (rate limit, upstream timeout) internally before responding;
  retry policy is the service's own concern, since it alone knows its
  limits, and all retrying must fit inside the service's declared
  `timeout`. The result carries the `attempts` count and an optional
  `retry_log`; the engine copies both verbatim into the node's
  settlement record for observability. The engine itself never retries:
  it sees exactly one outcome per dispatch.
- **Timeout rule.** If no result for a dispatched node arrives within
  the service's catalogue `timeout` (ms from dispatch), the engine
  settles the node `failed` with timeout recorded as the reason. A
  result arriving after that is dropped and logged by the late-result
  reasoning above — the node is already settled and its facts
  permanently unavailable, propagating skips to dependents as usual.
  The engine sends the timeout as an error result with code `timeout`
  to the service's result topic, so it shares a partition with the
  service's own result and whichever comes first there wins:
  `timeout_ms` is the earliest a node can fail, not a cutoff for a
  result already queued ahead of the timeout. The timeout carries
  `data.deadline`, the deadline that expired, and is ignored when the
  dispatch has been re-sent with a new deadline since.

#### 4. Domain finish {#domain-finish}

**type:** `domain.finish`
**topic:** `thor.finish`

Produced by the engine (not by any service) when a domain reaches a
terminal state — halt or exhausted. Consumed by the result-storage DB
copier, alerting, and feeds.

```jsonc
{
  "id": "evt_01J2...",
  "type": "domain.finish",
  "schema_version": 1,
  "correlation_id": "c_01J2...",
  "domain": "example.com",
  "occurred_at": "2026-08-19T09:30:03Z",
  "data": {
    "state": "halted",             // halted | exhausted
    "verdict": "malicious",        // gate case, or "halted" default, or null for exhausted
    "verdict_threat": "phishing",  // optional threat-kind value; null when unclassified
    "verdict_gate": "gate:lex",    // gate id that emitted it, or null
    "flow_version": "h4x1",
    "finished_at": "2026-08-19T09:30:03Z",
    "store_key": "thor:domain:example.com"  // so the copier can read the full fact doc
  }
}
```

The finish event deliberately carries only terminal info and pointers,
not the full fact set — the copier reads the store via `store_key`.

- **Write-then-emit.** The engine writes the terminal state and verdict
  record to the store and waits for a successful write acknowledgement
  *before* producing the finish event. If the store write fails, no
  finish event is produced and the write is retried. A consumer of
  `thor.finish` can therefore rely on the domain's fact document being
  durable and complete in the store — this is what makes the downstream
  copy to result storage safe without an extra availability check.
- **One completion per domain run.** If the engine reprocesses the input
  record that completed the run, it may publish the same `domain.finish`
  event again with the same event `id`. Consumers must count that completion
  only once and handle repeated deliveries idempotently, including when
  copying results or triggering alerts. New results arriving after completion
  are dropped (see [Late-result rule](#late-result-rule)).
- **Exhausted domains finish too.** A domain that exhausts all evidence
  (no nodes left, no gate halted) finishes with `state:exhausted`,
  `verdict:null`, `verdict_gate:null`.

### Best-effort cancelation

A halt stops new dispatches for the domain immediately. In-flight service
work is left to run to completion; its result, if it arrives after the
terminal state, is consumed and dropped (not written, not settled). No
cancel message type exists in V1 — this is the accepted tradeoff for
keeping the message surface minimal, and it is listed as a V1 non-goal.


## Compilation

Compilation transforms a valid KFC and a service catalog into a
flat directed acyclic graph (DAG) of nodes. The compiler walks the flow in authoring order, carrying the context
below. A subsequent dependency-resolution pass adds collection-consumer
settlement edges and rejects cycles, including implicit scatter completion
edges.

### Compiler context

  -------------------- ------------------------------------------------------
  **prev_gate_pass**   The pass identifier of the most recently
                       compiled gate. Initially null. Every task node
                       implicitly waits for this fact before it may be
                       dispatched.

  **step_siblings**    Root task and scatter ids compiled since the previous
                       gate (or document start). A gate takes this accumulator
                       as its `wait_for_settled`, then clears it. Steps do not
                       reset it. Consecutive gates are ordered by the previous
                       gate's pass fact; they do not repeat sibling waits.

  **scatter_stack**    Stack of enclosing scatter node ids, outermost
                       first. Empty outside a scatter. Push before compiling
                       a scatter body and restore the previous stack on exit.
  -------------------- ------------------------------------------------------

### Compilation rules per construct

**run service_id**

Emit a node with `kind: "task"` and:
- `id`: `task:{service}` (see [Node ids](#node-ids))
- `service`: the service name the `run` names
- `parent_scatter`: the node id at the top of `scatter_stack`, or
  `null` outside a scatter
- `wait_for_facts`: `...service.requires-facts`, `prev_gate_pass` (if non-null).
  Inside a scatter this inheritance is what keeps per-element instances
  gated behind the lex gates — a `gate-pass:*` key here is absolute and
  reads from the store once per domain, not per element.
- `scope`: the catalogue scope, preserved as declared. `null` means
  the document root; an absolute path means that root namespace; `.` or
  a dot-prefixed path resolves against the current element. Relative
  scopes and relative required facts are invalid outside a scatter.
  The validator rejects potentially overlapping writes, including multiple
  instances writing the same absolute output path.
- `produces`: `...service.provides-facts`
- `timeout_ms`: the service's required catalogue `timeout`, a positive
  number of milliseconds measured from dispatch, capped at 365 days.
- `accepted_args`: an object mapping every declared catalogue `arg` name
  to its type, including arguments without defaults. An unannotated
  argument has type `string`; `bool` is normalized to `boolean`.
  This is empty when the service declares no arguments. The engine uses
  it to project and type-check domain arguments independently of `args`.
- `args`: the service's catalogue `arg` defaults, overridden by the
  `property=value` pairs on the `run` statement, each validated against
  the declared `arg` name and type. Omitted when the result is empty.
  Resolving this at compile time is what lets the engine build a
  dispatch without ever reading the KFC or the catalogue.
- `wait_for_settled`: for every `requires-facts` key K that equals the
  `scatter_collection` of some scatter node, or is an ancestor of it on
  the dot path (`dns_records` is an ancestor of `dns_records.a_records`),
  the id of that scatter node. This is what orders a whole-collection
  consumer after the per-element work that enriches the collection. A
  node compiled *inside* that scatter is exempt, it is one of the
  instances doing the enriching.

Append node id to `step_siblings`.

**scatter collection.path { ... }**

Allocate the scatter id before compiling its body. Record the current
stack top as its `parent_scatter`, push this scatter's id, recursively
compile the body, then restore the previous stack. Emit one flat node
with `kind: "scatter"` and:
- `id`: `scatter:{collection key}` with the normal collision suffix.
- `parent_scatter`: the immediately enclosing scatter id, or `null`.
- `scatter_collection`: the collection key as authored. An absolute key
  resolves from the document root; a relative key resolves from the
  enclosing element. Relative collection keys are invalid at flow root.
- `children`: ids of direct task and scatter children, in authoring order.
  Descendants belong only to their immediate parent; gates cannot be children.
- `wait_for_facts`: the collection key plus `prev_gate_pass`, if non-null.
- `wait_for_settled`: empty; completion of child instances is implicit.
- `scope`: `null`.
- `produces`: empty; descendants write their own scoped outputs.

Only root tasks and root scatters enter `step_siblings`. Scatter body
compilation uses its own child accumulator and cannot leak descendants
into the gate barrier. All nodes remain in a flat artifact list; parent
links, not array position, define nesting. Parent links must form a forest,
each non-root task/scatter must occur exactly once in its parent's children,
and every child link must agree with the child's `parent_scatter`.

**gate name { ... }**

Emit a node with `kind: "gate"` and:
- `id`: `gate:{slug of description}` (see [Node ids](#node-ids))
- `wait_for_settled`: all ids in `step_siblings` (current accumulator)
- `wait_for_facts`: `prev_gate_pass` when non-null, otherwise empty.
  This orders consecutive gates. Condition keys are not required facts:
  they are resolved at evaluation and may be missing (see
  [Missing facts](#missing-facts)).
- `scope`: `null`
- `case`: the gate's `case` property, or `null`
- `produces`: its `on_pass` fact
- `condition`: compiled from the gate's condition block
- `on_pass`: write `gate-pass:{name}` fact
- `on_halt`: write `state:halted` and `verdict:{case}` facts, where `case`
  is the gate's `case` property; a gate without `case` records the
  default verdict `halted`

These writes are the terminal store write — the `state`, `verdict*`, and
`gate-pass:*` keys of the domain document (see [Document
shape](#document-shape)). The engine acknowledges that write before
producing the `domain.finish` event (see [Domain
finish](#domain-finish)).

Set `prev_gate_pass` = `gate-pass:{name}`. Reset `step_siblings`.

### Compiled artifact

Compilation produces `flow.json`, a self-contained artifact that is the
only thing the engine loads at runtime. The engine never reads KFC or the
service catalog directly; everything it needs is baked into the artifact.
The normative machine-readable definition of the format is
[`flow.schema.json`](flow.schema.json); this section specifies the same
rules in prose.

The artifact contains:

- **`schema_version`** — the version of the *artifact format itself*,
  `1` in V1. Bumped when the `flow.json` format changes incompatibly.
  This is distinct from `version` (below), which identifies the flow
  *content*: `schema_version` tells an engine which parser to use,
  `version` tells it which flow revision a domain is pinned to. An
  engine must reject an artifact whose `schema_version` it does not
  support — never attempt to reinterpret an unknown format.
- **`version`** — the flow version, computed as a content hash over the
  canonicalized KFC source and the service catalog:
  `flow_version = hash(KFC + catalog)`. The prototype uses SHA-256 over
  compact, sorted-key, ASCII-escaped JSON containing `flow` and `catalog`.
  Each contains recursively parsed nodes with `name`, `tag`, `args`
  (annotation/value pairs), `props` (names to annotation/value pairs), and
  `children`. Node/argument order and annotations are preserved. Comments,
  whitespace, and property order are ignored; duplicate properties follow
  KDL's last-value-wins rule. All catalogue services are included. Changes
  to this canonical content yield a new version.
- **`nodes`** — the flat list of compiled nodes. Every node has the same
  base shape, with kind-specific fields:

  ```jsonc
  {
    // common to all kinds
    "id": "task:lex_clf_1",           // unique within the flow (see Node ids)
    "kind": "task",                   // task | scatter | gate
    "wait_for_facts": ["gate-pass:lex"], // facts required before dispatch
    "wait_for_settled": [],           // node ids that must settle first
    "scope": null,                    // fact key path for produces, or null (flat)
    "produces": ["lex_score_1"],      // facts this node writes (per catalog)

    // task only
    "service": "lex_clf_1",           // service dispatched by this node
    "parent_scatter": null,           // enclosing scatter node id, or null
    "timeout_ms": 30000,              // catalogue dispatch deadline in milliseconds
    "accepted_args": { "max_size": "number" }, // all declared args and their types
    "args": { "max_size": 10485760 }, // catalogue arg defaults + run properties

    // scatter only
    "scatter_collection": "dns_records.a_records", // collection key iterated
    "children": ["task:ip_collector"],  // direct task or scatter child ids

    // gate only
    "case": "malicious",              // verdict when halted; null → "halted"
    "condition": { /* tagged-ops tree */ },
    "on_pass": "gate-pass:lex",       // fact written when the gate passes
    "on_halt": "malicious"            // verdict recorded when the gate halts
  }
  ```

  The full field-by-field definition:

  ------------------- ------------------------------------------------------
  **`id`**            String, unique within the flow. Node ids are derived
                      from the KFC, see [Node ids](#node-ids).

  **`kind`**          `task` | `scatter` | `gate`. Determines which
                      kind-specific fields are present. One per KFC
                      construct: a `run` statement compiles to a `task`,
                      a `scatter` block to a `scatter` plus one `task`
                      per `run` in its body, and a `gate` block to a
                      `gate`. A `step` has no node — it is an authoring
                      device and dissolves (see [Compilation rules per
                      construct](#compilation-rules-per-construct)).

  **`wait_for_facts`** Array of fact keys that must be present in the
                      store before the node may be dispatched. For a task
                      node: the service's `requires-facts`, plus the pass
                      fact of the most recent preceding gate
                      (`prev_gate_pass`). A key inside a scatter may be
                      relative (`.foo`) — it then must hold within the
                      element the instance runs for. For a gate: only the
                      preceding gate's pass fact, if any. For a
                      scatter: the collection key it iterates plus the
                      pass fact of the most recent preceding gate (the
                      scatter framework must not launch instances into
                      a halted domain).

  **`wait_for_settled`** Array of node ids that must have settled (done,
                      failed, or skipped) before the node may be
                      dispatched. A gate waits for all preceding step
                      siblings. A scatter node never waits on settlement,
                      and a task waits on it in exactly one case: when its
                      `requires-facts` names a collection some scatter
                      iterates, it waits for that scatter, so it reads the
                      collection only after the per-element work has
                      enriched it. Otherwise tasks are data-driven and wait
                      on facts. In particular, the children of a scatter
                      must not wait for their enclosing scatter; the
                      scatter settles only when its children settle, so a
                      child-side dependency would deadlock.

  **`scope`**         Fact key path under which this node's `produces`
                      land, or `null` for flat top-level facts. Collectors
                      declare a scope (`dns`, `rdap`, ...) forming a
                      per-source namespace; classifiers write flat. A dot-prefixed scope
                      resolves against the current scatter element; `.`
                      means the element itself.

  **`produces`**      Array of fact keys this node writes to the store:
                      the service's `provides-facts` for a task; empty for
                      a scatter — its children's results live under the
                      elements of the scattered collection, so the scatter
                      itself writes no top-level fact; `on_pass` for
                      a gate. A gate halt writes `state`, `verdict*`, and
                      `verdict_gate` as engine bookkeeping; those are not
                      fact keys and are not listed here.

  **`service`**       Task only. The service name this node dispatches.

  **`timeout_ms`**    Task only, required. Positive numeric dispatch
                      deadline of at most 365 days in milliseconds, copied from the service's
                      catalogue `timeout`. This is engine metadata,
                      independent of any service argument named `timeout`.

  **`accepted_args`** Task only, required. Object mapping every declared
                      argument name to its type, including arguments with
                      no default and no flow override. Unannotated args
                      use `string`; `bool` is normalized to `boolean`.
                      The engine accepts domain overrides only for these
                      names and only when their values match the declared
                      types, as specified in Service boundary. Empty `{}`
                      means no domain arguments are accepted. Every key
                      in compiled `args` must appear in this object.

  **`parent_scatter`** Task and scatter only, required. Immediately
                      enclosing scatter node id, or `null` at flow root.
                      Replaces the ambiguous collection-valued
                      `scatter_context`: distinct scatters may iterate
                      the same collection.

  **`args`**          Task only, optional. The service arguments resolved
                      at compile time: the catalogue `arg` defaults
                      overridden by the `run` statement's properties.
                      Absent when the service declares no `arg` and the
                      `run` passes none. The engine copies this into
                      `data.args` of the dispatch, where the domain's
                      enlist `args` then override it (see [Service
                      boundary](#service-boundary)).

  **`scatter_collection`** Scatter only. The collection key this scatter
                      iterates over.

  **`children`**      Scatter only. Direct task or scatter child node ids,
                      in authoring order. Each executes once per element.
                      Settlement includes nested scatter instances recursively.

  **`case`**          Gate only. The gate's `case` property; when the gate
                      halts, this value is recorded as the domain's
                      verdict. `null` records the default verdict
                      `halted`.

  **`condition`**     Gate only. The compiled boolean condition as a
                      tagged-ops tree, see
                      [Conditions](#conditions).

  **`on_pass`**       Gate only. The fact key written when the gate
                      passes: `gate-pass:{gate id}`. Written to the store
                      on pass; downstream nodes wait for it via
                      `wait_for_facts`.

  **`on_halt`**       Gate only. The verdict value recorded when the gate
                      halts: the gate's `case` value, or the default
                      verdict `halted` for a gate without `case`.
  ------------------- ------------------------------------------------------

- **`triggers`** — a reverse index mapping each fact key to the ids of
  the nodes waiting on it, computed at compile time from `wait_for_facts`
  (+ implicit engine bookkeeping for base facts and gate `on_pass`
  markers — e.g. a `dn`-trigger is created for every node whose
  `wait_for_facts` contains `dn`; `gate-pass:{id}` gates are produced by
  the gate itself, whose id is derived from the KFC). When a fact
  arrives, the engine looks up exactly the nodes that may have become
  eligible instead of scanning the whole graph, keeping the event loop
  O(affected nodes) rather than O(flow size).

  The index contains only **absolute** keys; a relative key (`...`)
  inside a scatter is retained on the node and indexed at engine load (see below) and never appears in the
  index — neither as a literal `".foo"` entry nor as a synthesized
  absolute pattern.

#### Scatter instances, nesting, and triggering

Compiled nodes are templates. Runtime identity is the tuple
`(flow_version, domain, node_id, index_path)`. `index_path` is an ordered
array of non-negative integer element indexes, outermost first. Root
nodes use `[]`; a task inside two scatters uses `[outer, inner]`.
A scatter instance's own path identifies its enclosing elements; it
appends each index of its collection when creating direct child instances.
Indexes are stable because collections cannot be replaced or reordered.

For example:

```kdl
step "collect nested addresses" {
    run dns_collector
    scatter dns.answers {
        scatter .addresses {
            run ip_collector
        }
    }
}
```

The outer scatter instance has path `[]`; its inner scatter instance for
answer 2 has `[2]`; `ip_collector` for address 4 has `[2,4]`. The latter's
current element is `dns.answers.2.addresses.4`. A required `.ip` resolves
to `dns.answers.2.addresses.4.ip`, and scope `.` with output `risk` writes
`dns.answers.2.addresses.4.risk`. Relative keys always refer to the
innermost element; there is no implicit parent lookup or `..` syntax.
Absolute keys always read from the document root. Relative collection
paths are resolved before appending the next element index.

**Dispatch and results.** Every dispatch carries `data.index_path` and
`data.flow_version`; the service copies both verbatim into its result,
together with `node_id`. Facts in the snapshot retain their declared key
names (`.ip`, for example); services do not resolve store paths. The engine
validates the result against an actually dispatched instance, including
path length, index bounds, and pinned version. An unknown or mismatched
identity is dropped and logged without writing facts or settling another
instance. Duplicate results and timeouts are handled per instance.

**Eligibility and triggering.** A child instance exists only after its
parent scatter instance has expanded. It runs once all resolved
`wait_for_facts` exist and all applicable `wait_for_settled` instances
have settled. At load the engine builds relative-key patterns from the
parent chain, such as `dns.answers.<i>.addresses.<j>.risk`, and absolute
fact and settlement indexes. An arrival wakes only matching existing
instances; it does not scan every collection element or fabricate new
instances. A required absolute fact can wake instances across branches;
a relative fact wakes only instances resolving to that concrete path.

**Collection consumers.** The compiler adds scatter settlement dependencies
for consumers of an enriched collection or its ancestors, comparing
resolved path templates rather than just authored relative strings. A
consumer inside the scatter doing that enrichment is exempt from waiting
on that enclosing scatter. A consumer in the same parent context waits on
the matching scatter instance; a consumer outside waits on the enclosing
scatter summary covering all relevant descendant instances. Dependencies
across unrelated instance contexts must be lifted to that common enclosing
summary. Reject dependency cycles, including a consumer waiting on a
scatter that cannot expand until that consumer produces its collection.

**Settlement and absence.** An empty collection settles its scatter
instance `done` with zero children. An absent collection is pending while
a producer can still supply it; permanent unavailability skips that
scatter instance. A present non-collection value fails the instance as a
contract violation. An expanded scatter settles `done` after every direct
child instance settles, including nested scatter summaries; child failures
or skips leave missing enrichment fields and do not fail unrelated
branches. Failed/skipped instances make only their resolved planned output
paths unavailable. A skipped scatter also makes its uninstantiated
descendants' planned writes unavailable in that branch. Absolute output
paths retain their absolute meaning. A halt stops all new instances and
drops late results; exhaustion requires no running or potentially eligible
instance anywhere in the hierarchy.

**Persistent bookkeeping.** Root nodes retain `settled[node_id]` records.
For non-root templates use `settled[node_id].instances`, keyed by compact
JSON index arrays (for example, `"[2,4]"`), with an independent status,
timestamp, attempts, and retry log per instance. Running dispatch identity
and deadlines must also be persisted per instance for recovery and duplicate
handling. A root scatter's terminal record summarizes its whole subtree;
a nested scatter's instance record summarizes only that branch. Never
collapse multiple task instances into one task settlement record.

#### Node ids

Node ids are derived from the KFC, deterministically, so a recompile of
an unchanged flow yields identical ids (required for version pinning and
for the `settled` map keys of the domain document):

- **task** — `task:{service}`, where `{service}` is the service name of
  the `run` statement.
- **scatter** — `scatter:{collection key}`, the dot-path key of the
  scattered collection.
- **gate** — `gate:{slug of description}`, where the gate's freeform
  description argument is converted to a slug: lowercased, non-alphanumeric
  runs collapsed to `-`.

On collision (two gates with the same description, for example), a
numeric suffix is appended: `-2`, `-3`, ... The suffix is assigned in
authoring order. The gate pass fact is `gate-pass:{gate id}` and therefore
inherits the same uniqueness.

For example, the gates `"lex short circuit malicious"` and
`"lex short circuit benign"` compile to `gate:lex-short-circuit-malicious`
and `gate:lex-short-circuit-benign`, and their pass facts to
`gate-pass:lex-short-circuit-malicious` and
`gate-pass:lex-short-circuit-benign`.

#### Conditions

A gate's `condition` is a nested, tagged-ops JSON tree. There are four
node types, discriminated by `op`:

  ---------------- ------------------------------------------------------
  **`{ "op": "all", "operands": [...] }`**  Logical AND — true when every
                    operand is true. Optionally over a collection: the
                    KFC iterator form (`all key { ... }`) compiles the
                    inner evals with relative keys (see [Example 3](#3-of-using-iterator-blocks-in-gates)).

  **`{ "op": "any", "operands": [...] }`**  Logical OR — true when at
                    least one operand is true. Iterator form likewise.

  **`{ "op": "not", "operand": {...} }`**   Logical NOT — true when its
                    single operand is false.

  **`{ "op": "eval", "key": "...", <operator>: <value>, ... }`**
                    An atomic fact comparison. `key` is the fact key
                    (relative, e.g. `.rtt.avg`, inside an iterator);
                    each operator property maps to the KFC `eval`
                    operator of the same name — `eq`, `ne`, `lt`,
                    `lte`, `gt`, `gte`, `exists`, `in`. Multiple
                    operators on one eval are all required (AND).
  ---------------- ------------------------------------------------------

The gate block itself is an implicit `all`, so a bare
`gate { eval a; eval b }` compiles to `{ "op": "all", "operands": [eval a, eval b] }`.

Missing-fact semantics carry over unchanged from the KFC: every operator
except `exists` evaluates to **false** when the referenced fact is
absent from the store, and a missing fact never satisfies a condition.
See [Missing facts](#missing-facts).

A complete compiled example, derived from
[`examples/v2-flatdiesel/flow.kdl`](examples/v2-flatdiesel/flow.kdl) and
its catalogue, is in
[`examples/v2-flatdiesel/flow.json`](examples/v2-flatdiesel/flow.json).

#### Version pinning

When a domain is enlisted, the currently deployed `flow_version` is
written into its base facts and the domain stays pinned to that version
for its entire lifetime. Deploying a new artifact only affects domains
enlisted afterwards; in-flight domains finish on the version they started
with. There is no mid-flight migration, so the engine must be able to
hold multiple artifact versions until all domains pinned to older
versions have settled.


## Observability

Two rules make a domain's journey reconstructible:

- **Correlation ID.** Every enlist request is assigned a correlation ID,
  and every Kafka message that follows from it — service dispatches,
  service results, engine writes — must carry it. It is a mandatory
  field of the message [envelope](#envelope), never buried in `data`.
  Services are required by contract to copy the correlation ID from
  their input to their output. A single filter on that ID then yields
  the complete trail of one domain across the engine, all services, and
  the store.
- **Verdicts carry their reason.** A verdict is never a bare label. It is
  recorded together with the id of the gate that emitted it, the gate's
  `case`, and the `flow_version` it was evaluated under. A verdict that
  cannot be attributed to a specific gate and case is a bug.

The trail ends with the `domain.finish` event on `thor.finish`, produced
only after the terminal store write is acknowledged (see [Domain
finish](#domain-finish)). Two drop rules keep the store consistent and
are visible in the logs:

- **Late results.** A service result for a domain whose `state` is
  already `halted` or `exhausted` is consumed and dropped — no store
  write, no settlement change.
- **Duplicate results.** A result carrying a fact that already exists in
  the store is dropped and logged as a contract violation; facts are
  immutable and never overwritten.


## Non-goals (V1)

Explicitly out of scope for V1, to keep the engine small and the
semantics obvious:

- **Multitenancy.** One deployment, one flow configuration, one tenant.
- **Dynamic service catalog.** The catalog is fixed at deployment time;
  changing it means recompiling and redeploying.
- **Mid-flight flow migration.** Domains finish on the flow version they
  were enlisted with (see [Version pinning](#version-pinning)).
- **True branching.** Gates halt or pass; they do not select alternative
  paths (see the OPEN note under [Gate](#gate)).
- **Fact mutation, TTLs, retention.** Facts are immutable, and V1 defines
  no expiry or cleanup policy for settled domains.
- **Cancel messages.** Cancellation is best-effort: a halt stops new
  dispatches, and results arriving after a domain is terminal are
  dropped. There is no `service.cancel` message type (see
  [Best-effort cancelation](#best-effort-cancelation)).
- **Per-fact store keys.** The store keeps one JSON document per domain,
  not one key per fact; a flat dotted-key layout is not V1 (see
  [Fact store](#fact-store)).
- **Services reading the store.** Services are pure Kafka endpoints: a
  dispatch in, a result out. They never access the fact store (see
  [Service boundary](#service-boundary)).
- **Non-JSON payloads.** Kafka payloads are JSON in V1; Avro, protobuf,
  and other binary encodings are out of scope.


## Examples

### **1.** Of how steps and order of execution are just a construct of the mind
As humans, reasoning over what needs to run when gets complicated quickly.
With the help of the service contracts, this can be entirely abstracted away.
Instead, the configuration is structured to help you reason about what *you*
want to do in logical steps, with the engine taking care of the execution order.

```kdl
step "evaluating lexical features" {
    run lex_clf_1
    run lex_clf_2
}

gate "lex way too sus" {
    any {
        eval lex_score_1 gt=0.9
        eval lex_score_2 gt=0.9
    }
}
```

In this primitive example, we ask ourselves: "What is the first step of my domain
evaluation? And what do I need to do to accomplish it?" The answer is evaluating
the lexical features. To that end, we have at our disposal two services that
provide the lexical classification score and their only required input is the
domain name, which is always available as a base fact.

Thus we define our step and name it descriptively. We add the run statement
for both lexical classification services. Next, we define our first gate,
in which we specify a halt condition that will trigger if either lexical
classification score exceeds 0.9.

Our reasoning for this might be sequential, but in reality, this is what will happen
at runtime, dictated by the compiled rule nodes:

Three nodes exist for this flow:
  - A lex_clf_1 dispatcher that requires nothing
  - A lex_clf_2 dispatcher that requires nothing
  - A gate node that waits for `[lex_clf_1, lex_clf_2]` to settle

As Kafka messages arrive — a new domain being enlisted, or a service
result coming back — the engine writes the resulting facts and then:
1. Look for nodes that have no pending waits or fact requirements
2. Dispatch any nodes that are ready to run

That's all. For our flow this might look like this:
1. An enlist message arrives and the engine writes the domain's base facts to the store.
2. Engine finds and dispatches `lex_clf_1` and `lex_clf_2` nodes (no requirements).
3. `lex_clf_2` completes its thing and publishes its result to Kafka; the engine
   consumes it and writes the new fact to the store.
4. Engine finds no new nodes ready to run for this domain yet, nothing happens.
5. Milliseconds later, `lex_clf_1` finishes as well and its result is written to the fact store.
6. Engine finds the gate node and dispatches it, as both its pending waits for
   nodes setting have been satisfied.
7. The gate node takes the results, runs its logic (`lex_score_1 > 0.9 || lex_score_2 > 0.9`)
   and writes its result to the fact store as well. It may also change the domain's evaluation
   state to halt the flow execution.
8. Having reached a terminal state, the engine waits for the terminal store write to be
   acknowledged and then publishes a `domain.finish` event to `thor.finish`, which triggers
   the copy of the domain's facts into result storage.
9. The engine continues to run, as it has other domains to tend to.

The same sequence as a diagram:

<img src="assets/example1_runtime_sequence.png" alt="Example 1 as a sequence diagram with three lifelines — Kafka, Engine, Fact store: an enlist message arrives, the engine writes base facts, dispatches both classifiers, consumes their results one by one writing the lex scores, evaluates the gate once both settled, writes the gate result and verdict, then serves other domains." width="70%">

Note that regardless of the gate node's outcome, in this example, the flow for a domain ends
here, since we did not define any subsequent steps. The gates are more useful when the flow
should be halted early as we already have enough evidence to paint the domain a certain label.

### **2.** Of intuitively constructing a complex gate expression

Let's assume a more complex logic needs to be expressed in a gate block. If you're a
programmer, you might find it easier to think of the logic as a boolean expression
inside of an `if` statement. So you might write something like this, let's say in C:

```c
if ((fact_a || fact_b > 0.9) && !fact_c || !(fact_d < 0.5 && fact_e <= 1)) {...}
```

To express this monstrosity as a gate, it's best to go inside-out,
keeping in mind that you're not using infix operators here, but rather blocks
that express using a given operator between all children. Create the simplest
most inner blocks first and gradually wrap them in outer blocks.

Remember that the gate block itself is an implicit `all` block. We can thus omit
a top-level `all` block, but if we didn't, nothing would change, really.
It's not applicable here, since our outer-most block will need to be an `any`
block, also known as OR (a disjunction).

Here is our equivalent KFC expression. Beware of C-style operator precedence:
```kdl
gate "some descriptive name" {
  any {
    all {
      any {
        eval fact_a eq=#true
        eval fact_b gt=0.9
      }
      eval fact_c eq=#false
    }
    not {
      all {
        eval fact_d lt=0.5
        eval fact_e lte=1
      }
    }
  }
}
```

Now get out of the programming mindset and you can read it as plain English (sort of):
> "My gate will evaluate to true if either:
> - fact_a is true **or** fact_b is greater than 0.9, **and** fact_c is false, **or**
> - it's **not** the case that both fact_d is less than 0.5 **and** fact_e is less than or equal to 1.

### **3.** Of using iterator blocks in gates

Iterator blocks are variants of the `all` and `any` blocks used to iterate over a collection of facts and apply their operator to each item. So you can, for example, check if all IP addresses in a collection have had an average RTT of less than 5ms.  Let's see an example for this specific use case.

```kdl
gate "all IPs have low average RTT" {
  all dns.ip_addresses {
    eval .rtt.avg lt=5
  }
}
```

Let's unpack what's happening here.
But first, it would be helpful to see what the fact store here might look like:

```jsonc
// just an excerpt of a hypothetical fact store for example.com as JSONC
{
  "dn": "example.com",
  "dns": {
    "cname": {...},
    "ip_addresses": [
      {
        "ip": "192.168.1.1",
        "rtt": {
          "min": 300,
          "avg": 450,
          // ...etc
        }
      },
      // ... other IPs in the same shape
    ]
  }
}
```

Since the `dns` field is a nested object, we can use dot notation to access its fields.
We pass the key `dns.ip_addresses` to the `all` block to iterate over 
the `ip_addresses` collection. Each item in the collection is itself an object with nested
fields.

Once in the context of the iterator block, `.` refers to the current item in the collection.
This way, we can access the `rtt.avg` key of the current IP address and compare it to `5`.
Note that if this was a collection of primitives, like a number array, a simple `.` would
be a key to the current number in the collection.

Without the iterators, we would need to index into the `ip_addresses` collection using a numeric index, like `dns.ip_addresses.0.rtt.avg`. Since we don't know how many IP addresses there are, 
this approach is not only verbose, but it also cannot be correct. On the other hand, if you
specifically want to evaluate only the first IP address, the key with a numeric index is ideal.


## Appendix A: XML conversion

As KDL can map cleanly to XML, this configuration language can be easily
converted to it for use with other tools. KFC arguments become text
content, properties become XML attributes, and child nodes become child
elements. When converted to XML, a root `<flow>` element shall be added
to comply with the XML spec.


----
----
----
TODO:
  - maybe gate insides as grammar
