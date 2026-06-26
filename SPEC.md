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
preconditions, and dispatches eligible work with no knowledge of tiers,
gates, or pipeline structure at runtime.


## Terminology

The following terms are used precisely throughout this document.
Implementors and config authors should treat these definitions as
normative.

  ---------------- ------------------------------------------------------
  **flow**         A sequence of steps and evaluation gates that define
                   how a domain is processed.
  
  **fact**         A named, typed datum produced by a service and stored
                   in the fact store. Facts are immutable once written.

  **collection**   A fact that holds a list of values, each of which is
                   a separate fact. Collections hold homogeneous values.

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

  **scatter node** A compiled group of task nodes that execute once per
                   element of a collection fact. Settles when all
                   instances across all elements have settled.

  **gate node**    A compiled barrier that waits for all its preceding
                   nodes to settle, evaluates a boolean condition over
                   the fact store, and emits either a pass-event or a
                   halt-event.

  **tier**         An authoring construct grouping related run and
                   scatter directives. Has no runtime representation,
                   and dissolves during compilation.

  **settle**       A node reaching a terminal state: done, failed, or
                   skipped. A scatter node settles when all its instances
                   settle.

  **skip**         Terminal state indicating a node's required facts
                   were determined unavailable (not merely absent).
                   Propagates automatically to dependent nodes.

  **halt**         Terminal state for a flow. Emitted by a gate when
                   its condition evaluates true. All in-flight nodes are
                   cancelled, and a final verdict is recorded.
  ---------------- ------------------------------------------------------


## Fact store

The fact store is a Redis-compatible key-value store used to store facts about each domain.
Any updates to this store are also triggers for the flow engine to re-evaluate the domain's
state and determine the next set of actions to take.

The complete potential fact space for one domain COULD be typed ahead of time, as we know
which services are available and what their output schema is, thanks to the service catalog.
It is to be decided if such a strict typing is necessary or if a more flexible schema can be used.


## Flow Configuration Syntax

The KDL Flow Configuration (KFC) is a human-readable domain-specific 
KDL-based configuration language for defining flow behavior. It reads
linearly top-down and helps to visualize the flow's structure and behavior
as a tiered pipeline, even though at runtime the flow is represented as a DAG.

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
KFC ignores unrecognized identifiers (block and statement names) as well as any unrecognized properties.

Comments are allowed by virtue of the KDL spec. Use double-slash `//` to comment.

As KDL can map cleanly to XML, this configuration language can be easily converted
to it for use with other tools. When converted to XML, a root `<flow>` element 
shall be added to comply with the XML spec.

### Types

In addition to standard KDL types, KFC currently prescribes the following types:
- `key` - a string key pointing to a specific fact in the store
  - keys are dot-separated path-like strings to navigate the store nesting
  - keys may start with a dot to indicate a relative path from the current context
  - relative keys are resolved against the current context, and `.` refers to the current item
  - keys can index collections using the dot syntax simply via numeric index
- `service` - a string key pointing to a service, validated against the catalog schema

### Blocks

A *block* is a KDL node with child nodes, representing a group of statements
that are semantically grouped together and affected by the block's logic.
Blocks may or may not have arguments and properties before opening.

#### Step
The `step` top-level block represents a single step in the flow, with a freeform string argument
describing the step's purpose. Step currently takes no properties. A step represents
a single tier in the multi-tier collection proposal.

Step can collect:
  - `run` statements
  - nested `scatter` blocks

#### Gate
The `gate` block represents a conditional gate that can be used to halt the flow early.
It is itself an implicit logical `all` block (see [Logical Blocks](#logical-blocks)).
Its children together build up the gate's logical expression.

Gate takes these properties:
- `case`: string (optional) - the case this gate is evaluating, used to distinguish halt reasons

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

  -----------------------------------------------------------------------
  **OPEN** Would any other operators be useful for the eval statement?
  For example: `in`, `sum`, `avg`. Or would the added complexity be better
  off being handled by a service and its result evaluated by the simple
  operators currently defined?
  
  -----------------------------------------------------------------------

## Services and I/O Contracts

The orchestrator dispatches services when executing flow nodes. These services
are defined by the service catalog and run independently of the core engine.
They can scale horizontally and are designed to be stateless, communicating
via Kafka topics. The core engine uses them to fulfill the flow's requests.

Unlike the flow configuration, the service catalog is static and
does not change during runtime. The user cannot modify it without touching
the system code.

We can utilize the KFC-defined types to define available services
in the catalog as a KDL schema, reusing the same types for both.

Services in the catalog shall use a `service` node with a service name
as argument and the following children to declare their contract:
- `input-topics <topic> [<topic> ...]` - the Kafka topic(s) the service consumes from
- `output-topics <topic> [<topic> ...]` - the Kafka topic(s) the service produces to
- `requires-facts <fact> [<fact> ...]` - the facts the service needs as input before it runs
- `provides-facts <fact> [<fact> ...]` - the facts the service outputs to the store
- `scope <scope>` (optional) - the scope of the service to narrow down from simply "domain"
- any number of `arg <name> <type>` - the arguments the service accepts from `run`s

The correctness of the catalog is vital to ensure validity of the configured flow,
since the compiled nodes' dependencies (and by extension their execution order) 
are computed from the declared contracts. This model largely eliminates a whole
class of bugs that could occur at runtime and also reduces the KFC complexity.


## Compilation

Compilation transforms a valid KFC and a service catalog into a
flat directed acyclic graph (DAG) of nodes. The compiler performs a
single top-to-bottom walk of the step list, carrying three context
variables.

### Compiler context

  -------------------- ------------------------------------------------------
  **prev_gate_pass**   The pass identifier of the most recently
                       compiled gate. Initially null. Every task node
                       implicitly waits for this fact before it may be
                       dispatched.

  **tier_siblings**    Accumulator of node identifiers compiled within the
                       current tier. Reset when a gate is compiled. The gate
                       waits for all siblings to settle.

  **key_scope**        The fact key path of the enclosing scatter block, or
                       null if not inside a scatter. Inherited by all task
                       nodes compiled within the block.
  -------------------- ------------------------------------------------------

### Compilation rules per construct

**run service_id**

Emit a task node with:
- `wait_for_facts`: `...service.requires-facts`, `prev_gate_pass` (if non-null)
- `scope`: `key_scope` (if non-null)
- `produces`: `...service.provides-facts`

Append node id to `tier_siblings`.

**scatter collection.path { ... }**

Set `key_scope` = collection.path. Recurse into children using updated
context. Wrap emitted children in a scatter node. Reset `key_scope`.
Append scatter node id to `tier_siblings`.

**gate name { ... }**

Emit a gate node with:
- `wait_for_facts`: all `settled.id` of `tier_siblings` (current accumulator)
- `condition`: compiled from the gate's condition block
- `on_pass`: write `gate-pass:{name}` fact
- `on_halt`: write `state:halted` and `verdict:{verdict}` facts

Set `prev_gate_pass` = `gate-pass:{name}`. Reset `tier_siblings`.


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

As the fact store gets updated, either by a new domain name being enlisted
or by any domain's facts being updated, the engine will:
1. Look for nodes that have no pending waits or fact requirements
2. Dispatch any nodes that are ready to run

That's all. For our flow this might look like this:
1. A domain name gets enlisted into the fact store.
2. Engine finds and dispatches `lex_clf_1` and `lex_clf_2` nodes (no requirements).
3. `lex_clf_2` completes its thing and then sends a new fact to be stored.
4. Engine finds no new nodes ready to run for this domain yet, nothing happens.
5. Milliseconds later, `lex_clf_1` finishes as well and its result is written to the fact store.
6. Engine finds the gate node and dispatches it, as both its pending waits for
   nodes setting have been satisfied.
7. The gate node takes the results, runs its logic (`lex_score_1 > 0.9 || lex_score_2 > 0.9`)
   and writes its result to the fact store as well. It may also change the domain's evaluation
   state to halt the flow execution.
8. The engine continues to run, as it has other domains to tend to.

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


----
----
----
TODO:
  - maybe gate insides as grammar
  - how to compile KFC and how the graph nodes look and work
  - how the engine works as event loop
