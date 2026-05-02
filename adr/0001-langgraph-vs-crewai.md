# ADR 0001 — LangGraph vs CrewAI for the Multi-Agent System

**Status:** Accepted  
**Date:** 2025-01

---

## Context

The Agentic Twin requires three coordinated AI agents — Monitor, Simulation, and Self-Heal — that must:
1. Run in a continuous loop (not one-shot tasks)
2. Share state (the Monitor agent's anomaly context must reach the Simulation and Heal agents)
3. Handle failures gracefully (a Simulation agent timeout should not crash the Monitor agent)
4. Be auditable — every agent action must be traceable for compliance in industrial settings
5. Support human-in-the-loop approval for high-consequence actions (e.g., SCADA parameter changes)

The choice of agent framework determines how much of this we build vs. inherit.

---

## Options Considered

**Option 1: CrewAI**

Role-based multi-agent framework. Agents are defined by role, goal, and backstory. Tasks are assigned to agents. Crews coordinate automatically.

*Strengths:* Fast to prototype. Declarative agent definitions. Built-in sequential and hierarchical process modes. Large community. Minimal boilerplate for straightforward multi-agent pipelines.

*Weaknesses:* Agent coordination is implicit — the framework decides execution order in ways that are hard to inspect or override. Stateful, long-running loops require workarounds (CrewAI is designed for task-completion, not continuous operation). Human-in-the-loop interruption is not first-class. When an agent fails mid-task, recovery logic must be built on top of the framework rather than expressed within it. For industrial use cases where audit trails are a compliance requirement, CrewAI's implicit execution graph is a liability.

**Option 2: LangGraph**

Graph-based agent framework from LangChain. Agents are nodes; transitions are edges. State is explicit and typed. Supports cycles (continuous loops), conditional routing, and interruption points.

*Strengths:* Execution graph is explicit and inspectable — every state transition is logged. Native support for continuous loops (critical for a monitoring agent that must run indefinitely). Human-in-the-loop is a first-class concept: `interrupt_before` and `interrupt_after` on any node. Agent state is a typed Pydantic model — shared state is typed, not implicit. Checkpointing allows recovery from agent failures without restarting the full workflow. Streaming of intermediate results for real-time dashboards.

*Weaknesses:* More boilerplate than CrewAI — graph definition, state schema, and node functions must all be explicit. Steeper learning curve. Less "magic" means more code.

**Option 3: Custom orchestrator (no framework)**

Build a simple async Python loop with explicit agent calls, shared state via Redis, and a supervisor process.

*Strengths:* Zero framework dependency. Full control. Smallest attack surface.

*Weaknesses:* We would be rebuilding the state management, checkpointing, retry logic, and human-in-the-loop patterns that LangGraph provides. In an industrial system where reliability and auditability are non-negotiable, building these from scratch introduces significant risk. Not the right trade-off at this stage.

---

## Decision

Use LangGraph (Option 2).

Key factors:

1. **Continuous operation.** The Monitor Agent runs indefinitely, emitting anomaly signals when detected. LangGraph's native cycle support handles this without workarounds. CrewAI would require a wrapper loop that fights the framework.

2. **Audit trail.** Every state transition in LangGraph produces a structured log entry with the current state, the node that produced it, and the timestamp. In industrial settings, being able to answer "why did the system trigger a maintenance work order at 03:42?" is a compliance requirement, not a nice-to-have.

3. **Human-in-the-loop for SCADA actions.** Before the Self-Heal Agent adjusts any SCADA parameter, a human operator must approve. LangGraph's `interrupt_before` pattern on the `scada_action` node blocks execution, sends an approval request to the ops dashboard, and resumes on approval or cancels on timeout. This pattern is architecturally clean in LangGraph; it is a significant workaround in CrewAI.

4. **Typed shared state.** The Monitor Agent detects an anomaly and writes `{"asset_id": ..., "anomaly_type": "vibration_spike", "severity": 0.87, "sensor_readings": [...]}` to the shared state. The Simulation Agent reads this typed context to parameterize its what-if run. Explicit, typed state is safer than the implicit task-passing CrewAI uses.

**Agent graph:**

```
[Sensor Stream] → Monitor Node → [anomaly?] → No → [loop back]
                                              ↓ Yes
                                        Simulation Node
                                              ↓
                                     [action needed?] → No → [log + loop back]
                                              ↓ Yes
                                        [INTERRUPT: human approval]
                                              ↓ Approved
                                        Self-Heal Node
                                              ↓
                                     CMMS / SCADA Action
                                              ↓
                                         [loop back]
```

---

## Consequences

**Positive:**
- Full audit log of every agent decision, automatically
- Human-in-the-loop approval is enforced architecturally, not by convention
- Continuous monitoring loop runs reliably with LangGraph checkpointing
- State schema is typed and version-controlled

**Negative:**
- More boilerplate than CrewAI — ~200 extra lines for graph definition
- LangGraph version updates have occasionally been breaking; pinned version required
- Team must understand LangGraph's state machine model before being productive

**Mitigations:**
- LangGraph version is pinned in `pyproject.toml`; upgrades require testing the full agent graph
- Agent graph is visualized in `docs/agent-graph.png` (auto-generated via `graph.get_graph().draw_mermaid_png()`)

---

## Revisit Triggers

- If CrewAI introduces first-class support for continuous loops, stateful shared context, and human-in-the-loop interruption, re-evaluate
- If the team finds LangGraph's boilerplate significantly slows agent development velocity, evaluate a thin abstraction layer on top
- If a purpose-built industrial agent framework emerges with native OT/IT protocol support, evaluate it
