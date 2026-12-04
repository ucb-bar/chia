Fast Cycle-Exact Simulators for BOOM
====================================

A CHIA case study that has LLM agents write a cycle-exact C++ simulator of the
`BOOM <https://docs.boom-core.org/>`_ out-of-order RISC-V core, starting from
its RTL, and then make it fast. The simulators, the loops that produced them,
and the golden-trace pipeline are released at
`ucb-bar/boomcpp-sim <https://github.com/ucb-bar/boomcpp-sim>`_.

Overview
--------

RTL simulators such as `Verilator <https://www.veripool.org/verilator/>`_ and
`GSIM <https://github.com/OpenXiangShan/gsim>`_ give cycle-exact performance
numbers for a hardware design, but they are slow: a 4-wide MegaBOOM simulates
at about 1.8K cycles per second in single-threaded Verilator. A simulator
written by hand for one design can be orders of magnitude faster without
losing any fidelity, but building and maintaining one takes engineering time
that small teams and academic groups rarely have.

This case study builds that simulator with two CHIA loops:

#. A **generation loop** splits the core into its RTL modules and fans out
   one agent per module. Each agent writes a C++ model of its module, which is
   scored cycle by cycle against golden traces recorded from Verilator. The
   scoring runs outside the agent's workspace, so an agent can't see the
   held-out traces or change how it is graded.
#. An **optimization loop** takes the stitched simulator and makes it faster.
   Each iteration either fans out several agents (Claude Opus 5.5) over the
   module models or gives the glue code (the kernel, scheduling and data
   movement between modules) to a single agent (Claude Fable 5.1). A new
   version is kept only if every module still matches the RTL exactly and the
   simulator is faster than its parent.

.. note:: **Result**

   The generated MegaBOOM simulator runs **115x** faster than single-threaded
   Verilator, **38.6x** faster than Verilator with 4 threads, and **13.8x**
   faster than GSIM. The MediumBOOM simulator is **96x**, **43.5x** and
   **8.0x** faster. Both are single-threaded and cycle-exact: they match
   Verilator on 144 benchmarks (162M cycles for MegaBOOM, 176M for MediumBOOM)
   and on 123 SPECint 2017 checkpoints of 30M instructions each (3.33B and
   6.23B cycles). The whole flow cost $1,028 in API usage. Read section 5 of our
   `arXiv paper <https://arxiv.org/abs/2606.27350>`_ for more.

How it works
------------

.. code-block:: text

   Chipyard RTL ──► module manifest ──► tapped Verilator ──► golden traces (.bct)
                                                                   │
            ┌──────────────────────────────────────────────────────┘
            ▼
   ┌─ generation loop (one per module, in parallel) ────────────────────┐
   │  parent model ─► agent edits model.hh ─► eval on training traces   │
   │        ▲                                      │                    │
   │        └──────── not exact yet ◄──────────────┤                    │
   │                                               ▼                    │
   │                               holdout traces ─► freeze when exact  │
   └────────────────────────────────────────────────────────────────────┘
            │  stitch every frozen module into one simulator
            ▼
   ┌─ optimization loop (one lineage) ──────────────────────────────────┐
   │  best entry ─► Fable on glue code │ Opus fan-out on modules        │
   │      ▲                │                                            │
   │      │                ▼                                            │
   │      │   gates: build/contract ─► G1 lockstep ─► G2 holdout ─► T   │
   │      └── accept if exact and faster than parent                    │
   └────────────────────────────────────────────────────────────────────┘

Golden traces
~~~~~~~~~~~~~

The pipeline elaborates the BOOM configuration in Chipyard and builds a module
manifest from rules over the generated Verilog. Each traced module gets its
own agent. A ``loop`` module is modeled whole. A ``parent`` module (such as
``BoomTile`` or ``BoomCore``) contains traced children, so its agent models only
the glue: the wiring between its ports and its children, plus every untraced
submodule. Small modules can be ``absorb``-ed into their parent's model, and a
``harness`` model reproduces Chipyard's test harness. MegaBOOM has 47 loop
modules and 3 parents. The pipeline then builds a Verilator simulator with taps
on every traced module boundary and runs each benchmark through it.

The result is one trace per module per benchmark: the module's inputs and
outputs on every cycle, bit-packed, XOR-ed with the previous cycle and
compressed with zstd. Each module's ``ports.json`` records the module's ports
and which outputs depend combinationally on which inputs. The traces are
split into a training set, which the agents can run, and a holdout set, which
only the loop's grader sees.

The module contract
~~~~~~~~~~~~~~~~~~~

Every model implements the same small interface, so that it can be scored on
its own and then stitched into the full core without changes:

.. code-block:: cpp

   struct Model {
     void init();       // power-on state (all zero, as in the Verilator run)
     void evaluate();   // outputs from state and inputs; no state writes, idempotent
     void latch();      // advance state to the next cycle
   };

The kernel calls ``evaluate()`` on every module in an order derived from the
combinational dependencies in ``ports.json``, then ``latch()`` on every module.
In standalone evaluation the kernel feeds a module its inputs from the trace
and compares every output bit against the trace on every cycle. Reset is an
ordinary input, held for as many cycles as in the RTL run. For a parent
module, the children's outputs are replayed from their traces, and the
comparison also checks every input the parent drives into each child, which
points the agent at the exact wire it got wrong.

Generation loop
~~~~~~~~~~~~~~~

The generation loop (``loop/manager.py``) runs one CHIA node per agent turn. A
turn unpacks the parent model, fetches the module's traces onto a C++ worker,
and gives a Claude Code agent (Opus 5.5) a shell and a prompt pointing at the
module's Chisel source, its generated Verilog (the ground truth for widths and
reset values), its port header and the score of the parent model. The agent edits ``model.hh``
and can build and replay training traces as often as it likes. When it
finishes, the loop builds and scores the model itself on the training traces;
if every trace matches, it runs the holdout traces. A module is frozen once it
matches all of both. Turns for different modules run in parallel across the
cluster, limited by the number of LLM sessions.

Once every module is frozen, the loop stitches them into one simulator that
runs a benchmark from reset to exit and checks the whole core against the
traces cycle by cycle.

Optimization loop
~~~~~~~~~~~~~~~~~

The optimization loop (``loop/speed_manager.py``) keeps a single lineage of
simulators in a SQLite database. Each iteration starts from the best entry so
far and runs either a single agent on the glue code or a fan-out of module
agents. Every new entry must pass a sequence of gates before it is accepted:

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Gate
     - Check
   * - contract
     - The simulator builds, pinned files (evaluators, harness checks) are
       unchanged, and the module structure is intact: no module is merged,
       split, added or removed, and no module reaches into another's source.
   * - G1
     - Lockstep: every module matches its RTL trace on every training trace.
   * - G2
     - Every holdout benchmark runs to exit standalone in exactly the RTL's
       cycle count.
   * - T
     - Timing of the training programs on an otherwise idle worker. The entry
       is accepted only if its mean cycles per second beat its parent's.

Entries that fail a gate or are no faster than their parent are recorded as
rejected, and the lineage continues from the best accepted entry. Accepted
entries are also confirmed at full trace length in the background; an entry
that fails confirmation is demoted.

Opus 5.5 was used wherever many agents ran in parallel, to stay within rate
limits, and Fable 5.1 where one agent ran at a time.

Converting between configurations
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The flow first built and optimized a simulator for the 2-wide MediumBOOM, then
converted it to the 4-wide MegaBOOM after 7 optimization iterations. The
conversion reused the generation loop with new prompts and two nodes that
already existed in the CHIA library: one to collect the existing simulator
source from the SQLite database and one to stage it into the agents'
environment. Each MegaBOOM module agent started from the MediumBOOM model of
the same module and only had to make it exact for the new configuration. After
many more optimization iterations on MegaBOOM, the final MegaBOOM simulator was
converted back to MediumBOOM the same way.

Figure 4 of the paper plots the speed of every entry in both lineages against
Verilator and GSIM. The release includes its data
(``eval/speed_sweep/data/figure4_lineage_speed.csv``) and the script that draws
it (``eval/speed_sweep/plot_figure4.py``).

The final MegaBOOM simulator is 62,368 lines of C++ and compiles to a 6.4 MB
binary.

Cost
~~~~

CHIA records token usage for every agent. Most of the cost ($738) went to
Fable 5.1 working on glue code.

.. list-table::
   :header-rows: 1
   :widths: 40 20 20 20

   * - Steps
     - Models
     - Output tokens
     - Cost
   * - Generation and conversion
     - Opus 5.5
     - 3.32M
     - $222.16
   * - Optimization
     - Fable 5.1 + Opus 5.5
     - 6.05M
     - $806.00
   * - **Total**
     - Fable 5.1 + Opus 5.5
     - 9.37M
     - **$1,028.16**

On average, one Opus agent turn on a module cost about $1.50, and one Fable
turn on the glue code cost $15.70.

Setup
-----

Building and running the released simulators needs only a Linux x86-64 host
with ``g++`` 12 or newer, python3 with PyYAML, and the zstd library:

.. code-block:: bash

   git clone https://github.com/ucb-bar/boomcpp-sim
   cd boomcpp-sim/simulators/megaboom
   make -j16 PY=python3 ZSTD_DIR=system ports_all run_soc portable_check
   ./build/run_soc --elf ../../benchmarks/bin/CF1.riscv --max-cycles 1000000

``run_soc`` runs a bare-metal Chipyard program from reset to exit and prints
its cycle count; ``--dump-counters`` also prints the core's top-down
performance counters and HPM CSRs. ``simulators/mediumboom`` builds the same
way. The repository ships 136 bare-metal benchmarks with their RTL cycle
counts, and ``eval/speed_sweep/run_sweep.py`` checks the simulator against all
of them.

Regenerating the traces or rerunning the loops needs a CHIA cluster with LLM
access. The repository's documentation covers each step:

- ``docs/cluster.md``: the cluster roles, a cluster template, and LLM
  credentials.
- ``docs/pipeline.md``: elaborating the pinned RTL and recording golden traces.
- ``docs/loops.md``: running the generation, conversion and optimization loops.
- ``docs/kernel.md`` and ``docs/trace_format.md``: the module contract and the
  trace format.

The SPEC CPU2017 checkpoints used in the paper are licensed and are not
included, so a rerun trains and validates on the bare-metal programs only.
