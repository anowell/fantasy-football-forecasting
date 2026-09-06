**Architectural direction.** These are the intended boundaries for the evolving
product; the current project remains an early data-analysis CLI.
Every boundary and technology choice is replaceable on merit. Compatibility
with previous architecture or interfaces is never a constraint.

**A shared decision core.** League rules, available evidence, rosters, opponents,
and user objectives feed one model of the decision. Human and agent experiences
use this core to compare alternatives and understand their consequences.

**Preparation runs ahead of the clock.** Collect and reconcile evidence
continuously, retaining when it was known. Prepare reusable analysis before
draft picks and weekly deadlines. New information updates the affected decisions;
deeper exploration can continue while a useful answer is already available.

**Experiences built for each audience.** Human tools support scanning, exploring,
comparing, and acting. Agent tools expose the full capability set through
structured operations that compose into independent workflows. Both preserve
the same identities, assumptions, evidence, and action semantics.

**Analysis and action have distinct lifecycles.** Explore scenarios without
changing a roster. When an action is requested, apply current league constraints
and return its actual outcome. External league systems and data providers connect
at the boundary so their behavior does not define the decision model.

**Measure → trace → decide.** Performance measurements and historical strategy
evaluations connect results to the evidence, assumptions, and work that produced
them. Preserve alternatives, chosen actions, and outcomes so humans and agents
can reproduce comparisons and explain changes. Decision runes capture the
resulting choices and the evidence that would justify revisiting them.
