**Tempo — a live decision board.** The experience takes its rhythm from a
no-huddle offense: see the field, compare the options, make the play. It applies
the [project principles](PRINCIPLES.md): blazing fast, human and agent design,
measure everything, and nothing is sacred. Tempo itself is replaceable if a
better design serves those principles; existing patterns and compatibility
carry no preference.

**The look.** Use an ink-dark field, crisp light text, and restrained yard-line
dividers. Electric lime marks the recommended move; amber marks a decision that
needs attention. Pair color with words and symbols. Compact rows and aligned,
tabular numbers make alternatives easy to compare. Keep type readable and focus
states obvious. Motion should explain a change and respect reduced-motion
preferences; it should never delay a decision.

**The human rhythm.** Lead with the choice, its expected advantage, the strongest
alternative, and the deadline. Put uncertainty and data age beside the result.
Keep evidence and assumptions one step away. Offer direct selection, keyboard
navigation, and quick scenario comparisons without losing the current board.
Show what changed when new information arrives, preserving the user's focus.

**The agent rhythm.** Expose discoverable operations with explicit inputs,
structured results, stable identities, and clear errors. Every human capability
must have an agent-accessible equivalent; agents should not need to interpret
screens or conversational prose to operate the product. Support batch comparison,
scenario exploration, change notifications, and resumable long-running work.
Make actions explicit about their effects and safe to retry. These interfaces
should serve a single tool call and a larger autonomous workflow equally well.

**The voice.** Use short, concrete verbs: Compare, Draft, Start, Claim, Trade.
Explain a recommendation with the difference it makes: “Adds 2.1 projected
points; costs our last bench slot.” Label estimates and incomplete work plainly.
Use football language when it clarifies the decision; keep decorative banter out
of the critical path.

**Speed in practice.** Make the common decision available immediately from
prepared evidence. Acknowledge input promptly, preserve context, and reveal
deeper analysis progressively. Show pending actions until their outcome is
confirmed. Human speed means fewer steps and less reading; agent speed means
fewer round trips and useful structured information per call.

**Measure → trace → decide.** Make comparisons inspectable: show the baseline,
measured difference, and uncertainty, with a path to the underlying trace.
Include latency and memory in performance comparisons and historical outcomes
in strategy comparisons. Give humans a readable explanation and agents the
structured evidence. Capture the choice and rationale in a decision rune.

**Draft capture.** Keep the player pool and team buttons at hand, with search,
position filters, sortable strategy columns, a switchable roster panel, and a
position-run view. Local feedback is immediate. Pending edits remain visible
and survive reloads; conflicts require an explicit retry or correction. Locked
mode follows draft and roster rules; unlocked mode supports skipped picks and
later repair without discarding provenance.

**Draft repair.** Navigate the draft by round, with a team icon, overall pick
number, and player in each slot. Removing a player leaves a slot to refill with
fuzzy search. Moving a pick into an occupied slot swaps the players. Keep slot
insertion and deletion in the slot menu, with their effect on subsequent picks
and team assignments stated beside the action. Repairs preserve later roster
moves and remain visible while saving.

**One sidebar.** Switch between Draft history and The field with two tabs in a
single panel. Preserve each tab's selections and scroll position. Use one bounded
scroll area without a separate history expansion mode.

**Projection columns.** Let users show each imported projection source alongside
analysis columns. Keep visibility separate from strategy preferences and scoring.
Identify partial weekly coverage and missing values; source timestamps stay one
step away. Rankings and ADP are distinct from projected points.

**Analysis and moves.** Separate projected starting value from bench totals and
observed results. Show unavailable evidence, source age, and strategy assumptions
near the result. Compare waivers and every trade participant before recording a
move; add/drop packages and multi-party trades are atomic. Team settings and
strategy metadata feed every view rather than creating special-case rankings.
