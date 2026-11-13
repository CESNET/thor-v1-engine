""" Mock gate evaluation for THOR V1.

A stub, not an evaluator: it never looks at the node's condition. It only
gives the engine something deterministic to call at the gate branch until
the real evaluator exists.

AI SLOP - needs to be replaced with an actual evaluator
"""

# Flip to True to make every gate halt, so the engine's halt path can be exercised.
MOCK_HALT = True


def evaluate_gate(node, doc) -> bool:
    """Stand-in for the real condition evaluator.

    ``node`` is the compiled gate, ``doc`` is the domain document the real evaluator will
    read its facts from -- the seam :func:`core.apply_action` injects, so the engine runs
    unchanged once this is replaced.
    """
    return MOCK_HALT
