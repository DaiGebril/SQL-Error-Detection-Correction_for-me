"""LLM explanation and correction.

Owner: member 6

The LLM calls (Groq) are still in agent.py: llm_json(), explain() and fix(), with the
template fallback from llm/templates.py when the LLM is off or fails. They were not moved
here yet, so the agent file can be merged with the team's latest changes first. After that
merge, move llm_json, EXPLAIN_SYSTEM, FIX_SYSTEM and fallback_explanation into this module
and import them in agent.py.
"""
