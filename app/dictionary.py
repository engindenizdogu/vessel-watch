"""Data dictionary page: renders docs/DATA_DICTIONARY.md, so the site and the repo share one copy. Each section
(a `## ` heading) is a collapsible box, closed by default, under a heading for its stage (`GROUPS`); a switch opens
them all, so the browser's find reaches every column. A box's label is its heading without the part in brackets
(the command and where the table is stored), which is shown inside instead. Tables after a section's
`**Example:**` line are shown as dataframes, which scroll sideways when they are wider than the page.

Of the introduction, the page shows the first paragraph and the `**Follow one ship:**` paragraph, as a box; the
others (the list of tables, which the stage headings replace) and the `# ` title are for the repo copy."""

import re

import pandas as pd
import streamlit as st

from pipeline.config import load_config

EXAMPLE = "**Example:**"
FOLLOW = "**Follow one ship:**"
# Stage headings and the sections under each, by the heading's start; sections not listed go last, under "Other".
GROUPS = {
    "Inputs": ["Sources", "Table 2.", "Table 3.", "Table 11."],
    "Cleaned data": ["Table 1."],
    "Signal gaps": ["Table 4.", "Table 5."],
    "Arrivals": ["Table 6.", "Table 7.", "Table 10."],
    "Off-route": ["Table 8.", "Table 9."],
}


def _table(lines: list[str]) -> pd.DataFrame:
    """Parse a markdown table (header, alignment row, body rows) into a frame of strings."""
    rows = [[cell.strip().strip("`") for cell in line.strip().strip("|").split("|")] for line in lines]
    return pd.DataFrame(rows[2:], columns=rows[0])


def _render(body: str) -> None:
    """Show a section: text as markdown, tables after the example marker as dataframes."""
    head, marker, examples = body.partition(EXAMPLE)
    st.markdown(head)
    text: list[str] = []
    table: list[str] = []
    for line in (marker + examples).splitlines() + [""]:
        if line.startswith("|"):
            if text:
                st.markdown("\n".join(text))
                text = []
            table.append(line)
            continue
        if table:
            st.dataframe(_table(table), hide_index=True)
            table = []
        text.append(line)
    if "".join(text).strip():
        st.markdown("\n".join(text))


def _label(heading: str) -> tuple[str, str]:
    """A section heading as a short label and the part in brackets at its end (empty if none)."""
    match = re.fullmatch(r"(.*?)\s*\((.*)\)", heading)
    return (match[1], match[2]) if match else (heading, "")


def _group(heading: str) -> str:
    return next((name for name, starts in GROUPS.items() if any(heading.startswith(s) for s in starts)), "Other")


intro, *sections = re.split(r"^## ", load_config()["paths"]["data_dictionary"].read_text(), flags=re.MULTILINE)
paragraphs = [p.strip() for p in re.sub(r"^# .*$", "", intro, flags=re.MULTILINE).split("\n\n") if p.strip()]
if paragraphs:
    st.markdown(paragraphs[0])
for paragraph in paragraphs:
    if paragraph.startswith(FOLLOW):
        st.info(paragraph, icon=":material/directions_boat:")
show_all = st.toggle("Show all sections",
                     help="Opens every section, so the browser's find (Ctrl+F) reaches every column")

parts = [(heading.strip(), body) for heading, _, body in (s.partition("\n") for s in sections)]
for group in [*GROUPS, "Other"]:
    members = [(heading, body) for heading, body in parts if _group(heading) == group]
    if not members:
        continue
    st.subheader(group)
    for heading, body in members:
        label, detail = _label(heading)
        with st.expander(label, expanded=show_all, key=f"dictionary_{heading}_{show_all}"):
            if detail:
                st.caption(detail)
            _render(body)
