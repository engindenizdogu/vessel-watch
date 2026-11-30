"""Data dictionary page: renders docs/DATA_DICTIONARY.md, so the site and the repo share one copy. Each section
(a `## ` heading) is a collapsible box, open by default."""

import re

import streamlit as st

from pipeline.config import load_config

intro, *sections = re.split(r"^## ", load_config()["paths"]["data_dictionary"].read_text(), flags=re.MULTILINE)
st.markdown(intro)
for section in sections:
    heading, _, body = section.partition("\n")
    with st.expander(heading.strip(), expanded=True):
        st.markdown(body)
