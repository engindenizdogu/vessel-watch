"""Streamlit entry point: the masthead, the page buttons, and navigation between the pages (Live opens first)."""

import streamlit as st

from app.chat import chat_widget
from pipeline.config import load_config

cfg = load_config()
box = cfg["harbor_bbox"]
st.set_page_config(page_title="Vessel Watch", page_icon=":material/sailing:", layout="wide")


def chart_degrees(value: float, positive: str, negative: str) -> str:
    """Decimal degrees as degrees and minutes, the way a nautical chart labels its border (40°24′ N)."""
    degrees, minutes = divmod(round(abs(value) * 60), 60)
    return f"{degrees}°{minutes:02d}′ {positive if value >= 0 else negative}"


lat = f"{chart_degrees(box['lat_min'], 'N', 'S')} to {chart_degrees(box['lat_max'], 'N', 'S')}"
lon = f"{chart_degrees(box['lon_min'], 'E', 'W')} to {chart_degrees(box['lon_max'], 'E', 'W')}"

# Content capped at `page_max_width_px` and centered. The masthead is set like a chart's title block, with the
# chart border's minute scale (alternating navy and white minutes, each split into fifths) along its foot; its
# colors are fixed, so it reads the same in the light and dark themes. The map's own Fullscreen button (Streamlit
# shows it above the map on hover only) is pinned inside the map under its zoom buttons, and both are white with
# dark icons in either theme, since the base map is always light. The assistant's button (app/chat.py) is pinned to
# the bottom right of the window on every page, and its window is widened to fit a conversation. The notice that the
# site runs the simulation is an amber strip under the masthead, readable in both themes.
st.html(f"""<style>
[data-testid="stMainBlockContainer"] {{
    max-width: {cfg["dashboard"]["page_max_width_px"]}px; margin: 0 auto;
    padding: 3.5rem 2rem 4rem;
}}
@media (max-width: 640px) {{
    [data-testid="stMainBlockContainer"] {{ padding-left: 1rem; padding-right: 1rem; }}
}}
.vw-mast {{
    background: #12304d; color: #f3f6f9; border-radius: 0.4rem 0.4rem 0 0; padding: 1.25rem 1.5rem 1rem;
    display: flex; flex-wrap: wrap; align-items: flex-end; justify-content: space-between; gap: 0.75rem 2rem;
}}
.vw-name {{
    font-family: "Source Serif 4", Georgia, serif; font-style: italic; font-weight: 600;
    font-size: 2.1rem; line-height: 1.1;
}}
.vw-lede {{ margin-top: 0.4rem; max-width: 36rem; font-size: 0.95rem; line-height: 1.45; color: #b8cad9; }}
.vw-block {{
    font-size: 0.85rem; line-height: 1.5; color: #b8cad9; text-align: right; font-variant-numeric: tabular-nums;
}}
.vw-block b {{ color: #f3f6f9; font-weight: 600; }}
.vw-scale {{
    height: 9px; border: 1px solid #12304d; border-top: 0;
    background:
        repeating-linear-gradient(90deg, #12304d 0 40px, #f3f6f9 40px 80px) top / 100% 5px no-repeat,
        repeating-linear-gradient(90deg, #12304d 0 1px, #f3f6f9 1px 8px) bottom / 100% 4px no-repeat;
}}
@media (max-width: 640px) {{
    .vw-mast {{ padding: 1rem; }}
    .vw-block {{ text-align: left; }}
}}
[data-testid="stDeckGlJsonChart"] {{
    border: 1px solid rgba(18, 48, 77, 0.3); border-radius: 0.4rem; overflow: hidden;
}}
[data-testid="stDeckGlJsonChart"] [data-testid="stElementToolbar"] {{
    opacity: 1 !important; top: 80px !important; right: 13px !important; padding: 0 !important; z-index: 2;
}}
[data-testid="stDeckGlJsonChart"] [data-testid="stElementToolbarButtonContainer"] {{
    padding: 0; gap: 0; background: #ffffff; border-radius: 4px; box-shadow: 0 0 0 2px rgba(0, 0, 0, 0.1);
}}
[data-testid="stDeckGlJsonChart"] [data-testid="stElementToolbarButton"] button {{
    width: 29px; height: 29px; padding: 0; color: #333333;
}}
[data-testid="stDeckGlJsonChart"] .mapboxgl-ctrl-group,
[data-testid="stDeckGlJsonChart"] .mapboxgl-ctrl-group button {{ background-color: #ffffff !important; }}
[data-testid="stDeckGlJsonChart"] .mapboxgl-ctrl-group span {{ filter: none !important; }}
[data-testid="stDeckGlJsonChart"] .mapboxgl-ctrl-group button + button {{ border-top-color: #dddddd !important; }}
[data-testid="stDeckGlJsonChart"] [data-testid="stElementToolbarButton"] button:hover,
[data-testid="stDeckGlJsonChart"] .mapboxgl-ctrl-group button:hover {{ background-color: #e3ebf1 !important; }}
.st-key-chat_widget {{ position: fixed; right: 1.5rem; bottom: 1.5rem; z-index: 1000; width: auto !important; }}
.st-key-chat_widget button {{ box-shadow: 0 4px 14px rgba(18, 48, 77, 0.3); }}
[data-testid="stPopoverBody"]:has(.st-key-chat_window) {{ width: min(26rem, calc(100vw - 2rem)); max-width: none; }}
@media (max-width: 640px) {{ .st-key-chat_widget {{ right: 1rem; bottom: 1rem; }} }}
.st-key-closure_notice {{
    background: rgba(214, 150, 30, 0.14); border-left: 4px solid #d6961e; border-radius: 0 0.4rem 0.4rem 0;
    padding: 0.6rem 1rem;
}}
.st-key-closure_notice [data-testid="stMarkdownContainer"] {{ margin-bottom: 0; }}  /* cancels the paragraph's margin */
.st-key-closure_notice p {{ margin: 0; font-size: 0.95rem; line-height: 1.5; }}
</style>""")
st.html(f"""<div class="vw-mast">
  <div>
    <div class="vw-name">Vessel Watch</div>
    <div class="vw-lede">Ship traffic in New York Harbor from AIS position reports: where vessels are now, how many
    cargo ships and tankers will come in from the sea, and which vessels go silent or leave the shipping lanes.</div>
  </div>
  <div class="vw-block"><b>New York Harbor and approaches</b><br>{lat}<br>{lon}</div>
</div>
<div class="vw-scale"></div>""")
if cfg["simulation"]["enabled"]:
    with st.container(key="closure_notice"):
        st.markdown("Unfortunately, [AIS Stream has been closed on December 31, 2026](https://aisstream.io/). This "
                    "website now has a simulated version using past data, but the live stream code is still in the "
                    "[repo](https://github.com/engindenizdogu/vessel-watch).")

overview = st.Page("overview.py", title="Overview", icon=":material/explore:")
live = st.Page("live.py", title="Live", icon=":material/sensors:", default=True)  # opens first; Overview is left of it
model = st.Page("model_page.py", title="Models", icon=":material/model_training:")
history = st.Page("history.py", title="History", icon=":material/history:")
dictionary = st.Page("dictionary.py", title="Data Dictionary", icon=":material/menu_book:")
pages = [overview, live, model, history, dictionary]
current = st.navigation(pages, position="hidden")

# Large page buttons instead of the small header links; the current page is the filled one.
for col, page in zip(st.columns(len(pages)), pages):
    kind = "primary" if page.title == current.title else "secondary"
    if col.button(page.title, icon=page.icon, type=kind, width="stretch"):
        st.switch_page(page)

current.run()
chat_widget()
