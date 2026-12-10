import os
import pandas as pd
import psycopg
import plotly.express as px
import streamlit as st
import streamlit.components.v1 as components
from streamlit_autorefresh import st_autorefresh
st.set_page_config(page_title="StreamGuard",page_icon="🛡️",layout="wide")
st.title("🛡️ StreamGuard | Real-time anomaly detection")
def setting(name, default=""):
    try:
        return st.secrets.get(name, os.getenv(name, default))
    except FileNotFoundError:
        return os.getenv(name, default)

def monitoring():
    st.subheader("Grafana monitoring")
    url = setting("GRAFANA_PUBLIC_URL")
    if url.startswith("https://"):
        components.iframe(url, height=850, scrolling=True)
        st.link_button("Open Grafana dashboard", url)
    elif setting("LOCAL_DASHBOARD") == "1":
        st.markdown("[Local Grafana](http://localhost:3000) · [Prometheus](http://localhost:9090)")
    else:
        st.info("Configure GRAFANA_PUBLIC_URL in Streamlit secrets to show Grafana here.")

st_autorefresh(interval=15000,key="refresh")
try:
    with psycopg.connect(setting("DATABASE_URL"), connect_timeout=10) as conn:
        df = pd.DataFrame(conn.execute("SELECT ts,source,metric,value,z,ewma,ml,anomaly,injected,late FROM events ORDER BY ts DESC LIMIT 3000").fetchall(),columns=["ts","source","metric","value","z","ewma","ml","anomaly","injected","late"])
except Exception as exc:
    st.error(f"Database unavailable: {type(exc).__name__}")
    monitoring()
    st.stop()
if df.empty:
    st.info("Waiting for events…")
    monitoring()
    st.stop()
source = st.sidebar.selectbox("Source",sorted(df.source.unique()))
df = df[df.source==source]
metric = st.sidebar.selectbox("Metric",sorted(df.metric.unique()))
df = df[df.metric==metric].sort_values("ts")
a,b,c,d = st.columns(4)
a.metric("Latest value",f"{df.value.iloc[-1]:.2f}")
b.metric("Events in view",len(df))
c.metric("Anomalies",int(df.anomaly.sum()))
d.metric("Late events",int(df.late.sum()))
fig=px.line(df,x="ts",y=["value","ewma"],title="Live values and EWMA baseline")
alerts=df[df.anomaly]
fig.add_scatter(x=alerts.ts,y=alerts.value,mode="markers",name="Anomaly",marker=dict(color="red",size=10))
st.plotly_chart(fig,use_container_width=True)
st.plotly_chart(px.line(df,x="ts",y="z",title="Z-score"),use_container_width=True)
st.subheader("Recent anomalies")
st.dataframe(alerts.sort_values("ts",ascending=False),use_container_width=True)
monitoring()
