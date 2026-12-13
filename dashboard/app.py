import json
import os

import pandas as pd
import plotly.graph_objects as go
import redis
import streamlit as st

st.set_page_config(page_title="ANT Live", layout="wide")
st.title("ANT - live 1-minute candles")

r = redis.Redis(host= os.getenv("REDIS_HOST", "localhost"), port=6379, decode_responses=True)


@st.fragment(run_every="1s")
def live_chart():
    raw = r.hgetall("candles:ANT")
    if not raw:
        st.info("Waiting for candles")
        return


    df = pd.DataFrame([json.loads(v) for v in raw.values()])
    df["minute"] = pd.to_datetime(df["minute"])
    df = df.sort_values("minute").tail(60)

    today = pd.Timestamp.now(tz="UTC").normalize().tz_localize(None)
    df = df[df["minute"] >= today]

    fig = go.Figure(go.Candlestick(
        x = df["minute"],
        open=df["open"], 
        high=df["high"],
        low=df["low"],
        close=df["close"]
    ))

    fig.update_layout(xaxis_rangeslider_visible=False, uirevision="live")
    st.plotly_chart(fig, use_container_width=True)

live_chart()