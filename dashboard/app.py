import json
import os

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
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
    df = df.sort_values("minute")
    
    today = pd.Timestamp.now(tz="UTC").normalize().tz_localize(None)
    df = df[df["minute"] >= today].copy()
    df["vwap"] = df["pv"].cumsum() / df["volume"].cumsum()
    df = df.tail(60)


    fig = make_subplots(
            rows=2, cols=1,
            shared_xaxes=True,
            row_heights=[0.75,0.25],
            vertical_spacing=0.03 
        )
    fig.add_trace(go.candlestick(
        x=df["minute"],
        open=df["open"],
        high=df['high'],
        low=df['low'],
        close=df['close'],
        name="Price",
    ), row=1,col=1)

    fig.add_trace(go.Scatter(
        x=df["minute"],
        y=df["vwap"],
        mode="lines",
        name="VWAP",
    ),row=1,col=1)

    fig.add_trace(go.Bar(
        x=df["minute"], y=df["volume"],
        name="Volume",
    ),row=2,col=1)


    fig.update_layout(xaxis_rangeslider_visible=False, uirevision="live")
    st.plotly_chart(fig, use_container_width=True)

live_chart()