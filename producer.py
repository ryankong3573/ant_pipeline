import websockets
import asyncio


URL = "wss://stream.data.alpaca.markets/v2/iex"

async def main():
    with