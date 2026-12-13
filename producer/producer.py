import asyncio
import json
import os

import websockets
import websockets.exceptions
from confluent_kafka import Producer
from dotenv import load_dotenv

#Read .env file
load_dotenv()

URL = "wss://stream.data.alpaca.markets/v2/iex"

AUTHENTICATION = {
    "action":"auth",
    "key": os.getenv("ALPACA_KEY_ID"),
    "secret": os.getenv("ALPACA_SECRET_KEY")
}

SUBSCRIPTION = {
    "action": "subscribe",
    "trades":["ANT"],
    "quotes":["ANT"]
}

##Either from docker container or local host 
producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")})

async def main():
    while True:
        try:
            async with websockets.connect(URL) as ws:
                await ws.send(json.dumps(AUTHENTICATION))
                await ws.send(json.dumps(SUBSCRIPTION))
                print("Connected!")

                while True:
                    msg = await ws.recv()
                    producer.produce(topic="raw_ant_data", value=msg)
                    producer.poll(0) #clear processed data out of queue once received by kafka
                    

        except websockets.exceptions.ConnectionClosedError as e:
            print(e)
            await asyncio.sleep(10)

        finally:
            producer.flush() #wait till all queued messages are delivered


if __name__ == "__main__":
    asyncio.run(main())
    

  