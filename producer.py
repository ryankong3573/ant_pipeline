import websockets, websockets.exceptions, asyncio, json, os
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
    try:
        async with websockets.connect(URL) as ws:
            await ws.send(json.dumps(AUTHENTICATION))
            await ws.send(json.dumps(SUBSCRIPTION))
            print("Connected!")

            while True:
                msg = await ws.recv()
                raw_data = json.loads(msg)
                producer.produce()
                

    except websockets.exceptions.ConnectionClosedError as e:
        print(e)
        await asyncio.sleep(10)
        


if __name__ == "__main__":
    asyncio.run(main())
    

  