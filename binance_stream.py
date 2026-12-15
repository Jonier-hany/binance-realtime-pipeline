import websocket
import time
import os

LOG_FILE = os.path.expanduser("~/access.log")
URL = "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade"

def on_message(ws, message):
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(message + "\n")

def on_error(ws, error):
    print("Error:", error)

def on_close(ws, close_status_code, close_msg):
    print("Connection closed")

while True:
    ws = websocket.WebSocketApp(
        URL,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )
    ws.run_forever()
    time.sleep(5)

