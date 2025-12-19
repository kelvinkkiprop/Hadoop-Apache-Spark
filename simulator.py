# import
import socket, time, json, random
from datetime import datetime

# variables 
HOST = "127.0.0.1"
PORT = 9988

# Generate sample traffic data
junctions = ["Ngong_Rd", "Mombasa_Rd", "Thika_Rd", "Kilimani", "CBD"]
def generate_event():
    return {
        "junction": random.choice(junctions),
        "timestamp": datetime.now().isoformat(),
        "vehicle_count": random.randint(50, 800),
        "avg_speed": round(random.uniform(5, 60), 1)
    }

# start_server
server = socket.socket()
server.bind((HOST, PORT))
server.listen(1)
print("Simulator running at host and port:", HOST, PORT)

# send_event_data_every_second
conn, _ = server.accept()
while True:
    event = json.dumps(generate_event()) + "\n"
    conn.send(event.encode())
    time.sleep(1)