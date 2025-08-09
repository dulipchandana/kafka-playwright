from flask import Flask, render_template
from flask_socketio import SocketIO, emit
from threading import Thread
from kafka import KafkaProducer, KafkaConsumer
import json

app = Flask(__name__)
app.config['SECRET_KEY'] = 'secret!'
socketio = SocketIO(app)

# Kafka setup
KAFKA_TOPIC = 'chat'
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/receiver')
def receiver():
    return render_template('receiver.html')

@socketio.on('message')
def handle_message(msg):
    # Send message to Kafka
    producer.send(KAFKA_TOPIC, {'msg': msg})
    producer.flush()

# Kafka consumer thread
def kafka_consumer_thread():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        group_id='chat-group',
        enable_auto_commit=True
    )
    for message in consumer:
        msg = message.value.get('msg')
        socketio.emit('message', msg)

if __name__ == '__main__':
    # Start Kafka consumer thread
    t = Thread(target=kafka_consumer_thread)
    t.daemon = True
    t.start()
    socketio.run(app, host='0.0.0.0', port=5000)
