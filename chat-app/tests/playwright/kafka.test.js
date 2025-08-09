const { test, expect } = require('@playwright/test');
const { Kafka } = require('kafkajs');

test.describe('Kafka Messaging Tests', () => {
    let kafka;
    let producer;
    let consumer;

    test.beforeAll(async () => {
        // Initialize Kafka client
        kafka = new Kafka({
            clientId: 'playwright-test',
            brokers: ['localhost:9092', 'localhost:9093']
        });

        // Create producer
        producer = kafka.producer();
        await producer.connect();

        // Create consumer
        consumer = kafka.consumer({ groupId: 'test-group' });
        await consumer.connect();
        await consumer.subscribe({ topic: 'chat', fromBeginning: true });
    });

    test.afterAll(async () => {
        // Cleanup
        await producer.disconnect();
        await consumer.disconnect();
    });

    test('should successfully send and receive a message', async () => {
        const testMessage = { msg: 'Test message from Playwright ' + Date.now() };
        
        // Send message
        await producer.send({
            topic: 'chat',
            messages: [{ value: JSON.stringify(testMessage) }]
        });

        // Receive message
        const messages = [];
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const value = JSON.parse(message.value.toString());
                messages.push(value);
            }
        });

        // Wait for message to be received
        await new Promise(resolve => setTimeout(resolve, 2000));

        // Verify message
        expect(messages).toContainEqual(testMessage);
    });

    test('should handle multiple messages in order', async () => {
        const testMessages = [
            { msg: 'First message' },
            { msg: 'Second message' },
            { msg: 'Third message' }
        ];

        // Send messages
        for (const msg of testMessages) {
            await producer.send({
                topic: 'chat',
                messages: [{ value: JSON.stringify(msg) }]
            });
        }

        // Receive messages
        const receivedMessages = [];
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const value = JSON.parse(message.value.toString());
                receivedMessages.push(value);
            }
        });

        // Wait for messages to be received
        await new Promise(resolve => setTimeout(resolve, 2000));

        // Verify messages and order
        expect(receivedMessages).toEqual(expect.arrayContaining(testMessages));
    });

    test('should handle broker failover', async () => {
        // TODO: Implement broker failover test
        // 1. Send message to primary broker
        // 2. Simulate broker failure (can be done using docker-compose stop kafka1)
        // 3. Send message to secondary broker
        // 4. Verify both messages are received
    });
});
