import { Kafka, Producer, Consumer, Message, Partitioners } from 'kafkajs';

interface ChatMessage {
    msg: string;
}

export class KafkaHelper {
    public kafka: Kafka; // Changed to public for broker failover test

    constructor() {
        this.kafka = new Kafka({
            clientId: 'playwright-test',
            brokers: ['localhost:9092', 'localhost:9093'],
            retry: {
                initialRetryTime: 300,
                retries: 15,
                maxRetryTime: 30000,
                factor: 0.2,
            },
            connectionTimeout: 10000
        });
    }

    async waitForConnection(maxAttempts: number = 20, delayMs: number = 1000): Promise<void> {
        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                console.log(`Attempt ${attempt}/${maxAttempts} to connect to Kafka...`);
                const admin = this.kafka.admin();
                await admin.connect();
                const topics = await admin.listTopics();
                console.log(`Connected successfully. Available topics:`, topics);

                if (topics.includes('chat')) {
                    const metadata = await admin.fetchTopicMetadata({ topics: ['chat'] });
                    const partitions = metadata.topics[0].partitions;
                    const allPartitionsHaveLeader = partitions.every(p => p.leader !== -1);
                    if (!allPartitionsHaveLeader) {
                        throw new Error('Not all partitions have leaders');
                    }
                }

                await admin.disconnect();
                return;
            } catch (error) {
                console.log(`Connection attempt ${attempt} failed:`, error instanceof Error ? error.message : String(error));
                if (attempt === maxAttempts) throw error;
                await new Promise(resolve => setTimeout(resolve, delayMs * (attempt > 10 ? 2 : 1))); // Exponential backoff after 10 attempts
            }
        }
    }

    async createProducer(): Promise<Producer> {
        try {
            await this.waitForConnection();
            const producer = this.kafka.producer({
                createPartitioner: Partitioners.LegacyPartitioner,
                retry: {
                    initialRetryTime: 300,
                    retries: 25,
                    maxRetryTime: 30000,
                    factor: 0.2
                },
                transactionTimeout: 60000
            });
            await producer.connect();
            return producer;
        } catch (error) {
            throw new Error(`Failed to create producer: ${error instanceof Error ? error.message : String(error)}`);
        }
    }

    async createConsumer(groupId: string = 'test-group'): Promise<Consumer> {
        try {
            await this.waitForConnection();
            const consumer = this.kafka.consumer({ 
                groupId,
                sessionTimeout: 30000,
                rebalanceTimeout: 60000,
                heartbeatInterval: 3000,
                retry: {
                    initialRetryTime: 300,
                    maxRetryTime: 30000,
                    retries: 25
                }
            });
            await consumer.connect();
            // Don't subscribe by default, let the tests control subscription
            return consumer;
        } catch (error) {
            throw new Error(`Failed to create consumer: ${error instanceof Error ? error.message : String(error)}`);
        }
    }

    async sendMessage(producer: Producer, message: ChatMessage): Promise<void> {
        await producer.send({
            topic: 'chat',
            messages: [{ value: JSON.stringify(message) }]
        });
    }

    async cleanup(producer?: Producer, consumer?: Consumer): Promise<void> {
        if (producer) await producer.disconnect();
        if (consumer) await consumer.disconnect();
    }
}
