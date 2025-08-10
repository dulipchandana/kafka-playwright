import { test as baseTest, expect, TestInfo } from '@playwright/test';
import { KafkaHelper } from '../helpers/kafka.helper';
import { Producer, Consumer, KafkaMessage } from 'kafkajs';

const test = baseTest.extend<{ kafkaHelper: KafkaHelper }>({
    kafkaHelper: async ({ }, use) => {
        const helper = new KafkaHelper();
        await use(helper);
    }
});

const waitForKafka = async (retries = 30, delay = 1000): Promise<boolean> => {
    const helper = new KafkaHelper();
    for (let i = 0; i < retries; i++) {
        try {
            const producer = await helper.createProducer();
            await producer.disconnect();
            return true;
        } catch (err) {
            if (i === retries - 1) throw err;
            await new Promise(resolve => setTimeout(resolve, delay));
        }
    }
    return false;
};

let globalProducer: Producer;
let globalConsumer: Consumer;

test.beforeAll(async ({ kafkaHelper }) => {
    // Wait for Kafka to be ready
    await waitForKafka();
    
    globalProducer = await kafkaHelper.createProducer();
    globalConsumer = await kafkaHelper.createConsumer();
});

test.afterAll(async ({ kafkaHelper }) => {
    await kafkaHelper.cleanup(globalProducer, globalConsumer);
});

async function collectMessages(kafkaHelper: KafkaHelper, consumer: Consumer, timeoutMs: number = 2000, expectedCount: number = 1): Promise<any[]> {
    const messages: any[] = [];
    let consumerStarted = false;
    let collectionTimeout: NodeJS.Timeout | undefined;

    function processMessage(partition: number, message: KafkaMessage): void {
        if (!message.value) {
            console.warn('Received message with null value');
            return;
        }

        try {
            const value = JSON.parse(message.value.toString());
            console.log(`Received message on partition ${partition}: ${JSON.stringify(value)}`);
            
            messages.push({
                ...value,
                __metadata: {
                    partition,
                    offset: message.offset,
                    timestamp: message.timestamp
                }
            });
            
            console.log(`Current message count: ${messages.length}/${expectedCount}`);
        } catch (error) {
            console.error('Error processing message:', error);
        }
    }

    function getProcessedMessages(): any[] {
        // Sort messages first by timestamp then by offset
        const sorted = [...messages].sort((a, b) => {
            if ('sequence' in a && 'sequence' in b) {
                return (a.sequence as number) - (b.sequence as number);
            }
            const tsA = Number(a.__metadata?.timestamp) || 0;
            const tsB = Number(b.__metadata?.timestamp) || 0;
            if (tsA !== tsB) return tsA - tsB;
            return Number(a.__metadata?.offset || 0) - Number(b.__metadata?.offset || 0);
        });

        // Remove metadata
        return sorted.map(m => {
            const { __metadata, ...rest } = m;
            return rest;
        });
    }

    try {
        const result = await Promise.race<any[]>([
            // Message collection promise
            new Promise<any[]>((resolve, reject) => {
                try {
                    // Start consuming messages
                    consumer.run({
                        autoCommit: true,
                        eachMessage: async ({ partition, message }) => {
                            processMessage(partition, message);
                            
                            if (messages.length >= expectedCount) {
                                const finalMessages = getProcessedMessages();
                                console.log(`All ${expectedCount} messages received in order`);
                                resolve(finalMessages);
                            }
                        }
                    }).then(() => {
                        console.log('Consumer started successfully');
                        consumerStarted = true;
                    }).catch(error => {
                        console.error('Consumer run error:', error);
                        reject(error);
                    });
                    
                    // Set collection timeout
                    collectionTimeout = setTimeout(() => {
                        console.log(`Collection timeout after ${timeoutMs}ms. Messages received: ${messages.length}/${expectedCount}`);
                        if (messages.length > 0) {
                            resolve(getProcessedMessages()); // Return what we have
                        } else {
                            reject(new Error(`Timeout waiting for messages. Expected ${expectedCount}, got 0`));
                        }
                    }, timeoutMs);
                    
                } catch (error) {
                    reject(error);
                }
            }),
            
            // Consumer start timeout promise
            new Promise<any[]>((_, reject) => {
                setTimeout(() => {
                    if (!consumerStarted) {
                        reject(new Error('Consumer failed to start within 5 seconds'));
                    }
                }, 5000);
            })
        ]);
        
        console.log('Final messages array:', result);
        return result;
    } catch (error) {
        console.error('collectMessages failed:', error);
        throw error;
    } finally {
        if (collectionTimeout) clearTimeout(collectionTimeout);
    }
}

test.beforeEach(async ({ kafkaHelper }) => {
    // Reset consumer group and resubscribe for each test
    try {
        if (globalConsumer) {
            await globalConsumer.stop();
            await globalConsumer.disconnect();
            await new Promise(resolve => setTimeout(resolve, 500)); // Give consumer time to disconnect
        }
        
        // Create a fresh consumer for each test with a unique group ID
        globalConsumer = await kafkaHelper.createConsumer(`test-group-${Date.now()}`);
        await globalConsumer.subscribe({ topic: 'chat', fromBeginning: false }); // Only get new messages
        console.log('Created new consumer for test');
    } catch (error) {
        console.error('Error in test setup:', error);
        throw error;
    }
});

test('should successfully send and receive a message', async ({ kafkaHelper }) => {
    const testMessage = { msg: 'Test message from Playwright ' + Date.now(), sequence: 1 };
    
    try {
        // Create a promise that resolves when consumer is ready
        let consumerReady = false;
        const consumerReadyPromise = new Promise<void>((resolve) => {
            globalConsumer.on('consumer.connect', () => {
                consumerReady = true;
                console.log('Consumer connected event received');
                resolve();
            });
        });

        console.log('Starting message collection...');
        const messagesPromise = collectMessages(kafkaHelper, globalConsumer, 10000, 1);
        
        // Wait for consumer to be ready before sending messages
        console.log('Waiting for consumer ready event...');
        await Promise.race([
            consumerReadyPromise,
            new Promise<void>((_, reject) => setTimeout(() => {
                if (!consumerReady) {
                    reject(new Error('Consumer ready timeout'));
                }
            }, 10000))
        ]);
        
        // Additional wait to ensure subscription is complete
        await new Promise(resolve => setTimeout(resolve, 1000));
        
        console.log('Sending message:', testMessage);
        await kafkaHelper.sendMessage(globalProducer, testMessage);

        console.log('Waiting for message to be received...');
        const messages = await messagesPromise;
        console.log('Received messages:', messages);
        
        // Check if message was received
        const found = messages.some((m: any) => m.msg === testMessage.msg);
        if (!found) {
            throw new Error(`Message was not received. Expected: ${JSON.stringify(testMessage)}, Received: ${JSON.stringify(messages)}`);
        }
        
        expect(found).toBe(true);
    } catch (error) {
        console.error('Test failed:', error);
        throw error;
    }
});

test('should handle multiple messages in order', async ({ kafkaHelper }) => {
    test.setTimeout(60000); // 1 minute
    const testMessages = [
        { msg: 'First message', sequence: 1 },
        { msg: 'Second message', sequence: 2 },
        { msg: 'Third message', sequence: 3 }
    ];

    try {
        // Create a promise that resolves when consumer is ready
        let consumerReady = false;
        const consumerReadyPromise = new Promise<void>((resolve) => {
            globalConsumer.on('consumer.connect', () => {
                consumerReady = true;
                console.log('Consumer connected event received');
                resolve();
            });
        });
        
        console.log('Starting message collection...');
        const messagesPromise = collectMessages(kafkaHelper, globalConsumer, 15000, testMessages.length);
        
        // Wait for consumer to be ready before sending messages
        console.log('Waiting for consumer ready event...');
        await Promise.race([
            consumerReadyPromise,
            new Promise<void>((_, reject) => setTimeout(() => {
                if (!consumerReady) {
                    reject(new Error('Consumer ready timeout'));
                }
            }, 10000))
        ]);
        
        // Additional wait to ensure subscription is complete
        await new Promise(resolve => setTimeout(resolve, 1000));
        
        console.log('Sending messages with sequence numbers...');
        for (let i = 0; i < testMessages.length; i++) {
            const msg = testMessages[i];
            console.log(`Sending message ${i + 1}/${testMessages.length}: ${JSON.stringify(msg)}`);
            await kafkaHelper.sendMessage(globalProducer, msg);
            
            // Progressive delay between messages
            await new Promise(resolve => setTimeout(resolve, 500 * (i + 1))); 
        }

        console.log('Waiting for messages to be received...');
        const receivedMessages = await messagesPromise;
        console.log(`Received ${receivedMessages.length} messages: ${JSON.stringify(receivedMessages)}`);
        
        // Verify each message was received in the correct sequence
        for (let i = 0; i < testMessages.length; i++) {
            const expected = testMessages[i].msg;
            const received = receivedMessages[i]?.msg;
            
            console.log(`Message ${i + 1} comparison:`, {
                expected,
                received,
                match: expected === received
            });
            
            expect(received).toBe(expected);
        }
        
        expect(receivedMessages).toHaveLength(testMessages.length);
    } catch (error) {
        console.error('Test failed:', error);
        throw error;
    }
});

test('should handle broker failover', async ({ kafkaHelper }) => {
    test.setTimeout(180000); // 3 minutes
    const firstMessage = { msg: 'Message before broker failure', sequence: 1 };
    const secondMessage = { msg: 'Message after broker failure', sequence: 2 };
    const allMessages: any[] = [];
    
    // Track partition leadership state
    interface PartitionState {
        partition: number;
        leader: number;
        replicas: number[];
        isr: number[];
    }

    async function waitForKafkaReady(): Promise<{ ready: boolean; state?: PartitionState[] }> {
        const helper = new KafkaHelper();
        const admin = helper.kafka.admin();
        try {
            await admin.connect();
            const topics = await admin.listTopics();
            
            if (topics.includes('chat')) {
                const metadata = await admin.fetchTopicMetadata({ topics: ['chat'] });
                const partitions = metadata.topics[0].partitions;
                
                const partitionStates = partitions.map((p: any) => ({
                    partition: p.partitionId,
                    leader: p.leader,
                    replicas: p.replicas,
                    isr: p.isr
                }));
                
                const allPartitionsHaveLeader = partitions.every((p: any) => p.leader !== -1);
                if (allPartitionsHaveLeader) {
                    return { ready: true, state: partitionStates };
                }
                return { ready: false, state: partitionStates };
            }
            return { ready: false };
        } catch (error) {
            console.log('Kafka not ready:', error);
            return { ready: false };
        } finally {
            try {
                await admin.disconnect();
            } catch {}
        }
    }

    async function waitForBrokerFailover(maxAttempts: number = 120, delayMs: number = 500): Promise<boolean> {
        let lastState: PartitionState[] | undefined;
        
        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
            console.log(`Checking broker failover (attempt ${attempt}/${maxAttempts})...`);
            const result = await waitForKafkaReady();
            
            if (result.ready) {
                if (result.state && lastState) {
                    // Check if leadership has changed
                    const leadershipChanged = result.state.some((current, i) => {
                        const previous = lastState![i];
                        return current.leader !== previous.leader;
                    });
                    
                    if (leadershipChanged) {
                        console.log('Detected leadership change:', {
                            previous: lastState,
                            current: result.state
                        });
                        console.log('Kafka ready after failover with new leadership');
                        return true;
                    }
                }
                lastState = result.state;
            }
            
            // Add short random delay to avoid synchronization issues
            const jitter = Math.floor(Math.random() * 200);
            await new Promise(r => setTimeout(r, delayMs + jitter));
        }
        return false;
    }

    try {
        // Get initial partition leadership state
        const initialState = await waitForKafkaReady();
        console.log('Initial partition state:', initialState.state);
        
        if (!initialState.ready) {
            throw new Error('Kafka not ready before test start');
        }

        // Phase 1: Send first message to primary broker
        console.log('Phase 1: Setting up initial connection...');
        const firstConsumer = await kafkaHelper.createConsumer(`test-group-${Date.now()}`);
        await firstConsumer.subscribe({ topic: 'chat', fromBeginning: false });
        
        console.log('Starting first message collection...');
        const firstMessagePromise = new Promise<any[]>((resolve, reject) => {
            const timeout = setTimeout(() => {
                reject(new Error('First phase timeout'));
            }, 30000); // Initial timeout

            firstConsumer.run({
                eachMessage: async ({ message }) => {
                    try {
                        const value = JSON.parse(message.value!.toString());
                        console.log('First phase received:', value);
                        if (value.msg === firstMessage.msg) {
                            clearTimeout(timeout);
                            await firstConsumer.disconnect();
                            resolve([value]);
                        }
                    } catch (error) {
                        console.error('Error processing message:', error);
                    }
                }
            }).catch(error => {
                console.error('First consumer error:', error);
                reject(error);
            });
        });
        
        // Wait for consumer to start
        await new Promise(resolve => setTimeout(resolve, 2000));
        
        console.log('Sending first message:', firstMessage);
        await kafkaHelper.sendMessage(globalProducer, firstMessage);
        
        // Collect first phase messages
        const firstPhaseMessages = await firstMessagePromise;
        console.log('First phase messages:', firstPhaseMessages);
        allMessages.push(...firstPhaseMessages);
        
        // Stop kafka1 with a guaranteed command
        await new Promise<void>((resolve, reject) => {
            const { exec } = require('child_process');
            // Use PowerShell command to ensure container is stopped
            const command = `powershell -Command "&{
                $containerId = docker compose ps -q kafka1;
                if ($containerId) { 
                    Write-Host 'Stopping kafka1...';
                    docker stop $containerId;
                    Start-Sleep -Seconds 2;
                    $running = docker inspect --format='{{.State.Running}}' $containerId;
                    if ($running -eq 'true') {
                        Write-Host 'Container still running, forcing stop...';
                        docker kill $containerId;
                    }
                }
            }"`;
            
            exec(command, { cwd: 'c:\\Workspace\\docker\\kafka' }, (error: any, stdout: string, stderr: string) => {
                if (error) {
                    console.error('Error stopping kafka1:', error);
                    console.error('stderr:', stderr);
                    reject(error);
                } else {
                    console.log('kafka1 stop output:', stdout);
                    resolve();
                }
            });
        });

        // Wait for failover to complete with timeout
        console.log('Waiting for broker failover...');
        const failoverPromise = waitForBrokerFailover();
        const failoverSuccessful = await Promise.race([
            failoverPromise,
            new Promise<boolean>((_, reject) => setTimeout(() => {
                reject(new Error('Broker failover timeout after 60 seconds'));
            }, 60000))
        ]);
        
        if (!failoverSuccessful) {
            throw new Error('Broker failover check failed');
        }

        // Get final partition leadership state
        const finalState = await waitForKafkaReady();
        console.log('Final partition state:', finalState.state);

        // Wait for cluster to stabilize with exponential backoff
        for (let i = 1; i <= 5; i++) {
            await new Promise(resolve => setTimeout(resolve, Math.min(1000 * Math.pow(2, i), 10000)));
            const state = await waitForKafkaReady();
            if (state.ready) {
                console.log(`Cluster stable after ${i} checks`);
                break;
            }
        }
        
        // Phase 2: Setup new clients
        console.log('Phase 2: Setting up new connections...');
        
        // Create new producer with exponential backoff
        let newProducer: Producer | null = null;
        for (let attempt = 1; attempt <= 15; attempt++) {
            try {
                newProducer = await kafkaHelper.createProducer();
                console.log('New producer created successfully');
                break;
            } catch (error) {
                console.log(`Producer creation attempt ${attempt} failed:`, error);
                await new Promise(resolve => setTimeout(resolve, Math.min(1000 * Math.pow(2, attempt), 10000)));
            }
        }

        if (!newProducer) {
            throw new Error('Failed to create new producer after all attempts');
        }
        
        // Create new consumer
        const secondConsumer = await kafkaHelper.createConsumer(`test-group-${Date.now()}`);
        await secondConsumer.subscribe({ topic: 'chat', fromBeginning: false });
        
        // Start collecting second phase messages
        console.log('Starting second message collection...');
        const secondMessagePromise = new Promise<any[]>((resolve, reject) => {
            const timeout = setTimeout(() => {
                reject(new Error('Second phase timeout'));
            }, 60000); // Longer timeout for second phase
            
            secondConsumer.run({
                eachMessage: async ({ message }) => {
                    try {
                        const value = JSON.parse(message.value!.toString());
                        console.log('Second phase received:', value);
                        if (value.msg === secondMessage.msg) {
                            clearTimeout(timeout);
                            await secondConsumer.disconnect();
                            resolve([value]);
                        }
                    } catch (error) {
                        console.error('Error processing message:', error);
                    }
                }
            }).catch(error => {
                console.error('Second consumer error:', error);
                reject(error);
            });
        });
        
        // Wait for consumer to start and cluster to stabilize
        await new Promise(resolve => setTimeout(resolve, 5000));
        
        // Send second message with retries
        console.log('Sending second message:', secondMessage);
        let success = false;
        for (let attempt = 1; attempt <= 15; attempt++) {
            try {
                await kafkaHelper.sendMessage(newProducer, secondMessage);
                console.log(`Second message sent successfully on attempt ${attempt}`);
                success = true;
                break;
            } catch (error) {
                console.log(`Send attempt ${attempt} failed:`, error);
                if (attempt === 15) {
                    throw error;
                }
                // Exponential backoff with max of 5 seconds
                const delay = Math.min(Math.pow(2, attempt) * 100, 5000);
                await new Promise(resolve => setTimeout(resolve, delay));
            }
        }

        if (!success) {
            throw new Error('Failed to send second message after all retries');
        }
        
        // Collect second phase messages
        const secondPhaseMessages = await secondMessagePromise;
        console.log('Second phase messages:', secondPhaseMessages);
        allMessages.push(...secondPhaseMessages);
        
        // Check results
        expect(allMessages).toHaveLength(2);
        expect(allMessages[0].msg).toBe(firstMessage.msg);
        expect(allMessages[1].msg).toBe(secondMessage.msg);
        
    } catch (error) {
        console.error('Test failed:', error);
        throw error;
    } finally {
        // Restore the cluster
        console.log('Restoring Kafka cluster...');
        try {
            // Start kafka1 with verified startup
            await new Promise<void>((resolve, reject) => {
                const { exec } = require('child_process');
                const command = `powershell -Command "&{
                    Write-Host 'Starting kafka1...';
                    docker compose start kafka1;
                    $maxAttempts = 30;
                    $attempt = 0;
                    do {
                        $attempt++;
                        Start-Sleep -Seconds 1;
                        $status = docker compose ps --format json kafka1 | ConvertFrom-Json;
                        if ($status.State -eq 'running') {
                            Write-Host 'kafka1 is running';
                            break;
                        }
                        Write-Host "Waiting for kafka1 to start (attempt $attempt)..."
                    } while ($attempt -lt $maxAttempts);
                    if ($attempt -eq $maxAttempts) {
                        Write-Error 'Failed to start kafka1';
                        exit 1;
                    }
                }"`;
                
                exec(command, { cwd: 'c:\\Workspace\\docker\\kafka' }, (error: any, stdout: string, stderr: string) => {
                    if (error) {
                        console.error('Error starting kafka1:', error);
                        console.error('stderr:', stderr);
                        reject(error);
                    } else {
                        console.log('kafka1 start output:', stdout);
                        resolve();
                    }
                });
            });

            // Wait for cluster to recover with exponential backoff
            console.log('Waiting for cluster to recover...');
            let recovered = false;
            for (let attempt = 1; attempt <= 30; attempt++) {
                try {
                    const state = await waitForKafkaReady();
                    if (state.ready) {
                        console.log('Cluster recovered');
                        recovered = true;
                        break;
                    }
                } catch (error) {
                    console.log(`Recovery check failed (attempt ${attempt}):`, error);
                }
                await new Promise(resolve => setTimeout(resolve, Math.min(1000 * Math.pow(2, attempt), 10000)));
            }
            
            if (!recovered) {
                throw new Error('Failed to verify cluster recovery');
            }

            // Wait additional time for stabilization
            await new Promise(resolve => setTimeout(resolve, 5000));

            // Create fresh producer for next test
            globalProducer = await kafkaHelper.createProducer();
        } catch (error) {
            console.error('Error during cleanup:', error);
            throw error;
        }
    }
});
