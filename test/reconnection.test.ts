import { Channel, ChannelModel, connect, ConsumeMessage, Options } from 'amqplib';
import { EventEmitter, once } from 'events';
import { setTimeout as wait } from 'node:timers/promises';
import pino from 'pino';
import { ConnectionManager } from '../src/connection-manager';
import { AmqpRpcTimeoutError } from '../src/errors';
import { MessageBroker } from '../src/message-broker';
import { QueueConsumer } from '../src/messaging/consumer/queue.consumer';
import { NonRetryableError } from '../src/messaging/errors/non-retryable.error';
import { RetryableError } from '../src/messaging/errors/retryable.error';
import type { BrokerConfig } from '../src/types/broker';
import type { AmqpConnectionConfig, AmqpSocketOptions } from '../src/types/connection';
import { reconnectDelayWithJitter } from '../src/utils/delay';

jest.mock('amqplib', () => ({ connect: jest.fn() }));
jest.mock('../src/utils/delay', () => ({
    ...jest.requireActual('../src/utils/delay'),
    reconnectDelayWithJitter: jest.fn(() => 1),
}));

const exclusiveQueue: Options.AssertQueue = { exclusive: true, durable: false };
const fixedQueue = 'events.exclusive';
const logger = Object.assign(pino({ level: 'silent' }), { debug: jest.fn(), info: jest.fn(), warn: jest.fn(), error: jest.fn() });

class FakeChannel extends EventEmitter {
    private readonly activeConsumers = new Map<string, string>();
    private queueCount = 0;
    private closed = false;

    constructor(
        private readonly name: string,
        private readonly declarationError?: { queue: string; code: number },
        private readonly queues = new Map<string, Options.AssertQueue>(),
    ) {
        super();
    }

    assertExchange = jest.fn(async () => {});
    assertQueue = jest.fn(async (name: string, options: Options.AssertQueue) => {
        if (name === this.declarationError?.queue) {
            this.fail(this.declarationError.code);
        }
        const queue = name || `amq.gen-${this.name}-${this.queueCount + 1}`;
        if (!this.queues.has(queue)) {
            this.queueCount++;
        }
        this.queues.set(queue, options);
        return { queue, messageCount: 0, consumerCount: 0 };
    });

    checkQueue = jest.fn(async (queue: string) => {
        this.requireQueue(queue);
        return { queue, messageCount: 0, consumerCount: 0 };
    });

    bindQueue = jest.fn<Promise<void>, Parameters<Channel['bindQueue']>>(async (queue) => {
        this.requireQueue(queue);
    });

    unbindQueue = jest.fn<Promise<void>, Parameters<Channel['unbindQueue']>>(async (queue) => {
        this.requireQueue(queue);
    });

    consume = jest.fn(async (queue: string, _handler: (message: ConsumeMessage | null) => void | Promise<void>, options: Options.Consume) => {
        this.requireQueue(queue);
        const consumerTag = options.consumerTag ?? 'rpc';
        this.activeConsumers.set(consumerTag, queue);
        return { consumerTag };
    });

    cancel = jest.fn(async (tag: string) => {
        const queue = this.activeConsumers.get(tag);
        this.activeConsumers.delete(tag);
        if (queue && this.queues.get(queue)?.autoDelete && ![...this.activeConsumers.values()].includes(queue)) {
            this.queues.delete(queue);
        }
    });
    ack = jest.fn();
    nack = jest.fn();
    reject = jest.fn();

    sendToQueue = jest.fn<boolean, Parameters<Channel['sendToQueue']>>((queue) => {
        this.requireQueue(queue);
        return true;
    });
    publish = jest.fn<boolean, Parameters<Channel['publish']>>(() => true);

    close = jest.fn(async () => {
        if (!this.closed) {
            this.closed = true;
            this.emit('close');
        }
    });

    private requireQueue(queue: string): void {
        if (!this.queues.has(queue)) {
            this.fail(404);
        }
    }

    private fail(code: number): never {
        const error = Object.assign(new Error(`Channel error ${code}`), { code });
        this.emit('error', error);
        void this.close();
        throw error;
    }
}

class FakeConnection extends EventEmitter {
    private readonly openedChannels: FakeChannel[] = [];

    constructor(private readonly channels: FakeChannel[]) {
        super();
    }

    createChannel = jest.fn(async () => {
        const channel = this.channels.shift();
        if (!channel) {
            throw new Error('Unexpected channel creation');
        }
        this.openedChannels.push(channel);
        return channel;
    });

    createConfirmChannel = this.createChannel;

    close = jest.fn(async () => { this.drop(); });

    drop(error?: Error): void {
        for (const channel of this.openedChannels) {
            void channel.close();
        }
        this.emit('close', error);
    }
}

let nextManagerId = 0;

async function setup(
    connections: FakeConnection[],
    options: Pick<BrokerConfig, 'rpc' | 'confirm' | 'consumers'> = {},
    connectionConfig: AmqpConnectionConfig = { url: 'amqp://unused' },
) {
    const connectMock = jest.mocked(connect);
    connectMock.mockReset();
    for (const connection of connections) {
        connectMock.mockResolvedValueOnce(connection as unknown as ChannelModel);
    }

    const name = `reconnect-${++nextManagerId}`;
    const connectionManager = await ConnectionManager.create(name, {
        connection: connectionConfig,
        enableGracefulShutdown: false,
        logger,
    });
    const broker = await MessageBroker.create(name, {
        connectionManager,
        logger,
        rpc: { enabled: false },
        ...options,
    });
    return { broker, connectionManager };
}

function waitForRetry(delay: number): Promise<void> {
    return new Promise((resolve) => {
        jest.mocked(reconnectDelayWithJitter).mockImplementationOnce(() => {
            resolve();
            return delay;
        });
    });
}

function holdHandler() {
    let release!: () => void;
    const waiting = new Promise<void>((resolve) => { release = resolve; });
    return { waiting, release };
}

function delivery(body: string, replyTo?: string): ConsumeMessage {
    return {
        fields: { deliveryTag: 1, consumerTag: 'consumer', redelivered: false, exchange: '', routingKey: fixedQueue },
        properties: { replyTo, correlationId: body } as ConsumeMessage['properties'],
        content: Buffer.from(body),
    };
}

function forcedClose(replyText: string) {
    const reason = `Connection closed: 320 (CONNECTION-FORCED) with message "CONNECTION_FORCED - ${replyText}"`;
    return Object.assign(new Error(reason), { code: 320 });
}

beforeEach(() => jest.clearAllMocks());

test.each([true, { waitForConnect: false }])('keeps recovery under ConnectionManager control when given %j', async (recovery) => {
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const replacement = new FakeConnection([new FakeChannel('replacement')]);
    const socketOptions = { recovery, rejectUnauthorized: true, ca: Buffer.from('CA') };
    const { connectionManager, broker } = await setup([initial, replacement], {}, {
        url: 'amqps://unused/vhost?heartbeat=0',
        // @ts-expect-error JavaScript callers can still pass native recovery settings.
        socketOptions,
    });

    const restarted = once(broker, 'started');
    initial.drop();
    await restarted;
    expect(connect).toHaveBeenCalledTimes(2);
    for (const [target, options] of jest.mocked(connect).mock.calls) {
        expect(target).toBe('amqps://unused/vhost?heartbeat=0');
        expect(options).toMatchObject({ recovery: false, rejectUnauthorized: true, ca: socketOptions.ca });
    }
    expect(socketOptions.recovery).toBe(recovery);

    replacement.drop(forcedClose('Closed via management plugin'));
    expect(connectionManager.currentState).toBe('disconnected');
    expect(broker.started).toBe(false);
    expect(connect).toHaveBeenCalledTimes(2);
});

test.each([undefined, 0, 15])('preserves heartbeat %s and TCP options', async (heartbeat) => {
    const options = Object.freeze(heartbeat === undefined ? { hostname: 'unused' } : { hostname: 'unused', heartbeat });
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const { connectionManager } = await setup([initial], {}, {
        options,
        socketOptions: { family: 4, localAddress: '127.0.0.1' },
    });

    const [target, socketOptions] = jest.mocked(connect).mock.calls[0];
    expect(target).toStrictEqual(options);
    expect(socketOptions).toMatchObject({ family: 4, localAddress: '127.0.0.1', recovery: false });
    await connectionManager.disconnect();
});

test('a cancelled first connection rejects without retrying or reserving its name', async () => {
    const name = `reconnect-${++nextManagerId}`;
    const reason = new Error('cancel startup');
    const config = { connection: { url: 'amqp://unused' }, enableGracefulShutdown: false, logger };
    const connectMock = jest.mocked(connect).mockReset();
    await expect(ConnectionManager.create(name, {
        ...config,
        connection: { ...config.connection, socketOptions: { signal: AbortSignal.abort(reason) } },
    })).rejects.toBe(reason);
    expect(connectMock).not.toHaveBeenCalled();

    connectMock.mockResolvedValueOnce(new FakeConnection([]) as unknown as ChannelModel);
    const manager = await ConnectionManager.create(name, config);
    await manager.disconnect();
});

test('caller cancellation interrupts reconnect backoff and prevents another handshake', async () => {
    const controller = new AbortController();
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const { connectionManager } = await setup([initial], {}, {
        url: 'amqp://unused',
        socketOptions: { signal: controller.signal },
    });
    jest.mocked(connect).mockRejectedValueOnce(new Error('Connection refused'));
    const scheduled = waitForRetry(30_000);
    initial.drop();
    const reconnect = connectionManager.connect();
    await scheduled;
    const [, socketOptions] = jest.mocked(connect).mock.calls[1];
    const { signal }: AmqpSocketOptions = socketOptions;
    expect(signal.aborted).toBe(false);
    controller.abort();
    await reconnect;
    expect(signal.aborted).toBe(true);
    expect(connectionManager.currentState).toBe('disconnected');
    expect(connect).toHaveBeenCalledTimes(2);
});

test.each([
    'Closed via management plugin',
    'Test UI - fermeture volontaire du service AMQP',
    'user \'worker\' is deleted',
    'vhost \'/orders\' is deleted',
    'permissions of user \'worker\' in vhost \'/orders\' were changed manually',
])(
    'stays disconnected after an administrative close with reason "%s"',
    async (replyText) => {
        const initial = new FakeConnection([new FakeChannel('first')]);
        const replacement = new FakeConnection([new FakeChannel('second')]);
        const { broker, connectionManager } = await setup([initial, replacement]);
        const error = forcedClose(replyText);
        const disconnected = once(broker, 'disconnected');

        initial.drop(error);
        await disconnected;

        expect(connect).toHaveBeenCalledTimes(1);
        expect(connectionManager.currentState).toBe('disconnected');
        expect(broker.started).toBe(false);
        expect(logger.warn).toHaveBeenCalledWith(
            { connection: connectionManager.name, reason: error.message, code: 320, reconnect: false },
            '[AMQP] Connection closed',
        );
    },
);

test.each([
    'broker forced connection closure with reason \'shutdown\'',
    'Node was put into maintenance mode',
    'permissions of user \'worker\' in vhost \'/\' were changed',
    'permissions of user \'worker\' in vhost \'/orders\' were cleared',
])(
    'logs the broker close reason "%s" and reconnects',
    async (replyText) => {
        const initial = new FakeConnection([new FakeChannel('first')]);
        const replacement = new FakeConnection([new FakeChannel('second')]);
        const { broker, connectionManager } = await setup([initial, replacement]);
        const error = forcedClose(replyText);
        const recovered = once(broker, 'started');
        logger.warn.mockClear();

        initial.drop(error);
        await recovered;

        expect(logger.warn).toHaveBeenNthCalledWith(
            1,
            { connection: connectionManager.name, reason: error.message, code: 320, reconnect: true },
            '[AMQP] Connection closed',
        );
        expect(logger.warn.mock.invocationCallOrder[0]).toBeLessThan(jest.mocked(connect).mock.invocationCallOrder[1]);
        expect(connectionManager.currentConnection).toBe(replacement);
    },
);

test('backs off while vhost access is revoked and restores consumers when access returns', async () => {
    const initial = new FakeConnection([new FakeChannel('first')]);
    const second = new FakeChannel('second');
    const replacement = new FakeConnection([second]);
    const { broker, connectionManager } = await setup([initial]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
    await broker.consumeQueue(fixedQueue, jest.fn());
    jest.mocked(connect)
        .mockRejectedValueOnce(new Error('Access to vhost refused'))
        .mockResolvedValueOnce(replacement as unknown as ChannelModel);
    const recovered = once(broker, 'started');

    initial.drop(forcedClose('permissions of user \'worker\' in vhost \'/\' were cleared'));
    await recovered;

    expect(connect).toHaveBeenCalledTimes(3);
    expect(reconnectDelayWithJitter).toHaveBeenCalledTimes(1);
    expect(connectionManager.currentConnection).toBe(replacement);
    expect(second.consume.mock.calls.map(([queue]) => queue)).toEqual([fixedQueue]);
});

test('restores distinct generated queues and keeps bindings and consumer handles usable across reconnects', async () => {
    const first = new FakeChannel('first');
    const second = new FakeChannel('second');
    const third = new FakeChannel('third');
    const initial = new FakeConnection([first]);
    const replacement = new FakeConnection([second]);
    const { broker } = await setup([initial, replacement, new FakeConnection([third])]);

    const bound = await broker.assertQueue({ name: '', options: exclusiveQueue });
    const unbound = await broker.assertQueue({ name: '', options: exclusiveQueue });
    await broker.assertExchange({ name: 'events' });
    const binding = { queue: bound.queue, exchange: 'events', routingKey: 'created', args: { key: 'value' } };
    await broker.bindQueue(binding);
    await broker.consumeQueue(bound.queue, jest.fn());
    const paused = await broker.consumeQueue(unbound.queue, jest.fn());
    await paused.pause();

    const firstRecovery = once(broker, 'started');
    initial.drop();
    await firstRecovery;

    expect(second.bindQueue).toHaveBeenCalledWith('amq.gen-second-1', 'events', 'created', binding.args);
    expect(second.consume.mock.calls.map(([queue]) => queue)).toEqual(['amq.gen-second-1']);
    await paused.resume();
    expect(second.consume.mock.calls.map(([queue]) => queue)).toEqual(['amq.gen-second-1', 'amq.gen-second-2']);
    await broker.sendToQueue(unbound.queue, {});
    expect(second.sendToQueue).toHaveBeenCalledWith('amq.gen-second-2', expect.any(Buffer), expect.any(Object));
    await broker.unbindQueue(binding);
    expect(second.unbindQueue).toHaveBeenCalledWith('amq.gen-second-1', 'events', 'created', binding.args);

    const secondRecovery = once(broker, 'started');
    replacement.drop();
    await secondRecovery;

    expect(third.bindQueue).not.toHaveBeenCalled();
    expect(third.consume.mock.calls.map(([queue]) => queue)).toEqual(['amq.gen-third-1', 'amq.gen-third-2']);
});

test.each([['named', fixedQueue], ['server-named', '']])(
    'resume recreates a deleted %s auto-delete queue with its bindings',
    async (_label, name) => {
        const queues = new Map<string, Options.AssertQueue>();
        const channel = new FakeChannel('consumer', undefined, queues);
        const probe = new FakeChannel('probe', undefined, queues);
        const { broker } = await setup([new FakeConnection([channel, probe])]);
        const options = { ...exclusiveQueue, autoDelete: true };
        const exchange = { name: 'events', type: 'direct' as const, options: { durable: false, autoDelete: true } };
        await broker.assertExchange(exchange);
        const { queue } = await broker.assertQueue({ name, options });
        const binding = { queue, exchange: exchange.name, routingKey: 'created', args: { source: 'test' } };
        await broker.bindQueue(binding);
        const handle = await broker.consumeQueue(queue, (_message, context) => context.ack());
        await handle.pause();
        expect(queues.has(queue)).toBe(false);

        await handle.resume();

        const actualName = name || 'amq.gen-consumer-2';
        expect(probe.checkQueue).toHaveBeenCalledWith(queue);
        expect(channel.close).not.toHaveBeenCalled();
        expect(channel.assertExchange).toHaveBeenCalledTimes(2);
        expect(channel.assertQueue.mock.calls).toEqual([[name, options], [name, options]]);
        expect(channel.bindQueue).toHaveBeenLastCalledWith(actualName, exchange.name, binding.routingKey, binding.args);
        expect(channel.consume.mock.calls.map(([queue]) => queue)).toEqual([queue, actualName]);
        await broker.sendToQueue(queue, 'after resume');
        expect(channel.sendToQueue).toHaveBeenCalledWith(actualName, Buffer.from('after resume'), expect.any(Object));
        const message = delivery('after resume');
        await channel.consume.mock.calls[1][1](message);
        expect(channel.ack).toHaveBeenCalledWith(message, undefined);
    },
);

test('resume reuses an existing auto-delete queue and concurrent resumes share a recreated queue', async () => {
    const queues = new Map<string, Options.AssertQueue>();
    const channel = new FakeChannel('consumer', undefined, queues);
    const probes = ['existing', 'missing', 'recreated'].map((name) => new FakeChannel(name, undefined, queues));
    const { broker } = await setup([new FakeConnection([channel, ...probes])]);
    const { queue } = await broker.assertQueue({ name: '', options: { ...exclusiveQueue, autoDelete: true } });
    const first = await broker.consumeQueue(queue, jest.fn());
    const second = await broker.consumeQueue(queue, jest.fn());

    await first.pause();
    expect(queues.has(queue)).toBe(true);
    await first.resume();
    expect(channel.assertQueue).toHaveBeenCalledTimes(1);
    expect(channel.consume.mock.calls.map(([queue]) => queue)).toEqual([queue, queue, queue]);

    await Promise.all([first.pause(), second.pause()]);
    expect(queues.has(queue)).toBe(false);
    await Promise.all([first.resume(), second.resume(), first.resume()]);

    const recreatedQueue = 'amq.gen-consumer-2';
    expect(channel.assertQueue).toHaveBeenCalledTimes(2);
    expect(channel.consume.mock.calls.map(([queue]) => queue)).toEqual([queue, queue, queue, recreatedQueue, recreatedQueue]);
    expect([...queues.keys()]).toEqual([recreatedQueue]);
});

test('retries a locked named exclusive queue on fresh channels of the same connection', async () => {
    const lockedQueue = { queue: fixedQueue, code: 405 };
    const lockedChannels = [new FakeChannel('locked-1', lockedQueue), new FakeChannel('locked-2', lockedQueue)];
    const available = new FakeChannel('available');
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const replacement = new FakeConnection([...lockedChannels, available]);
    const { broker, connectionManager } = await setup([initial, replacement], { confirm: true });
    const brokerError = jest.fn();
    broker.on('broker_error', brokerError);

    await broker.setupExchangeConsumer({ exchange: 'events', queue: '', queueOptions: exclusiveQueue }, jest.fn());
    await broker.setupExchangeConsumer({ exchange: 'events', queue: fixedQueue, queueOptions: exclusiveQueue }, jest.fn());

    const recovered = once(broker, 'started');
    initial.drop();
    await recovered;

    expect(connect).toHaveBeenCalledTimes(2);
    expect(replacement.createConfirmChannel).toHaveBeenCalledTimes(3);
    for (const channel of lockedChannels) {
        expect(channel.close).toHaveBeenCalledTimes(1);
        expect(channel.assertQueue.mock.calls).toEqual([[fixedQueue, exclusiveQueue]]);
        expect(channel.consume).not.toHaveBeenCalled();
    }
    expect(available.bindQueue.mock.calls.map(([queue]) => queue)).toEqual(['amq.gen-available-2', fixedQueue]);
    expect(available.consume.mock.calls.map(([queue]) => queue)).toEqual(['amq.gen-available-2', fixedQueue]);
    expect(connectionManager.connected).toBe(true);
    expect(broker.started).toBe(true);
    expect(brokerError).not.toHaveBeenCalled();
});

test('cancels a delayed retry when the connection drops again', async () => {
    const locked = new FakeChannel('locked', { queue: fixedQueue, code: 405 });
    const available = new FakeChannel('available');
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const replacement = new FakeConnection([locked]);
    const { broker } = await setup([initial, replacement, new FakeConnection([available])]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });

    const scheduled = waitForRetry(60_000);
    initial.drop();
    await scheduled;
    const cancelledStartup = broker.start();
    const recovered = once(broker, 'started');
    replacement.drop();
    await Promise.all([cancelledStartup, recovered]);

    expect(replacement.createChannel).toHaveBeenCalledTimes(1);
    expect(available.assertQueue).toHaveBeenCalledWith(fixedQueue, exclusiveQueue);
    expect(broker.started).toBe(true);
});

test('cancels a delayed retry when the broker stops', async () => {
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const replacement = new FakeConnection([new FakeChannel('locked', { queue: fixedQueue, code: 405 })]);
    const { broker, connectionManager } = await setup([initial, replacement]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });

    const scheduled = waitForRetry(60_000);
    initial.drop();
    await scheduled;
    const cancelledStartup = broker.start();
    await broker.stop();
    await cancelledStartup;

    expect(replacement.createChannel).toHaveBeenCalledTimes(1);
    expect(connectionManager.connected).toBe(true);
    expect(broker.started).toBe(false);
});

test('an explicit start waits for the old broker channel to finish closing', async () => {
    const first = new FakeChannel('first');
    const second = new FakeChannel('second');
    const connection = new FakeConnection([first, second]);
    const { broker } = await setup([connection]);
    const close = holdHandler();
    const closeChannel = first.close.getMockImplementation()!;
    first.close.mockImplementationOnce(async () => {
        await close.waiting;
        await closeChannel();
    });

    const stopping = broker.stop();
    const restarting = broker.start();
    const channelCreationsWhileStopping = connection.createChannel.mock.calls.length;
    close.release();
    await Promise.all([stopping, restarting]);

    expect(channelCreationsWhileStopping).toBe(1);
    expect(broker.currentChannel).toBe(second);
});

test('a throwing started listener leaves the initialized broker channel usable', async () => {
    const second = new FakeChannel('second');
    const { broker } = await setup([new FakeConnection([new FakeChannel('first'), second])]);
    await broker.stop();
    const listenerError = new Error('Started listener failed');
    broker.once('started', () => { throw listenerError; });

    await expect(broker.start()).rejects.toBe(listenerError);

    expect(second.close).not.toHaveBeenCalled();
    expect(broker.currentChannel).toBe(second);
});

test.each(['connected', 'disconnected'])('a throwing %s listener is reported without interrupting automatic recovery', async (event) => {
    const initial = new FakeConnection([new FakeChannel('first')]);
    const second = new FakeChannel('second');
    const replacement = new FakeConnection([second]);
    const { broker, connectionManager } = await setup([initial, replacement]);
    const listenerError = new Error(`${event} listener failed`);
    connectionManager.once(event, () => { throw listenerError; });
    const reported = once(connectionManager, 'connection_error');
    const recovered = once(broker, 'started');

    initial.drop();
    const [[error]] = await Promise.all([reported, recovered]);

    expect(error).toBe(listenerError);
    expect(connectionManager.currentConnection).toBe(replacement);
    expect(broker.currentChannel).toBe(second);
    expect(connect).toHaveBeenCalledTimes(2);
});

test('disconnect cancels an AMQP handshake and closes a connection that arrives late', async () => {
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const late = new FakeConnection([new FakeChannel('late')]);
    const { broker, connectionManager } = await setup([initial]);
    const handshake = holdHandler();
    let signal: AbortSignal | undefined;
    jest.mocked(connect).mockImplementationOnce(async (_target, socketOptions?: AmqpSocketOptions) => {
        signal = socketOptions?.signal;
        await handshake.waiting;
        return late as unknown as ChannelModel;
    });
    const connected = jest.fn();
    const started = jest.fn();
    connectionManager.on('connected', connected);
    broker.on('started', started);

    initial.drop();
    const reconnect = connectionManager.connect();
    await connectionManager.disconnect();
    expect(connectionManager.currentState).toBe('disconnected');
    handshake.release();
    await reconnect;

    expect(signal?.aborted).toBe(true);
    expect(late.close).toHaveBeenCalledTimes(1);
    expect(late.createChannel).not.toHaveBeenCalled();
    expect(connected).not.toHaveBeenCalled();
    expect(started).not.toHaveBeenCalled();
    expect(connectionManager.connection).toBeNull();
    expect(connectionManager.currentState).toBe('disconnected');
    expect(broker.started).toBe(false);
});

test('disconnect cancels the wait before another connection attempt', async () => {
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const { broker, connectionManager } = await setup([initial]);
    const failure = new Error('Connection refused');
    jest.mocked(connect).mockRejectedValueOnce(failure);
    const scheduled = waitForRetry(1_000);

    initial.drop();
    const reconnect = connectionManager.connect();
    await scheduled;
    await connectionManager.disconnect();

    await expect(Promise.race([
        reconnect.then(() => 'cancelled'),
        wait(250, 'timed out', { ref: false }),
    ])).resolves.toBe('cancelled');
    expect(connect).toHaveBeenCalledTimes(2);
    expect(connectionManager.currentState).toBe('disconnected');
    expect(broker.started).toBe(false);
});

test('reports other queue declaration errors without retrying', async () => {
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const replacement = new FakeConnection([new FakeChannel('mismatch', { queue: fixedQueue, code: 406 })]);
    const { broker } = await setup([initial, replacement]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });

    const failed = once(broker, 'broker_error');
    initial.drop();
    const [error] = await failed;

    expect(error).toMatchObject({ code: 406 });
    expect(reconnectDelayWithJitter).not.toHaveBeenCalled();
    expect(replacement.createChannel).toHaveBeenCalledTimes(1);
    expect(broker.started).toBe(false);
});

test('recreates and consumes the generated RPC reply queue on the replacement channel', async () => {
    const initial = new FakeConnection([new FakeChannel('initial')]);
    const available = new FakeChannel('available');
    const { broker } = await setup([initial, new FakeConnection([available])], { rpc: { enabled: true } });

    const recovered = once(broker, 'started');
    initial.drop();
    await recovered;

    expect(available.assertQueue).toHaveBeenCalledWith('', { exclusive: true, autoDelete: true, durable: false });
    expect(available.consume).toHaveBeenCalledWith('amq.gen-available-1', expect.any(Function), { noAck: true });
});

test('declares a named RPC reply queue as durable and reuses it on reconnect', async () => {
    const first = new FakeChannel('first');
    const second = new FakeChannel('second');
    const initial = new FakeConnection([first]);
    const replyQueue = 'rpc.client.responses';
    const { broker } = await setup([initial, new FakeConnection([second])], { rpc: { replyQueue } });

    const recovered = once(broker, 'started');
    initial.drop();
    await recovered;

    for (const channel of [first, second]) {
        expect(channel.assertQueue).toHaveBeenCalledWith(replyQueue, { durable: true, exclusive: false, autoDelete: false });
        expect(channel.consume).toHaveBeenCalledWith(replyQueue, expect.any(Function), { noAck: true });
    }
});

test.each(['channel', 'connection'] as const)(
    'rejects pending RPCs with an unknown outcome when the %s closes and accepts new requests after reconnect',
    async (firstClose) => {
        jest.useFakeTimers();
        try {
            const first = new FakeChannel('first');
            const second = new FakeChannel('second');
            const initial = new FakeConnection([first]);
            const { broker } = await setup([initial, new FakeConnection([second])], { rpc: { enabled: true } });
            await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });

            const queueRequest = broker.requestQueue({ queue: fixedQueue, payload: 'old queue request', timeoutMs: 60_000 });
            const exchangeRequest = broker.requestExchange({ exchange: 'events', routingKey: 'rpc', payload: 'old exchange request', timeoutMs: 60_000 });
            const outcomes = Promise.allSettled([queueRequest, exchangeRequest]);
            await Promise.resolve();
            const queueId = first.sendToQueue.mock.calls[0][2].correlationId;
            const exchangeId = first.publish.mock.calls[0][3].correlationId;
            expect(jest.getTimerCount()).toBe(2);

            const recovered = once(broker, 'started');
            if (firstClose === 'channel') {
                await first.close();
            } else {
                initial.emit('close');
            }

            expect(jest.getTimerCount()).toBe(0);
            expect(await outcomes).toEqual([queueId, exchangeId].map((correlationId) => ({
                status: 'rejected',
                reason: expect.objectContaining({ name: 'AmqpRpcUnknownError', reason: 'channel_closed', correlationId }),
            })));

            if (firstClose === 'channel') {
                initial.drop();
            }
            await recovered;
            expect(second.sendToQueue).not.toHaveBeenCalled();
            expect(second.publish).not.toHaveBeenCalled();

            const newRequest = broker.requestQueue({ queue: fixedQueue, payload: 'new request', timeoutMs: 60_000 });
            await Promise.resolve();
            const [, , options] = second.sendToQueue.mock.calls[0];
            expect(options.replyTo).toBe(second.consume.mock.calls[0][0]);
            expect(options.replyTo).not.toBe(first.consume.mock.calls[0][0]);
            // A late close or reply from the old channel cannot settle the new request.
            await first.close();
            await first.consume.mock.calls[0][1](delivery(options.correlationId));
            expect(jest.getTimerCount()).toBe(1);
            const reply = delivery('new response');
            reply.properties.correlationId = options.correlationId;
            await second.consume.mock.calls[0][1](reply);
            await expect(newRequest).resolves.toBe('new response');
            expect(jest.getTimerCount()).toBe(0);
        } finally {
            jest.useRealTimers();
        }
    },
);

test('a connected RPC request still times out when the server does not reply', async () => {
    jest.useFakeTimers();
    try {
        const channel = new FakeChannel('connected');
        const { broker } = await setup([new FakeConnection([channel])], { rpc: { enabled: true } });
        const result = broker.requestExchange({ exchange: 'events', routingKey: 'rpc', payload: {}, timeoutMs: 50 });
        const timedOut = expect(result).rejects.toBeInstanceOf(AmqpRpcTimeoutError);
        await Promise.resolve();
        jest.advanceTimersByTime(50);
        await timedOut;
        expect(broker.started).toBe(true);
    } finally {
        jest.useRealTimers();
    }
});

test.each(['consumeQueue', 'consumeRpcQueue'] as const)(
    'restores valid consumers after %s is refused for a missing queue',
    async (register) => {
        const first = new FakeChannel('first');
        const second = new FakeChannel('second');
        const initial = new FakeConnection([first]);
        const { broker } = await setup([initial, new FakeConnection([second])]);
        const invalidHandler = jest.fn();
        await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
        await broker.consumeQueue(fixedQueue, (_message, context) => context.ack());

        await expect(broker[register]('missing.queue', invalidHandler)).rejects.toMatchObject({ code: 404 });
        expect(broker.started).toBe(false);

        const recovered = Promise.race([
            once(broker, 'started'),
            once(broker, 'broker_error').then(([error]) => { throw error; }),
        ]);
        initial.drop();
        await recovered;

        expect(second.consume.mock.calls.map(([queue]) => queue)).toEqual([fixedQueue]);
        const message = delivery('after reconnect');
        await second.consume.mock.calls[0][1](message);
        expect(second.ack).toHaveBeenCalledWith(message, undefined);
        expect(invalidHandler).not.toHaveBeenCalled();
    },
);

test.each(['consumeQueue', 'consumeRpcQueue'] as const)(
    'recovers the channel on the same connection after %s gets a 404',
    async (register) => {
        const first = new FakeChannel('first');
        const replacement = new FakeChannel('replacement');
        const connection = new FakeConnection([first, replacement]);
        const { broker, connectionManager } = await setup([connection], { rpc: { enabled: true }, confirm: true });
        const disconnected = jest.fn();
        connectionManager.on('disconnected', disconnected);
        await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
        await broker.consumeQueue(fixedQueue, (_message, context) => context.ack());

        const recovered = once(broker, 'started', { signal: AbortSignal.timeout(1_500) });
        await expect(broker[register]('missing.queue', jest.fn())).rejects.toMatchObject({ code: 404 });
        await recovered;

        expect(connect).toHaveBeenCalledTimes(1);
        expect(disconnected).not.toHaveBeenCalled();
        expect(connectionManager.currentConnection).toBe(connection);
        expect(connection.createConfirmChannel).toHaveBeenCalledTimes(2);
        expect(broker.currentChannel).toBe(replacement);
        expect(replacement.consume.mock.calls.map(([queue]) => queue)).toEqual([fixedQueue, 'amq.gen-replacement-2']);
        const message = delivery('same connection');
        await replacement.consume.mock.calls[0][1](message);
        expect(replacement.ack).toHaveBeenCalledWith(message, undefined);
    },
);

test('a channel recovery preserves surviving generated queues and recreates deleted ones with their bindings', async () => {
    const queues = new Map<string, Options.AssertQueue>();
    const first = new FakeChannel('first', undefined, queues);
    const replacement = new FakeChannel('replacement', undefined, queues);
    const existing = new FakeChannel('existing', undefined, queues);
    const missing = new FakeChannel('missing', undefined, queues);
    const connection = new FakeConnection([first, replacement, existing, missing]);
    const { broker } = await setup([connection]);
    const { queue: survivingQueue } = await broker.assertQueue({ name: '', options: exclusiveQueue });
    const autoDelete = { ...exclusiveQueue, autoDelete: true };
    const { queue: deletedQueue } = await broker.assertQueue({ name: '', options: autoDelete });
    await broker.assertExchange({ name: 'events' });
    await broker.bindQueue({ queue: survivingQueue, exchange: 'events', routingKey: 'survives' });
    await broker.bindQueue({ queue: deletedQueue, exchange: 'events', routingKey: 'deleted' });
    await broker.consumeQueue(survivingQueue, jest.fn());
    await broker.consumeQueue(deletedQueue, jest.fn());
    first.once('close', () => { queues.delete(deletedQueue); });

    const recovered = once(broker, 'started', { signal: AbortSignal.timeout(1_500) });
    await expect(broker.consumeQueue('missing.queue', jest.fn())).rejects.toMatchObject({ code: 404 });
    await recovered;

    expect(replacement.assertQueue.mock.calls).toEqual([['', autoDelete]]);
    expect(existing.checkQueue).toHaveBeenCalledWith(survivingQueue);
    expect(missing.checkQueue).toHaveBeenCalledWith(deletedQueue);
    const recreatedQueue = 'amq.gen-replacement-1';
    expect(replacement.bindQueue.mock.calls.map(([queue, , key]) => [queue, key]))
        .toEqual([[survivingQueue, 'survives'], [recreatedQueue, 'deleted']]);
    expect(replacement.consume.mock.calls.map(([queue]) => queue)).toEqual([survivingQueue, recreatedQueue]);
    await broker.sendToQueue(deletedQueue, 'still routable');
    expect(replacement.sendToQueue).toHaveBeenCalledWith(recreatedQueue, Buffer.from('still routable'), expect.any(Object));
});

test('a 404 during automatic topology restoration reports the error and stops recovery', async () => {
    const first = new FakeChannel('first');
    const replacement = new FakeChannel('replacement', { queue: fixedQueue, code: 404 });
    const connection = new FakeConnection([first, replacement]);
    const { broker } = await setup([connection]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
    const failed = once(broker, 'broker_error', { signal: AbortSignal.timeout(1_500) });

    await expect(broker.consumeQueue('missing.queue', jest.fn())).rejects.toMatchObject({ code: 404 });
    const [error] = await failed;
    await new Promise(setImmediate);

    expect(error).toMatchObject({ code: 404 });
    expect(connection.createChannel).toHaveBeenCalledTimes(2);
    expect(broker.started).toBe(false);
});

test('a 404 while restarting a cancelled consumer is handled and triggers channel recovery', async () => {
    const queues = new Map<string, Options.AssertQueue>();
    const first = new FakeChannel('first', undefined, queues);
    const replacement = new FakeChannel('replacement', undefined, queues);
    const { broker } = await setup([new FakeConnection([first, replacement])]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
    await broker.consumeQueue(fixedQueue, jest.fn());
    queues.delete(fixedQueue);
    const recovered = once(broker, 'started', { signal: AbortSignal.timeout(1_500) });
    const reported = once(broker, 'consumer_error');

    await first.consume.mock.calls[0][1](null);
    const [error] = await reported;
    await recovered;

    expect(error).toMatchObject({ name: 'AmqpConsumerError', cause: { code: 404 } });
    expect(replacement.consume.mock.calls.map(([queue]) => queue)).toEqual([fixedQueue]);
    expect(connect).toHaveBeenCalledTimes(1);
});

test('stopping the broker when a 404 closes the channel cancels automatic recovery', async () => {
    const connection = new FakeConnection([new FakeChannel('first')]);
    const { broker } = await setup([connection]);
    const stopped = once(broker, 'channel_closed').then(() => broker.stop());

    await expect(broker.consumeQueue('missing.queue', jest.fn())).rejects.toMatchObject({ code: 404 });
    await stopped;
    await new Promise(setImmediate);

    expect(connection.createChannel).toHaveBeenCalledTimes(1);
    expect(broker.started).toBe(false);
});

test('rejects a late registration confirmation from a closed channel instead of restoring it', async () => {
    const first = new FakeChannel('first');
    const second = new FakeChannel('second');
    const initial = new FakeConnection([first]);
    const { broker } = await setup([initial, new FakeConnection([second])]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });

    const confirmation = holdHandler();
    first.consume.mockImplementationOnce(async () => {
        await confirmation.waiting;
        return { consumerTag: 'stale-tag' };
    });
    const registered = broker.consumeQueue(fixedQueue, jest.fn());
    const recovered = once(broker, 'started');
    initial.drop();
    await recovered;
    confirmation.release();

    await expect(registered).rejects.toThrow('Channel closed before consumer registration completed');
    expect(second.consume).not.toHaveBeenCalled();

    const handle = await broker.consumeQueue(fixedQueue, jest.fn());
    await handle.close();
    expect(second.consume).toHaveBeenCalledTimes(1);
    expect(second.cancel).toHaveBeenCalledTimes(1);
});

test('restoration keeps one subscription per handle when consumers are registered or resumed during recovery', async () => {
    const first = new FakeChannel('first');
    const second = new FakeChannel('second');
    const initial = new FakeConnection([first]);
    const { broker } = await setup([initial, new FakeConnection([second])]);
    const pausedQueue = 'paused.queue';
    const newQueue = 'new.queue';
    for (const name of [fixedQueue, pausedQueue, newQueue]) {
        await broker.assertQueue({ name, options: exclusiveQueue });
    }
    await broker.consumeQueue(fixedQueue, jest.fn());
    const paused = await broker.consumeQueue(pausedQueue, jest.fn());
    await paused.pause();

    const restoreStarted = holdHandler();
    const restore = holdHandler();
    const consume = second.consume.getMockImplementation()!;
    second.consume.mockImplementationOnce(async (...args) => {
        restoreStarted.release();
        await restore.waiting;
        return consume(...args);
    });

    const recovered = once(broker, 'started');
    initial.drop();
    await restoreStarted.waiting;
    await broker.consumeQueue(newQueue, jest.fn());
    await paused.resume();
    restore.release();
    await recovered;

    expect(second.consume.mock.calls.map(([queue]) => queue)).toEqual([fixedQueue, newQueue, pausedQueue]);
    await first.consume.mock.calls[0][1](null);
    expect(second.consume).toHaveBeenCalledTimes(3);
});

test('QueueConsumer counts retryable failures and discards permanent failures without requeue', async () => {
    const channel = new FakeChannel('consumer');
    const { broker } = await setup([new FakeConnection([channel])]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
    const handle = jest.fn()
        .mockRejectedValueOnce(new RetryableError())
        .mockRejectedValueOnce(new NonRetryableError())
        .mockResolvedValueOnce(undefined);
    await new QueueConsumer(broker, { name: fixedQueue }, { handle }, logger).register();
    const receive = channel.consume.mock.calls[0][1];
    const retry = delivery('1');
    const permanent = delivery('2');
    const malformed = delivery('not JSON');
    const success = delivery('3');

    await receive(retry);
    await receive(permanent);
    await receive(malformed);
    await receive(success);

    expect(channel.reject.mock.calls).toEqual([[retry, true]]);
    expect(channel.nack.mock.calls).toEqual([[permanent, false, false], [malformed, false, false]]);
    expect(channel.ack.mock.calls).toEqual([[success, undefined]]);
});

test.each(['consumeQueue', 'consumeRpcQueue'] as const)('%s rejects handler failures for counted retries only once', async (register) => {
    const channel = new FakeChannel('consumer');
    const { broker } = await setup([new FakeConnection([channel])], { consumers: { requeueOnHandlerError: true } });
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
    const fail = () => { throw new Error('handler failure'); };
    await broker[register](fixedQueue, fail);
    await broker[register](fixedQueue, fail, { noAck: true });
    const message = delivery('retry');
    await channel.consume.mock.calls[0][1](message);
    await channel.consume.mock.calls[1][1](delivery('already acknowledged'));

    expect(channel.reject.mock.calls).toEqual([[message, true]]);
    expect(channel.nack).not.toHaveBeenCalled();
});

test('preserves the default discard policy and explicit nack semantics for queue and RPC handlers', async () => {
    const channel = new FakeChannel('consumer');
    const { broker } = await setup([new FakeConnection([channel])]);
    await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
    await broker.consumeQueue(fixedQueue, () => { throw new Error('failed'); });
    await broker.consumeQueue(fixedQueue, (_, ctx) => ctx.nack(true, true));
    await broker.consumeRpcQueue(fixedQueue, (_, ctx) => ctx.nack());
    const failed = delivery('failed');
    const batch = delivery('batch');
    const rpc = delivery('rpc');
    await channel.consume.mock.calls[0][1](failed);
    await channel.consume.mock.calls[1][1](batch);
    await channel.consume.mock.calls[2][1](rpc);

    expect(channel.nack.mock.calls).toEqual([[failed, false, false], [batch, true, true], [rpc, false, true]]);
    expect(channel.reject).not.toHaveBeenCalled();
});

test.each(['ack', 'nack', 'reject', 'handler error'] as const)(
    'skips a late %s without settling a new delivery with the same tag',
    async (operation) => {
        const first = new FakeChannel('first');
        const second = new FakeChannel('second');
        const initial = new FakeConnection([first]);
        const { broker } = await setup([initial, new FakeConnection([second])]);
        const oldHandler = holdHandler();
        const newHandler = holdHandler();
        const oldMessage = delivery('old');
        const newMessage = delivery('new');

        await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
        await broker.consumeQueue(fixedQueue, async (message, context) => {
            if (message === oldMessage) {
                await oldHandler.waiting;
                if (operation === 'handler error') {
                    throw new Error('Old handler failed');
                }
                context[operation]();
                context[operation]();
                return;
            }
            await newHandler.waiting;
            context.ack();
        });

        const oldDelivery = first.consume.mock.calls[0][1](oldMessage);
        const recovered = once(broker, 'started');
        initial.drop();
        await recovered;
        const newDelivery = second.consume.mock.calls[0][1](newMessage);

        oldHandler.release();
        await oldDelivery;
        for (const channel of [first, second]) {
            expect(channel.ack).not.toHaveBeenCalled();
            expect(channel.nack).not.toHaveBeenCalled();
            expect(channel.reject).not.toHaveBeenCalled();
        }
        const settlementWarnings = logger.warn.mock.calls.filter(([, message]) =>
            message === '[AMQP] Delivery could not be settled because its channel is no longer active');
        expect(settlementWarnings).toEqual([[expect.objectContaining({ queue: fixedQueue, deliveryTag: 1 }), expect.any(String)]]);

        newHandler.release();
        await newDelivery;
        expect(second.ack).toHaveBeenCalledTimes(1);
        expect(second.ack).toHaveBeenCalledWith(newMessage, undefined);
    },
);

test.each(['reply', 'nack', 'reject', 'handler error'] as const)(
    'skips a late RPC %s without affecting the new channel',
    async (operation) => {
        const first = new FakeChannel('first');
        const second = new FakeChannel('second');
        const initial = new FakeConnection([first]);
        const { broker } = await setup([initial, new FakeConnection([second])]);
        const oldHandler = holdHandler();
        const newHandler = holdHandler();
        const replyQueue = 'rpc.responses';
        const oldMessage = delivery('old', replyQueue);
        const newMessage = delivery('new', replyQueue);

        await broker.assertQueue({ name: fixedQueue, options: exclusiveQueue });
        await broker.assertQueue({ name: replyQueue, options: exclusiveQueue });
        await broker.consumeRpcQueue(fixedQueue, async (message, context) => {
            if (message === oldMessage) {
                await oldHandler.waiting;
                if (operation === 'handler error') {
                    throw new Error('Old RPC handler failed');
                }
                if (operation === 'reply') {
                    context.reply('old response');
                } else {
                    context[operation]();
                }
                return;
            }
            await newHandler.waiting;
            context.reply('new response');
        });

        const oldDelivery = first.consume.mock.calls[0][1](oldMessage);
        const recovered = once(broker, 'started');
        initial.drop();
        await recovered;
        const newDelivery = second.consume.mock.calls[0][1](newMessage);

        oldHandler.release();
        await oldDelivery;
        for (const channel of [first, second]) {
            expect(channel.sendToQueue).not.toHaveBeenCalled();
            expect(channel.ack).not.toHaveBeenCalled();
            expect(channel.nack).not.toHaveBeenCalled();
            expect(channel.reject).not.toHaveBeenCalled();
        }

        newHandler.release();
        await newDelivery;
        expect(second.sendToQueue).toHaveBeenCalledTimes(1);
        expect(second.sendToQueue).toHaveBeenCalledWith(replyQueue, Buffer.from('new response'), expect.objectContaining({ correlationId: 'new' }));
        expect(second.ack).toHaveBeenCalledTimes(1);
        expect(second.ack).toHaveBeenCalledWith(newMessage);
    },
);
