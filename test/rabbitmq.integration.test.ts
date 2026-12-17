import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import pino from 'pino';
import { ConnectionManager } from '../src/connection-manager';
import { MessageBroker } from '../src/message-broker';

const url = process.env.AMQP_TEST_URL ?? '';
const describeRabbitMQ = url ? describe : describe.skip;

describeRabbitMQ('RabbitMQ integration', () => {
    const logger = pino({ level: 'silent' });
    const exclusiveQueue = { name: '', options: { exclusive: true, durable: false } };
    function connect(target = url, signal?: AbortSignal) {
        return ConnectionManager.create(randomUUID(), {
            connection: { url: target, socketOptions: { signal } },
            enableGracefulShutdown: false,
            reconnectDelayMs: 200,
            logger,
        });
    }

    function startBroker(connectionManager: ConnectionManager) {
        return MessageBroker.create(randomUUID(), {
            connectionManager,
            confirm: true,
            publishTimeoutMs: 3_000,
            rpc: { timeoutMs: 3_000 },
            logger,
        });
    }

    // Also abort a pending connection if setup times out. All queues are connection-scoped.
    afterEach(() => ConnectionManager.disconnectAll());

    test('an omitted heartbeat accepts the server value while zero disables heartbeats', async () => {
        const target = new URL(url);
        target.searchParams.delete('heartbeat');
        const standard = await connect(target.href);
        const negotiated = standard.currentConnection.connection;
        // The negotiated value is only available at runtime.
        expect(negotiated).toHaveProperty('heartbeat', expect.any(Number));
        expect(negotiated).not.toHaveProperty('heartbeat', 0);

        target.searchParams.set('heartbeat', '0');
        const disabled = await connect(target.href);
        expect(disabled.currentConnection.connection).toMatchObject({ heartbeat: 0 });
    }, 30_000);

    test('aborting a live connection stops the manager instead of reconnecting', async () => {
        const controller = new AbortController();
        const manager = await connect(url, controller.signal);
        const disconnected = once(manager, 'disconnected', { signal: AbortSignal.timeout(3_000) });
        controller.abort();
        await disconnected;
        expect(manager.currentState).toBe('disconnected');
        expect(manager.connection).toBeNull();
    });

    test('an encoding error does not consume the next publisher confirmation', async () => {
        const broker = await startBroker(await connect());
        const { queue } = await broker.assertQueue(exclusiveQueue);
        const channel = broker.currentChannel;
        await expect(broker.sendToQueue(queue, 'invalid', { messageId: 'x'.repeat(256) })).rejects.toMatchObject({
            name: 'AmqpPublishError',
            cause: expect.any(TypeError),
        });

        await expect(broker.sendToQueue(queue, 'valid', { messageId: 'next' })).resolves.toBe(true);
        await expect(channel.get(queue, { noAck: true })).resolves.toMatchObject({
            content: Buffer.from('valid'),
            properties: { messageId: 'next' },
        });
    });

    test('a mandatory return takes precedence over the publisher confirmation', async () => {
        const broker = await startBroker(await connect());
        const missing = randomUUID();
        await expect(broker.sendToQueue(missing, 'unroutable')).rejects.toMatchObject({
            name: 'AmqpUnroutableError',
            replyCode: 312,
            routingKey: missing,
        });
    });

    test.each(['channel', 'connection'])('restores RPC after the %s closes', async (failure) => {
        const manager = await connect();
        const broker = await startBroker(manager);
        const { queue } = await broker.assertQueue(exclusiveQueue);
        await broker.consumeRpcQueue(queue, (_message, ctx) => ctx.reply({ echo: ctx.text() }));
        await expect(broker.requestQueue({ queue, payload: 'before' })).resolves.toEqual({ echo: 'before' });

        const channel = broker.currentChannel;
        await Promise.all([
            once(broker, 'started', { signal: AbortSignal.timeout(3_000) }),
            failure === 'channel'
                ? expect(channel.checkQueue(randomUUID())).rejects.toMatchObject({ code: 404 })
                : manager.currentConnection.close(),
        ]);
        expect(broker.currentChannel).not.toBe(channel);
        await expect(broker.requestQueue({ queue, payload: 'after' })).resolves.toEqual({ echo: 'after' });
    }, 12_000);
});
