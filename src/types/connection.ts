import type { Options, SocketOptions } from 'amqplib';
import type { TcpNetConnectOpts } from 'node:net';
import { Logger } from 'pino';

// amqplib forwards options to net.connect or tls.connect. The AMQP target supplies the port.
export type AmqpSocketOptions = SocketOptions & Partial<TcpNetConnectOpts> & {
    /** ConnectionManager owns reconnects and restores the broker after a disconnect. */
    recovery?: false;
};

export type AmqpConnectionConfig =
    | {
          url: string;
          socketOptions?: AmqpSocketOptions;
      }
    | {
          options: Options.Connect;
          socketOptions?: AmqpSocketOptions;
      };

export interface ConnectionClientProperties {
    service?: string;
    env?: string;
    extras?: Record<string, string>;
}

export interface ConnectionManagerConfig {
    connection: AmqpConnectionConfig;
    reconnectDelayMs?: number;
    logger?: Logger;
    clientProperties?: ConnectionClientProperties;
    enableGracefulShutdown?: boolean;
}

export type ConnectionState = 'idle' | 'connecting' | 'connected' | 'reconnecting' | 'disconnecting' | 'disconnected';
