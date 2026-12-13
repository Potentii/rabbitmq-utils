import type {Channel, ChannelModel, ConfirmChannel, Options} from "amqplib";

/**
 * Options used to configure a RabbitMQ channel wrapper.
 */
export interface RabbitmqOptions {
	/**
	 * Whether the underlying channel should be a confirm channel.
	 * When `true`, published messages are acknowledged by the broker before the promise resolves.
	 */
	isConfirmChannel?: boolean;
}

/**
 * Options used to establish a RabbitMQ connection.
 * Each missing value falls back to its environment variable.
 */
export interface RabbitmqConnectionOptions {
	/**
	 * Connection URL of the broker. Defaults to `RABBITMQ_URL` environment variable.
	 */
	url?: string;
	/**
	 * Username used for authentication. Defaults to `RABBITMQ_USER` environment variable.
	 */
	user?: string;
	/**
	 * Password used for authentication. Defaults to `RABBITMQ_PASS` environment variable.
	 */
	pass?: string;
}

export default class Rabbitmq {
	/**
	 * Creates a RabbitMQ channel wrapper.
	 * The underlying channel is only created once {@link Rabbitmq.setup} is called.
	 *
	 * @param id - Unique identifier of this channel. Must be a non-empty string.
	 * @param conn - Established RabbitMQ connection used to create the channel.
	 * @param opts - Channel configuration options.
	 * @throws {Error} If the ID is empty or the connection is not provided.
	 */
	constructor(id: string, conn: ChannelModel, opts?: RabbitmqOptions | null);

	/**
	 * Gets the channel registered under the given ID, creating and setting it up when it doesn't exist yet.
	 *
	 * @param id - Unique identifier of the channel.
	 * @param conn - Established RabbitMQ connection used to create the channel, if it doesn't exist yet.
	 * @param opts - Channel configuration options, used only when the channel is created.
	 * @returns The (already set up) channel wrapper registered under the given ID.
	 */
	static getChannel(id: string, conn: ChannelModel, opts?: RabbitmqOptions): Promise<Rabbitmq>;

	/**
	 * Opens a new connection to the RabbitMQ broker.
	 * Values not provided in the options fall back to the `RABBITMQ_URL`, `RABBITMQ_USER` and `RABBITMQ_PASS` environment variables.
	 *
	 * @param opts - Connection options.
	 * @returns The established connection.
	 */
	static getConnection(opts?: RabbitmqConnectionOptions | null): Promise<ChannelModel>;

	/**
	 * Creates the underlying channel and registers its event handlers.
	 * Does nothing if the channel is already set up.
	 */
	setup(): Promise<void>;

	/**
	 * The underlying amqplib channel, or `null` if {@link Rabbitmq.setup} wasn't called yet.
	 */
	get innerChannel(): ConfirmChannel | Channel | null;

	/**
	 * Sends a message directly to a queue, respecting the channel back-pressure.
	 * Resolves once the message is accepted by the broker (confirm channels) or flushed to the socket buffer (regular channels).
	 *
	 * @param queueName - Name of the destination queue.
	 * @param payload - Message content.
	 * @param opts - amqplib publish options.
	 * @throws {Error} Rejects if the broker doesn't confirm the message (confirm channels only).
	 */
	produce(queueName: string, payload: Buffer, opts?: Options.Publish): Promise<void>;
}
