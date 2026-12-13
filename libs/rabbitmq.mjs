import amqp from "amqplib";

export default class Rabbitmq {


	/**
	 *
	 * @type {Map<string, Rabbitmq>}
	 */
	static #channelsById = new Map();

	/**
	 * @type {string}
	 */
	#id;
	/**
	 * @type {boolean}
	 */
	#isDraining = false;
	/**
	 * @type {?import('amqplib').ChannelModel}
	 */
	#conn = null;
	/**
	 * @type {?(import('amqplib').ConfirmChannel|import('amqplib').Channel)}
	 */
	#channel = null;

	/**
	 * @type {RabbitmqOptions}
	 */
	#opts;

	#isReady = false;
	#isClosed = false;


	/**
	 * @typedef {{ isConfirmChannel?: boolean }} RabbitmqOptions
	 */

	/**
	 * @param {string} id
	 * @param {import('amqplib').ChannelModel} conn
	 * @param {?RabbitmqOptions} [opts]
	 */
	constructor(id, conn, opts) {
		if (!id?.trim?.()?.length)
			throw new Error(`Invalid RabbitMQ channel ID "${id}"`);
		if (!conn)
			throw new Error("RabbitMQ connection not provided");

		this.#id = id;
		this.#conn = conn;
		this.#opts = opts;
	}


	/**
	 * @param {string} id
	 * @param {import('amqplib').ChannelModel} conn
	 * @param {RabbitmqOptions} [opts]
	 * @return {Promise<Rabbitmq>}
	 */
	static async getChannel(id, conn, opts) {
		if (Rabbitmq.#channelsById.has(id))
			return Rabbitmq.#channelsById.get(id);

		const newChannel = new Rabbitmq(id, conn, opts);
		Rabbitmq.#channelsById.set(id, newChannel);

		await newChannel.setup();

		return newChannel;
	}


	/**
	 * @typedef {{ url?: string, user?: string, pass?: string }} RabbitmqConnectionOptions
	 */

	/**
	 * @param {?RabbitmqConnectionOptions} [opts]
	 * @return {Promise<import('amqplib').ChannelModel>}
	 */
	static getConnection(opts) {
		return amqp.connect(opts?.url ?? process.env.RABBITMQ_URL, {credentials: amqp.credentials.plain(opts?.user ?? process.env.RABBITMQ_USER, opts?.pass ?? process.env.RABBITMQ_PASS)});
	}


	/**
	 * @returns {Promise<void>}
	 */
	async setup() {
		if (this.#isReady) {
			return;
		}

		this.#channel = this.#opts?.isConfirmChannel ? await this.#conn.createConfirmChannel() : await this.#conn.createChannel();

		this.#channel.on('error', (err) => {
			// console.error('RabbitMQ channel error:', err.message);
			// In production, trigger a reconnection or recovery strategy here
		});

		this.#channel.on('drain', () => {
			if (this.#isDraining) {
				this.#isDraining = false;
			}
		});

		this.#channel.on('close', () => {
			// console.warn('RabbitMQ channel closed.');
			this.#isClosed = true;
		});

		this.#isReady = true;
	}

	/**
	 *
	 * @return {?(import('amqplib').ConfirmChannel|import('amqplib').Channel)}
	 */
	get innerChannel() {
		return this.#channel;
	}

	/**
	 *
	 * @return {Promise<void>}
	 */
	async #waitForDrain() {
		return new Promise((resolve) => this.#channel.once('drain', () => {
			this.#isDraining = false;
			resolve();
		}));
	}


	/**
	 *
	 * @param {string} queueName
	 * @param {Buffer} payload
	 * @param {import('amqplib').Options.Publish} opts
	 * @return {Promise<void>}
	 */
	async produce(queueName, payload, opts) {
		if (this.#isDraining)
			await this.#waitForDrain();

		return new Promise((resolve, reject) => {

			const canSendMore = this.#channel.sendToQueue(
				queueName,
				payload,
				opts,
				(err) => {
					if (err) return reject(err);
					if (!canSendMore) {
						this.#isDraining = true;
						this.#waitForDrain().then(resolve);
					} else {
						resolve();
					}
				}
			);

			if (!this.#opts?.isConfirmChannel) {
				if (!canSendMore) {
					this.#isDraining = true;
					this.#waitForDrain().then(resolve);
				} else {
					resolve();
				}
			}
		});
	}


}
