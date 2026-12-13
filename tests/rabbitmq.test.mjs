import {jest} from "@jest/globals";
import {EventEmitter} from "node:events";

const connectMock = jest.fn();
const plainMock = jest.fn((user, pass) => ({mechanism: "PLAIN", user, pass}));

jest.unstable_mockModule("amqplib", () => ({
	default: {
		connect: connectMock,
		credentials: {plain: plainMock}
	}
}));

const {default: Rabbitmq} = await import("../libs/rabbitmq.mjs");
const {default: Main} = await import("../main.mjs");


/**
 * Creates a fake amqplib channel
 * @param {{ sendReturns?: boolean, confirmError?: ?Error }} [cfg]
 */
function createFakeChannel(cfg = {}) {
	const channel = new EventEmitter();
	channel.sendToQueue = jest.fn((queue, payload, opts, cb) => {
		// Confirm callbacks are asynchronous in amqplib
		if (typeof cb === "function")
			queueMicrotask(() => cb(cfg.confirmError ?? null));
		return cfg.sendReturns ?? true;
	});
	return channel;
}

function createFakeConn(channel) {
	return {
		createChannel: jest.fn(async () => channel),
		createConfirmChannel: jest.fn(async () => channel)
	};
}

let idCounter = 0;
const uniqueId = () => `channel-${++idCounter}`;


describe("main entrypoint", () => {
	test("exports the Rabbitmq class as default", () => {
		expect(Main).toBe(Rabbitmq);
	});
});


describe("Rabbitmq constructor", () => {
	test.each([undefined, null, "", "   "])("throws on invalid id %p", (id) => {
		expect(() => new Rabbitmq(id, {})).toThrow(/Invalid RabbitMQ channel ID/);
	});

	test("throws when connection is not provided", () => {
		expect(() => new Rabbitmq("id", null)).toThrow("RabbitMQ connection not provided");
	});

	test("creates an instance with valid arguments", () => {
		expect(new Rabbitmq("id", {})).toBeInstanceOf(Rabbitmq);
	});

	test("innerChannel is null before setup", () => {
		expect(new Rabbitmq("id", {}).innerChannel).toBeNull();
	});
});


describe("Rabbitmq.getConnection", () => {
	const envBackup = {...process.env};

	beforeEach(() => {
		connectMock.mockReset();
		plainMock.mockClear();
		connectMock.mockResolvedValue("fake-conn");
		delete process.env.RABBITMQ_URL;
		delete process.env.RABBITMQ_USER;
		delete process.env.RABBITMQ_PASS;
	});

	afterAll(() => {
		process.env = envBackup;
	});

	test("uses the provided options", async () => {
		const conn = await Rabbitmq.getConnection({url: "amqp://host", user: "u", pass: "p"});

		expect(conn).toBe("fake-conn");
		expect(plainMock).toHaveBeenCalledWith("u", "p");
		expect(connectMock).toHaveBeenCalledWith("amqp://host", {
			credentials: {mechanism: "PLAIN", user: "u", pass: "p"}
		});
	});

	test("falls back to environment variables", async () => {
		process.env.RABBITMQ_URL = "amqp://env-host";
		process.env.RABBITMQ_USER = "env-user";
		process.env.RABBITMQ_PASS = "env-pass";

		await Rabbitmq.getConnection();

		expect(plainMock).toHaveBeenCalledWith("env-user", "env-pass");
		expect(connectMock).toHaveBeenCalledWith("amqp://env-host", expect.objectContaining({
			credentials: expect.objectContaining({user: "env-user", pass: "env-pass"})
		}));
	});

	test("options take precedence over environment variables", async () => {
		process.env.RABBITMQ_URL = "amqp://env-host";
		process.env.RABBITMQ_USER = "env-user";
		process.env.RABBITMQ_PASS = "env-pass";

		await Rabbitmq.getConnection({url: "amqp://opt-host", user: "opt-user", pass: "opt-pass"});

		expect(plainMock).toHaveBeenCalledWith("opt-user", "opt-pass");
		expect(connectMock.mock.calls[0][0]).toBe("amqp://opt-host");
	});

	test("propagates connection failures", async () => {
		connectMock.mockRejectedValue(new Error("refused"));
		await expect(Rabbitmq.getConnection({url: "amqp://x"})).rejects.toThrow("refused");
	});
});


describe("Rabbitmq.setup", () => {
	test("creates a regular channel by default", async () => {
		const channel = createFakeChannel();
		const conn = createFakeConn(channel);
		const rabbit = new Rabbitmq("id", conn);

		await rabbit.setup();

		expect(conn.createChannel).toHaveBeenCalledTimes(1);
		expect(conn.createConfirmChannel).not.toHaveBeenCalled();
		expect(rabbit.innerChannel).toBe(channel);
	});

	test("creates a confirm channel when isConfirmChannel is set", async () => {
		const channel = createFakeChannel();
		const conn = createFakeConn(channel);
		const rabbit = new Rabbitmq("id", conn, {isConfirmChannel: true});

		await rabbit.setup();

		expect(conn.createConfirmChannel).toHaveBeenCalledTimes(1);
		expect(conn.createChannel).not.toHaveBeenCalled();
		expect(rabbit.innerChannel).toBe(channel);
	});

	test("is idempotent", async () => {
		const conn = createFakeConn(createFakeChannel());
		const rabbit = new Rabbitmq("id", conn);

		await rabbit.setup();
		await rabbit.setup();

		expect(conn.createChannel).toHaveBeenCalledTimes(1);
	});

	test("registers error, drain and close listeners without throwing on events", async () => {
		const channel = createFakeChannel();
		const rabbit = new Rabbitmq("id", createFakeConn(channel));

		await rabbit.setup();

		expect(channel.listenerCount("error")).toBe(1);
		expect(channel.listenerCount("drain")).toBe(1);
		expect(channel.listenerCount("close")).toBe(1);
		expect(() => channel.emit("error", new Error("boom"))).not.toThrow();
		expect(() => channel.emit("drain")).not.toThrow();
		expect(() => channel.emit("close")).not.toThrow();
	});

	test("propagates channel creation failures", async () => {
		const conn = {createChannel: jest.fn().mockRejectedValue(new Error("no channel"))};
		const rabbit = new Rabbitmq("id", conn);

		await expect(rabbit.setup()).rejects.toThrow("no channel");
	});
});


describe("Rabbitmq.getChannel", () => {
	test("creates and sets up a new channel", async () => {
		const channel = createFakeChannel();
		const conn = createFakeConn(channel);

		const rabbit = await Rabbitmq.getChannel(uniqueId(), conn);

		expect(rabbit).toBeInstanceOf(Rabbitmq);
		expect(rabbit.innerChannel).toBe(channel);
		expect(conn.createChannel).toHaveBeenCalledTimes(1);
	});

	test("returns the cached instance for the same id", async () => {
		const id = uniqueId();
		const conn = createFakeConn(createFakeChannel());

		const first = await Rabbitmq.getChannel(id, conn);
		const second = await Rabbitmq.getChannel(id, conn);

		expect(second).toBe(first);
		expect(conn.createChannel).toHaveBeenCalledTimes(1);
	});

	test("returns different instances for different ids", async () => {
		const conn = createFakeConn(createFakeChannel());

		const a = await Rabbitmq.getChannel(uniqueId(), conn);
		const b = await Rabbitmq.getChannel(uniqueId(), conn);

		expect(a).not.toBe(b);
	});

	test("forwards options (confirm channel)", async () => {
		const conn = createFakeConn(createFakeChannel());

		await Rabbitmq.getChannel(uniqueId(), conn, {isConfirmChannel: true});

		expect(conn.createConfirmChannel).toHaveBeenCalledTimes(1);
	});

	test("rejects on invalid id", async () => {
		await expect(Rabbitmq.getChannel("", {})).rejects.toThrow(/Invalid RabbitMQ channel ID/);
	});
});


describe("Rabbitmq.produce (regular channel)", () => {
	test("sends the payload to the queue and resolves", async () => {
		const channel = createFakeChannel();
		const rabbit = await Rabbitmq.getChannel(uniqueId(), createFakeConn(channel));
		const payload = Buffer.from("hello");
		const opts = {persistent: true};

		await expect(rabbit.produce("queue", payload, opts)).resolves.toBeUndefined();

		expect(channel.sendToQueue).toHaveBeenCalledTimes(1);
		expect(channel.sendToQueue).toHaveBeenCalledWith("queue", payload, opts, expect.any(Function));
	});

	test("waits for the drain event when the buffer is full", async () => {
		const channel = createFakeChannel({sendReturns: false});
		const rabbit = await Rabbitmq.getChannel(uniqueId(), createFakeConn(channel));

		let resolved = false;
		const promise = rabbit.produce("queue", Buffer.from("a")).then(() => {
			resolved = true;
		});

		await new Promise((r) => setImmediate(r));
		expect(resolved).toBe(false);

		channel.emit("drain");
		await promise;
		expect(resolved).toBe(true);
	});

	test("waits for a pending drain before sending the next message", async () => {
		const channel = createFakeChannel({sendReturns: false});
		const rabbit = await Rabbitmq.getChannel(uniqueId(), createFakeConn(channel));

		const first = rabbit.produce("queue", Buffer.from("1"));
		await new Promise((r) => setImmediate(r));
		expect(channel.sendToQueue).toHaveBeenCalledTimes(1);

		const second = rabbit.produce("queue", Buffer.from("2"));
		await new Promise((r) => setImmediate(r));
		// Still draining: the second message must not have been sent yet
		expect(channel.sendToQueue).toHaveBeenCalledTimes(1);

		channel.emit("drain");
		await first;
		await new Promise((r) => setImmediate(r));
		expect(channel.sendToQueue).toHaveBeenCalledTimes(2);

		channel.emit("drain");
		await second;
	});
});


describe("Rabbitmq.produce (confirm channel)", () => {
	test("resolves once the broker confirms", async () => {
		const channel = createFakeChannel();
		const rabbit = await Rabbitmq.getChannel(uniqueId(), createFakeConn(channel), {isConfirmChannel: true});

		await expect(rabbit.produce("queue", Buffer.from("x"), {})).resolves.toBeUndefined();
		expect(channel.sendToQueue).toHaveBeenCalledTimes(1);
	});

	test("rejects when the broker nacks the message", async () => {
		const channel = createFakeChannel({confirmError: new Error("nack")});
		const rabbit = await Rabbitmq.getChannel(uniqueId(), createFakeConn(channel), {isConfirmChannel: true});

		await expect(rabbit.produce("queue", Buffer.from("x"), {})).rejects.toThrow("nack");
	});

	test("waits for drain after confirmation when the buffer is full", async () => {
		const channel = createFakeChannel({sendReturns: false});
		const rabbit = await Rabbitmq.getChannel(uniqueId(), createFakeConn(channel), {isConfirmChannel: true});

		let resolved = false;
		const promise = rabbit.produce("queue", Buffer.from("x"), {}).then(() => {
			resolved = true;
		});

		await new Promise((r) => setImmediate(r));
		expect(resolved).toBe(false);

		channel.emit("drain");
		await promise;
		expect(resolved).toBe(true);
	});
});
