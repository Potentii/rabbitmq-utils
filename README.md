# RabbitMQ Utils

[![NPM Version][npm-image]][npm-url]

A small utility library that wraps [amqplib](https://www.npmjs.com/package/amqplib), making it easier to open connections, manage channels and publish messages with back-pressure handling.

<br>

---

## Installation

```bash
npm install @potentii/rabbitmq-utils
```

<br>

---

## Usage

### 1. Connecting

`Rabbitmq.getConnection()` opens a connection to the broker. Any option that is not provided falls back to an environment variable:

| Option | Environment variable fallback |
|--------|-------------------------------|
| `url`  | `RABBITMQ_URL`                |
| `user` | `RABBITMQ_USER`               |
| `pass` | `RABBITMQ_PASS`               |

```javascript
import Rabbitmq from '@potentii/rabbitmq-utils';

// Using explicit options
const conn = await Rabbitmq.getConnection({
	url: 'amqp://localhost:5672',
	user: 'guest',
	pass: 'guest'
});

// Or relying on environment variables
const connFromEnv = await Rabbitmq.getConnection();
```

### 2. Getting a channel

`Rabbitmq.getChannel(id, conn, opts)` returns a channel wrapper identified by `id`. The channel is created and set up the first time it is requested, and the same instance is returned for subsequent calls with the same `id`.

```javascript
const channel = await Rabbitmq.getChannel('my-channel', conn);

// Same ID returns the same (already set up) instance
const sameChannel = await Rabbitmq.getChannel('my-channel', conn);
```

#### Options

| Option             | Type      | Description                                                                                       |
|--------------------|-----------|---------------------------------------------------------------------------------------------------|
| `isConfirmChannel` | `boolean` | Creates a confirm channel: `produce()` only resolves once the broker confirms the message.         |

```javascript
const confirmChannel = await Rabbitmq.getChannel('confirm-channel', conn, { isConfirmChannel: true });
```

> `opts` are only used when the channel is created.

### 3. Producing messages

`channel.produce(queueName, payload, opts)` sends a message directly to a queue. It handles back-pressure for you: if the underlying buffer is full, the returned promise only resolves after the channel emits `drain`.

```javascript
// Make sure the queue exists
await channel.innerChannel.assertQueue('my-queue', {durable: true});

await channel.produce(
	'my-queue',
	Buffer.from(JSON.stringify({hello: 'world'})),
	{persistent: true, contentType: 'application/json'} // amqplib publish options (optional)
);
```

With a confirm channel, the promise rejects if the broker does not confirm the message:

```javascript
try {
	await confirmChannel.produce('my-queue', Buffer.from('important message'));
} catch (err) {
	console.error('Message was not confirmed by the broker', err);
}
```

### 4. Consuming messages and using the raw amqplib channel

`channel.innerChannel` exposes the underlying [amqplib](https://amqp-node.github.io/amqplib/channel_api.html) channel, for anything not covered by this library (consuming, asserting queues/exchanges, etc.).

```javascript
await channel.innerChannel.consume('my-queue', (msg) => {
	if (!msg) return;

	console.log(msg.content.toString());
	channel.innerChannel.ack(msg);
});
```

### 5. Closing

When finished, close the underlying channel and connection through the raw amqplib objects:

```javascript
await channel.innerChannel.close();
await conn.close();
```

<br>

---

## Full example

```javascript
import Rabbitmq from '@potentii/rabbitmq-utils';

const conn = await Rabbitmq.getConnection({url: 'amqp://localhost', user: 'guest', pass: 'guest'});
const channel = await Rabbitmq.getChannel('example', conn, {isConfirmChannel: true});

await channel.innerChannel.assertQueue('example-queue');

await channel.innerChannel.consume('example-queue', (msg) => {
	if (!msg) return;
	console.log('Received:', msg.content.toString());
	channel.innerChannel.ack(msg);
});

await channel.produce('example-queue', Buffer.from('Hello RabbitMQ!'));
```

<br>

---

<br>

## License
[MIT](LICENSE)

[npm-image]: https://img.shields.io/npm/v/@potentii/rabbitmq-utils.svg
[npm-url]: https://npmjs.org/package/@potentii/rabbitmq-utils
